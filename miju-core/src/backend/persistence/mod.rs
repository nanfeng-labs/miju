//! Persistence providers, polling state, and task lifecycle events.
//!
//! The [`Persistence` trait](crate::backend::persistence::Persistence) supplies storage operations.
//! The [`Persisted` driver](crate::backend::persistence::Persisted) drives registration,
//! heartbeats, event processing, and task batches, and implements a submission
//! sink. A storage integration connects its polling methods to
//! the [`Backend` trait](crate::backend::Backend) and uses
//! [`Persisted::shared_layer`](crate::backend::persistence::Persisted::shared_layer) for
//! backend middleware that can be initialized by multiple workers. The driver
//! itself does not implement `Backend`.
//!
//! A worker that finds no task waits until something wakes it. Deliver storage
//! notifications through a [polling strategy](crate::backend::ext::poll_strategy):
//! the driver then fetches after every event, including one that arrives while an
//! earlier fetch is still running.
//!
//! Providers are responsible for atomic task claims and storage guarantees.
//! Cloning a driver clones the provider and resets all local polling, event,
//! and submission state; whether providers share storage depends on their
//! own `Clone` implementation.

use std::{
    collections::VecDeque,
    fmt::Debug,
    ops::{Deref, DerefMut},
    pin::Pin,
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};

use futures_channel::mpsc::{self, Receiver, Sender};
use futures_timer::Delay;
use futures_util::FutureExt;

pub use crate::backend::persistence::{event::TaskEvent, service::TaskPersistLayer, state::State};
use crate::{backend::future::BoxSyncFuture, task::Task, worker::context::WorkerContext};

mod event;
mod service;
mod sink;
mod state;

/// Persistence layer for registering workers, maintaining their liveness,
/// fetching work, recovering abandoned tasks, and handling task events.
pub trait Persistence: Clone + Send + 'static {
    /// The compact type the upstream backend will use
    type Compact;

    /// The response type to be stored in the db
    type Response;

    /// Error returned by persistence operations.
    type Error: std::error::Error;

    /// Registers the worker with the persistence backend.
    fn register(
        &mut self,
        worker: &WorkerContext,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Records a heartbeat for the worker.
    fn heartbeat(
        &mut self,
        worker: &WorkerContext,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Fetches the next batch of tasks available for processing.
    fn fetch_next(
        &mut self,
        worker: &WorkerContext,
    ) -> impl Future<Output = Result<Vec<Task<Self::Compact>>, Self::Error>> + Send;

    /// Re-enqueues tasks that were abandoned by a worker.
    fn reenqueue_abandoned(
        &mut self,
        tasks: Vec<Task<Self::Compact>>,
        worker: &WorkerContext,
    ) -> impl Future<Output = Result<u64, Self::Error>> + Send;

    /// Handles task lifecycle events produced by the worker.
    fn handle_events(
        &mut self,
        events: Vec<TaskEvent<Self::Response>>,
        worker: &WorkerContext,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Handle tasks being pushed
    fn push_tasks(
        &mut self,
        tasks: Vec<Task<Self::Compact>>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// How long an empty fetch answers workers that have not heard of it. Completing it
/// wakes every worker of a shared driver at once, so they all poll well within this
/// time; a worker that comes later asks for its own reasons and needs a new fetch.
const EMPTY_FETCH_LIFETIME: Duration = Duration::from_millis(100);

/// A worker that polls the driver.
#[derive(Debug)]
struct Poller {
    // The worker's request counter, which also identifies it.
    requests: Arc<AtomicUsize>,
    seen_requests: usize,
    // Whether the worker has heard of the latest empty fetch.
    told_empty: bool,
}

/// A driver that advances a [`Persistence`] instance and emits its tasks.
///
/// Storage integrations delegate backend polling to this driver and use its
/// event layer to connect task execution to persistence.
///
/// The driver registers the first worker that polls it and uses that worker's name
/// in every provider call. Workers that share one driver, for example through
/// [`Shared`](crate::backend::ext::shared::Shared), therefore appear to the
/// provider as one worker: its name claims their tasks, handles their events, and
/// stays alive for as long as any of them polls the driver.
#[derive(Debug)]
pub struct Persisted<P>
where
    P: Persistence,
{
    inner: P,
    // The name the provider knows; workers sharing the driver all act under it.
    registered: Option<Arc<RwLock<String>>>,
    state: State<Task<P::Compact>, P::Error>,
    // Park only Buffered/Fetch while the active state drives maintenance.
    suspended_state: Option<State<Task<P::Compact>, P::Error>>,
    // When a fetch that workers waited for found no tasks. Each worker hears of it once
    // instead of fetching again, because its completion is what woke them.
    fetched_empty: Option<Instant>,
    // A strategy asked for tasks after the latest fetch began.
    fetch_again: bool,
    pollers: Vec<Poller>,
    heartbeat_timer: Option<Delay>,
    receiver: Option<Receiver<TaskEvent<P::Response>>>,
    // Handles events of dispatched requests while `Dead`.
    dead_events: Option<BoxSyncFuture<Result<(), P::Error>>>,
    shared_sender: Option<Sender<TaskEvent<P::Response>>>,
    sink_buffer: Vec<Task<P::Compact>>,
    sink_future: Option<BoxSyncFuture<Result<(), P::Error>>>,
}

impl<P: Clone> Clone for Persisted<P>
where
    P: Persistence,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            registered: None,
            state: State::NotBootstrapped,
            suspended_state: None,
            fetched_empty: None,
            fetch_again: false,
            pollers: Vec::new(),
            heartbeat_timer: None,
            receiver: None,
            dead_events: None,
            shared_sender: None,
            sink_buffer: Vec::new(),
            sink_future: None,
        }
    }
}

impl<P> Deref for Persisted<P>
where
    P: Persistence,
{
    type Target = P;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<P> DerefMut for Persisted<P>
where
    P: Persistence,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

/// The context for a provider call: the polling worker under the registered name.
fn provider_worker(
    registered: Option<&Arc<RwLock<String>>>,
    polling: &WorkerContext,
) -> WorkerContext {
    let mut worker = polling.clone();
    if let Some(name) = registered {
        worker.name = name.clone();
    }
    worker
}

macro_rules! poll_fut_or_return {
    ($fut:expr, $cx:expr, $state:expr) => {
        match $fut.poll_unpin($cx) {
            Poll::Ready(Ok(v)) => v,
            Poll::Ready(Err(e)) => {
                $state = State::Dead;
                return Poll::Ready(Err(e));
            }
            Poll::Pending => return Poll::Pending,
        }
    };
}

/// The event channel's buffer size for a batch size, within the channel's limit.
fn event_capacity(batch_size: usize) -> usize {
    batch_size.saturating_mul(4).min(usize::MAX >> 3)
}

impl<P> Persisted<P>
where
    P: Persistence + Clone,
    P::Compact: Send + 'static,
    P::Response: Send,
{
    /// Creates a new `Persisted` in the `NotBootstrapped` state.
    ///
    /// The worker will register itself with the backend on the first call
    /// to [`poll_ready`](Self::poll_ready).
    pub fn new(inner: P) -> Self {
        Self {
            inner,
            registered: None,
            heartbeat_timer: None,
            receiver: None,
            dead_events: None,
            shared_sender: None,
            state: State::NotBootstrapped,
            suspended_state: None,
            fetched_empty: None,
            fetch_again: false,
            pollers: Vec::new(),
            sink_buffer: Vec::new(),
            sink_future: None,
        }
    }

    /// Get the current state
    pub fn state(&self) -> &State<Task<P::Compact>, P::Error> {
        &self.state
    }

    /// Gets mutable access to the polling state.
    ///
    /// The caller must preserve the state machine invariants, including an
    /// initialized heartbeat timer before driving `Ready`, `Buffered` or `Fetch`.
    pub fn state_mut(&mut self) -> &mut State<Task<P::Compact>, P::Error> {
        &mut self.state
    }

    /// Finds the polling worker and notes whether a strategy asked it for tasks.
    fn poller(&mut self, worker: &WorkerContext) -> usize {
        let requests = worker.poll_requests.load(Ordering::Acquire);
        let known = self
            .pollers
            .iter()
            .position(|poller| Arc::ptr_eq(&poller.requests, &worker.poll_requests));
        if let Some(index) = known {
            let seen = &mut self.pollers[index].seen_requests;
            self.fetch_again |= std::mem::replace(seen, requests) != requests;
            return index;
        }
        // Forget workers whose contexts are gone.
        self.pollers
            .retain(|poller| Arc::strong_count(&poller.requests) > 1);
        self.fetch_again |= requests != 0;
        self.pollers.push(Poller {
            requests: worker.poll_requests.clone(),
            seen_requests: requests,
            told_empty: false,
        });
        self.pollers.len() - 1
    }

    fn finish_empty_fetch(&mut self) {
        self.fetched_empty = Some(Instant::now());
        for poller in &mut self.pollers {
            poller.told_empty = false;
        }
    }

    /// Whether the latest empty fetch answers this poll. It does so once per worker.
    fn tell_empty(&mut self, poller: usize) -> bool {
        self.fetched_empty
            .is_some_and(|at| at.elapsed() < EMPTY_FETCH_LIFETIME)
            && !std::mem::replace(&mut self.pollers[poller].told_empty, true)
    }

    /// Drains any pending events from the receiver, registering `cx` for wakeups
    /// when the channel becomes empty.
    ///
    /// Returns `None` if there's nothing to process.
    fn try_drain_events(&mut self, cx: &mut Context<'_>) -> Option<Vec<TaskEvent<P::Response>>> {
        use futures_util::Stream;

        let receiver = self.receiver.as_mut()?;
        let mut events = Vec::new();
        let mut _polls = 0u32;

        while let Poll::Ready(Some(event)) = Pin::new(&mut *receiver).poll_next(cx) {
            _polls += 1;
            events.push(event);
        }

        trace!(
            drained = events.len(),
            polls = _polls,
            "try_drain_events: receiver drain complete"
        );

        if events.is_empty() {
            None
        } else {
            debug!(
                count = events.len(),
                "try_drain_events: buffered events ready"
            );
            Some(events)
        }
    }

    /// Polls the events being handled while `Dead`, if any.
    fn poll_dead_events(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), P::Error>> {
        let Some(future) = &mut self.dead_events else {
            return Poll::Ready(Ok(()));
        };
        let result = ready!(future.poll_unpin(cx));
        self.dead_events = None;
        Poll::Ready(result)
    }

    /// Builds the task event layer and installs its receiver.
    ///
    /// The channel capacity is `batch_size * 4`, or the largest a channel
    /// supports if that is smaller. Calling this again replaces
    /// the receiver and disconnects services built from the previous layer.
    /// This also replaces a channel installed by [`shared_layer`](Self::shared_layer).
    /// Use `shared_layer` for repeated backend middleware initialization.
    /// Result persistence and task locking are disabled until explicitly enabled.
    pub fn layer<C>(&mut self, codec: C, batch_size: usize) -> TaskPersistLayer<C, P::Response> {
        let (tx, rx) = mpsc::channel(event_capacity(batch_size));
        self.receiver = Some(rx);
        self.shared_sender = None;
        TaskPersistLayer::new(tx, codec)
    }

    /// Builds a task event layer that shares this driver's event channel.
    ///
    /// Use this in backend middleware that may be initialized by multiple workers.
    /// The first call installs a channel sized as described for `layer`,
    /// replacing any previous [`layer`](Self::layer). Later calls reuse the
    /// channel and its buffer size, even after all returned layers are dropped.
    /// Each call uses its own codec, with result persistence and locking disabled.
    ///
    /// Calling `layer` explicitly replaces the shared channel and disconnects
    /// its services. Cloning the driver starts with no event channel.
    pub fn shared_layer<C>(
        &mut self,
        codec: C,
        batch_size: usize,
    ) -> TaskPersistLayer<C, P::Response> {
        let sender = self.shared_sender.get_or_insert_with(|| {
            let (sender, receiver) = mpsc::channel(event_capacity(batch_size));
            self.receiver = Some(receiver);
            sender
        });
        TaskPersistLayer::new(sender.clone(), codec)
    }

    /// Drives the provider's internal state machine (bootstrap, heartbeat,
    /// event processing) until it is genuinely ready for [`poll_next`](Self::poll_next)
    /// to be called, or until it must return `Pending`.
    /// Buffered tasks and an already-started fetch are retained while heartbeat
    /// and event operations complete. An existing fetch keeps advancing during
    /// maintenance; no new fetch is started here.
    /// After an error leaves the driver `Dead`, this still handles task events,
    /// so requests that were already dispatched can finish sending them.
    pub fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
        heartbeat_interval: Duration,
    ) -> Poll<Result<(), P::Error>> {
        trace!("poll_ready: {:?}", self.state);
        worker
            .backend_maintenance
            .store(true, std::sync::atomic::Ordering::SeqCst);
        loop {
            // A fetch may hold the same provider resource needed by maintenance.
            if let Some(State::Fetch(future)) = &mut self.suspended_state {
                if let Poll::Ready(result) = future.poll_unpin(cx) {
                    match result {
                        Ok(tasks) if tasks.is_empty() => {
                            self.suspended_state = None;
                            self.finish_empty_fetch();
                        }
                        Ok(tasks) => {
                            self.suspended_state = Some(State::Buffered(tasks.into()));
                        }
                        Err(error) => {
                            self.suspended_state = None;
                            self.state = State::Dead;
                            return Poll::Ready(Err(error));
                        }
                    }
                }
            }
            match &mut self.state {
                State::Buffered(_) | State::Fetch(_) => {
                    self.suspended_state = Some(std::mem::replace(&mut self.state, State::Ready));
                }
                State::NotBootstrapped => {
                    debug!("poll_ready: NotBootstrapped -> registering worker");
                    let mut provider = self.inner.clone();
                    // A copy, because a monitor renames the contexts of a worker it restarts.
                    self.registered = Some(Arc::new(RwLock::new(worker.name())));
                    let worker = provider_worker(self.registered.as_ref(), worker);
                    let fut = async move {
                        provider.register(&worker).await?;
                        Ok(())
                    };
                    self.state = State::RegisterWorker(fut.boxed().into());
                }

                State::RegisterWorker(fut) | State::HeartBeat(fut) => match fut.poll_unpin(cx) {
                    Poll::Pending => {
                        return Poll::Pending;
                    }
                    Poll::Ready(Err(e)) => {
                        warn!(error = ?e, "poll_ready: HeartBeat failed -> Dead");
                        self.state = State::Dead;
                        return Poll::Ready(Err(e));
                    }
                    Poll::Ready(Ok(())) => {
                        debug!(
                            ?heartbeat_interval,
                            "poll_ready: HeartBeat complete, arming heartbeat timer"
                        );
                        worker.heartbeat(cx);
                        self.heartbeat_timer = Some(Delay::new(heartbeat_interval));
                        self.state = State::Ready;
                    }
                },

                State::ProcessEvents(fut) => match fut.poll_unpin(cx) {
                    Poll::Pending => {
                        return Poll::Pending;
                    }
                    Poll::Ready(Err(e)) => {
                        warn!(error = ?e, "poll_ready: ProcessEvents failed -> Dead");
                        self.state = State::Dead;
                        return Poll::Ready(Err(e));
                    }
                    Poll::Ready(Ok(())) => {
                        trace!("poll_ready: ProcessEvents complete -> Ready");
                        self.state = State::Ready;
                    }
                },

                State::Ready => {
                    // poll_close can finish a registration without arming the timer.
                    let timer = self
                        .heartbeat_timer
                        .get_or_insert_with(|| Delay::new(heartbeat_interval));
                    let heartbeat_due = Pin::new(timer).poll(cx).is_ready();

                    trace!(
                        heartbeat_due,
                        ?heartbeat_interval,
                        "poll_ready: State::Ready evaluating heartbeat timer"
                    );

                    if heartbeat_due {
                        debug!("poll_ready: heartbeat due -> dispatching HeartBeat future");
                        let mut provider = self.inner.clone();
                        let worker = provider_worker(self.registered.as_ref(), worker);
                        let fut = async move {
                            provider.heartbeat(&worker).await?;
                            Ok(())
                        };
                        self.state = State::HeartBeat(fut.boxed().into());
                        continue;
                    }

                    if let Some(events) = self.try_drain_events(cx) {
                        debug!(
                            count = events.len(),
                            "poll_ready: draining events -> dispatching ProcessEvents future"
                        );
                        let mut provider = self.inner.clone();
                        let worker = provider_worker(self.registered.as_ref(), worker);
                        let fut = async move { provider.handle_events(events, &worker).await };
                        self.state = State::ProcessEvents(fut.boxed().into());
                        continue;
                    }

                    trace!("poll_ready: no heartbeat/events pending -> Ready(Ok)");
                    if let Some(state) = self.suspended_state.take() {
                        self.state = state;
                    }
                    return Poll::Ready(Ok(()));
                }

                State::Dead => {
                    if let Err(error) = ready!(self.poll_dead_events(cx)) {
                        warn!(error = ?error, "poll_ready: Dead event handling failed");
                        return Poll::Ready(Err(error));
                    }
                    if let Some(events) = self.try_drain_events(cx) {
                        debug!(
                            count = events.len(),
                            "poll_ready: Dead -> handling events of dispatched requests"
                        );
                        let mut provider = self.inner.clone();
                        let worker = provider_worker(self.registered.as_ref(), worker);
                        let fut = async move { provider.handle_events(events, &worker).await };
                        self.dead_events = Some(fut.boxed().into());
                        continue;
                    }
                    trace!("poll_ready: State::Dead -> Ready(Ok)");
                    return Poll::Ready(Ok(()));
                }

                _ => {
                    trace!(state = ?self.state, "poll_ready: state handled elsewhere -> Ready(Ok)");
                    return Poll::Ready(Ok(()));
                }
            }
        }
    }

    /// Pulls the next task from the backend, fetching a fresh batch when the
    /// internal buffer is exhausted.
    ///
    /// Assumes [`poll_ready`](Self::poll_ready) has completed initialization and
    /// maintenance. An in-progress fetch returns `Pending`;
    /// `Dead` returns `None`. States owned by `poll_ready` or `poll_close`
    /// cause a panic when this method is called out of order.
    ///
    /// An empty batch also returns `Pending` and registers the worker's waker.
    /// The heartbeat timer is the only wakeup the driver schedules, so an idle
    /// worker that nothing else wakes fetches again on the next heartbeat. To
    /// notice tasks added by other producers sooner, wrap the storage
    /// integration with
    /// [`poll_with_interval`](crate::backend::ext::BackendExt::poll_with_interval)
    /// or another polling strategy.
    #[allow(clippy::type_complexity)]
    pub fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<Result<Task<P::Compact>, P::Error>>> {
        trace!("poll_next: poll: {state:?}", state = self.state);
        let poller = self.poller(worker);
        if matches!(self.state, State::Ready) && !self.fetch_again && self.tell_empty(poller) {
            trace!("poll_next: the latest fetch was empty -> parking waker");
            worker.register_waker(cx);
            return Poll::Pending;
        }
        let mut fetched = false;
        loop {
            match &mut self.state {
                State::Ready => {
                    trace!("poll_next: State::Ready -> dispatching Fetch future");
                    self.fetch_again = false;
                    self.fetched_empty = None;
                    fetched = true;
                    let mut provider = self.inner.clone();
                    let worker = provider_worker(self.registered.as_ref(), worker);
                    let fut = async move { provider.fetch_next(&worker).await };
                    self.state = State::Fetch(fut.boxed().into());
                }

                State::Fetch(fut) => match fut.poll_unpin(cx) {
                    Poll::Pending => {
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(tasks)) if tasks.is_empty() => {
                        self.state = State::Ready;
                        if self.fetch_again {
                            trace!(
                                "poll_next: fetch_next was empty but outdated -> fetching again"
                            );
                            continue;
                        }
                        trace!(
                            "poll_next: fetch_next returned empty batch -> Ready, parking waker"
                        );
                        // A fetch that never waited wakes nobody.
                        if !fetched {
                            self.finish_empty_fetch();
                            self.pollers[poller].told_empty = true;
                        }
                        worker.register_waker(cx);
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(tasks)) => {
                        debug!(count = tasks.len(), "poll_next: fetch_next returned batch");
                        self.state = State::Buffered(VecDeque::from(tasks));
                    }
                    Poll::Ready(Err(e)) => {
                        warn!(error = ?e, "poll_next: fetch_next failed -> Dead");
                        self.state = State::Dead;
                        return Poll::Ready(Some(Err(e)));
                    }
                },

                State::Buffered(buffer) => {
                    if let Some(task) = buffer.pop_front() {
                        if buffer.is_empty() {
                            trace!("poll_next: buffer exhausted after pop -> Ready");
                            self.state = State::Ready;
                        }
                        trace!(task_id = ?task.task_id(), "poll_next: yielding task from buffer");
                        return Poll::Ready(Some(Ok(task)));
                    }
                    trace!("poll_next: buffer already empty -> Ready");
                    self.state = State::Ready;
                }

                State::Dead => {
                    debug!("poll_next: State::Dead -> Ready(None)");
                    return Poll::Ready(None);
                }

                // RegisterWorker/HeartBeat/ProcessEvents/NotBootstrapped are
                // poll_ready's responsibility — if we land here, the caller
                // skipped poll_ready or called poll_next while it was still Pending.
                _ => {
                    error!(state = ?self.state, "poll_next: state not owned by poll_next -> Panic");
                    unreachable!("poll_ready should have been called first");
                }
            }
        }
    }

    /// Gracefully winds down the provider: finishes in-flight bootstrap/heartbeat
    /// event futures, re-enqueues any abandoned buffered tasks, then flushes
    /// remaining events before signalling completion.
    ///
    /// An in-progress fetch is dropped without awaiting its result or returning
    /// tasks it may already have claimed. Submission flushing is separate: use
    /// the `Sink` interface to flush tasks queued by producers.
    /// On a close-path error, normal task polling stops and the error is returned.
    /// Later close polls can finish without retrying the failed operation.
    /// Tasks retained during maintenance are still re-enqueued on close, including
    /// a later close poll after that maintenance operation failed.
    pub fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), P::Error>> {
        trace!("poll_close: Start: {:?}", self.state);
        if matches!(self.suspended_state, Some(State::Fetch(_))) {
            // Preserve close's existing fetch-cancellation boundary before waiting on maintenance.
            // Wake shared callers so a surviving worker issues a fresh fetch.
            self.suspended_state = None;
            cx.waker().wake_by_ref();
        }
        self.fetched_empty = None;
        if let Err(error) = ready!(self.poll_dead_events(cx)) {
            return Poll::Ready(Err(error));
        }
        loop {
            if matches!(self.state, State::Ready | State::Dead) {
                if let Some(state) = self.suspended_state.take() {
                    self.state = state;
                }
            }
            match &mut self.state {
                // Nothing to wind down. Another worker sharing this driver still has
                // to register before it fetches.
                State::NotBootstrapped => return Poll::Ready(Ok(())),

                // Let any in-flight future finish before we start forcing drains
                State::RegisterWorker(fut) | State::HeartBeat(fut) => {
                    poll_fut_or_return!(fut, cx, self.state);
                    debug!("poll_close: in-flight RegisterWorker/HeartBeat completed");
                    worker.heartbeat(cx);
                    self.state = State::Ready;
                }

                State::ProcessEvents(fut) => {
                    poll_fut_or_return!(fut, cx, self.state);
                    trace!("poll_close: ProcessEvents complete -> Ready");
                    self.state = State::Ready;
                }

                State::ReenqueueOrphaned(fut) => {
                    poll_fut_or_return!(fut, cx, self.state);
                    debug!("poll_close: ReenqueueOrphaned complete -> Ready");
                    self.state = State::Ready;
                }

                State::Buffered(remaining) => {
                    let mut provider = self.inner.clone();
                    let worker = provider_worker(self.registered.as_ref(), worker);

                    if !remaining.is_empty() {
                        debug!(
                            count = remaining.len(),
                            "poll_close: re-enqueuing abandoned buffered tasks"
                        );
                        let tasks = Vec::from(std::mem::take(remaining));
                        let fut = async move { provider.reenqueue_abandoned(tasks, &worker).await };
                        self.state = State::ReenqueueOrphaned(fut.boxed().into());
                    } else {
                        trace!("poll_close: buffer already empty -> Ready");
                        self.state = State::Ready;
                    }
                }

                State::Ready => {
                    let mut provider = self.inner.clone();
                    let worker = provider_worker(self.registered.as_ref(), worker);

                    if let Some(events) = self.try_drain_events(cx) {
                        debug!(
                            count = events.len(),
                            "poll_close: flushing remaining events before shutdown"
                        );
                        let fut = async move { provider.handle_events(events, &worker).await };
                        self.state = State::ProcessEvents(fut.boxed().into());
                        continue;
                    }
                    debug!("poll_close: no remaining work -> Ready(Ok)");
                    return Poll::Ready(Ok(()));
                }

                State::Fetch(_) => {
                    trace!("poll_close: dropping in-flight fetch -> forcing Ready");
                    self.state = State::Ready;
                    cx.waker().wake_by_ref();
                }

                _ => {
                    trace!("poll_close: unexpected state -> forcing Ready");
                    self.state = State::Ready;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        backend::codec::Codec,
        task::{builder::TaskBuilder, status::Status, task_id::TaskId},
        worker::lifecycle::TaskLifecycleError,
    };
    use futures_channel::oneshot;
    use futures_util::{SinkExt, future::poll_fn, task::noop_waker_ref};
    use std::{
        collections::HashMap,
        io,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tower_layer::Layer;
    use tower_service::Service;

    #[derive(Debug, Default)]
    struct Records {
        calls: Vec<&'static str>,
        batches: VecDeque<Vec<Task<u32>>>,
        reenqueued: Vec<u32>,
        reenqueued_ids: Vec<TaskId>,
        executed_ids: Vec<TaskId>,
        successes: usize,
        close_polls: usize,
        pushes: Vec<Vec<u32>>,
        events: Vec<TaskEvent<u32>>,
        failure: Option<&'static str>,
        gates: HashMap<&'static str, oneshot::Receiver<()>>,
    }

    #[derive(Debug, Clone, Default)]
    struct Provider(
        Arc<Mutex<Records>>,
        Option<Arc<futures_util::lock::Mutex<()>>>,
    );

    impl Provider {
        fn gate(&self, name: &'static str) -> oneshot::Sender<()> {
            let (tx, rx) = oneshot::channel();
            self.0.lock().unwrap().gates.insert(name, rx);
            tx
        }
        async fn operation(&self, name: &'static str) -> io::Result<()> {
            let _connection = match &self.1 {
                Some(connection) => Some(connection.lock().await),
                None => None,
            };
            let (gate, fail) = {
                let mut records = self.0.lock().unwrap();
                records.calls.push(name);
                (records.gates.remove(name), records.failure == Some(name))
            };
            if let Some(gate) = gate {
                gate.await.unwrap();
            }
            if fail {
                Err(io::Error::other(name))
            } else {
                Ok(())
            }
        }
    }

    impl Persistence for Provider {
        type Compact = u32;
        type Response = u32;
        type Error = io::Error;
        async fn register(&mut self, _: &WorkerContext) -> io::Result<()> {
            self.operation("register").await
        }
        async fn heartbeat(&mut self, _: &WorkerContext) -> io::Result<()> {
            self.operation("heartbeat").await
        }
        async fn fetch_next(&mut self, _: &WorkerContext) -> io::Result<Vec<Task<u32>>> {
            let tasks = self
                .0
                .lock()
                .unwrap()
                .batches
                .pop_front()
                .unwrap_or_default();
            self.operation("fetch").await?;
            Ok(tasks)
        }
        async fn reenqueue_abandoned(
            &mut self,
            tasks: Vec<Task<u32>>,
            _: &WorkerContext,
        ) -> io::Result<u64> {
            self.operation("reenqueue").await?;
            let count = tasks.len() as u64;
            let mut records = self.0.lock().unwrap();
            records
                .reenqueued_ids
                .extend(tasks.iter().map(|task| task.task_id().unwrap().clone()));
            records
                .reenqueued
                .extend(tasks.into_iter().map(|task| task.args));
            Ok(count)
        }
        async fn handle_events(
            &mut self,
            events: Vec<TaskEvent<u32>>,
            _: &WorkerContext,
        ) -> io::Result<()> {
            self.operation("events").await?;
            self.0.lock().unwrap().events.extend(events);
            Ok(())
        }
        async fn push_tasks(&mut self, tasks: Vec<Task<u32>>) -> io::Result<()> {
            self.0
                .lock()
                .unwrap()
                .pushes
                .push(tasks.into_iter().map(|task| task.args).collect());
            self.operation("push").await
        }
    }

    #[derive(Clone, Debug)]
    struct NumberCodec {
        fail: bool,
    }
    impl Codec<u32> for NumberCodec {
        type Compact = u32;
        type Error = io::Error;
        fn encode(&self, value: &u32) -> io::Result<u32> {
            if self.fail {
                Err(io::Error::other("encode"))
            } else {
                Ok(*value)
            }
        }
        fn decode(&self, value: &u32) -> io::Result<u32> {
            Ok(*value)
        }
    }

    const HEARTBEAT: Duration = Duration::from_secs(3600);
    fn task(value: u32) -> Task<u32> {
        TaskBuilder::new(value)
            .task_id(u64::from(value).into())
            .build()
    }
    fn fixture() -> (Provider, Persisted<Provider>, WorkerContext) {
        let provider = Provider::default();
        let driver = Persisted::new(provider.clone());
        (provider, driver, WorkerContext::new("persistence"))
    }
    fn ready(driver: &mut Persisted<Provider>, worker: &WorkerContext) {
        assert!(matches!(
            driver.poll_ready(
                &mut Context::from_waker(noop_waker_ref()),
                worker,
                HEARTBEAT
            ),
            Poll::Ready(Ok(()))
        ));
    }
    fn heartbeat(driver: &mut Persisted<Provider>, worker: &WorkerContext) {
        let mut provider = driver.inner.clone();
        let worker = worker.clone();
        driver.state = State::HeartBeat(
            async move { provider.heartbeat(&worker).await }
                .boxed()
                .into(),
        );
    }
    fn queue_event(driver: &mut Persisted<Provider>) {
        let (mut tx, rx) = mpsc::channel(4);
        tx.try_send(TaskEvent::Cancel {
            task_id: 1u64.into(),
        })
        .unwrap();
        driver.receiver = Some(rx);
    }

    #[test]
    fn pending_fetch_and_maintenance_share_a_connection_without_stalling() {
        for mode in ["resume", "close_pending", "close_buffered", "fetch_error"] {
            let connection = Arc::new(futures_util::lock::Mutex::new(()));
            let provider = Provider(Default::default(), Some(connection.clone()));
            let mut driver = Persisted::new(provider.clone());
            let worker = WorkerContext::new("shared-connection");
            ready(&mut driver, &worker);
            provider.0.lock().unwrap().batches.push_back(vec![task(9)]);
            if mode == "fetch_error" {
                provider.0.lock().unwrap().failure = Some("fetch");
            }
            let gate = provider.gate("fetch");
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(driver.poll_next(&mut cx, &worker).is_pending());
            assert!(connection.try_lock().is_none());
            queue_event(&mut driver);
            assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
            assert!(matches!(driver.state(), State::ProcessEvents(_)));
            assert_eq!(provider.0.lock().unwrap().calls, ["register", "fetch"]);

            if mode == "close_pending" {
                assert!(matches!(
                    driver.poll_close(&mut cx, &worker),
                    Poll::Ready(Ok(()))
                ));
                assert!(gate.send(()).is_err());
            } else {
                gate.send(()).unwrap();
                let result = driver.poll_ready(&mut cx, &worker, HEARTBEAT);
                if mode == "fetch_error" {
                    let Poll::Ready(Err(error)) = result else {
                        panic!("a completed fetch error must reach the caller");
                    };
                    assert_eq!(error.to_string(), "fetch");
                    assert!(matches!(driver.state(), State::Dead));
                } else {
                    assert!(
                        matches!(result, Poll::Ready(Ok(()))),
                        "fetch was left parked behind maintenance"
                    );
                    if mode == "resume" {
                        assert!(
                            matches!(driver.poll_next(&mut cx, &worker), Poll::Ready(Some(Ok(next))) if next.task_id() == Some(&TaskId::from_int(9)))
                        );
                    }
                }
                assert!(matches!(
                    driver.poll_close(&mut cx, &worker),
                    Poll::Ready(Ok(()))
                ));
            }

            assert!(connection.try_lock().is_some());
            let records = provider.0.lock().unwrap();
            assert_eq!(
                records
                    .calls
                    .iter()
                    .filter(|name| **name == "fetch")
                    .count(),
                1
            );
            assert_eq!(records.events.len(), usize::from(mode != "fetch_error"));
            let expected = if mode == "close_buffered" {
                vec![TaskId::from_int(9)]
            } else {
                vec![]
            };
            assert_eq!(records.reenqueued_ids, expected);
        }
    }

    async fn start_maintenance(
        driver: &mut Persisted<Provider>,
        provider: &Provider,
        worker: &WorkerContext,
        operation: &'static str,
    ) {
        if operation == "events" {
            queue_event(driver);
        } else {
            driver.heartbeat_timer = Some(Delay::new(Duration::ZERO));
        }
        tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| {
                let _ = driver.poll_ready(cx, worker, HEARTBEAT);
                if provider.0.lock().unwrap().calls.contains(&operation) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
    }

    #[test]
    fn registration_heartbeat_events_fetch_and_reenqueue_follow_driver_order() {
        let (provider, mut driver, worker) = fixture();
        let registration = provider.gate("register");
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
        assert!(matches!(driver.state(), State::RegisterWorker(_)));
        registration.send(()).unwrap();
        ready(&mut driver, &worker);
        queue_event(&mut driver);
        let pulse = provider.gate("heartbeat");
        heartbeat(&mut driver, &worker);
        assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
        assert_eq!(provider.0.lock().unwrap().calls, ["register", "heartbeat"]);
        pulse.send(()).unwrap();
        ready(&mut driver, &worker);
        provider
            .0
            .lock()
            .unwrap()
            .batches
            .push_back(vec![task(1), task(2)]);
        let Poll::Ready(Some(Ok(first))) = driver.poll_next(&mut cx, &worker) else {
            panic!("missing task")
        };
        assert_eq!(first.args, 1);
        assert!(matches!(driver.state(), State::Buffered(_)));
        assert!(matches!(
            driver.poll_close(&mut cx, &worker),
            Poll::Ready(Ok(()))
        ));
        let records = provider.0.lock().unwrap();
        assert_eq!(
            records.calls,
            ["register", "heartbeat", "events", "fetch", "reenqueue"]
        );
        assert_eq!(records.reenqueued, [2]);
        assert!(matches!(&records.events[..], [TaskEvent::Cancel { .. }]));
    }

    #[test]
    fn empty_fetch_parks_and_registers_the_worker_waker() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Count(AtomicUsize);
        impl std::task::Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let (provider, mut driver, worker) = fixture();
        ready(&mut driver, &worker);
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = count.clone().into();
        let mut cx = Context::from_waker(&waker);
        assert!(driver.poll_next(&mut cx, &worker).is_pending());
        assert!(matches!(driver.state(), State::Ready));
        assert_eq!(provider.0.lock().unwrap().calls, ["register", "fetch"]);
        worker.wake();
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn empty_fetch_finished_by_poll_ready_parks_the_next_poll() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Count(AtomicUsize);
        impl std::task::Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        for close in [false, true] {
            let (provider, mut driver, worker) = fixture();
            ready(&mut driver, &worker);
            let gate = provider.gate("fetch");
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(driver.poll_next(&mut cx, &worker).is_pending());
            gate.send(()).unwrap();
            // A real storage round trip completes on the wakeup's poll_ready.
            ready(&mut driver, &worker);
            if close {
                // Close discards the unreported batch, as it does an in-flight fetch.
                assert!(matches!(
                    driver.poll_close(&mut cx, &worker),
                    Poll::Ready(Ok(()))
                ));
                ready(&mut driver, &worker);
            } else {
                let count = Arc::new(Count(AtomicUsize::new(0)));
                let waker = count.clone().into();
                assert!(
                    driver
                        .poll_next(&mut Context::from_waker(&waker), &worker)
                        .is_pending()
                );
                assert_eq!(provider.0.lock().unwrap().calls, ["register", "fetch"]);
                worker.wake();
                assert_eq!(count.0.load(Ordering::Relaxed), 1);
                ready(&mut driver, &worker);
            }
            // The next poll after a wakeup fetches again.
            assert!(driver.poll_next(&mut cx, &worker).is_pending());
            assert_eq!(
                provider.0.lock().unwrap().calls,
                ["register", "fetch", "fetch"]
            );
        }
    }

    #[test]
    fn normal_polling_errors_enter_dead_and_next_returns_none() {
        for operation in ["register", "heartbeat", "events", "fetch"] {
            let (provider, mut driver, worker) = fixture();
            if operation != "register" {
                ready(&mut driver, &worker);
            }
            provider.0.lock().unwrap().failure = Some(operation);
            if operation == "heartbeat" {
                heartbeat(&mut driver, &worker);
            }
            if operation == "events" {
                queue_event(&mut driver);
            }
            let mut cx = Context::from_waker(noop_waker_ref());
            let result = if operation == "fetch" {
                driver
                    .poll_next(&mut cx, &worker)
                    .map(|next| next.unwrap().map(|_| ()))
            } else {
                driver.poll_ready(&mut cx, &worker, HEARTBEAT)
            };
            let Poll::Ready(Err(error)) = result else {
                panic!("expected {operation} error")
            };
            assert_eq!(error.to_string(), operation);
            assert!(matches!(driver.state(), State::Dead));
            assert!(matches!(
                driver.poll_next(&mut cx, &worker),
                Poll::Ready(None)
            ));
        }
    }

    #[test]
    fn shutdown_waits_for_registration_heartbeat_and_events() {
        for operation in ["register", "heartbeat", "events"] {
            let (provider, mut driver, worker) = fixture();
            if operation != "register" {
                ready(&mut driver, &worker);
            }
            let gate = provider.gate(operation);
            if operation == "heartbeat" {
                heartbeat(&mut driver, &worker);
            }
            if operation == "events" {
                queue_event(&mut driver);
            }
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
            assert!(driver.poll_close(&mut cx, &worker).is_pending());
            gate.send(()).unwrap();
            assert!(matches!(
                driver.poll_close(&mut cx, &worker),
                Poll::Ready(Ok(()))
            ));
            assert!(matches!(driver.state(), State::Ready));
            assert_eq!(
                provider
                    .0
                    .lock()
                    .unwrap()
                    .calls
                    .iter()
                    .filter(|name| **name == operation)
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn buffered_tasks_survive_pending_maintenance_and_resume_in_order() {
        for operation in ["events", "heartbeat"] {
            let (provider, mut driver, worker) = fixture();
            ready(&mut driver, &worker);
            provider
                .0
                .lock()
                .unwrap()
                .batches
                .push_back(vec![task(1), task(2), task(3)]);
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(
                matches!(driver.poll_next(&mut cx, &worker), Poll::Ready(Some(Ok(first))) if first.task_id() == Some(&TaskId::from_int(1)))
            );
            let gate = provider.gate(operation);
            start_maintenance(&mut driver, &provider, &worker, operation).await;
            for _ in 0..3 {
                assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
            }
            let mut clone = driver.clone();
            assert!(matches!(clone.state(), State::NotBootstrapped));
            assert!(matches!(
                clone.poll_close(&mut cx, &worker),
                Poll::Ready(Ok(()))
            ));
            gate.send(()).unwrap();
            ready(&mut driver, &worker);
            for id in [2, 3] {
                assert!(
                    matches!(driver.poll_next(&mut cx, &worker), Poll::Ready(Some(Ok(next))) if next.task_id() == Some(&TaskId::from_int(id)))
                );
            }
            let records = provider.0.lock().unwrap();
            assert_eq!(
                records
                    .calls
                    .iter()
                    .filter(|name| **name == operation)
                    .count(),
                1
            );
            assert_eq!(
                records
                    .calls
                    .iter()
                    .filter(|name| **name == "fetch")
                    .count(),
                1
            );
            assert!(records.reenqueued.is_empty());
        }
    }

    #[tokio::test]
    async fn closing_during_buffered_maintenance_keeps_rpc_and_task_ids() {
        for operation in ["events", "heartbeat"] {
            for fails in [false, true] {
                let (provider, mut driver, worker) = fixture();
                ready(&mut driver, &worker);
                provider
                    .0
                    .lock()
                    .unwrap()
                    .batches
                    .push_back(vec![task(1), task(2), task(3)]);
                let mut cx = Context::from_waker(noop_waker_ref());
                assert!(matches!(
                    driver.poll_next(&mut cx, &worker),
                    Poll::Ready(Some(Ok(_)))
                ));
                let maintenance = provider.gate(operation);
                if fails {
                    provider.0.lock().unwrap().failure = Some(operation);
                }
                start_maintenance(&mut driver, &provider, &worker, operation).await;
                for _ in 0..3 {
                    assert!(driver.poll_close(&mut cx, &worker).is_pending());
                }
                let reenqueue = provider.gate("reenqueue");
                maintenance.send(()).unwrap();
                if fails {
                    let Poll::Ready(Err(error)) = driver.poll_close(&mut cx, &worker) else {
                        panic!("expected maintenance error");
                    };
                    assert_eq!(error.to_string(), operation);
                }
                for _ in 0..3 {
                    assert!(driver.poll_close(&mut cx, &worker).is_pending());
                }
                reenqueue.send(()).unwrap();
                assert!(matches!(
                    driver.poll_close(&mut cx, &worker),
                    Poll::Ready(Ok(()))
                ));
                assert!(matches!(
                    driver.poll_close(&mut cx, &worker),
                    Poll::Ready(Ok(()))
                ));
                let records = provider.0.lock().unwrap();
                assert_eq!(
                    records.reenqueued_ids,
                    [TaskId::from_int(2), TaskId::from_int(3)]
                );
                assert_eq!(records.calls, ["register", "fetch", operation, "reenqueue"]);
            }
        }
    }

    #[test]
    fn shutdown_reenqueues_before_draining_events_and_stops_on_error() {
        for failure in [None, Some("reenqueue"), Some("events")] {
            let (provider, mut driver, worker) = fixture();
            ready(&mut driver, &worker);
            driver.state = State::Buffered(VecDeque::from([task(3)]));
            provider.0.lock().unwrap().failure = failure;
            queue_event(&mut driver);
            let mut cx = Context::from_waker(noop_waker_ref());
            let result = driver.poll_close(&mut cx, &worker);
            match failure {
                None => {
                    assert!(matches!(result, Poll::Ready(Ok(()))));
                    assert_eq!(
                        provider.0.lock().unwrap().calls,
                        ["register", "reenqueue", "events"]
                    );
                }
                Some(operation) => {
                    let Poll::Ready(Err(error)) = result else {
                        panic!("expected close error")
                    };
                    assert_eq!(error.to_string(), operation);
                    assert!(matches!(
                        driver.poll_close(&mut cx, &worker),
                        Poll::Ready(Ok(()))
                    ));
                    assert_eq!(
                        provider
                            .0
                            .lock()
                            .unwrap()
                            .calls
                            .iter()
                            .filter(|name| **name == operation)
                            .count(),
                        1
                    );
                }
            }
        }
    }

    #[test]
    fn shutdown_drops_fetch_after_provider_has_claimed_tasks() {
        let (provider, mut driver, worker) = fixture();
        ready(&mut driver, &worker);
        provider.0.lock().unwrap().batches.push_back(vec![task(9)]);
        let gate = provider.gate("fetch");
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(driver.poll_next(&mut cx, &worker).is_pending());
        assert!(matches!(driver.state(), State::Fetch(_)));
        assert!(provider.0.lock().unwrap().batches.is_empty());
        assert!(matches!(
            driver.poll_close(&mut cx, &worker),
            Poll::Ready(Ok(()))
        ));
        assert!(
            gate.send(()).is_err(),
            "fetch future should have been dropped"
        );
        assert!(provider.0.lock().unwrap().reenqueued.is_empty());
        assert_eq!(provider.0.lock().unwrap().calls, ["register", "fetch"]);
    }

    #[test]
    #[should_panic(expected = "poll_ready should have been called first")]
    fn polling_before_registration_panics() {
        let (_, mut driver, worker) = fixture();
        let _ = driver.poll_next(&mut Context::from_waker(noop_waker_ref()), &worker);
    }

    #[test]
    fn clone_resets_driver_state_channels_and_submission_buffers() {
        let (provider, mut driver, worker) = fixture();
        ready(&mut driver, &worker);
        let _layer = driver.shared_layer(NumberCodec { fail: false }, 2);
        driver.start_send_unpin(task(1)).unwrap();
        driver.state = State::Buffered(VecDeque::from([task(2)]));
        let clone = driver.clone();
        assert!(Arc::ptr_eq(&clone.inner.0, &provider.0));
        assert!(matches!(clone.state(), State::NotBootstrapped));
        assert!(clone.heartbeat_timer.is_none());
        assert!(clone.receiver.is_none());
        assert!(clone.shared_sender.is_none());
        assert!(clone.sink_buffer.is_empty());
        assert!(clone.sink_future.is_none());
        assert_eq!(driver.sink_buffer.len(), 1);
    }

    #[test]
    fn shared_layers_keep_their_codecs_and_options_and_close_without_sender_eof() {
        let (provider, mut driver, worker) = fixture();
        let mut first = driver
            .shared_layer(NumberCodec { fail: false }, 2)
            .persist_results(true)
            .layer(tower::service_fn(|req: Task<u32>| async move {
                Ok::<_, io::Error>(req.args)
            }));
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(first.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert!(matches!(
            first.call(task(7)).poll_unpin(&mut cx),
            Poll::Ready(Ok(7))
        ));
        let mut second = driver
            .shared_layer(NumberCodec { fail: true }, 1)
            .lock_tasks(true)
            .persist_results(true)
            .layer(tower::service_fn(|req: Task<u32>| async move {
                Ok::<_, io::Error>(req.args)
            }));
        assert!(matches!(second.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert!(matches!(
            second.call(task(8)).poll_unpin(&mut cx),
            Poll::Ready(Ok(8))
        ));
        let mut default =
            driver
                .shared_layer(NumberCodec { fail: true }, 1)
                .layer(tower::service_fn(|req: Task<u32>| async move {
                    Ok::<_, io::Error>(req.args)
                }));
        assert!(matches!(default.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert!(matches!(
            default.call(task(9)).poll_unpin(&mut cx),
            Poll::Ready(Ok(9))
        ));
        drop((first, second, default));

        let release = provider.gate("events");
        assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
        assert!(driver.poll_close(&mut cx, &worker).is_pending());
        release.send(()).unwrap();
        assert!(matches!(
            driver.poll_close(&mut cx, &worker),
            Poll::Ready(Ok(()))
        ));
        let records = provider.0.lock().unwrap();
        assert!(
            matches!(&records.events[..], [TaskEvent::Complete(first), TaskEvent::Lock { task_id }, TaskEvent::Complete(second)]
            if first.result == Ok(7) && *task_id == 8u64.into() && second.result == Err("encode".to_owned()))
        );
    }

    #[test]
    fn shared_channel_retains_the_same_backpressure_as_direct_layers() {
        for shared in [false, true] {
            for batch in [0, 1, 2] {
                let (provider, mut driver, worker) = fixture();
                let layer = if shared {
                    driver.shared_layer(NumberCodec { fail: false }, batch)
                } else {
                    driver.layer(NumberCodec { fail: false }, batch)
                };
                let mut service = layer.persist_results(true).layer(tower::service_fn(
                    |req: Task<u32>| async move { Ok::<_, io::Error>(req.args) },
                ));
                let mut cx = Context::from_waker(noop_waker_ref());
                for _ in 0..batch * 4 {
                    assert!(matches!(service.poll_ready(&mut cx), Poll::Ready(Ok(()))));
                    assert!(matches!(
                        service.call(task(1)).poll_unpin(&mut cx),
                        Poll::Ready(Ok(1))
                    ));
                }
                assert!(matches!(service.poll_ready(&mut cx), Poll::Ready(Ok(()))));
                let mut waiting = service.call(task(2));
                assert!(waiting.poll_unpin(&mut cx).is_pending());
                if shared {
                    let _later = driver.shared_layer(NumberCodec { fail: false }, usize::MAX);
                    assert!(waiting.poll_unpin(&mut cx).is_pending());
                }
                ready(&mut driver, &worker);
                assert!(matches!(waiting.poll_unpin(&mut cx), Poll::Ready(Ok(2))));
                assert_eq!(provider.0.lock().unwrap().events.len(), batch * 4 + 1);
            }
        }
    }

    #[test]
    fn shared_capacity_survives_layer_drop_and_driver_close() {
        let (provider, mut driver, worker) = fixture();
        drop(driver.shared_layer(NumberCodec { fail: false }, 0));
        ready(&mut driver, &worker);
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            driver.poll_close(&mut cx, &worker),
            Poll::Ready(Ok(()))
        ));
        let mut service = driver
            .shared_layer(NumberCodec { fail: false }, usize::MAX)
            .persist_results(true)
            .layer(tower::service_fn(|req: Task<u32>| async move {
                Ok::<_, io::Error>(req.args)
            }));
        assert!(matches!(service.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        let mut pending = service.call(task(1));
        assert!(pending.poll_unpin(&mut cx).is_pending());
        assert!(matches!(
            driver.poll_close(&mut cx, &worker),
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(pending.poll_unpin(&mut cx), Poll::Ready(Ok(1))));
        assert_eq!(provider.0.lock().unwrap().events.len(), 1);
    }

    #[test]
    fn explicit_layer_replaces_shared_channel_and_next_shared_call_starts_fresh() {
        let (_, mut driver, _) = fixture();
        let mut direct = driver
            .layer(NumberCodec { fail: false }, 0)
            .layer(tower::service_fn(|_: Task<u32>| async {
                Ok::<_, io::Error>(1)
            }));
        let mut shared =
            driver
                .shared_layer(NumberCodec { fail: false }, 1)
                .layer(tower::service_fn(|_: Task<u32>| async {
                    Ok::<_, io::Error>(1)
                }));
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(direct.poll_ready(&mut cx), Poll::Ready(Err(_))));
        assert!(matches!(shared.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        let mut replacement =
            driver
                .layer(NumberCodec { fail: false }, 0)
                .layer(tower::service_fn(|_: Task<u32>| async {
                    Ok::<_, io::Error>(1)
                }));
        assert!(matches!(shared.poll_ready(&mut cx), Poll::Ready(Err(_))));
        assert!(matches!(
            replacement.poll_ready(&mut cx),
            Poll::Ready(Ok(()))
        ));
        let mut restarted = driver
            .shared_layer(NumberCodec { fail: false }, 1)
            .persist_results(true)
            .layer(tower::service_fn(|_: Task<u32>| async {
                Ok::<_, io::Error>(1)
            }));
        assert!(matches!(
            replacement.poll_ready(&mut cx),
            Poll::Ready(Err(_))
        ));
        assert!(matches!(restarted.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert!(matches!(
            restarted.call(task(1)).poll_unpin(&mut cx),
            Poll::Ready(Ok(1))
        ));
    }

    #[test]
    fn cloned_driver_shared_channels_disconnect_independently_on_drop() {
        let (_, mut driver, _) = fixture();
        let mut original =
            driver
                .shared_layer(NumberCodec { fail: false }, 1)
                .layer(tower::service_fn(|_: Task<u32>| async {
                    Ok::<_, io::Error>(1)
                }));
        let mut cloned = driver.clone();
        let mut independent =
            cloned
                .shared_layer(NumberCodec { fail: false }, 1)
                .layer(tower::service_fn(|_: Task<u32>| async {
                    Ok::<_, io::Error>(1)
                }));
        let mut cx = Context::from_waker(noop_waker_ref());
        drop(driver);
        assert!(matches!(original.poll_ready(&mut cx), Poll::Ready(Err(_))));
        assert!(matches!(
            independent.poll_ready(&mut cx),
            Poll::Ready(Ok(()))
        ));
        drop(cloned);
        assert!(matches!(
            independent.poll_ready(&mut cx),
            Poll::Ready(Err(_))
        ));
    }

    fn assert_next_worker_fetches(provider: &Provider, driver: &mut Persisted<Provider>) {
        let batch = vec![task(7)];
        provider.0.lock().unwrap().batches.push_back(batch);
        let worker = WorkerContext::new("next");
        ready(driver, &worker);
        let next = driver.poll_next(&mut Context::from_waker(noop_waker_ref()), &worker);
        assert!(matches!(next, Poll::Ready(Some(Ok(task))) if task.args == 7));
        assert_eq!(provider.0.lock().unwrap().calls, ["register", "fetch"]);
    }

    #[test]
    fn closing_before_registration_leaves_registration_to_the_next_worker() {
        let (provider, mut driver, worker) = fixture();
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            driver.poll_close(&mut cx, &worker),
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(driver.state(), State::NotBootstrapped));
        assert_next_worker_fetches(&provider, &mut driver);
    }

    #[test]
    fn closing_during_registration_leaves_the_driver_ready_for_the_next_worker() {
        let (provider, mut driver, worker) = fixture();
        let gate = provider.gate("register");
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
        assert!(driver.poll_close(&mut cx, &worker).is_pending());
        gate.send(()).unwrap();
        assert!(matches!(
            driver.poll_close(&mut cx, &worker),
            Poll::Ready(Ok(()))
        ));
        assert_next_worker_fetches(&provider, &mut driver);
    }

    #[test]
    fn sink_flush_includes_tasks_accepted_while_an_existing_batch_is_pending() {
        let (provider, mut driver, _) = fixture();
        let gate = provider.gate("push");
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            driver.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        driver.start_send_unpin(task(1)).unwrap();
        assert!(driver.poll_flush_unpin(&mut cx).is_pending());
        assert!(matches!(
            driver.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        driver.start_send_unpin(task(2)).unwrap();
        gate.send(()).unwrap();
        assert!(matches!(
            driver.poll_flush_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(provider.0.lock().unwrap().pushes, [vec![1], vec![2]]);
        assert!(matches!(
            driver.poll_close_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(provider.0.lock().unwrap().pushes, [vec![1], vec![2]]);
        assert!(matches!(driver.state(), State::NotBootstrapped));
    }

    #[test]
    fn sink_close_waits_for_tasks_accepted_during_an_existing_flush() {
        let (provider, mut driver, _) = fixture();
        let first = provider.gate("push");
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            driver.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        driver.start_send_unpin(task(1)).unwrap();
        assert!(driver.poll_flush_unpin(&mut cx).is_pending());
        assert!(matches!(
            driver.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        driver.start_send_unpin(task(2)).unwrap();
        let second = provider.gate("push");
        first.send(()).unwrap();
        assert!(driver.poll_close_unpin(&mut cx).is_pending());
        assert_eq!(provider.0.lock().unwrap().pushes, [vec![1], vec![2]]);
        second.send(()).unwrap();
        assert!(matches!(
            driver.poll_close_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(provider.0.lock().unwrap().pushes, [vec![1], vec![2]]);
        assert!(matches!(driver.state(), State::NotBootstrapped));
    }

    #[test]
    fn failed_push_is_not_rebuffered_or_retried() {
        let (provider, mut driver, _) = fixture();
        provider.0.lock().unwrap().failure = Some("push");
        driver.start_send_unpin(task(1)).unwrap();
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            driver.poll_flush_unpin(&mut cx),
            Poll::Ready(Err(_))
        ));
        assert!(driver.sink_buffer.is_empty());
        assert!(driver.sink_future.is_none());
        assert!(matches!(
            driver.poll_flush_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(provider.0.lock().unwrap().pushes, [vec![1]]);
    }

    #[tokio::test]
    async fn event_layer_orders_call_lock_execution_and_completion() {
        let (provider, mut driver, worker) = fixture();
        ready(&mut driver, &worker);
        let layer = driver
            .layer(NumberCodec { fail: false }, 2)
            .lock_tasks(true)
            .persist_results(true);
        let inner_gate = provider.gate("execute");
        let recorded = provider.clone();
        let mut service = layer.layer(tower::service_fn(move |req: Task<u32>| {
            recorded.0.lock().unwrap().calls.push("call");
            let recorded = recorded.clone();
            async move {
                recorded.operation("execute").await?;
                assert_eq!(req.raw_attempt().increment(), 0);
                req.raw_status().store(Status::Done);
                Ok::<_, io::Error>(req.args + 1)
            }
        }));
        poll_fn(|cx| service.poll_ready(cx)).await.unwrap();
        let mut future = service.call(task(7));
        assert_eq!(provider.0.lock().unwrap().calls, ["register", "call"]);
        assert!(driver.receiver.as_mut().unwrap().try_recv().is_err());
        assert!(
            future
                .poll_unpin(&mut Context::from_waker(noop_waker_ref()))
                .is_pending()
        );
        ready(&mut driver, &worker);
        assert!(
            matches!(&provider.0.lock().unwrap().events[..], [TaskEvent::Lock { task_id }] if *task_id == 7u64.into())
        );
        inner_gate.send(()).unwrap();
        assert_eq!(future.await.unwrap(), 8);
        ready(&mut driver, &worker);
        let records = provider.0.lock().unwrap();
        let TaskEvent::Complete(result) = &records.events[1] else {
            panic!("missing completion")
        };
        assert_eq!(result.task_id, 7u64.into());
        assert_eq!(result.attempt, 1);
        assert_eq!(result.status, Status::Done);
        assert_eq!(result.result, Ok(8));
        assert_eq!(
            records.calls,
            ["register", "call", "execute", "events", "events"]
        );
    }

    #[tokio::test]
    async fn encoding_failure_is_recorded_without_replacing_successful_response() {
        let (_, mut driver, _) = fixture();
        let mut service = driver
            .layer(NumberCodec { fail: true }, 1)
            .persist_results(true)
            .layer(tower::service_fn(|_: Task<u32>| async {
                Ok::<_, io::Error>(42u32)
            }));
        poll_fn(|cx| service.poll_ready(cx)).await.unwrap();
        assert_eq!(service.call(task(1)).await.unwrap(), 42);
        let TaskEvent::Complete(result) = driver.receiver.as_mut().unwrap().try_recv().unwrap()
        else {
            panic!("missing completion")
        };
        assert_eq!(result.result, Err("encode".to_owned()));
        assert_eq!(result.status, Status::Pending);
    }

    #[tokio::test]
    async fn handler_error_is_returned_and_recorded_in_completion_event() {
        let (_, mut driver, _) = fixture();
        let mut service = driver
            .layer(NumberCodec { fail: false }, 1)
            .persist_results(true)
            .layer(tower::service_fn(|_: Task<u32>| async {
                Err::<u32, _>(io::Error::other("handler"))
            }));
        assert_eq!(
            service.call(task(1)).await.unwrap_err().to_string(),
            "handler"
        );
        let TaskEvent::Complete(result) = driver.receiver.as_mut().unwrap().try_recv().unwrap()
        else {
            panic!("missing completion")
        };
        assert_eq!(result.result, Err("handler".to_owned()));
    }

    #[tokio::test]
    async fn disconnected_channel_prevents_poll_ready_and_lock_delivery() {
        let (_, mut driver, _) = fixture();
        let executions = Arc::new(Mutex::new(0));
        let counted = executions.clone();
        let mut service = driver
            .layer(NumberCodec { fail: false }, 1)
            .lock_tasks(true)
            .layer(tower::service_fn(move |_: Task<u32>| {
                let counted = counted.clone();
                async move {
                    *counted.lock().unwrap() += 1;
                    Ok::<_, io::Error>(1u32)
                }
            }));
        poll_fn(|cx| service.poll_ready(cx)).await.unwrap();
        let future = service.call(task(1));
        driver.receiver = None;
        assert!(future.await.is_err());
        assert_eq!(*executions.lock().unwrap(), 0);
        assert!(matches!(
            service.poll_ready(&mut Context::from_waker(noop_waker_ref())),
            Poll::Ready(Err(_))
        ));
    }

    #[tokio::test]
    async fn completion_send_failure_replaces_handler_result() {
        let (provider, mut driver, _) = fixture();
        let gate = provider.gate("execute");
        let recorded = provider.clone();
        let mut service = driver
            .layer(NumberCodec { fail: false }, 1)
            .persist_results(true)
            .layer(tower::service_fn(move |_: Task<u32>| {
                let recorded = recorded.clone();
                async move {
                    recorded.operation("execute").await?;
                    Ok::<_, io::Error>(42u32)
                }
            }));
        poll_fn(|cx| service.poll_ready(cx)).await.unwrap();
        let mut future = service.call(task(1));
        assert!(
            future
                .poll_unpin(&mut Context::from_waker(noop_waker_ref()))
                .is_pending()
        );
        driver.receiver = None;
        gate.send(()).unwrap();
        assert!(future.await.is_err());
        assert_eq!(provider.0.lock().unwrap().calls, ["execute"]);
    }

    #[tokio::test]
    async fn default_layer_requires_id_but_emits_no_events() {
        let (_, mut driver, _) = fixture();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let mut service = driver
            .layer(NumberCodec { fail: false }, 1)
            .layer(tower::service_fn(move |_: Task<u32>| {
                counted.fetch_add(1, Ordering::SeqCst);
                async { Ok::<_, io::Error>(1u32) }
            }));
        assert_eq!(service.call(task(1)).await.unwrap(), 1);
        assert!(driver.receiver.as_mut().unwrap().try_recv().is_err());
        let error = service.call(Task::new(1)).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<TaskLifecycleError>(),
            Some(TaskLifecycleError::MissingTaskId)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(driver.receiver.as_mut().unwrap().try_recv().is_err());
    }

    #[test]
    fn replacing_event_layer_disconnects_previous_services() {
        let (_, mut driver, _) = fixture();
        let old_layer = driver.layer(NumberCodec { fail: false }, 1);
        let mut service = old_layer.layer(tower::service_fn(|_: Task<u32>| async {
            Ok::<_, io::Error>(1u32)
        }));
        let _new_layer = driver.layer(NumberCodec { fail: false }, 1);
        assert!(matches!(
            service.poll_ready(&mut Context::from_waker(noop_waker_ref())),
            Poll::Ready(Err(_))
        ));
    }

    #[cfg(feature = "serde")]
    #[test]
    fn events_round_trip_through_serde_with_task_result_fields() {
        for (event, expected) in [
            (
                TaskEvent::Lock {
                    task_id: 1u64.into(),
                },
                serde_json::json!({"Lock": {"task_id": 1}}),
            ),
            (
                TaskEvent::Release {
                    task_id: 2u64.into(),
                },
                serde_json::json!({"Release": {"task_id": 2}}),
            ),
            (
                TaskEvent::Cancel {
                    task_id: 3u64.into(),
                },
                serde_json::json!({"Cancel": {"task_id": 3}}),
            ),
            (
                TaskEvent::Complete(crate::backend::TaskResult {
                    task_id: 4u64.into(),
                    attempt: 2,
                    status: Status::Done,
                    result: Ok(7u32),
                }),
                serde_json::json!({"Complete": {"task_id": 4, "attempt": 2, "status": "Done", "result": {"Ok": 7}}}),
            ),
        ] {
            assert_eq!(serde_json::to_value(&event).unwrap(), expected);
            let decoded: TaskEvent<u32> = serde_json::from_value(expected.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
        }
    }
    use crate::backend::{Backend, BackendConfig, WireFormatBackend, finalize::Durable};
    use crate::worker::builder::WorkerBuilder;
    struct Adapter {
        driver: Persisted<Provider>,
        codec: NumberCodec,
        batch_size: usize,
    }
    impl Backend for Adapter {
        type Task = Task<u32>;
        type Error = io::Error;
        fn poll_ready(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<io::Result<()>> {
            self.driver.poll_ready(cx, worker, HEARTBEAT)
        }
        fn poll_next(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Option<io::Result<Self::Task>>> {
            self.driver.poll_next(cx, worker)
        }
        fn poll_close(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<io::Result<()>> {
            self.driver.inner.0.lock().unwrap().close_polls += 1;
            self.driver.poll_close(cx, worker)
        }
    }
    impl WireFormatBackend for Adapter {
        type Codec = NumberCodec;
        type Compact = u32;
        fn codec(&self) -> &NumberCodec {
            &self.codec
        }
    }
    impl BackendConfig for Adapter {
        type Args = u32;
        type Id = String;
        type Kind = Durable;
        type Config = ();
        type Layer = TaskPersistLayer<NumberCodec, u32>;
        fn config(&self) -> &() {
            &()
        }
        fn middleware(&mut self, _: &mut WorkerContext) -> Self::Layer {
            self.driver
                .shared_layer(self.codec.clone(), self.batch_size)
                .lock_tasks(true)
                .persist_results(true)
        }
    }

    fn buffered_worker(
        provider: Provider,
        driver: Persisted<Provider>,
        worker: WorkerContext,
        batch_size: usize,
        stop_after: usize,
    ) -> impl Future<Output = Result<(), crate::error::WorkerError>> {
        use crate::worker::{event::Event, ext::event_listener::EventListenerExt};
        let observed = provider.clone();
        WorkerBuilder::new(worker)
            .backend(Adapter {
                driver,
                codec: NumberCodec { fail: false },
                batch_size,
            })
            .layer(tower::limit::ConcurrencyLimitLayer::new(2))
            .on_event(move |worker, event| {
                if matches!(event, Event::Success(_)) {
                    let stop = {
                        let mut records = observed.0.lock().unwrap();
                        records.successes += 1;
                        records.successes >= stop_after
                    };
                    if stop && worker.is_running() {
                        worker.stop().unwrap();
                    }
                }
            })
            .build(move |value: u32, id: TaskId| {
                let provider = provider.clone();
                async move {
                    let gate = provider.0.lock().unwrap().gates.remove("execute");
                    if let Some(gate) = gate {
                        gate.await.unwrap();
                    }
                    provider.0.lock().unwrap().executed_ids.push(id);
                    Ok::<_, io::Error>(value + 1)
                }
            })
            .run()
    }

    /// A worker sharing `capacity` that stops after its first task.
    fn capacity_worker(
        provider: Provider,
        driver: Persisted<Provider>,
        worker: WorkerContext,
        capacity: &crate::worker::capacity::SharedCapacity,
    ) -> impl Future<Output = Result<(), crate::error::WorkerError>> {
        use crate::worker::{event::Event, ext::event_listener::EventListenerExt};
        WorkerBuilder::new(worker)
            .backend(Adapter {
                driver,
                codec: NumberCodec { fail: false },
                batch_size: 1,
            })
            .share_capacity(capacity)
            .on_event(|worker, event| {
                if matches!(event, Event::Success(_)) && worker.is_running() {
                    worker.stop().unwrap();
                }
            })
            .build(move |value: u32, id: TaskId| {
                let provider = provider.clone();
                async move {
                    provider.0.lock().unwrap().executed_ids.push(id);
                    Ok::<_, io::Error>(value + 1)
                }
            })
            .run()
    }

    #[test]
    fn idle_worker_returns_its_shared_capacity_slot_after_an_empty_fetch() {
        let capacity = crate::worker::capacity::SharedCapacity::new(1);
        let (idle_provider, idle_driver, idle_worker) = fixture();
        let mut idle = Box::pin(capacity_worker(
            idle_provider.clone(),
            idle_driver,
            idle_worker.clone(),
            &capacity,
        ));
        for _ in 0..32 {
            assert!(idle.as_mut().now_or_never().is_none());
        }
        assert!(idle_provider.0.lock().unwrap().calls.contains(&"fetch"));
        assert_eq!(capacity.available(), 1, "the idle worker kept its slot");

        let (busy_provider, busy_driver, _) = fixture();
        busy_provider
            .0
            .lock()
            .unwrap()
            .batches
            .push_back(vec![task(1)]);
        let mut busy = Box::pin(capacity_worker(
            busy_provider.clone(),
            busy_driver,
            WorkerContext::new("busy"),
            &capacity,
        ));
        let result = (0..128).find_map(|_| busy.as_mut().now_or_never());
        assert!(
            matches!(result, Some(Ok(()))),
            "the busy worker must run its task; provider records: {:?}",
            busy_provider.0.lock().unwrap()
        );
        assert_eq!(busy_provider.0.lock().unwrap().executed_ids.len(), 1);

        idle_worker.stop().unwrap();
        let result = (0..128).find_map(|_| idle.as_mut().now_or_never());
        assert!(matches!(result, Some(Ok(()))));
        assert_eq!(capacity.available(), 1);
    }

    #[test]
    fn buffered_worker_drains_lock_and_completion_events_before_stopping() {
        let (provider, driver, worker) = fixture();
        provider
            .0
            .lock()
            .unwrap()
            .batches
            .push_back((0..11).map(task).collect());
        let mut run = Box::pin(buffered_worker(
            provider.clone(),
            driver,
            worker.clone(),
            2,
            11,
        ));
        let result = (0..128).find_map(|_| run.as_mut().now_or_never());
        assert!(
            matches!(result, Some(Ok(()))),
            "eleven immediate tasks must finish; provider records: {:?}",
            provider.0.lock().unwrap()
        );
        let records = provider.0.lock().unwrap();
        assert_eq!(records.successes, 11);
        assert_eq!(records.executed_ids.len(), 11);
        assert_eq!(records.events.len(), 22);
        assert!(records.reenqueued.is_empty());
        assert_eq!(records.close_polls, 1);
        assert!(worker.is_terminated());
    }

    #[test]
    fn stopping_worker_drives_dispatched_persistence_and_propagates_errors() {
        for fails in [false, true] {
            let (provider, driver, worker) = fixture();
            provider
                .0
                .lock()
                .unwrap()
                .batches
                .push_back((0..11).map(task).collect());
            if fails {
                provider.0.lock().unwrap().failure = Some("events");
            }
            let gate = provider.gate("events");
            let mut run = Box::pin(buffered_worker(
                provider.clone(),
                driver,
                worker.clone(),
                0,
                usize::MAX,
            ));
            assert!(run.as_mut().now_or_never().is_none());
            assert_eq!(
                provider
                    .0
                    .lock()
                    .unwrap()
                    .calls
                    .iter()
                    .filter(|op| **op == "events")
                    .count(),
                1
            );
            worker.stop().unwrap();
            gate.send(()).unwrap();
            let result = (0..128).find_map(|_| run.as_mut().now_or_never());
            if fails {
                let Some(Err(error)) = result else {
                    panic!("shutdown maintenance error must propagate: {result:?}")
                };
                assert!(error.to_string().contains("events"));
            } else {
                assert!(
                    matches!(result, Some(Ok(()))),
                    "stop must drain dispatched sends: {:?}",
                    provider.0.lock().unwrap()
                );
                let records = provider.0.lock().unwrap();
                assert_eq!(records.executed_ids, [TaskId::from_int(0)]);
                assert_eq!(
                    records.reenqueued_ids,
                    (1..11).map(TaskId::from_int).collect::<Vec<_>>()
                );
                assert_eq!(records.events.len(), 2);
                assert_eq!(records.close_polls, 1);
                assert!(worker.is_terminated());
            }
            assert_eq!(
                provider
                    .0
                    .lock()
                    .unwrap()
                    .calls
                    .iter()
                    .filter(|op| **op == "fetch")
                    .count(),
                1,
                "stop must not fetch again"
            );
        }
    }

    #[test]
    fn stopping_worker_maintains_events_without_restarting_a_pending_fetch() {
        let (provider, driver, worker) = fixture();
        provider.0.lock().unwrap().batches.push_back(vec![task(0)]);
        let execute = provider.gate("execute");
        let mut run = Box::pin(buffered_worker(
            provider.clone(),
            driver,
            worker.clone(),
            0,
            usize::MAX,
        ));
        assert!(run.as_mut().now_or_never().is_none());
        let fetch = provider.gate("fetch");
        provider.0.lock().unwrap().batches.push_back(vec![task(99)]);
        assert!(run.as_mut().now_or_never().is_none());
        let fetched = provider
            .0
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter(|op| **op == "fetch")
            .count();
        worker.stop().unwrap();
        assert!(run.as_mut().now_or_never().is_none());
        assert!(
            !fetch.is_canceled(),
            "stop must keep the existing fetch while dispatched work is pending"
        );
        execute.send(()).unwrap();
        let result = (0..128).find_map(|_| run.as_mut().now_or_never());
        assert!(
            matches!(result, Some(Ok(()))),
            "dispatched completion must drain while fetch remains pending: {:?}",
            provider.0.lock().unwrap()
        );
        let records = provider.0.lock().unwrap();
        assert_eq!(
            records.calls.iter().filter(|op| **op == "fetch").count(),
            fetched
        );
        assert_eq!(records.executed_ids, [TaskId::from_int(0)]);
        assert_eq!(records.events.len(), 2);
        assert!(records.reenqueued.is_empty());
        assert_eq!(records.close_polls, 1);
        assert!(worker.is_terminated());
        assert!(
            fetch.send(()).is_err(),
            "the existing close contract drops the pending fetch only after dispatch drains"
        );
    }

    #[tokio::test]
    async fn worker_adapter_persists_lifecycle_status_and_result_before_shutdown() {
        let (provider, driver, _) = fixture();
        provider.0.lock().unwrap().batches.push_back(vec![task(5)]);
        let worker = WorkerBuilder::new("persisted-worker")
            .backend(Adapter {
                driver,
                codec: NumberCodec { fail: false },
                batch_size: 1,
            })
            .build(|value: u32, worker: WorkerContext| async move {
                worker.stop().unwrap();
                Ok::<_, io::Error>(value + 1)
            });
        tokio::time::timeout(Duration::from_secs(5), worker.run())
            .await
            .unwrap()
            .unwrap();
        let records = provider.0.lock().unwrap();
        assert!(matches!(records.events[0], TaskEvent::Lock { .. }));
        let TaskEvent::Complete(result) = &records.events[1] else {
            panic!("missing persisted result")
        };
        assert_eq!(result.result, Ok(6));
        assert_eq!(result.attempt, 1);
        assert_eq!(result.status, Status::Done);
        assert!(records.reenqueued.is_empty());
    }
    #[test]
    fn close_errors_discard_completed_registration_and_heartbeat_futures() {
        for operation in ["register", "heartbeat"] {
            let (provider, mut driver, worker) = fixture();
            if operation == "heartbeat" {
                ready(&mut driver, &worker);
            }
            provider.0.lock().unwrap().failure = Some(operation);
            let gate = provider.gate(operation);
            if operation == "heartbeat" {
                heartbeat(&mut driver, &worker);
            }
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(driver.poll_ready(&mut cx, &worker, HEARTBEAT).is_pending());
            gate.send(()).unwrap();
            let Poll::Ready(Err(error)) = driver.poll_close(&mut cx, &worker) else {
                panic!("expected close error")
            };
            assert_eq!(error.to_string(), operation);
            assert!(matches!(
                driver.poll_close(&mut cx, &worker),
                Poll::Ready(Ok(()))
            ));
            assert_eq!(
                provider
                    .0
                    .lock()
                    .unwrap()
                    .calls
                    .iter()
                    .filter(|name| **name == operation)
                    .count(),
                1
            );
        }
    }
}
