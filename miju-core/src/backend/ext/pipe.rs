//! # Pipe streams to backends
//!
//! This backend allows you to pipe tasks from any stream into another backend.
//! It is useful for connecting different backends together, such as piping tasks
//! from a cron stream into a database backend, or transforming and forwarding tasks
//! between systems.
//!
//! ## Example
//!
//! ```rust
//! # use futures_util::stream;
//! # use miju_core::backend::{ext::pipe::PipeExt, memory::MemoryStorage};
//! # use miju_core::worker::{builder::WorkerBuilder, context::WorkerContext};
//! # use miju_core::error::BoxDynError;
//! # use std::time::Duration;
//! # use futures_util::StreamExt;
//! # use miju_core::worker::ext::event_listener::EventListenerExt;
//! #[tokio::main]
//! async fn main() {
//!     let stm = stream::iter(0..10).map(|s| Ok::<_, std::io::Error>(s));
//!
//!     let in_memory = MemoryStorage::new();
//!     let backend = stm.pipe_to(in_memory);
//!
//!     async fn task(task: u32, worker: WorkerContext) -> Result<(), BoxDynError> {
//!         tokio::time::sleep(Duration::from_secs(1)).await;
//! #        if task == 9 {
//! #            worker.stop().unwrap();
//! #        }
//!         Ok(())
//!     }
//!
//!     let worker = WorkerBuilder::new("rango-tango")
//!         .backend(backend)
//!         .on_event(|_worker, ev| {
//!             println!("On Event = {ev:?}");
//!         })
//!         .build(task);
//!     worker.run().await.unwrap();
//! }
//! ```
//!
//! This example pipes a stream of numbers into an in-memory backend and processes them with a worker.
//!
//! Source readiness gates each source fetch, while destination sink readiness
//! controls submission and destination backend readiness controls consumption.
//! An empty destination can therefore receive tasks before it is ready to yield
//! them, and already available destination tasks can be consumed while the source
//! is pending.
//!
//! Each poll moves a limited number of tasks before it asks the destination for
//! one, so a source that is always ready cannot keep the worker from running
//! tasks.
//!
//! # Backpressure
//!
//! At most 1,024 of the tasks that a pipe moved wait in memory. The others stay in
//! the source, so a bounded channel holds up its senders. A task stops waiting when a
//! worker of this process takes it, or when the destination and everybody else has
//! dropped it:
//!
//! - A queue in memory keeps the task until a worker takes it.
//! - A database keeps the task until it is stored. Stored tasks do not count, even if
//!   the store also keeps them in memory, as the JSON file storage does.
//!
//! The pipe also waits while the destination has not flushed 1,024 of its tasks, so one
//! write holds no more than that.
//!
//! Tasks that others send to the destination do not count. Those of the pipe queue up
//! behind them, but they get their turn. Each clone of a pipe counts its own tasks. A
//! worker without a concurrency limit takes every task at once, so use one if the
//! source can have more tasks than the worker can handle.
//!
//! **A job must not wait for room in the source**, for example to send follow-up work
//! into a bounded channel in front of the pipe. When all running jobs wait, none ends
//! and the pipe stops for good. Send such tasks to the destination instead. A higher
//! limit also helps, unless others fill the channel.
//!
//! A destination may keep its tasks for now, for example because it hands them out in
//! batches of 2,000 or because they are scheduled for later. If it has written them all
//! and has had nothing to hand out for a second in all since somebody took a task that
//! the pipe moved, the pipe stops counting them and moves up to 1,024 more. This has two
//! effects on a destination that keeps tasks in memory:
//!
//! - The number of waiting tasks grows if it hands out fewer than 1,024 tasks of the
//!   pipe from one such second to the next, because it is slow or because tasks of others
//!   are in front.
//! - If it hands out a kept task more than once a second, those still in the source wait
//!   for their turn, even if they are due earlier.
//!
//! [`Pipe::max_waiting`] changes the limit. Raise it in these cases:
//!
//! - The destination often keeps more tasks, and the source should not wait for them.
//! - Tasks arrive faster than a slow database can store 1,024 at a time.
//! - The source loses tasks that nobody takes in time, as a broadcast channel does,
//!   and has no room for those that arrive while 1,024 wait.
//!
//! Like any producer, the pipe flushes its own sends: on shutdown it first
//! waits until the destination sink has flushed the tasks the pipe sent into it,
//! then closes the destination backend. A failed flush is the close error.
//! Shutdown closes neither the source nor the destination sink, and leaves the
//! sink alone when the pipe has nothing unflushed in it.
use std::fmt::Debug;
use std::fmt::{self};
use std::{
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use crate::backend::*;
use crate::error::BoxDynError;
use crate::task::{Task, waiting::Waiting};
use crate::worker::context::WorkerContext;
use futures_core::stream::BoxStream;
use futures_core::{Stream, ready};
use futures_sink::Sink;
use futures_timer::Delay;
use futures_util::SinkExt;
use futures_util::{FutureExt, TryStreamExt};

/// How many tasks one poll moves before the destination is polled.
const MAX_MOVES_PER_POLL: usize = 64;

/// How many of the moved tasks may wait in memory by default.
const MAX_WAITING: usize = 1024;

/// How long the destination may keep the waiting tasks before the pipe goes on.
const MAX_IDLE: Duration = Duration::from_secs(1);

/// A pipe that transfers tasks from a source backend into a destination backend.
///
/// Use [`PipeExt`] to adapt a plain stream into the source backend.
#[doc = features_table! {
    setup = "{ unreachable!() }",
    TaskSink => supported("Ability to push new tasks", false),
    InheritsFeatures => limited("Inherits features from the underlying backend", false),
}]
pub struct Pipe<Dst, S> {
    pub(crate) from: S,
    pub(crate) into: Dst,
    source_done: bool,
    /// The pipe sent tasks into the destination that no flush has confirmed.
    unflushed: bool,
    /// How many tasks the pipe has sent since a flush succeeded.
    unwritten: usize,
    /// The moved tasks that no worker has taken.
    waiting: Arc<Waiting>,
    max_waiting: usize,
    /// Since somebody took one of the moved tasks.
    idle: Idle,
}

/// Measures how long the destination has had nothing to hand out.
#[derive(Default)]
struct Idle {
    /// Without `now`.
    total: Duration,
    now: Option<IdleTime>,
}

struct IdleTime {
    start: Instant,
    end: Arc<IdleEnd>,
    timer: AssertUnwindSafe<Delay>,
}

/// Notes when the destination wakes the pipe. The next poll may be much later, for
/// example because the worker has no capacity.
struct IdleEnd {
    pipe: Waker,
    at: Arc<OnceLock<Instant>>,
}

impl Wake for IdleEnd {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.at.get_or_init(Instant::now);
        self.pipe.wake_by_ref();
    }
}

impl Idle {
    fn stop(&mut self) {
        if let Some(IdleTime { start, end, .. }) = self.now.take() {
            let end = end.at.get().copied().unwrap_or_else(Instant::now);
            self.total += end.saturating_duration_since(start);
        }
    }

    /// Goes on until `end`. Ready once the destination has been idle for [`MAX_IDLE`].
    fn poll(&mut self, end: Arc<IdleEnd>, cx: &mut Context<'_>) -> Poll<()> {
        let left = MAX_IDLE.saturating_sub(self.total);
        if left.is_zero() {
            return Poll::Ready(());
        }
        let now = self.now.insert(IdleTime {
            start: Instant::now(),
            end,
            timer: AssertUnwindSafe(Delay::new(left)),
        });
        now.timer.poll_unpin(cx)
    }
}

impl<S, Dst> Pipe<Dst, S> {
    /// Create a new `Pipe` from a raw `from` source and an `into` sink.
    /// Prefer [`PipeExt::pipe_to`] or [`BackendExt::pipe_to`] over calling
    /// this directly.
    ///
    /// [`BackendExt::pipe_to`]: crate::backend::ext::BackendExt
    pub fn new(from: S, into: Dst) -> Self {
        Self {
            from,
            into,
            source_done: false,
            unflushed: false,
            unwritten: 0,
            waiting: Arc::default(),
            max_waiting: MAX_WAITING,
            idle: Idle::default(),
        }
    }

    /// Changes how many of the tasks that the pipe moved may wait in memory, at least one.
    /// The default is 1,024. See [Backpressure](self#backpressure).
    #[must_use]
    pub fn max_waiting(mut self, tasks: usize) -> Self {
        self.max_waiting = tasks.max(1);
        self
    }
}

impl<S: fmt::Debug, Dst: fmt::Debug> fmt::Debug for Pipe<Dst, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pipe")
            .field("from", &self.from)
            .field("into", &self.into)
            .finish()
    }
}

impl<Dst: Clone, S: Clone> Clone for Pipe<Dst, S> {
    fn clone(&self) -> Self {
        Self {
            from: self.from.clone(),
            into: self.into.clone(),
            source_done: self.source_done,
            // The clone has sent nothing yet.
            unflushed: false,
            unwritten: 0,
            waiting: Arc::default(),
            max_waiting: self.max_waiting,
            idle: Idle::default(),
        }
    }
}

fn poll_destination<B>(
    into: &mut B,
    cx: &mut Context<'_>,
    worker: &WorkerContext,
) -> Poll<Option<Result<B::Task, PipeError>>>
where
    B: Backend<Error: std::error::Error + Send + Sync + 'static>,
{
    match into.poll_ready(cx, worker) {
        Poll::Ready(Ok(())) => into.poll_next(cx, worker).map_err(|e| {
            trace!(error = ?e, "poll_next: destination backend returned error");
            PipeError::Inner(e.into())
        }),
        Poll::Ready(Err(e)) => {
            trace!(error = ?e, "poll_next: destination backend poll_ready failed");
            Poll::Ready(Some(Err(PipeError::Inner(e.into()))))
        }
        Poll::Pending => Poll::Pending,
    }
}

impl<S, TSink, Args, Kind, Err> Backend for Pipe<TSink, S>
where
    S: Backend<Task = Task<Args>, Error = Err> + Send + 'static,
    Err: std::error::Error + Send + Sync + 'static,
    TSink: BackendConfig<Kind = Kind> + Backend + TaskSink<Args, Kind> + Unpin + Send + 'static,
    <TSink as Backend>::Error: std::error::Error + Send + Sync + 'static,
    Args: Send + 'static,
{
    type Task = TSink::Task;

    type Error = PipeError;

    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        wkr: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        trace!("poll_ready: polling source");

        if !self.source_done {
            if let Poll::Ready(Err(e)) = S::poll_ready(&mut self.from, cx, wkr) {
                trace!(error = ?e, "poll_ready: source returned error");
                return Poll::Ready(Err(PipeError::Inner(e.into())));
            }
        }

        trace!("poll_ready: polling destination");

        // The destination may keep only the waker of its last poll, so this one must also
        // end the idle time.
        let waker = match &self.idle.now {
            Some(now) => Waker::from(Arc::new(IdleEnd {
                pipe: cx.waker().clone(),
                at: now.end.at.clone(),
            })),
            None => cx.waker().clone(),
        };
        let cx = &mut Context::from_waker(&waker);
        if let Poll::Ready(Err(e)) = Backend::poll_ready(&mut self.into, cx, wkr) {
            trace!(error = ?e, "poll_ready: destination returned error");
            return Poll::Ready(Err(PipeError::Inner(e.into())));
        }

        trace!("poll_ready: ready");

        Poll::Ready(Ok(()))
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        if self.waiting.place_was_left() {
            self.idle = Idle::default();
        }

        let mut moves = 0;
        let mut full = false;
        let mut flushed = false;
        while !self.source_done {
            if self.waiting.poll_below(self.max_waiting, cx).is_pending() {
                trace!("poll_next: too many moved tasks wait");
                full = true;
                break;
            }
            if self.unwritten >= self.max_waiting {
                trace!("poll_next: too many moved tasks are not written");
                break;
            }
            if moves == MAX_MOVES_PER_POLL {
                // Neither side registered a waker for the tasks still to move.
                cx.waker().wake_by_ref();
                break;
            }
            match TaskSink::poll_ready(Pin::new(&mut self.into), cx) {
                Poll::Ready(Ok(())) => {
                    trace!("poll_next: destination ready");
                }
                Poll::Ready(Err(e)) => {
                    trace!(error = ?e, "poll_next: destination poll_ready failed");
                    return Poll::Ready(Some(Err(PipeError::Inner(e.into()))));
                }
                Poll::Pending => break,
            }

            match self.from.poll_ready(cx, worker) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(e)) => {
                    trace!(error = ?e, "poll_next: source poll_ready failed");
                    return Poll::Ready(Some(Err(PipeError::Inner(e.into()))));
                }
                Poll::Pending => break,
            }

            match self.from.poll_next(cx, worker) {
                Poll::Ready(Some(Ok(mut task))) => {
                    trace!("poll_next: received task from source");

                    task.wait_in(&self.waiting);
                    if let Err(e) = TaskSink::start_send(Pin::new(&mut self.into), task) {
                        trace!(error = ?e, "poll_next: destination start_send failed");
                        return Poll::Ready(Some(Err(PipeError::Inner(e.into()))));
                    }

                    self.unflushed = true;
                    self.unwritten += 1;
                    moves += 1;
                    trace!("poll_next: task sent to destination");
                }
                Poll::Ready(Some(Err(e))) => {
                    trace!(error = ?e, "poll_next: source returned error");
                    return Poll::Ready(Some(Err(PipeError::Inner(e.into()))));
                }
                Poll::Ready(None) => {
                    trace!("poll_next: source closed");
                    self.source_done = true;
                    break;
                }
                Poll::Pending => break,
            }
        }

        match TSink::poll_flush(Pin::new(&mut self.into), cx) {
            Poll::Ready(Err(e)) => {
                trace!(error = ?e, "poll_next: destination flush failed");
                self.unflushed = false;
                return Poll::Ready(Some(Err(PipeError::Inner(e.into()))));
            }
            Poll::Ready(Ok(())) => {
                trace!("poll_next: destination flushed");
                if self.unwritten >= self.max_waiting {
                    // The pipe may have stopped for this flush only.
                    cx.waker().wake_by_ref();
                }
                self.unflushed = false;
                self.unwritten = 0;
                flushed = true;
            }
            Poll::Pending => {}
        }

        self.idle.stop();
        if !(full && flushed) {
            return poll_destination(&mut self.into, cx, worker);
        }

        let end = Arc::new(IdleEnd {
            pipe: cx.waker().clone(),
            at: Arc::default(),
        });
        let waker = Waker::from(end.clone());
        let mut idle_cx = Context::from_waker(&waker);
        let next = poll_destination(&mut self.into, &mut idle_cx, worker);
        // The destination has written all tasks but hands none out. It may be busy for a
        // moment, or it keeps them until it gets more.
        if next.is_pending() && self.idle.poll(end, cx).is_ready() {
            trace!("poll_next: the destination keeps the tasks, going on without them");
            self.waiting = Arc::new(self.waiting.restarted());
            self.idle = Idle::default();
            cx.waker().wake_by_ref();
        }
        next
    }

    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        // The destination may buffer what the pipe sent until a flush, and its
        // backend close need not flush a sink other producers share. Flush only
        // when the pipe has sends of its own outstanding, so another producer's
        // write result stays with that producer.
        if self.unflushed {
            trace!("poll_close: flushing tasks sent to destination");
            let flushed = ready!(TSink::poll_flush(Pin::new(&mut self.into), cx));
            self.unflushed = false;
            if let Err(e) = flushed {
                trace!(error = ?e, "poll_close: destination flush failed");
                return Poll::Ready(Err(PipeError::Inner(e.into())));
            }
        }

        trace!("poll_close: closing destination");

        self.into.poll_close(cx, worker).map_err(|e| {
            trace!(error = ?e, "poll_close: destination returned error");
            PipeError::Inner(e.into())
        })
    }
}

/// Utility for piping a plain stream of `Result<Args, Err>` into a backend.
pub trait PipeExt<B, Args>
where
    B: Backend,
{
    /// Pipe the current stream into the provided sink backend.
    fn pipe_to(self, backend: B) -> Pipe<B, BoxStream<'static, Result<Args, PipeError>>>;
}

impl<B, Args, Err, S> PipeExt<B, Args> for S
where
    B: Backend + Unpin + Send + 'static,
    S: Stream<Item = Result<Args, Err>> + Send + Unpin + 'static,
    Err: Into<BoxDynError> + Send + Sync + 'static,
    Args: 'static,
{
    fn pipe_to(self, backend: B) -> Pipe<B, BoxStream<'static, Result<Args, PipeError>>> {
        Pipe::new(
            Box::pin(self.map_err(|e| PipeError::Inner(e.into()))),
            backend,
        )
    }
}

/// Error encountered while piping streams
#[derive(Debug, thiserror::Error)]
pub enum PipeError {
    /// An empty-stream error variant; the pipe does not emit it on source exhaustion.
    #[error("The inner stream provided a None")]
    EmptyStream,
    /// An inner stream error occurred
    #[error("The inner stream error: {0}")]
    Inner(BoxDynError),
}

impl<Dst, S, T, Err> Sink<T> for Pipe<Dst, S>
where
    Dst: Sink<T, Error = Err> + Unpin,
    S: Unpin,
    Err: Into<BoxDynError> + Send + Sync,
{
    type Error = PipeError;
    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        self.get_mut()
            .into
            .start_send_unpin(item)
            .map_err(|e| PipeError::Inner(e.into()))
    }
    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut()
            .into
            .poll_ready_unpin(cx)
            .map_err(|e| PipeError::Inner(e.into()))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut()
            .into
            .poll_flush_unpin(cx)
            .map_err(|e| PipeError::Inner(e.into()))
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut()
            .into
            .poll_close_unpin(cx)
            .map_err(|e| PipeError::Inner(e.into()))
    }
}

delegate_config!(Pipe<Dst, S>, into);

delegate_deref!(Pipe<Dst, S>, into);

delegate_codec!(Pipe<Dst, S>, into);

delegate_expose!(
    impl<B, S, Args, Kind> for Pipe<B, S>
    where {
        S: Backend<Task = Task<Args>> + Send + Sync + 'static,
        S::Error: std::error::Error + Send + Sync + 'static,
        B: BackendConfig<Kind = Kind>
        + Backend
        + TaskSink<Args, Kind>
        + Unpin
        + Send
        + 'static,
        <B as Backend>::Error: std::error::Error + Send + Sync + 'static,
        Args: Send + 'static,
    }
    => into,
    wrap = |this, result| result.map_err(|e| PipeError::Inner(e.into()))
);

#[cfg(test)]
mod tests {
    use std::{
        io,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        task::Wake,
        time::Duration,
    };

    use futures_channel::oneshot;
    use futures_util::{FutureExt, StreamExt, stream, task::noop_waker_ref};

    use crate::{
        backend::{
            dequeue::{VecDequeBackend, VecDequeError},
            ext::BackendExt,
            memory::MemoryStorage,
        },
        error::BoxDynError,
        worker::{
            builder::WorkerBuilder, context::WorkerContext, ext::event_listener::EventListenerExt,
        },
    };

    use super::*;

    struct ReadinessGate<B> {
        inner: B,
        gate: Option<oneshot::Receiver<bool>>,
        next_calls: usize,
    }

    impl<B: Backend<Error = VecDequeError>> Backend for ReadinessGate<B> {
        type Task = B::Task;
        type Error = B::Error;

        fn poll_ready(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            if let Some(gate) = &mut self.gate {
                let allowed = ready!(gate.poll_unpin(cx)).unwrap();
                self.gate = None;
                if !allowed {
                    return Poll::Ready(Err(VecDequeError::PollError(Arc::new(
                        io::Error::other("readiness failed").into(),
                    ))));
                }
            }
            self.inner.poll_ready(cx, worker)
        }

        fn poll_next(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
            self.next_calls += 1;
            self.inner.poll_next(cx, worker)
        }

        fn poll_close(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            self.inner.poll_close(cx, worker)
        }
    }

    delegate_config!(ReadinessGate<B>, inner);
    delegate_sink!(ReadinessGate<B>, inner);

    struct CountWake(AtomicUsize);

    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn destination_readiness_pending_blocks_next_until_woken() {
        let mut queue = VecDequeBackend::new();
        queue.start_send_unpin(Task::new(1u32)).unwrap();
        let destination = ReadinessGate {
            inner: queue,
            gate: None,
            next_calls: 0,
        };
        let mut pipe = stream::iter([Ok::<_, io::Error>(2u32)]).pipe_to(destination);
        let worker = WorkerContext::new("pipe-readiness");
        let wake = Arc::new(CountWake(AtomicUsize::new(0)));
        let waker = wake.clone().into();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(
            Backend::poll_ready(&mut pipe, &mut cx, &worker),
            Poll::Ready(Ok(()))
        ));

        let (tx, rx) = oneshot::channel();
        pipe.into.gate = Some(rx);
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert_eq!(pipe.into.next_calls, 0);
        wake.0.store(0, Ordering::SeqCst);
        tx.send(true).unwrap();
        assert!(wake.0.load(Ordering::SeqCst) > 0);
        for expected in [1, 2] {
            let Poll::Ready(Some(Ok(task))) = pipe.poll_next(&mut cx, &worker) else {
                panic!("missing task after readiness resumed");
            };
            assert_eq!(task.args, expected);
        }
        assert_eq!(pipe.into.next_calls, 2);
    }

    /// A worker without capacity asks only whether the backend is ready. The destination
    /// here keeps one waker, that of its last poll.
    #[test]
    fn idle_time_ends_with_the_wake_up_even_if_the_worker_polled_readiness_again() {
        let destination = ReadinessGate {
            inner: VecDequeBackend::new(),
            gate: None,
            next_calls: 0,
        };
        let mut pipe = stream::repeat_with(|| Ok::<_, io::Error>(1u32))
            .pipe_to(destination)
            .max_waiting(1);
        let worker = WorkerContext::new("pipe-idle");
        let mut cx = Context::from_waker(noop_waker_ref());
        let (tx, rx) = oneshot::channel();
        pipe.into.gate = Some(rx);
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert!(Backend::poll_ready(&mut pipe, &mut cx, &worker).is_ready());
        tx.send(true).unwrap();
        let idle = pipe.idle.now.as_ref().expect("the pipe is at its limit");
        assert!(idle.end.at.get().is_some());

        // While a worker stops, this is the only poll in which the destination can handle
        // the results of the last jobs.
        assert!(pipe.into.gate.is_some());
        assert!(Backend::poll_ready(&mut pipe, &mut cx, &worker).is_ready());
        assert!(pipe.into.gate.is_none());
    }

    #[test]
    fn destination_readiness_error_is_returned_without_polling_next() {
        let (tx, rx) = oneshot::channel();
        tx.send(false).unwrap();
        let destination = ReadinessGate {
            inner: VecDequeBackend::<u32>::new(),
            gate: Some(rx),
            next_calls: 0,
        };
        let mut pipe = stream::empty::<io::Result<u32>>().pipe_to(destination);
        let worker = WorkerContext::new("pipe-readiness-error");
        let mut cx = Context::from_waker(noop_waker_ref());
        let Poll::Ready(Some(Err(error))) = pipe.poll_next(&mut cx, &worker) else {
            panic!("missing readiness error");
        };
        assert!(error.to_string().contains("readiness failed"));
        assert_eq!(pipe.into.next_calls, 0);
    }

    #[tokio::test]
    async fn destination_tasks_continue_after_source_becomes_pending() {
        for source_tasks in [vec![], vec![1u32, 2]] {
            let mut source = VecDequeBackend::new();
            for task in &source_tasks {
                source.push(*task).await.unwrap();
            }
            let mut destination = VecDequeBackend::new();
            destination.push(0u32).await.unwrap();
            let mut expected = vec![0];
            expected.extend(source_tasks);
            let last_task = *expected.last().unwrap();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let received = seen.clone();
            let worker = WorkerBuilder::new("pipe-source-pending")
                .backend(source.pipe_to(destination))
                .build(move |task: u32, worker: WorkerContext| {
                    let received = received.clone();
                    async move {
                        received.lock().unwrap().push(task);
                        if task == last_task {
                            worker.stop().unwrap();
                        }
                    }
                });

            let result = tokio::time::timeout(Duration::from_secs(1), worker.run()).await;
            assert_eq!(*seen.lock().unwrap(), expected);
            result
                .expect("worker should finish after its available tasks")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn source_readiness_gates_each_fetch() {
        let mut source = VecDequeBackend::new();
        source.push(1u32).await.unwrap();
        let source = ReadinessGate {
            inner: source,
            gate: None,
            next_calls: 0,
        };
        let mut destination = VecDequeBackend::new();
        destination.push(0u32).await.unwrap();
        destination.push(9u32).await.unwrap();
        let mut pipe = source.pipe_to(destination);
        let worker = WorkerContext::new("pipe-source-gate");
        let wake = Arc::new(CountWake(AtomicUsize::new(0)));
        let waker = wake.clone().into();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(
            Backend::poll_ready(&mut pipe, &mut cx, &worker),
            Poll::Ready(Ok(()))
        ));

        let (tx, rx) = oneshot::channel();
        pipe.from.gate = Some(rx);
        let Poll::Ready(Some(Ok(task))) = pipe.poll_next(&mut cx, &worker) else {
            panic!("missing existing destination task");
        };
        assert_eq!(task.args, 0);
        assert_eq!(pipe.from.next_calls, 0);
        wake.0.store(0, Ordering::SeqCst);
        tx.send(true).unwrap();
        assert!(wake.0.load(Ordering::SeqCst) > 0);

        for expected in [9, 1] {
            assert!(matches!(
                Backend::poll_ready(&mut pipe, &mut cx, &worker),
                Poll::Ready(Ok(()))
            ));
            let Poll::Ready(Some(Ok(task))) = pipe.poll_next(&mut cx, &worker) else {
                panic!("missing task after source readiness resumed");
            };
            assert_eq!(task.args, expected);
        }
        assert_eq!(pipe.from.next_calls, 1);
    }

    #[tokio::test]
    async fn stream_tasks_reach_an_empty_destination() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let received = seen.clone();
        let backend =
            stream::iter([Ok::<_, io::Error>(1u32), Ok(2)]).pipe_to(VecDequeBackend::new());
        let worker = WorkerBuilder::new("pipe-empty-stream")
            .backend(backend)
            .build(move |task: u32, worker: WorkerContext| {
                let received = received.clone();
                async move {
                    received.lock().unwrap().push(task);
                    if task == 2 {
                        worker.stop().unwrap();
                    }
                }
            });

        let result = tokio::time::timeout(Duration::from_secs(1), worker.run()).await;
        assert_eq!(*seen.lock().unwrap(), [1, 2]);
        result
            .expect("worker should finish after the last task")
            .unwrap();
    }

    #[tokio::test]
    async fn backend_tasks_reach_an_empty_destination() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let received = seen.clone();
        let mut source = MemoryStorage::new();
        source.push(1u32).await.unwrap();
        source.push(2).await.unwrap();
        let worker = WorkerBuilder::new("pipe-empty-backend")
            .backend(source.pipe_to(VecDequeBackend::new()))
            .build(move |task: u32, worker: WorkerContext| {
                let received = received.clone();
                async move {
                    received.lock().unwrap().push(task);
                    if task == 2 {
                        worker.stop().unwrap();
                    }
                }
            });

        let result = tokio::time::timeout(Duration::from_secs(1), worker.run()).await;
        assert_eq!(*seen.lock().unwrap(), [1, 2]);
        result
            .expect("worker should finish after the last task")
            .unwrap();
    }

    #[test]
    fn initial_destination_error_does_not_take_source_tasks() {
        let (tx, rx) = oneshot::channel();
        tx.send(false).unwrap();
        let destination = ReadinessGate {
            inner: VecDequeBackend::<u32>::new(),
            gate: Some(rx),
            next_calls: 0,
        };
        let polled = Arc::new(AtomicUsize::new(0));
        let calls = polled.clone();
        let source = stream::iter([Ok::<_, io::Error>(1u32)]).inspect(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
        });
        let mut pipe = source.pipe_to(destination);
        let worker = WorkerContext::new("pipe-initial-error");
        let mut cx = Context::from_waker(noop_waker_ref());

        let Poll::Ready(Err(error)) = Backend::poll_ready(&mut pipe, &mut cx, &worker) else {
            panic!("missing initial readiness error");
        };
        assert!(error.to_string().contains("readiness failed"));
        assert_eq!(polled.load(Ordering::SeqCst), 0);
        assert_eq!(pipe.into.next_calls, 0);
    }

    const ITEMS: u32 = 10;

    #[tokio::test]
    async fn basic_worker() {
        let stm = stream::iter(0..ITEMS).map(Ok::<_, io::Error>);
        let in_memory = MemoryStorage::new();

        let backend = stm.pipe_to(in_memory);

        async fn task(task: u32, worker: WorkerContext) -> Result<(), BoxDynError> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if task == ITEMS - 1 {
                worker.stop().unwrap();
                return Err("Graceful Exit".into());
            }
            Ok(())
        }

        let worker = WorkerBuilder::new("rango-tango")
            .backend(backend)
            .on_event(|_worker, ev| {
                println!("On Event = {ev:?}");
            })
            .build(task);
        worker.run().await.unwrap();
    }

    #[tokio::test]
    async fn dequeue_to_memory_worker() {
        let dequeue = VecDequeBackend::new();

        let mut in_memory = MemoryStorage::new();

        in_memory.push(42).await.unwrap();

        let mut backend = in_memory.pipe_to(dequeue);

        backend.push(43).await.unwrap();

        async fn task(task: u32, worker: WorkerContext) -> Result<(), BoxDynError> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if task == 42 {
                worker.stop().unwrap();
                return Err("Graceful Exit".into());
            }
            Ok(())
        }

        let worker = WorkerBuilder::new("rango-tango")
            .backend(backend)
            .on_event(|_worker, ev| {
                println!("On Event = {ev:?}");
            })
            .build(task);
        worker.run().await.unwrap();
    }
}
