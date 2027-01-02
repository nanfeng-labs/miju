//! Several handles over one sink: each handle gets the result of its own tasks,
//! and a handle that is idle, cancelled, or dropped holds up nobody.
#![cfg(feature = "shared")]

use std::{
    convert::Infallible,
    fmt::Debug,
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use futures_util::{
    FutureExt, Sink, SinkExt, Stream, StreamExt, lock::Mutex as AsyncMutex, stream,
    task::noop_waker_ref,
};
use miju_core::{
    backend::{
        Backend,
        codec::Codec,
        custom::BackendBuilder,
        dequeue::VecDequeBackend,
        ext::{
            BackendExt,
            pipe::{Pipe, PipeExt},
        },
        memory::{MemorySink, MemoryStorage, MemoryStorageError},
    },
    task::{Task, builder::TaskBuilder, extensions::Extensions},
    worker::context::WorkerContext,
};

#[derive(Clone, Debug)]
struct Identity;

impl Codec<u32> for Identity {
    type Compact = u32;
    type Error = Infallible;

    fn encode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }

    fn decode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
}

#[derive(Debug, Default)]
struct State {
    buffer: Vec<u32>,
    writing: Option<Vec<u32>>,
    stored: Vec<u32>,
    lost: Vec<Vec<u32>>,
    writes: usize,
    /// Writes stay pending.
    shut: bool,
    /// Every write fails.
    down: bool,
    /// The next write fails.
    fail_next: bool,
    /// Every write with this task fails.
    bad: Option<u32>,
    /// A failed batch stays for the next flush.
    keeps_failed: bool,
    /// `start_send` refuses this task.
    refused: Option<u32>,
    /// It still writes the task it refused.
    keeps_refused: bool,
    /// `poll_ready` fails once.
    not_ready: bool,
    capacity: Option<usize>,
    /// It accepts nothing, which no flush changes.
    full: bool,
    /// It accepts nothing until the next flush.
    needs_flush: bool,
    /// The next flush takes so many more polls.
    flush_polls: usize,
    /// The same, but each one of them only after this time.
    flush_time: Option<Duration>,
    flush_timer: Option<Pin<Box<tokio::time::Sleep>>>,
    /// Flushes stay pending. It then wakes only whoever polled it last, also for room.
    flushes_wait: bool,
    /// Or for a task to work on.
    fetches: bool,
    /// So many flushes wake whoever waits and do nothing else.
    skips_flushes: usize,
    /// Every flush wakes the last one who found no room, whom it never forgets.
    wakes_always: bool,
    last_waker: Option<Waker>,
    /// Every task it accepts sets `needs_flush`.
    one_by_one: bool,
    /// Readiness takes two polls, for one task. A flush takes it back. Without room it
    /// wakes whoever asks, too.
    two_steps: bool,
    /// The same, but it takes an event after the first poll, see `event`.
    needs_event: bool,
    /// The same, but the first step takes so many times this long, and each time wakes
    /// whoever asked last.
    step_times: usize,
    step_time: Option<Duration>,
    step_timer: Option<Pin<Box<tokio::time::Sleep>>>,
    steps_done: usize,
    /// A flush also takes back the first step.
    undoes_steps: bool,
    steps: usize,
    /// It holds so many tasks until a worker takes them, see `queue`.
    room: Option<usize>,
    /// It buffers so many tasks, besides those of the write that runs.
    buffers: Option<usize>,
    /// It has lost its connection. It connects again by itself when it is asked for room,
    /// which takes this long. Until then a write fails.
    connects: Option<Duration>,
    connecting: Option<Pin<Box<tokio::time::Sleep>>>,
    /// Each write that fails starts that again.
    restarts: bool,
    close_fails: bool,
    closed: bool,
    /// Every write takes this long.
    delay: Option<Duration>,
    /// Once so many writes have succeeded, others send this task to it directly.
    sent_by_others: Option<(usize, u32)>,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
    /// Writes fail and stay pending at random.
    random: Option<Random>,
    waker: Option<Waker>,
}

#[derive(Default)]
struct Notify(tokio::sync::Notify);

impl futures_util::task::ArcWake for Notify {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.notify_one();
    }
}

#[derive(Clone, Debug)]
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// Writes what it was sent as one batch when flushed, and remembers one waker.
#[derive(Clone, Debug, Default)]
struct Store(Arc<Mutex<State>>);

fn error<T>(message: &'static str) -> Result<T, MemoryStorageError> {
    Err(MemoryStorageError::Other(message.into()))
}

impl Store {
    fn set(&self, change: impl FnOnce(&mut State)) {
        let waker = {
            let mut state = self.0.lock().unwrap();
            change(&mut state);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Makes it ready, if somebody asked.
    fn event(&self) {
        self.set(|state| {
            if state.steps == 1 {
                state.steps = 2;
            }
        });
    }

    fn stored(&self) -> Vec<u32> {
        self.0.lock().unwrap().stored.clone()
    }

    fn poll_write(&self, cx: &mut Context<'_>) -> Poll<Result<(), MemoryStorageError>> {
        let mut state = self.0.lock().unwrap();
        loop {
            if state.writing.is_none() {
                if state.buffer.is_empty() {
                    return Poll::Ready(Ok(()));
                }
                state.writing = Some(std::mem::take(&mut state.buffer));
            }
            if state.shut {
                state.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            if let Some(delay) = state.delay {
                let timer = state
                    .timer
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(delay)));
                std::task::ready!(timer.as_mut().poll(cx));
                state.timer = None;
            }
            if let Some(random) = &mut state.random {
                if random.below(3) == 0 {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                state.fail_next = state.random.as_mut().unwrap().below(4) == 0;
            }
            let mut batch = state.writing.take().unwrap();
            state.writes += 1;
            if state.restarts {
                state.connecting = None;
            }
            let failed = std::mem::take(&mut state.fail_next)
                || state.down
                || state.connects.is_some()
                || state.bad.is_some_and(|bad| batch.contains(&bad));
            if !failed {
                state.stored.append(&mut batch);
                let writes = state.writes;
                if let Some((_, task)) = state.sent_by_others.take_if(|(at, _)| writes >= *at) {
                    state.buffer.push(task);
                    // The flush began before that.
                    return Poll::Ready(Ok(()));
                }
                continue;
            }
            if state.keeps_failed {
                batch.append(&mut state.buffer);
                state.buffer = batch;
            } else {
                state.lost.push(batch);
            }
            return Poll::Ready(error("write failed"));
        }
    }
}

impl Sink<Task<u32>> for Store {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        {
            let mut state = self.0.lock().unwrap();
            if state.closed {
                return Poll::Ready(error("closed"));
            }
            if state.needs_flush {
                if state.two_steps {
                    cx.waker().wake_by_ref();
                }
                state.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            if std::mem::take(&mut state.not_ready) {
                state.waker = None;
                return Poll::Ready(error("not ready"));
            }
            if let Some(time) = state.connects {
                let timer = state
                    .connecting
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(time)));
                std::task::ready!(timer.as_mut().poll(cx));
                (state.connects, state.connecting) = (None, None);
            }
            if state
                .buffers
                .is_some_and(|limit| state.buffer.len() >= limit)
            {
                state.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let held = state.buffer.len() + state.writing.as_ref().map_or(0, Vec::len);
            let queued = held + state.stored.len();
            if state.full || state.room.is_some_and(|room| queued >= room) {
                state.waker = Some(cx.waker().clone());
                state.last_waker = state.waker.clone();
                return Poll::Pending;
            }
            if state.capacity.is_none_or(|capacity| held < capacity) {
                if state.two_steps && state.steps == 0 {
                    state.steps = 1;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                if let Some(time) = state.step_time.filter(|_| state.steps < 2) {
                    state.steps = 1;
                    while state.steps_done < state.step_times {
                        let timer = state
                            .step_timer
                            .get_or_insert_with(|| Box::pin(tokio::time::sleep(time)));
                        std::task::ready!(timer.as_mut().poll(cx));
                        state.step_timer = None;
                        state.steps_done += 1;
                    }
                }
                if state.needs_event && state.steps < 2 {
                    state.steps = 1;
                    state.waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                state.steps = 2;
                return Poll::Ready(Ok(()));
            }
        }
        self.poll_write(cx)
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        let mut state = self.0.lock().unwrap();
        let refused = state.refused == Some(task.args);
        state.needs_flush = state.one_by_one;
        state.steps = 0;
        if !refused || state.keeps_refused {
            state.buffer.push(task.args);
        }
        if refused { error("refused") } else { Ok(()) }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        {
            let mut state = self.0.lock().unwrap();
            if state.undoes_steps {
                state.steps = 0;
                state.step_timer = None;
                state.steps_done = 0;
            }
            if state.flushes_wait {
                state.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            while let Some(time) = state.flush_time.filter(|_| state.flush_polls > 0) {
                let timer = state
                    .flush_timer
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(time)));
                std::task::ready!(timer.as_mut().poll(cx));
                state.flush_timer = None;
                state.flush_polls -= 1;
            }
            if state.flush_polls > 0 {
                state.flush_polls -= 1;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if state.skips_flushes > 0 {
                state.skips_flushes -= 1;
                let waker = state.waker.take();
                drop(state);
                if let Some(waker) = waker {
                    waker.wake();
                }
                return Poll::Ready(Ok(()));
            }
            if state.wakes_always {
                if let Some(waker) = state.last_waker.clone() {
                    drop(state);
                    waker.wake();
                    state = self.0.lock().unwrap();
                }
            }
            state.needs_flush = false;
            if state.steps == 2 {
                state.steps = 0;
                state.step_timer = None;
                state.steps_done = 0;
            }
            // It remembers only who polled it last.
            state.waker = None;
        }
        self.poll_write(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let written = std::task::ready!(self.poll_write(cx));
        let mut state = self.0.lock().unwrap();
        if state.shut {
            state.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        state.closed = true;
        if state.close_fails {
            return Poll::Ready(error("close failed"));
        }
        Poll::Ready(written)
    }
}

type Boxed = Box<dyn Sink<Task<u32>, Error = MemoryStorageError> + Send + Sync + Unpin>;

fn memory_sink<S>(sink: S) -> MemorySink<u32>
where
    S: Sink<Task<u32>, Error = MemoryStorageError> + Send + Sync + Unpin + 'static,
{
    MemorySink::new(Arc::new(AsyncMutex::new(Box::new(sink) as Boxed)))
}

/// A backend without tasks of its own whose sink is `$store`.
macro_rules! backend {
    ($store:expr) => {
        BackendBuilder::new()
            .database($store)
            .fetcher(|store: &mut Store, _, _| {
                let store = store.clone();
                stream::poll_fn(move |cx| {
                    let mut state = store.0.lock().unwrap();
                    if state.fetches {
                        state.waker = Some(cx.waker().clone());
                    }
                    Poll::<Option<Result<Option<Task<u32>>, MemoryStorageError>>>::Pending
                })
            })
            .sink(|store: &mut Store, _| store.clone())
            .build()
            .unwrap()
            .with_codec(Identity)
    };
}

/// As `backend`, but its worker takes the stored tasks.
macro_rules! queue {
    ($store:expr) => {
        BackendBuilder::new()
            .database($store)
            .fetcher(|store: &mut Store, _, _| {
                let store = store.clone();
                stream::poll_fn(move |cx| {
                    let mut state = store.0.lock().unwrap();
                    let task = (!state.stored.is_empty()).then(|| state.stored.remove(0));
                    let waker = state.waker.take();
                    if task.is_none() {
                        state.waker = Some(cx.waker().clone());
                    }
                    drop(state);
                    let Some(task) = task else {
                        return Poll::Pending;
                    };
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                    Poll::Ready(Some(Ok::<_, MemoryStorageError>(Some(Task::new(task)))))
                })
            })
            .sink(|store: &mut Store, _| store.clone())
            .build()
            .unwrap()
            .with_codec(Identity)
    };
}

/// A pipe over a sink that writes to `$store`, shared by producers and a worker.
macro_rules! shared_pipe {
    ($source:expr, $store:expr) => {
        $source.pipe_to(backend!($store)).shared()
    };
}

/// Runs a scenario over clones of a `MemorySink`, over `Shared` handles, and over
/// `Shared` handles of a pipe.
macro_rules! both {
    ($($scenario:ident => $memory:ident, $shared:ident;)*) => {
        $(
            #[tokio::test]
            async fn $memory() {
                let store = Store::default();
                $scenario(store.clone(), memory_sink(store)).await;
            }

            #[tokio::test]
            async fn $shared() {
                let store = Store::default();
                $scenario(store.clone(), backend!(store).shared()).await;
                let store = Store::default();
                $scenario(store.clone(), shared_pipe!(no_source(), store)).await;
            }
        )*
    };
}

both! {
    idle_owner => an_idle_memory_sink_handle_blocks_nobody, an_idle_shared_handle_blocks_nobody;
    cancelled_send => a_cancelled_memory_sink_send_blocks_nobody, a_cancelled_shared_send_blocks_nobody;
    cancelled_send_fails => a_cancelled_memory_sink_send_reports_its_error_once, a_cancelled_shared_send_reports_its_error_once;
    one_waker => every_memory_sink_send_returns, every_shared_send_returns;
    retried_flush => a_retried_memory_sink_flush_writes, a_retried_shared_flush_writes;
    retry_after_another_send => a_memory_sink_retry_covers_its_own_tasks, a_shared_retry_covers_its_own_tasks;
    refused_task => a_refused_memory_sink_task_hides_no_failure, a_refused_shared_task_hides_no_failure;
    refused_task_and_another_send => a_refused_memory_sink_task_leaves_the_result, a_refused_shared_task_leaves_the_result;
    task_sent_during_a_failing_write => a_late_memory_sink_task_stays_apart, a_late_shared_task_stays_apart;
    task_sent_before_the_owner_was_dropped => a_late_task_of_a_dropped_memory_sink_handle_stays_apart, a_late_task_of_a_dropped_shared_handle_stays_apart;
    retry_after_a_dropped_owner => a_memory_sink_retry_ignores_a_dropped_handle, a_shared_retry_ignores_a_dropped_handle;
    late_task_fails_as_well => a_memory_sink_retry_reports_its_late_task, a_shared_retry_reports_its_late_task;
    flush_for_a_waiter => a_waiting_memory_sink_handle_is_told_of_a_flush, a_waiting_shared_handle_is_told_of_a_flush;
    finished_operations => a_finished_memory_sink_operation_is_not_woken, a_finished_shared_operation_is_not_woken;
    dropped_owner => a_dropped_memory_sink_handle_keeps_its_result, a_dropped_shared_handle_keeps_its_result;
    dropped_owner_is_written => tasks_of_a_dropped_memory_sink_handle_are_written, tasks_of_a_dropped_shared_handle_are_written;
    waiter_gives_up => a_memory_sink_handle_goes_on_after_a_waiter_gave_up, a_shared_handle_goes_on_after_a_waiter_gave_up;
    idle_flush => an_idle_memory_sink_flush_writes_nothing, an_idle_shared_flush_writes_nothing;
    refused_task_that_the_sink_keeps => a_refused_memory_sink_task_concerns_nobody_else, a_refused_shared_task_concerns_nobody_else;
    dropped_owner_fails_again => a_memory_sink_flush_ignores_a_dropped_handle, a_shared_flush_ignores_a_dropped_handle;
    awaited_owner_gives_way => an_awaited_memory_sink_handle_gives_way, an_awaited_shared_handle_gives_way;
    gives_way_once => a_memory_sink_handle_gives_way_once, a_shared_handle_gives_way_once;
    earlier_waiter => a_memory_sink_batch_is_whole_after_a_waiter, a_shared_batch_is_whole_after_a_waiter;
    retry_that_waited => a_finished_memory_sink_retry_holds_up_nobody, a_finished_shared_retry_holds_up_nobody;
    looping_producers => looping_memory_sink_producers_all_advance, looping_shared_producers_all_advance;
    random_use => random_use_of_memory_sink_handles, random_use_of_shared_handles;
    stale_failed_leftover => a_stale_failed_memory_sink_does_not_steal_leftover_error, a_stale_failed_shared_does_not_steal_leftover_error;
    stale_failed_active_owner => a_stale_failed_memory_sink_does_not_barge_into_owner_flush, a_stale_failed_shared_does_not_barge_into_owner_flush;
    collected_stale_failure => a_collected_stale_memory_sink_failure_does_not_steal_later_error, a_collected_stale_shared_failure_does_not_steal_later_error;
}

fn noop() -> Context<'static> {
    Context::from_waker(noop_waker_ref())
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    future.poll_unpin(&mut noop())
}

async fn soon<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .expect("nothing holds it up")
}

/// What the scenarios need from a handle.
trait Handle: Sink<Task<u32>, Error: Debug + Send> + Clone + Unpin + Send + 'static {}
impl<H: Sink<Task<u32>, Error: Debug + Send> + Clone + Unpin + Send + 'static> Handle for H {}

async fn idle_owner<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.bad = Some(13));
    a.feed(Task::new(13)).await.unwrap();

    soon(b.send(Task::new(2))).await.unwrap();
    assert_eq!(store.stored(), [2]);
    assert!(soon(a.flush()).await.is_err(), "a's own task failed");
    assert!(soon(a.flush()).await.is_ok(), "the error is reported once");
}

async fn cancelled_send<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.shut = true);
    assert!(poll_once(&mut a.send(Task::new(1))).is_pending());
    store.set(|state| state.shut = false);

    soon(b.send(Task::new(2))).await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
    soon(a.flush()).await.unwrap();
}

async fn cancelled_send_fails<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.shut = true);
    assert!(poll_once(&mut a.send(Task::new(1))).is_pending());
    store.set(|state| {
        state.shut = false;
        state.fail_next = true;
    });

    soon(b.send(Task::new(2))).await.unwrap();
    assert!(soon(a.send(Task::new(3))).await.is_err());
    soon(a.send(Task::new(4))).await.unwrap();
    assert_eq!(store.stored(), [2, 4], "the refused task is not sent");
}

async fn one_waker<H: Handle>(store: Store, a: H) {
    store.set(|state| state.shut = true);
    let sends: Vec<_> = (0..10)
        .map(|value| {
            let mut handle = a.clone();
            tokio::spawn(async move { handle.send(Task::new(value)).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(20)).await;
    store.set(|state| state.shut = false);
    for send in sends {
        soon(send).await.unwrap().unwrap();
    }
    assert_eq!(store.stored().len(), 10);
}

async fn retried_flush<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
    });
    assert!(a.send(Task::new(1)).await.is_err());
    assert!(a.flush().await.is_err(), "still not stored");
    store.set(|state| state.down = false);
    a.flush().await.unwrap();
    assert_eq!(store.stored(), [1]);
}

async fn retry_after_another_send<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
    });
    assert!(a.send(Task::new(1)).await.is_err());
    let _ = b.feed(Task::new(2)).await;
    assert!(soon(a.flush()).await.is_err(), "task 1 is still not stored");
    store.set(|state| state.down = false);
    soon(a.flush()).await.unwrap();
    assert!(store.stored().contains(&1));
}

async fn refused_task<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.bad = Some(13);
        state.refused = Some(99);
    });
    a.feed(Task::new(13)).await.unwrap();
    assert!(a.feed(Task::new(99)).await.is_err());
    assert!(a.flush().await.is_err(), "task 13 was accepted and lost");
}

async fn refused_task_and_another_send<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| {
        state.bad = Some(13);
        state.refused = Some(99);
    });
    a.feed(Task::new(13)).await.unwrap();
    assert!(a.feed(Task::new(99)).await.is_err());
    soon(b.send(Task::new(2))).await.unwrap();
    assert!(soon(a.flush()).await.is_err(), "task 13 was lost");
    assert_eq!(store.stored(), [2]);
}

async fn task_sent_during_a_failing_write<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| {
        state.shut = true;
        state.bad = Some(13);
    });
    a.feed(Task::new(1)).await.unwrap();
    assert!(poll_once(&mut a.flush()).is_pending());
    a.feed(Task::new(13)).await.unwrap();
    store.set(|state| {
        state.shut = false;
        state.fail_next = true;
    });
    // The failed write leaves task 13 in the sink; it must not join b's batch.
    soon(b.send(Task::new(2))).await.unwrap();
    assert!(soon(a.flush()).await.is_err());
    assert_eq!(store.stored(), [2]);
}

async fn task_sent_before_the_owner_was_dropped<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| {
        state.shut = true;
        state.bad = Some(13);
    });
    a.feed(Task::new(1)).await.unwrap();
    assert!(poll_once(&mut a.flush()).is_pending());
    a.feed(Task::new(13)).await.unwrap();
    store.set(|state| {
        state.shut = false;
        state.fail_next = true;
    });
    drop(a);
    soon(b.send(Task::new(2))).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

async fn retry_after_a_dropped_owner<H: Handle>(store: Store, mut a: H) {
    let (mut b, mut c) = (a.clone(), a.clone());
    store.set(|state| {
        state.fail_next = true;
        state.bad = Some(13);
    });
    assert!(a.send(Task::new(1)).await.is_err());
    b.send(Task::new(2)).await.unwrap();
    c.feed(Task::new(13)).await.unwrap();
    drop(c);
    soon(a.flush()).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

async fn late_task_fails_as_well<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.shut = true;
        state.bad = Some(13);
    });
    a.feed(Task::new(1)).await.unwrap();
    assert!(poll_once(&mut a.flush()).is_pending());
    a.feed(Task::new(13)).await.unwrap();
    store.set(|state| {
        state.shut = false;
        state.fail_next = true;
    });
    assert!(a.flush().await.is_err());
    assert!(a.flush().await.is_err(), "task 13 failed as well");
}

/// Lets writes go on, but wakes nobody.
fn open_silently(store: &Store) {
    store.0.lock().unwrap().shut = false;
}

async fn flush_for_a_waiter<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    a.feed(Task::new(1)).await.unwrap();
    store.set(|state| state.shut = true);
    let mut send = b.send(Task::new(2));
    assert!(
        send.poll_unpin(&mut Context::from_waker(&waker))
            .is_pending()
    );
    open_silently(&store);
    a.flush().await.unwrap();
    assert!(woken.0.load(Ordering::Relaxed), "it is the turn of b");
}

/// The task of a finished operation runs already. Tokio would move it behind the
/// task that wakes it, which may never yield.
async fn finished_operations<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    // One that finishes at once, and one that had to wait.
    for shut in [false, true] {
        store.set(|state| state.shut = shut);
        let mut send = a.send(Task::new(1));
        assert_eq!(send.poll_unpin(&mut cx).is_pending(), shut);
        if shut {
            open_silently(&store);
            assert!(send.poll_unpin(&mut cx).is_ready());
        }
        b.send(Task::new(2)).await.unwrap();
        assert!(!woken.0.load(Ordering::Relaxed), "shut: {shut}");
    }
}

async fn dropped_owner<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.bad = Some(13));
    a.feed(Task::new(13)).await.unwrap();
    drop(a);
    soon(b.send(Task::new(2))).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

async fn dropped_owner_is_written<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    a.feed(Task::new(1)).await.unwrap();
    drop(a);
    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), [1]);
}

async fn idle_flush<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.shut = true);
    a.feed(Task::new(1)).await.unwrap();
    soon(b.flush()).await.unwrap();
    store.set(|state| state.shut = false);
    assert!(store.stored().is_empty());
}

async fn refused_task_that_the_sink_keeps<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| {
        state.refused = Some(13);
        state.keeps_refused = true;
        state.bad = Some(13);
    });
    assert!(a.send(Task::new(13)).await.is_err());
    soon(b.send(Task::new(2))).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

async fn dropped_owner_fails_again<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
    });
    a.feed(Task::new(1)).await.unwrap();
    drop(a);
    soon(b.flush()).await.unwrap();
    store.set(|state| state.down = false);
    soon(b.send(Task::new(2))).await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
}

async fn awaited_owner_gives_way<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.shut = true);
    a.feed(Task::new(1)).await.unwrap();
    let mut second = b.send(Task::new(2));
    assert!(poll_once(&mut second).is_pending());
    store.set(|state| state.shut = false);
    let mut third = a.send(Task::new(3));
    assert!(poll_once(&mut third).is_pending());
    soon(second).await.unwrap();
    soon(third).await.unwrap();
    assert_eq!(store.stored(), [1, 2, 3]);
}

async fn gives_way_once<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    for waits in [true, false] {
        store.set(|state| state.shut = true);
        let mut first = a.send(Task::new(1));
        assert!(poll_once(&mut first).is_pending());
        let mut second = b.send(Task::new(2));
        assert!(poll_once(&mut second).is_pending());
        store.set(|state| state.shut = false);
        assert!(matches!(poll_once(&mut first), Poll::Ready(Ok(()))));

        let mut third = a.send(Task::new(3));
        assert!(poll_once(&mut third).is_pending(), "b was here first");
        if waits {
            soon(second).await.unwrap();
        } else {
            drop(second);
        }
        assert!(matches!(poll_once(&mut third), Poll::Ready(Ok(()))));
    }
    assert!(store.stored().starts_with(&[1, 2, 3, 1, 3]));
}

async fn earlier_waiter<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    a.feed(Task::new(1)).await.unwrap();
    store.set(|state| state.shut = true);
    let mut second = b.send(Task::new(2));
    assert!(poll_once(&mut second).is_pending());
    store.set(|state| state.shut = false);
    soon(second).await.unwrap();
    for value in [3, 4, 5] {
        soon(a.feed(Task::new(value))).await.unwrap();
    }
    a.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 2, 3, 4, 5]);
    assert_eq!(store.0.lock().unwrap().writes, 3);
}

async fn retry_that_waited<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
    });
    assert!(b.send(Task::new(13)).await.is_err());
    a.feed(Task::new(2)).await.unwrap();
    store.set(|state| {
        state.down = false;
        state.shut = true;
    });
    let mut retry = b.flush();
    assert!(poll_once(&mut retry).is_pending());
    store.set(|state| state.shut = false);
    soon(retry).await.unwrap();
    // b waits for nothing any more.
    for value in [3, 4] {
        assert!(poll_once(&mut a.send(Task::new(value))).is_ready());
    }
}

async fn waiter_gives_up<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.shut = true);
    a.feed(Task::new(1)).await.unwrap();
    assert!(poll_once(&mut b.send(Task::new(2))).is_pending());
    store.set(|state| state.shut = false);
    // b stays alive but is never polled again.
    soon(a.feed(Task::new(3))).await.unwrap();
    soon(a.flush()).await.unwrap();
    assert_eq!(store.stored(), [1, 3]);
}

/// On one thread, a producer that sends in a loop must let the others in.
async fn looping_producers<H: Handle>(store: Store, a: H) {
    store.set(|state| state.delay = Some(Duration::from_millis(1)));
    let until = Instant::now() + Duration::from_millis(300);
    let producers: Vec<_> = (0..4)
        .map(|value| {
            let mut handle = a.clone();
            tokio::spawn(async move {
                let mut sent = 0;
                while Instant::now() < until {
                    handle.send(Task::new(value)).await.unwrap();
                    sent += 1;
                }
                sent
            })
        })
        .collect();
    let mut counts = Vec::new();
    for producer in producers {
        counts.push(soon(producer).await.unwrap());
    }
    let (least, most) = (counts.iter().min().unwrap(), counts.iter().max().unwrap());
    assert!(least * 2 >= *most, "{counts:?}");
}

/// Handles that send, flush, give up, and go away in any order: `Ok` means that
/// everything the handle sent since its last result is stored, exactly once.
async fn random_use<H: Handle>(store: Store, a: H) {
    store.set(|state| state.random = Some(Random(0x9e37_79b9_7f4a_7c15)));
    let ids = Arc::new(AtomicU32::new(0));
    let producers: Vec<_> = (1..=8)
        .map(|seed| {
            let (all, store, ids) = (a.clone(), store.clone(), ids.clone());
            tokio::spawn(async move {
                let mut random = Random(0x2545_f491_4f6c_dd1d_u64.wrapping_mul(seed));
                let mut handle = all.clone();
                let mut sent = Vec::new();
                for _ in 0..500 {
                    let mut failed = false;
                    for _ in 0..=random.below(3) {
                        let id = ids.fetch_add(1, Ordering::Relaxed);
                        failed = handle.feed(Task::new(id)).await.is_err();
                        if failed {
                            break;
                        }
                        sent.push(id);
                        if random.below(4) == 0 {
                            tokio::task::yield_now().await;
                        }
                    }
                    let result = match random.below(6) {
                        _ if failed => Some(Err(())),
                        0 => None,
                        1 => handle.flush().now_or_never().map(|done| done.map_err(drop)),
                        2 => {
                            handle = all.clone();
                            Some(Err(()))
                        }
                        _ => Some(handle.flush().await.map_err(drop)),
                    };
                    if let Some(result) = result {
                        if result.is_ok() {
                            let stored = store.stored();
                            assert!(sent.iter().all(|id| stored.contains(id)), "{sent:?}");
                        }
                        sent.clear();
                    }
                }
            })
        })
        .collect();
    for producer in producers {
        soon(producer).await.unwrap();
    }
    let mut stored = store.stored();
    let writes = stored.len();
    stored.sort_unstable();
    stored.dedup();
    assert_eq!(stored.len(), writes, "a task was stored twice");
}

#[tokio::test]
async fn shared_keeps_a_batch_whole_while_another_handle_writes() {
    let store = Store::default();
    store.set(|state| state.shut = true);
    let mut a = backend!(store.clone()).shared();
    let handles: Vec<_> = (0..5).map(|_| a.clone()).collect();
    assert!(poll_once(&mut a.send(Task::new(0))).is_pending());

    let sends: Vec<_> = (1..)
        .zip(handles)
        .map(|(batch, mut handle)| {
            tokio::spawn(async move {
                for value in 0..50 {
                    handle.feed(Task::new(batch * 100 + value)).await.unwrap();
                    tokio::task::yield_now().await;
                }
                handle.flush().await.unwrap();
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(20)).await;
    store.set(|state| state.shut = false);
    for send in sends {
        soon(send).await.unwrap();
    }
    let state = store.0.lock().unwrap();
    assert_eq!(state.stored.len(), 251);
    assert_eq!(state.writes, 6, "one for each handle");
}

#[tokio::test]
async fn shared_limits_what_a_waiting_handle_keeps() {
    let store = Store::default();
    store.set(|state| state.shut = true);
    let mut a = backend!(store.clone()).shared();
    let mut b = a.clone();
    a.feed(Task::new(0)).await.unwrap();

    let mut kept = 0;
    while b.poll_ready_unpin(&mut noop()).is_ready() {
        kept += 1;
        b.start_send_unpin(Task::new(kept)).unwrap();
        assert!(kept < 10_000, "no backpressure");
    }
    store.set(|state| state.shut = false);
    soon(b.flush()).await.unwrap();
    soon(a.flush()).await.unwrap();
    assert_eq!(store.stored(), Vec::from_iter(0..=kept), "in order");
}

#[tokio::test]
async fn shared_keeps_its_buffer_after_an_error() {
    let store = Store::default();
    store.set(|state| {
        state.capacity = Some(1);
        state.shut = true;
    });
    let mut a = backend!(store.clone()).shared();
    let mut b = a.clone();
    assert!(a.poll_ready_unpin(&mut noop()).is_ready());
    b.feed(Task::new(2)).await.unwrap();
    // b took the capacity, so a keeps this task itself.
    a.start_send_unpin(Task::new(1)).unwrap();
    store.set(|state| {
        state.shut = false;
        state.not_ready = true;
    });
    assert!(soon(a.flush()).await.is_err());
    soon(a.flush()).await.unwrap();
    assert_eq!(store.stored(), [2, 1]);
}

#[tokio::test]
async fn shared_sends_nothing_ahead_of_its_buffer() {
    let store = Store::default();
    let mut a = backend!(store.clone()).shared();
    let mut b = a.clone();
    b.feed(Task::new(1)).await.unwrap();
    // The sink holds b's task, so a keeps its own.
    a.feed(Task::new(2)).await.unwrap();
    assert!(a.poll_ready_unpin(&mut noop()).is_ready());
    b.flush().await.unwrap();
    a.start_send_unpin(Task::new(3)).unwrap();
    a.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 2, 3]);
}

#[tokio::test]
async fn shared_reports_a_failed_write_of_its_buffer() {
    let store = Store::default();
    let mut a = backend!(store.clone()).shared();
    let mut b = a.clone();
    b.feed(Task::new(1)).await.unwrap();
    a.feed(Task::new(13)).await.unwrap();
    store.set(|state| state.bad = Some(13));
    // b flushes again, so that the sink holds tasks of b when a flushes.
    b.flush().await.unwrap();
    b.feed(Task::new(2)).await.unwrap();
    assert!(a.flush().await.is_err());
    b.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
}

#[tokio::test]
async fn a_task_fed_after_a_dropped_shared_handle_is_visible() {
    let mut a = VecDequeBackend::<u32>::new().with_codec(Identity).shared();
    let worker = WorkerContext::new("worker");
    a.clone().feed(Task::new(1)).await.unwrap();
    a.feed(Task::new(2)).await.unwrap();
    for expected in [1, 2] {
        let next = poll_fn(|cx| a.poll_next(cx, &worker));
        assert_eq!(soon(next).await.unwrap().unwrap().args, expected);
    }
}

/// Stands for a worker that polls as soon as it is woken.
#[tokio::test]
async fn a_shared_flush_wakes_the_worker_of_wake_on_push() {
    let store = Store::default();
    let mut a = backend!(store.clone()).shared().wake_on_push();
    let woken = Arc::new(Woken::default());
    let waker = woken.clone().into();
    let next = a.poll_next(
        &mut Context::from_waker(&waker),
        &WorkerContext::new("worker"),
    );
    assert!(next.is_pending());
    let mut b = a.clone();
    a.feed(Task::new(1)).await.unwrap();
    b.feed(Task::new(2)).await.unwrap();
    woken.0.store(false, Ordering::Relaxed);
    b.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
    assert!(woken.0.swap(false, Ordering::Relaxed), "now visible");
    b.flush().await.unwrap();
    assert!(!woken.0.load(Ordering::Relaxed), "nothing new");
}

#[tokio::test]
async fn a_handle_waits_behind_those_that_came_before_it() {
    struct Records(&'static str, Arc<Mutex<Vec<&'static str>>>);
    impl Wake for Records {
        fn wake(self: Arc<Self>) {
            self.1.lock().unwrap().push(self.0);
        }
    }
    let store = Store::default();
    let shut = |shut| store.set(|state| state.shut = shut);
    let mut a = memory_sink(store.clone());
    let (mut b, mut c) = (a.clone(), a.clone());
    a.feed(Task::new(0)).await.unwrap();
    shut(true);
    let mut first = b.feed(Task::new(1));
    assert!(poll_once(&mut first).is_pending());
    let mut second = c.send(Task::new(2));
    assert!(poll_once(&mut second).is_pending());
    shut(false);
    assert!(poll_once(&mut first).is_ready());

    // b had its turn, so now c is ahead of it.
    shut(true);
    let order = Arc::new(Mutex::new(Vec::new()));
    let mut third = b.send(Task::new(3));
    for (name, future) in [("c", &mut second), ("b", &mut third)] {
        let waker = Arc::new(Records(name, order.clone())).into();
        let result = future.poll_unpin(&mut Context::from_waker(&waker));
        assert!(result.is_pending());
    }
    shut(false);
    assert_eq!(*order.lock().unwrap(), ["c", "b"]);
}

#[tokio::test]
async fn an_idle_pipe_releases_the_readiness_it_did_not_use() {
    let sink = memory_sink(Store::default());
    let group = || {
        MemoryStorage::new_with(sink.clone(), Box::pin(stream::pending()))
            .with_codec(Identity)
            .shared()
    };
    let mut other = group();
    let mut pipe = stream::pending::<Result<u32, std::io::Error>>().pipe_to(group());
    let worker = WorkerContext::new("pipe");
    assert!(Backend::poll_ready(&mut pipe, &mut noop(), &worker).is_ready());
    assert!(Backend::poll_next(&mut pipe, &mut noop(), &worker).is_pending());
    soon(other.send(Task::new(1))).await.unwrap();
}

fn no_source() -> impl Stream<Item = Result<u32, std::io::Error>> + Send + Unpin + 'static {
    stream::pending()
}

/// Yields these tasks and then stays open.
fn source_of<const N: usize>(
    tasks: [u32; N],
) -> impl Stream<Item = Result<u32, std::io::Error>> + Send + Unpin + 'static {
    stream::iter(tasks).map(Ok).chain(stream::pending())
}

/// Asks for readiness as a producer does. If the destination has no room, a pipe gives it
/// a moment to get some before it flushes it.
async fn ask_for_room<S: Sink<Task<u32>> + Unpin>(sink: &mut S) -> Poll<Result<(), S::Error>> {
    ask_for_room_with(&Arc::default(), sink).await
}

async fn ask_for_room_with<S: Sink<Task<u32>> + Unpin>(
    woken: &Arc<Woken>,
    sink: &mut S,
) -> Poll<Result<(), S::Error>> {
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let started = Instant::now();
    loop {
        let has_waited = started.elapsed() >= Duration::from_millis(100);
        let answer = sink.poll_ready_unpin(&mut cx);
        if answer.is_ready() || has_waited {
            return answer;
        }
        soon(async {
            while !woken.0.swap(false, Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    }
}

/// Polls as a worker does and returns the error it would stop with.
fn poll_worker<B: Backend<Error: Debug>>(
    backend: &mut B,
    cx: &mut Context<'_>,
) -> Option<B::Error> {
    let worker = WorkerContext::new("worker");
    // Pending if another thread uses the backend; then the next poll waits as well.
    let _ = Backend::poll_ready(backend, cx, &worker);
    match backend.poll_next(cx, &worker) {
        Poll::Ready(Some(Err(error))) => Some(error),
        _ => None,
    }
}

#[tokio::test]
async fn a_worker_polling_a_shared_pipe_leaves_the_result_to_the_producer() {
    let store = Store::default();
    let mut producer = shared_pipe!(no_source(), store.clone());
    let mut worker = producer.clone();
    store.set(|state| state.shut = true);
    let mut send = producer.send(Task::new(1));
    assert!(poll_once(&mut send).is_pending());
    assert!(poll_worker(&mut worker, &mut noop()).is_none());
    store.set(|state| {
        state.shut = false;
        state.fail_next = true;
    });
    let taken = poll_worker(&mut worker, &mut noop());
    assert!(taken.is_none(), "it is the producer's: {taken:?}");
    assert!(soon(send).await.is_err(), "the task was not stored");
    soon(producer.send(Task::new(2))).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

#[tokio::test]
async fn a_producer_leaves_the_result_of_a_shared_pipe_to_the_worker() {
    let store = Store::default();
    store.set(|state| {
        state.shut = true;
        state.bad = Some(13);
    });
    let mut producer = shared_pipe!(source_of([13]), store.clone());
    let mut worker = producer.clone();
    assert!(poll_worker(&mut worker, &mut noop()).is_none());
    let mut send = producer.send(Task::new(1));
    assert!(poll_once(&mut send).is_pending());
    store.set(|state| state.shut = false);
    soon(send).await.unwrap();
    assert_eq!(store.stored(), [1]);
    assert!(poll_worker(&mut worker, &mut noop()).is_some(), "task 13");
    assert!(poll_worker(&mut worker, &mut noop()).is_none(), "once");
}

#[tokio::test]
async fn a_producer_and_a_shared_pipe_wake_each_other() {
    let store = Store::default();
    store.set(|state| {
        state.shut = true;
        state.bad = Some(13);
    });
    let mut producer = shared_pipe!(source_of([13]), store.clone());
    let mut worker = producer.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);

    // The producer completes the write of the pipe, which nobody else announces.
    assert!(poll_worker(&mut worker, &mut cx).is_none());
    open_silently(&store);
    producer.send(Task::new(1)).await.unwrap();
    assert!(woken.0.swap(false, Ordering::Relaxed), "an error to report");
    assert!(poll_worker(&mut worker, &mut noop()).is_some());

    // The other way round.
    store.set(|state| state.shut = true);
    let mut send = producer.send(Task::new(2));
    assert!(send.poll_unpin(&mut cx).is_pending());
    open_silently(&store);
    assert!(poll_worker(&mut worker, &mut noop()).is_none());
    assert!(woken.0.load(Ordering::Relaxed), "its task is stored");
    assert!(matches!(poll_once(&mut send), Poll::Ready(Ok(()))));
}

#[tokio::test]
async fn a_cancelled_push_does_not_hold_up_a_shared_pipe() {
    let store = Store::default();
    let mut producer = shared_pipe!(source_of([1, 2]), store.clone());
    let mut worker = producer.clone();
    store.set(|state| {
        state.shut = true;
        state.bad = Some(13);
    });
    assert!(poll_once(&mut producer.send(Task::new(13))).is_pending());
    assert!(poll_worker(&mut worker, &mut noop()).is_none());
    store.set(|state| state.shut = false);
    assert!(
        poll_worker(&mut worker, &mut noop()).is_none(),
        "not its task"
    );
    assert_eq!(store.stored(), [1, 2]);
    assert!(producer.flush().await.is_err());
    producer.flush().await.unwrap();
}

/// Whether its source stays open or ends, an idle pipe holds up no producer and
/// writes what one only fed.
#[tokio::test]
async fn an_idle_shared_pipe_blocks_no_producer() {
    for ended in [false, true] {
        let store = Store::default();
        let source = stream::empty().chain(if ended {
            stream::empty().left_stream()
        } else {
            no_source().right_stream()
        });
        let mut a = shared_pipe!(source, store.clone());
        let (mut b, mut worker) = (a.clone(), a.clone());
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
        a.feed(Task::new(1)).await.unwrap();
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
        assert_eq!(store.stored(), [1]);

        store.set(|state| state.shut = true);
        a.feed(Task::new(2)).await.unwrap();
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
        // A pipe that has nothing to send does not make the producer wait.
        let mut feed = a.feed(Task::new(3));
        assert_eq!(poll_once(&mut feed).is_ready(), ended);
        store.set(|state| state.shut = false);
        if !ended {
            soon(feed).await.unwrap();
        }
        soon(b.send(Task::new(4))).await.unwrap();
        soon(a.flush()).await.unwrap();
        assert_eq!(store.stored(), [1, 2, 3, 4]);
    }
}

/// A sink can keep the tasks of a failed write and fail with them again.
#[tokio::test]
async fn a_shared_pipe_reports_no_repeated_failure_of_the_other() {
    let down = |state: &mut State| {
        state.keeps_failed = true;
        state.down = true;
    };
    let store = Store::default();
    store.set(down);
    let mut producer = shared_pipe!(no_source(), store.clone());
    let mut worker = producer.clone();
    assert!(producer.send(Task::new(1)).await.is_err());
    for _ in 0..3 {
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
    }
    store.set(|state| state.down = false);
    producer.flush().await.unwrap();
    assert_eq!(store.stored(), [1]);

    let store = Store::default();
    store.set(down);
    let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_some());
    for _ in 0..3 {
        pipe.flush().await.unwrap();
    }
    assert!(poll_worker(&mut pipe, &mut noop()).is_some(), "it retried");
}

#[tokio::test]
async fn a_pipe_reports_a_failure_of_what_its_destination_held_before() {
    for polled in [true, false] {
        let store = Store::default();
        store.set(|state| state.bad = Some(13));
        let mut destination = backend!(store);
        destination.feed(Task::new(13)).await.unwrap();
        let mut pipe = no_source().pipe_to(destination);
        if polled {
            assert!(poll_worker(&mut pipe, &mut noop()).is_some());
        } else {
            assert!(pipe.flush().await.is_err());
        }
    }
}

#[tokio::test]
async fn closing_a_shared_pipe_reports_only_the_failure_of_piped_tasks() {
    let worker = WorkerContext::new("worker");
    for (piped, pushed) in [(13, 1), (1, 13)] {
        for closes_first in [true, false] {
            let store = Store::default();
            store.set(|state| {
                state.shut = true;
                state.bad = Some(13);
            });
            let mut producer = shared_pipe!(source_of([piped]), store.clone());
            let mut pipe = producer.clone();
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            let mut send = producer.send(Task::new(pushed));
            assert!(poll_once(&mut send).is_pending());
            let mut close = poll_fn(|cx| Backend::poll_close(&mut pipe, cx, &worker));
            assert!(poll_once(&mut close).is_pending());
            store.set(|state| state.shut = false);
            let (closed, sent) = if closes_first {
                let closed = soon(close).await;
                (closed, soon(send).await)
            } else {
                let sent = soon(send).await;
                (soon(close).await, sent)
            };
            assert_eq!(closed.is_err(), piped == 13, "{closed:?}");
            assert_eq!(sent.is_err(), pushed == 13, "{sent:?}");
        }
    }
}

#[tokio::test]
async fn closing_a_shared_pipe_leaves_unflushed_tasks_to_their_producer() {
    let worker = WorkerContext::new("worker");
    let store = Store::default();
    store.set(|state| state.bad = Some(13));
    let mut producer = shared_pipe!(no_source(), store.clone());
    let mut pipe = producer.clone();
    producer.feed(Task::new(13)).await.unwrap();
    soon(poll_fn(|cx| Backend::poll_close(&mut pipe, cx, &worker)))
        .await
        .unwrap();
    soon(producer.flush()).await.unwrap_err();
}

#[tokio::test]
async fn a_push_after_a_failure_that_the_worker_saw_reports_it() {
    let store = Store::default();
    store.set(|state| state.bad = Some(13));
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(13)).await.unwrap();
    poll_fn(|cx| pipe.poll_ready_unpin(cx)).await.unwrap();
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    let error = pipe.start_send_unpin(Task::new(1)).unwrap_err();
    assert!(error.to_string().contains("write failed"), "{error}");
    pipe.flush().await.unwrap();
    pipe.send(Task::new(2)).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

/// A producer that lets the pipe go first goes on once the pipe turns out to have
/// nothing to send.
#[tokio::test]
async fn a_producer_goes_on_at_once_after_an_idle_pipe() {
    let store = Store::default();
    store.set(|state| state.shut = true);
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(1)).await.unwrap();
    assert!(pipe.poll_flush_unpin(&mut noop()).is_pending());
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    store.set(|state| state.shut = false);
    assert!(pipe.poll_flush_unpin(&mut noop()).is_ready());

    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(
        pipe.poll_ready_unpin(&mut cx).is_pending(),
        "the pipe goes first"
    );
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert!(woken.0.load(Ordering::Relaxed));
    assert!(pipe.poll_ready_unpin(&mut cx).is_ready());
}

/// A producer that gave up does not make the pipe wait again and again.
#[tokio::test]
async fn a_shared_pipe_waits_only_once_for_a_cancelled_push() {
    let store = Store::default();
    store.set(|state| state.shut = true);
    let source = stream::iter(1_000_000..).map(Ok::<_, std::io::Error>);
    let mut producer = shared_pipe!(source, store.clone());
    let mut pipe = producer.clone();
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert!(poll_once(&mut producer.send(Task::new(1))).is_pending());
    store.set(|state| state.shut = false);

    let writes = |store: &Store| store.0.lock().unwrap().writes;
    soon(poll_fn(|cx| {
        assert!(poll_worker(&mut pipe, cx).is_none());
        if writes(&store) > 1 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }))
    .await;
    let before = writes(&store);
    for _ in 0..5 {
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    }
    assert_eq!(writes(&store), before + 5);
}

#[tokio::test]
async fn a_push_without_readiness_stays_apart_from_piped_tasks() {
    let store = Store::default();
    store.set(|state| state.shut = true);
    let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert!(pipe.start_send_unpin(Task::new(2)).is_err(), "not its turn");
    store.set(|state| state.shut = false);
    pipe.flush().await.unwrap();
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    pipe.start_send_unpin(Task::new(3)).unwrap();
    pipe.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 3]);
}

/// A producer that waits for capacity and an idle worker sleep until there is some.
#[tokio::test]
async fn an_idle_shared_pipe_and_a_waiting_producer_do_not_wake_each_other() {
    for ended in [false, true] {
        let store = Store::default();
        let source = stream::empty().chain(if ended {
            stream::empty().left_stream()
        } else {
            no_source().right_stream()
        });
        let mut producer = shared_pipe!(source, store.clone());
        let mut pipe = producer.clone();
        // The source ends while there is room.
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        store.set(|state| state.full = true);
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = polls.clone();
        let worker = tokio::spawn(async move {
            poll_fn(|cx| {
                counted.fetch_add(1, Ordering::Relaxed);
                poll_worker(&mut pipe, cx).map_or(Poll::<()>::Pending, |_| Poll::Ready(()))
            })
            .await;
        });
        let send = tokio::spawn(async move { producer.send(Task::new(1)).await });
        tokio::time::sleep(Duration::from_millis(5)).await;
        // Both run once more.
        store.set(|_| {});
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(polls.load(Ordering::Relaxed) < 40, "{polls:?}");
        store.set(|state| state.full = false);
        soon(send).await.unwrap().unwrap();
        worker.abort();
    }
}

/// A source whose tasks appear one by one.
fn source_by_hand() -> (
    tokio::sync::mpsc::UnboundedSender<u32>,
    impl Stream<Item = Result<u32, std::io::Error>> + Send + Unpin + 'static,
) {
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let source = stream::poll_fn(move |cx| receiver.poll_recv(cx).map(|task| task.map(Ok)));
    (sender, source.chain(stream::pending()))
}

/// The worker finds the failure itself, and the sink fails with the kept task again.
#[tokio::test]
async fn a_worker_reports_no_repeated_failure_of_a_producer() {
    let store = Store::default();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
    });
    let mut producer = shared_pipe!(no_source(), store.clone());
    let mut worker = producer.clone();
    producer.feed(Task::new(1)).await.unwrap();
    for _ in 0..3 {
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
    }
    store.set(|state| state.down = false);
    producer.flush().await.unwrap_err();
    producer.flush().await.unwrap();
    assert_eq!(store.stored(), [1]);
}

/// After a retry that succeeded, a producer has nothing to flush, so it does not
/// wait for the pipe.
#[tokio::test]
async fn a_producer_whose_retry_succeeded_does_not_wait_for_a_pipe() {
    let store = Store::default();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
    });
    let (sender, source) = source_by_hand();
    let mut pipe = source.pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(1)).await.unwrap();
    pipe.flush().await.unwrap_err();
    pipe.flush().await.unwrap_err();
    store.set(|state| state.down = false);
    pipe.flush().await.unwrap();
    assert_eq!(store.stored(), [1]);

    store.set(|state| state.shut = true);
    sender.send(2).unwrap();
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert!(pipe.poll_flush_unpin(&mut noop()).is_ready());
}

#[tokio::test]
async fn a_closing_pipe_wakes_a_waiting_producer() {
    let worker = WorkerContext::new("worker");
    let store = Store::default();
    store.set(|state| state.shut = true);
    let mut producer = shared_pipe!(source_of([1]), store.clone());
    let mut pipe = producer.clone();
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut send = producer.send(Task::new(2));
    let mut cx = Context::from_waker(&waker);
    assert!(send.poll_unpin(&mut cx).is_pending());
    open_silently(&store);
    let closed = Backend::poll_close(&mut pipe, &mut noop(), &worker);
    assert!(matches!(closed, Poll::Ready(Ok(()))));
    assert!(woken.0.load(Ordering::Relaxed));
    soon(send).await.unwrap();
}

#[tokio::test]
async fn a_push_that_was_promised_readiness_is_accepted_while_the_pipe_waits() {
    let store = Store::default();
    store.set(|state| state.shut = true);
    let (sender, source) = source_by_hand();
    let mut pipe = source.pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(1)).await.unwrap();
    poll_fn(|cx| pipe.poll_ready_unpin(cx)).await.unwrap();
    sender.send(2).unwrap();
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    pipe.start_send_unpin(Task::new(3)).unwrap();
}

#[tokio::test]
async fn a_producer_waits_only_briefly_for_an_idle_pipe() {
    let mut shortest = Duration::MAX;
    for _ in 0..5 {
        let store = Store::default();
        store.set(|state| state.shut = true);
        let mut producer = shared_pipe!(source_of([1]), store.clone());
        let mut worker = producer.clone();
        assert!(poll_once(&mut producer.send(Task::new(2))).is_pending());
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
        store.set(|state| state.shut = false);
        producer.flush().await.unwrap();
        // The worker does not come back.
        let start = Instant::now();
        soon(producer.send(Task::new(3))).await.unwrap();
        shortest = shortest.min(start.elapsed());
    }
    assert!(shortest < Duration::from_millis(30), "{shortest:?}");
}

#[tokio::test]
async fn an_idle_pipe_reports_that_closing_its_sink_failed() {
    let store = Store::default();
    store.set(|state| state.close_fails = true);
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    SinkExt::<Task<u32>>::close(&mut pipe).await.unwrap_err();
}

#[test]
fn a_pipe_is_unwind_safe() {
    fn check<T: UnwindSafe + RefUnwindSafe>() {}
    check::<Pipe<VecDequeBackend<u32>, VecDequeBackend<u32>>>();
}

/// The destination remembers one waker, but a worker and a producer wait for it.
#[tokio::test]
async fn a_pipe_wakes_both_its_worker_and_its_producer() {
    for worker_first in [true, false] {
        let store = Store::default();
        store.set(|state| state.shut = true);
        let mut pipe = no_source().pipe_to(queue!(store.clone()));
        pipe.feed(Task::new(1)).await.unwrap();
        let woken = [(), ()].map(|()| Arc::new(Woken::default()));
        for polls_worker in [worker_first, !worker_first] {
            let waker = Waker::from(woken[usize::from(polls_worker)].clone());
            let mut cx = Context::from_waker(&waker);
            if polls_worker {
                assert!(poll_worker(&mut pipe, &mut cx).is_none());
            } else {
                assert!(pipe.poll_flush_unpin(&mut cx).is_pending());
            }
        }
        store.set(|state| state.shut = false);
        assert!(woken.iter().all(|woken| woken.0.load(Ordering::Relaxed)));
    }
}

/// Only a flush makes room in this destination, and nobody else asks for one.
#[tokio::test]
async fn an_idle_shared_pipe_flushes_what_fills_its_destination() {
    for (held_before, ended) in [(true, true), (true, false), (false, true), (false, false)] {
        let mut store = Store::default();
        store.set(|state| state.room = Some(1));
        if held_before {
            poll_fn(|cx| store.poll_ready_unpin(cx)).await.unwrap();
            store.start_send_unpin(Task::new(1)).unwrap();
        }
        let source = if ended {
            stream::empty().left_stream()
        } else {
            no_source().right_stream()
        };
        let mut pipe = source.pipe_to(queue!(store.clone())).shared();
        if !held_before {
            // The sink keeps this task after its producer gave up.
            store.set(|state| {
                state.keeps_failed = true;
                state.down = true;
            });
            let mut producer = pipe.clone();
            producer.feed(Task::new(1)).await.unwrap();
            producer.flush().await.unwrap_err();
            producer.flush().await.unwrap_err();
            store.set(|state| state.down = false);
        }
        let mut producer = pipe.clone();
        let mut send = producer.send(Task::new(2));
        assert!(poll_once(&mut send).is_pending());
        let worker = WorkerContext::new("worker");
        for expected in [1, 2] {
            let next = poll_fn(|cx| {
                let _ = send.poll_unpin(cx);
                pipe.poll_next(cx, &worker)
            });
            assert_eq!(soon(next).await.unwrap().unwrap().args, expected);
        }
    }
}

/// The destination had no room when it was last asked, and keeps the failed task.
#[tokio::test]
async fn a_push_into_a_full_destination_reports_its_failure() {
    let store = Store::default();
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(1)).await.unwrap();
    store.set(|state| {
        state.full = true;
        state.shut = true;
    });
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    store.set(|state| {
        state.full = false;
        state.shut = false;
        state.keeps_failed = true;
        state.fail_next = true;
        state.delay = Some(Duration::from_millis(1));
    });
    soon(pipe.flush()).await.unwrap_err();
    let retries = store.0.lock().unwrap().writing.is_some();
    assert!(!retries, "nobody asked for another write");
    soon(pipe.flush()).await.unwrap();
    assert_eq!(store.stored(), [1]);
}

/// The destination remembers only who polled it last, and its backend nobody.
/// `Shared` would pass wake-ups on as well, so this pipe is not shared.
#[tokio::test]
async fn a_worker_that_polls_a_pipe_passes_the_wake_up_on() {
    for flushes in [true, false] {
        let mut store = Store::default();
        store.start_send_unpin(Task::new(1)).unwrap();
        store.set(|state| {
            state.shut = flushes;
            state.full = !flushes;
        });
        let mut pipe = no_source().pipe_to(backend!(store.clone()));
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        for _ in 0..3 {
            // As a task does that was woken.
            let waits = if flushes {
                pipe.poll_flush_unpin(&mut cx)
            } else {
                pipe.poll_ready_unpin(&mut cx)
            };
            assert!(waits.is_pending());
            woken.0.store(false, Ordering::Relaxed);
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        }
        assert!(!woken.0.load(Ordering::Relaxed), "{flushes}");
        store.set(|state| {
            state.shut = false;
            state.full = false;
        });
        assert!(woken.0.load(Ordering::Relaxed), "{flushes}");
    }
}

/// A flush waits inside the destination, which has no room either.
#[tokio::test]
async fn a_shared_pipe_without_room_wakes_a_producer_that_waits_for_a_flush() {
    let mut store = Store::default();
    store.start_send_unpin(Task::new(1)).unwrap();
    store.set(|state| state.shut = true);
    let mut producer = no_source().pipe_to(backend!(store.clone())).shared();
    let mut worker = producer.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let flush = producer.poll_flush_unpin(&mut Context::from_waker(&waker));
    assert!(flush.is_pending());
    {
        // This wakes nobody.
        let mut state = store.0.lock().unwrap();
        state.shut = false;
        state.full = true;
    }
    assert!(poll_worker(&mut worker, &mut noop()).is_none());
    assert!(woken.0.load(Ordering::Relaxed));
    assert!(producer.poll_flush_unpin(&mut noop()).is_ready());
}

/// The destination waits for a lock with a timer that the next poll drops, also when
/// that poll gets the lock.
#[tokio::test]
async fn users_of_a_shared_pipe_wake_whoever_waits_inside_the_destination() {
    let mut forgotten = Vec::new();
    for case in [
        "flush, idle worker",
        "flush, other producer",
        "readiness, idle worker",
        "readiness, other producer",
        "worker, flush",
        "worker, readiness",
        // The timer for the next flush can wake it as well, but hardly each time.
        "worker behind the producer, readiness",
        "worker behind the producer, readiness",
        "worker behind the producer, readiness",
        "worker behind the producer, readiness",
        "worker behind the producer, readiness",
    ] {
        let sink: Box<dyn Sink<_, Error = MemoryStorageError> + Send + Sync + Unpin> =
            Box::new(Store::default());
        let sink = Arc::new(futures_util::lock::Mutex::new(sink));
        let storage =
            MemoryStorage::new_with(MemorySink::new(sink.clone()), stream::pending().boxed());
        let (sender, source) = source_by_hand();
        let mut producer =
            PipeExt::<_, u32>::pipe_to(source, storage.with_codec(Identity)).shared();
        let mut worker = producer.clone();
        let mut other = producer.clone();
        assert!(poll_worker(&mut worker, &mut noop()).is_none());

        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        let locked = sink.try_lock().unwrap();
        if case.starts_with("flush") {
            assert!(producer.poll_flush_unpin(&mut cx).is_pending());
        } else if case.starts_with("readiness") {
            assert!(producer.poll_ready_unpin(&mut cx).is_pending());
        } else {
            if case.starts_with("worker behind") {
                assert!(other.poll_ready_unpin(&mut noop()).is_pending());
            }
            sender.send(1).unwrap();
            assert!(poll_worker(&mut worker, &mut cx).is_none());
        }
        // This wakes nobody.
        drop(locked);
        match case {
            "flush, idle worker" | "readiness, idle worker" => {
                assert!(poll_worker(&mut worker, &mut noop()).is_none());
            }
            "worker, readiness" => {
                // It leaves the room to the worker, and tells it at once.
                assert!(other.poll_ready_unpin(&mut noop()).is_pending());
                assert!(woken.0.load(Ordering::Relaxed));
            }
            "worker behind the producer, readiness" => {
                assert!(other.poll_ready_unpin(&mut noop()).is_ready());
            }
            _ => assert!(other.poll_flush_unpin(&mut noop()).is_ready()),
        }
        // One case needs a timer. It can be late on a busy machine, and so are these steps.
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if !woken.0.load(Ordering::Relaxed) {
            forgotten.push(case);
        }
    }
    assert_eq!(forgotten, [""; 0]);
}

/// The destination has room when a producer asks, which then sends nothing or leaves the
/// room to the pipe. It owes the pipe no wake-up after that, and no timer goes on.
#[tokio::test]
async fn a_pipe_learns_of_room_that_a_producer_does_not_use() {
    for producer_first in [true, false] {
        let store = Store::default();
        store.set(|state| state.full = true);
        let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        if producer_first {
            assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        }
        loop {
            assert!(poll_worker(&mut pipe, &mut cx).is_none());
            tokio::time::sleep(Duration::from_millis(5)).await;
            if !woken.0.swap(false, Ordering::Relaxed) {
                break;
            }
        }

        // This wakes nobody.
        store.0.lock().unwrap().full = false;
        let answer = pipe.poll_ready_unpin(&mut noop());
        assert_eq!(answer.is_ready(), producer_first);
        assert!(woken.0.load(Ordering::Relaxed), "{producer_first}");
        soon(async {
            while store.stored().is_empty() {
                while !woken.0.swap(false, Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                assert!(poll_worker(&mut pipe, &mut cx).is_none());
            }
        })
        .await;
        assert_eq!(store.stored(), [1]);
    }
}

/// Nothing but the flush of the pipe changes this destination, so nobody else
/// wakes the worker.
#[tokio::test]
async fn a_pipe_goes_on_when_its_flush_made_room() {
    for fails in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.needs_flush = true;
            state.not_ready = fails;
        });
        let mut pipe = source_of([1]).pipe_to(queue!(store));
        let worker = WorkerContext::new("worker");
        let next = soon(poll_fn(|cx| pipe.poll_next(cx, &worker))).await;
        assert_eq!(next.unwrap().is_err(), fails);
    }
}

/// A flush must not take back readiness that the pipe or a producer could use.
#[tokio::test]
async fn a_shared_pipe_and_its_producers_use_readiness_that_takes_two_polls() {
    for (ended, undoes_steps) in [(false, false), (false, true), (true, false), (true, true)] {
        let store = Store::default();
        store.set(|state| {
            state.two_steps = true;
            state.undoes_steps = undoes_steps;
        });
        let source = source_of([1, 2, 3]).take(if ended { 3 } else { usize::MAX });
        let mut producer = shared_pipe!(source, store.clone());
        let mut pipe = producer.clone();
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = polls.clone();
        let worker = tokio::spawn(poll_fn(move |cx| {
            counted.fetch_add(1, Ordering::Relaxed);
            assert!(poll_worker(&mut pipe, cx).is_none());
            Poll::<()>::Pending
        }));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(store.stored(), [1, 2, 3], "{ended}");
        if ended {
            for task in 4..20 {
                soon(producer.send(Task::new(task))).await.unwrap();
            }
            assert_eq!(store.stored(), (1..20).collect::<Vec<_>>());
        }
        // Nobody has anything to do any more.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let before = polls.load(Ordering::Relaxed);
        store.set(|_| {});
        tokio::time::sleep(Duration::from_millis(50)).await;
        let after = polls.load(Ordering::Relaxed);
        assert!(after - before < 10, "{ended}: {before} {after}");
        worker.abort();
    }
}

/// The pipe has no task, so it must not keep taking the readiness of the producer.
#[tokio::test]
async fn an_idle_pipe_leaves_a_producer_the_readiness_that_takes_two_polls() {
    macro_rules! all_sent {
        ($store:expr, $pipe:expr, $producer:expr) => {
            let (pipe, producer) = ($pipe, $producer);
            let worker = tokio::spawn(poll_fn(move |cx| {
                assert!(poll_worker(&mut *pipe.lock().unwrap(), cx).is_none());
                Poll::<()>::Pending
            }));
            for task in 0..20 {
                let ready = poll_fn(|cx| producer.lock().unwrap().poll_ready_unpin(cx));
                soon(ready).await.unwrap();
                let sent = producer.lock().unwrap().start_send_unpin(Task::new(task));
                sent.unwrap();
                let flushed = poll_fn(|cx| producer.lock().unwrap().poll_flush_unpin(cx));
                soon(flushed).await.unwrap();
            }
            assert_eq!($store.stored(), (0..20).collect::<Vec<_>>());
            worker.abort();
        };
    }
    for case in 0..4 {
        let [ended, undoes_steps] = [1, 2].map(|bit| case & bit != 0);
        let source = || no_source().take(if ended { 0 } else { 1 });
        let store = || {
            let store = Store::default();
            store.set(|state| {
                state.two_steps = true;
                state.undoes_steps = undoes_steps;
            });
            store
        };
        // Two tasks use one pipe.
        let db = store();
        let pipe = Arc::new(Mutex::new(source().pipe_to(backend!(db.clone()))));
        all_sent!(db, pipe.clone(), pipe);
        // Each has a handle of it.
        let db = store();
        let pipe = shared_pipe!(source(), db.clone());
        all_sent!(
            db,
            Arc::new(Mutex::new(pipe.clone())),
            Arc::new(Mutex::new(pipe))
        );
    }
}

/// The first request for room wakes the pipe, which has no task to send. The
/// destination can hold a failed task of a producer.
#[tokio::test]
async fn an_idle_pipe_rests_when_readiness_takes_two_polls() {
    for failed in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.two_steps = true;
            state.keeps_failed = true;
            state.down = true;
        });
        let mut pipe = no_source().pipe_to(backend!(store.clone()));
        if failed {
            pipe.send(Task::new(1)).await.unwrap_err();
        }
        let woken = Arc::new(Woken(AtomicBool::new(true)));
        let waker = Waker::from(woken.clone());
        let mut polls = 0;
        while woken.0.swap(false, Ordering::Relaxed) {
            polls += 1;
            assert!(polls < 10, "{failed}");
            assert!(poll_worker(&mut pipe, &mut Context::from_waker(&waker)).is_none());
        }
    }
}

/// Nested pipes whose sources are idle must also rest when the destination takes two
/// polls to become ready, and must still deliver tasks sent later on either source.
#[tokio::test]
async fn an_idle_nested_pipe_rests_when_readiness_takes_two_polls() {
    async fn check<B: Backend<Error: Debug>>(
        store: Store,
        mut pipe: B,
        tx1: futures_channel::mpsc::UnboundedSender<Result<u32, Infallible>>,
        tx2: futures_channel::mpsc::UnboundedSender<Result<u32, Infallible>>,
        label: &str,
    ) {
        let notify = Arc::new(Notify::default());
        let waker = futures_util::task::waker(notify.clone());
        let worker = WorkerContext::new("worker");
        let mut polls = 0usize;

        // Idle period: must rest instead of spinning on the two-step readiness sink.
        let idle = async {
            loop {
                polls += 1;
                assert!(polls < 20, "{label} spun for {polls} polls while idle");
                let _ = Backend::poll_ready(&mut pipe, &mut Context::from_waker(&waker), &worker);
                let _ = pipe.poll_next(&mut Context::from_waker(&waker), &worker);
                notify.0.notified().await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_millis(150), idle).await;
        assert!(polls < 20, "{label} spun for {polls} polls while idle");

        // Tasks arriving later on either source must still be moved and flushed promptly.
        async fn wait_for<B: Backend<Error: Debug>>(
            pipe: &mut B,
            store: &Store,
            notify: &Notify,
            waker: &Waker,
            worker: &WorkerContext,
            expected: &[u32],
            label: &str,
        ) {
            let mut extra_polls = 0usize;
            loop {
                extra_polls += 1;
                assert!(
                    extra_polls < 50,
                    "{label} spun for {extra_polls} polls waiting for {expected:?}"
                );
                let _ = Backend::poll_ready(pipe, &mut Context::from_waker(waker), worker);
                let _ = pipe.poll_next(&mut Context::from_waker(waker), worker);
                if store.stored() == expected {
                    break;
                }
                notify.0.notified().await;
            }
        }

        tx2.unbounded_send(Ok(202)).unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            wait_for(&mut pipe, &store, &notify, &waker, &worker, &[202], label),
        )
        .await
        .expect("S2 task was not delivered promptly");

        tx1.unbounded_send(Ok(101)).unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            wait_for(
                &mut pipe,
                &store,
                &notify,
                &waker,
                &worker,
                &[202, 101],
                label,
            ),
        )
        .await
        .expect("S1 task was not delivered promptly");
    }

    for shared_outer in [false, true] {
        let store = Store::default();
        store.set(|state| state.two_steps = true);
        let (tx1, rx1) = futures_channel::mpsc::unbounded::<Result<u32, Infallible>>();
        let (tx2, rx2) = futures_channel::mpsc::unbounded::<Result<u32, Infallible>>();
        let inner = rx2.pipe_to(backend!(store.clone()));
        let outer = rx1.pipe_to(inner);
        if shared_outer {
            check(store, outer.shared(), tx1, tx2, "shared nested pipe").await;
        } else {
            check(store, outer, tx1, tx2, "nested pipe").await;
        }
    }
}

/// The destination accepts one task between two flushes.
#[tokio::test]
async fn a_pipe_and_a_producer_flush_a_destination_whenever_it_gets_full() {
    let store = Store::default();
    store.set(|state| state.one_by_one = true);
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    for task in 1..=3 {
        soon(pipe.feed(Task::new(task))).await.unwrap();
    }
    assert_eq!(store.stored(), [1, 2]);

    // Others may use the destination without the pipe.
    let mut store = Store::default();
    store.set(|state| state.one_by_one = true);
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    for task in 1..=3 {
        store.start_send_unpin(Task::new(task)).unwrap();
        for _ in 0..3 {
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        }
        assert_eq!(store.stored(), (1..=task).collect::<Vec<_>>());
    }
}

/// Fails the write of what the last failed flush left behind, which happens once.
fn fail_leftover(store: &Store, producer: &mut (impl Sink<Task<u32>> + Unpin)) {
    store.set(|state| state.fail_next = true);
    assert!(producer.poll_ready_unpin(&mut noop()).is_ready());
    assert!(!store.0.lock().unwrap().fail_next);
}

/// The destination wakes whoever asks, but only a flush makes room.
#[tokio::test]
async fn a_pipe_and_a_producer_flush_a_destination_that_always_wakes_them() {
    for producer in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.two_steps = true;
            state.needs_flush = true;
        });
        let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
        for _ in 0..3 {
            if producer {
                let _ = pipe.poll_ready_unpin(&mut noop());
                tokio::time::sleep(Duration::from_millis(300)).await;
            } else {
                assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            }
        }
        assert!(!store.0.lock().unwrap().needs_flush, "{producer}");
    }
}

/// The failed task of a producer is written when somebody needs room. A later error is
/// not its own any more.
#[tokio::test]
async fn making_room_settles_the_failed_tasks_of_a_producer() {
    for worker in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.keeps_failed = true;
            state.fail_next = true;
        });
        let mut pipe = source_of([2]).pipe_to(backend!(store.clone()));
        pipe.send(Task::new(1)).await.unwrap_err();
        fail_leftover(&store, &mut pipe);
        store.set(|state| state.needs_flush = true);
        if worker {
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            store.0.lock().unwrap().down = true;
            pipe.flush().await.unwrap();
        } else {
            assert!(ask_for_room(&mut pipe).await.is_pending());
        }
        assert_eq!(store.stored(), [1]);

        store.set(|state| state.down = true);
        assert!(poll_worker(&mut pipe, &mut noop()).is_some());
        fail_leftover(&store, &mut pipe);
        pipe.flush().await.unwrap();
    }
}

/// The destination wakes whoever needs room while it is flushed, and only the flush
/// after that makes room. The pipe cannot tell this from a sink that wakes it with every
/// flush, such as `Shared`.
#[tokio::test]
async fn a_wake_up_during_a_flush_for_room_is_not_lost() {
    let store = Store::default();
    let mut pipe = source_of([1, 2, 3, 4]).pipe_to(backend!(store.clone()));
    store.set(|state| state.one_by_one = true);
    for skips in [0, 1, 0, 2, 1, 3] {
        store.set(|state| {
            state.needs_flush = true;
            state.skips_flushes = skips;
        });
        soon(poll_fn(|cx| pipe.poll_ready_unpin(cx))).await.unwrap();
    }
    for (task, skips) in [(1, 1), (2, 0), (3, 1), (4, 3)] {
        store.0.lock().unwrap().skips_flushes = skips;
        soon(poll_fn(|cx| {
            assert!(poll_worker(&mut pipe, cx).is_none());
            if store.stored().contains(&task) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
        .await;
    }
}

/// Another user of the destination can get the wake-up that was meant for the pipe, for
/// example a management operation that is polled last.
#[tokio::test]
async fn whoever_needs_room_finds_it_without_a_wake_up() {
    for producer in [false, true] {
        for flush_makes_room in [false, true] {
            let store = Store::default();
            store.set(|state| {
                state.needs_flush = true;
                state.skips_flushes = usize::MAX;
            });
            let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
            let mut polls = 0;
            soon(poll_fn(|cx| {
                polls += 1;
                if polls == 5 {
                    let mut state = store.0.lock().unwrap();
                    state.skips_flushes = 0;
                    state.needs_flush = flush_makes_room;
                    state.waker = None;
                }
                if producer {
                    return pipe.poll_ready_unpin(cx).map(Result::unwrap);
                }
                assert!(poll_worker(&mut pipe, cx).is_none());
                if store.stored() == [1] {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
            .await;
        }
    }
}

/// `Shared` wakes the other pipes with every flush. If those flushed at once each time,
/// they would keep a thread busy as long as the destination is full.
#[tokio::test]
async fn pipes_rest_when_their_shared_destination_stays_full() {
    let store = Store::default();
    store.set(|state| state.full = true);
    let destination = backend!(store.clone()).shared();
    let polls = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let mut pipe = source_of([1]).pipe_to(destination.clone()).shared();
        for _ in 0..2 {
            let (mut producer, polls) = (pipe.clone(), polls.clone());
            tasks.push(tokio::spawn(poll_fn(move |cx| {
                polls.fetch_add(1, Ordering::Relaxed);
                producer.poll_ready_unpin(cx).map(Result::unwrap)
            })));
        }
        let polls = polls.clone();
        tasks.push(tokio::spawn(poll_fn(move |cx| {
            polls.fetch_add(1, Ordering::Relaxed);
            assert!(poll_worker(&mut pipe, cx).is_none());
            Poll::Pending
        })));
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    let before = polls.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(400)).await;
    let after = polls.load(Ordering::Relaxed);
    assert!(after - before < 1000, "{before} {after}");
    store.set(|state| state.full = false);
    soon(async {
        while store.stored() != [1; 4] {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    for task in tasks {
        task.abort();
    }
}

/// The destination was full for long, and wakes nobody but when a flush can make room.
#[tokio::test]
async fn a_wake_up_after_a_long_time_leads_to_a_flush_at_once() {
    let store = Store::default();
    store.set(|state| {
        state.needs_flush = true;
        state.skips_flushes = usize::MAX;
    });
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    let ready = poll_fn(|cx| pipe.poll_ready_unpin(cx));
    let waited = tokio::time::timeout(Duration::from_millis(1100), ready).await;
    assert!(waited.is_err());
    let mut ready = tokio::spawn(poll_fn(move |cx| pipe.poll_ready_unpin(cx)));
    // It waits again, and nothing has woken it.
    let waited = tokio::time::timeout(Duration::from_millis(20), &mut ready).await;
    assert!(waited.is_err());
    store.set(|state| state.skips_flushes = 0);
    let started = std::time::Instant::now();
    soon(ready).await.unwrap().unwrap();
    let waited = started.elapsed();
    assert!(waited < Duration::from_millis(50), "{waited:?}");
}

/// The time between two flushes has grown to its longest.
#[tokio::test]
async fn whoever_waited_long_for_room_does_not_wait_much_longer() {
    let store = Store::default();
    store.set(|state| {
        state.needs_flush = true;
        state.skips_flushes = usize::MAX;
    });
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    let ready = poll_fn(|cx| pipe.poll_ready_unpin(cx));
    let waited = tokio::time::timeout(Duration::from_millis(1200), ready).await;
    assert!(waited.is_err());
    // The destination wakes it, again and again. That time does not pass between two
    // polls of one flush.
    store.set(|state| {
        state.skips_flushes = 0;
        state.flush_polls = 50;
    });
    let started = std::time::Instant::now();
    let ready = async {
        soon(poll_fn(|cx| pipe.poll_ready_unpin(cx))).await.unwrap();
        started.elapsed()
    };
    let wake_ups = async {
        for _ in 0..70 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            store.set(|_| ());
        }
    };
    let (waited, ()) = futures_util::join!(ready, wake_ups);
    assert!(waited < Duration::from_millis(600), "{waited:?}");
    // It starts again.
    let started = std::time::Instant::now();
    for _ in 0..10 {
        store.set(|state| {
            state.needs_flush = true;
            state.skips_flushes = 1;
        });
        soon(poll_fn(|cx| pipe.poll_ready_unpin(cx))).await.unwrap();
    }
    let waited = started.elapsed();
    assert!(waited < Duration::from_secs(2), "{waited:?}");
}

type Tasks = Pin<Box<dyn Stream<Item = Result<u32, std::io::Error>> + Send>>;

/// A source without tasks for now, one that has ended, and one that always has a task.
const SOURCES: [(&str, fn() -> Tasks); 3] = [
    ("idle", || Box::pin(stream::pending())),
    ("ended", || Box::pin(stream::empty())),
    ("endless", || Box::pin(stream::iter((0..).map(Ok)))),
];

/// The pipe finds room and leaves it to a producer that does not come. Meanwhile somebody
/// else locks the destination, which breaks its promise of readiness.
#[tokio::test]
async fn a_pipe_that_gave_way_loses_no_task() {
    let store = Store::default();
    let sink: Box<dyn Sink<_, Error = MemoryStorageError> + Send + Sync + Unpin> =
        Box::new(store.clone());
    let sink = Arc::new(AsyncMutex::new(sink));
    let storage = MemoryStorage::new_with(MemorySink::new(sink.clone()), stream::pending().boxed());
    let mut pipe = source_of([1]).pipe_to(storage.with_codec(Identity));
    let locked = sink.try_lock().unwrap();
    let ready: Poll<Result<(), _>> = pipe.poll_ready_unpin(&mut noop());
    assert!(ready.is_pending());
    drop(locked);
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert_eq!(store.stored(), [0; 0], "it gives way");
    let locked = sink.try_lock().unwrap();
    for _ in 0..10 {
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    drop(locked);
    soon(async {
        while store.stored().is_empty() {
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}

/// A source that wakes nobody when it gets a task.
fn quiet_source() -> (
    std::sync::mpsc::Sender<u32>,
    impl Stream<Item = Result<u32, std::io::Error>> + Send + Unpin + 'static,
) {
    let (sender, receiver) = std::sync::mpsc::channel();
    let receiver = Mutex::new(receiver);
    let source = stream::poll_fn(move |_| match receiver.lock().unwrap().try_recv() {
        Ok(task) => Poll::Ready(Some(Ok(task))),
        Err(_) => Poll::Pending,
    });
    (sender, source)
}

/// The pipe got a task from its source and has not asked for the next one yet, so it needs
/// room like the producer.
#[tokio::test]
async fn a_pipe_that_got_a_task_waits_in_line_for_the_next_one() {
    let store = Store::default();
    let (sender, source) = quiet_source();
    let mut pipe = source.pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    store.set(|state| state.room = Some(1));
    sender.send(1).unwrap();
    sender.send(2).unwrap();
    for _ in 0..2 {
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    }
    assert_eq!(store.stored(), [1]);
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    store.set(|state| state.room = Some(2));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert_eq!(store.stored(), [1, 2]);
}

/// The source was last asked for another worker, which is gone. Meanwhile a producer waits
/// that does not come back.
#[tokio::test]
async fn a_source_wakes_the_worker_that_polls_the_pipe_now() {
    let store = Store::default();
    let (sender, source) = source_by_hand();
    let mut pipe = source.pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    store.set(|state| state.full = true);
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    store.set(|state| state.full = false);
    let worker = tokio::spawn(poll_fn(move |cx| {
        assert!(poll_worker(&mut pipe, cx).is_none());
        Poll::<()>::Pending
    }));
    tokio::time::sleep(Duration::from_millis(20)).await;
    sender.send(1).unwrap();
    soon(async {
        while store.stored().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    worker.abort();
}

/// The source keeps only one waker, and a worker also asks it whether it is ready. It gets a
/// task before the pipe has stopped waiting for a producer that gave up.
#[tokio::test]
async fn a_pipe_notices_every_wake_up_of_its_source() {
    for visited in [false, true] {
        let store = Store::default();
        let mut source = VecDequeBackend::<u32>::new();
        let mut pipe = BackendExt::pipe_to(source.clone(), backend!(store.clone()));
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(poll_worker(&mut pipe, &mut cx).is_none());
        store.set(|state| state.full = true);
        assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        if visited {
            // Another worker polls the pipe once.
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        } else {
            assert!(poll_worker(&mut pipe, &mut cx).is_none());
        }
        source.start_send_unpin(Task::new(1)).unwrap();
        store.set(|state| state.full = false);
        woken.0.store(true, Ordering::Relaxed);
        for _ in 0..50 {
            if woken.0.swap(false, Ordering::Relaxed) {
                assert!(poll_worker(&mut pipe, &mut cx).is_none());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(store.stored(), [1], "another worker came by: {visited}");
    }
}

/// The pipe leaves the room to a producer that has given up. Nobody else wakes the worker.
#[tokio::test]
async fn a_pipe_looks_for_tasks_soon_after_a_producer_gave_up() {
    let store = Store::default();
    let (sender, source) = quiet_source();
    let mut pipe = source.pipe_to(backend!(store.clone()));
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(poll_worker(&mut pipe, &mut cx).is_none());
    store.set(|state| state.full = true);
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    tokio::time::sleep(Duration::from_millis(300)).await;
    store.set(|state| state.full = false);
    sender.send(1).unwrap();
    woken.0.store(false, Ordering::Relaxed);
    assert!(poll_worker(&mut pipe, &mut cx).is_none());
    assert_eq!(store.stored(), [0; 0]);
    let started = Instant::now();
    while store.stored().is_empty() {
        let waited = started.elapsed();
        assert!(waited < Duration::from_millis(200), "it wakes itself soon");
        tokio::time::sleep(Duration::from_millis(1)).await;
        if woken.0.swap(false, Ordering::Relaxed) {
            assert!(poll_worker(&mut pipe, &mut cx).is_none());
        }
    }
}

/// The source wakes nobody, but somebody tells the worker to look for tasks. The pipe still
/// waits for a producer that gave up, or for one that sends all the time.
#[tokio::test]
async fn a_worker_told_to_look_for_tasks_finds_them() {
    for busy in [false, true] {
        let store = Store::default();
        let (sender, source) = quiet_source();
        let mut pipe = source.pipe_to(backend!(store.clone())).shared();
        let mut producer = pipe.clone();
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        store.set(|state| state.full = true);
        assert!(producer.poll_ready_unpin(&mut noop()).is_pending());
        let look = Arc::new(tokio::sync::Notify::new());
        let told = look.clone();
        let worker = tokio::spawn(async move {
            loop {
                let work = poll_fn(|cx| {
                    assert!(poll_worker(&mut pipe, cx).is_none());
                    Poll::<()>::Pending
                });
                tokio::select! {
                    biased;
                    () = work => {}
                    () = told.notified() => {}
                }
            }
        });
        let producers = [(), ()].map(|()| {
            let mut producer = producer.clone();
            tokio::spawn(async move {
                if busy {
                    loop {
                        producer.send(Task::new(7)).await.unwrap();
                    }
                }
            })
        });
        tokio::task::yield_now().await;
        store.set(|state| {
            state.full = false;
            state.delay = Some(Duration::from_millis(1));
        });
        sender.send(1).unwrap();
        look.notify_one();
        let stored = async {
            while !store.stored().contains(&1) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let stored = tokio::time::timeout(Duration::from_secs(3), stored).await;
        worker.abort();
        producers.iter().for_each(|producer| producer.abort());
        assert!(stored.is_ok(), "busy producers: {busy}");
    }
}

/// The source keeps only one waker, and its tasks do not wait until no producer needs the
/// destination.
#[tokio::test]
async fn a_source_gets_its_turns_beside_busy_producers() {
    let store = Store::default();
    store.set(|state| state.delay = Some(Duration::from_millis(1)));
    let mut source = VecDequeBackend::<u32>::new();
    let mut pipe = BackendExt::pipe_to(source.clone(), backend!(store.clone())).shared();
    let producers = [(), (), ()].map(|()| {
        let mut producer = pipe.clone();
        tokio::spawn(async move {
            loop {
                producer.send(Task::new(7)).await.unwrap();
            }
        })
    });
    let worker = tokio::spawn(poll_fn(move |cx| {
        assert!(poll_worker(&mut pipe, cx).is_none());
        Poll::<()>::Pending
    }));
    let piped = async {
        for task in 100..110 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            source.start_send_unpin(Task::new(task)).unwrap();
            while !store.stored().contains(&task) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    };
    let piped = tokio::time::timeout(Duration::from_secs(3), piped).await;
    worker.abort();
    producers.iter().for_each(|producer| producer.abort());
    assert!(piped.is_ok(), "{:?}", store.stored().iter().max());
}

/// The producer waited for room, or for the pipe to finish a write.
#[tokio::test]
async fn an_idle_pipe_rests_after_a_producer_gave_up() {
    for full in [false, true] {
        let store = Store::default();
        store.set(|state| state.shut = !full);
        let mut pipe = source_of([1]).pipe_to(backend!(store.clone())).shared();
        let mut producer = pipe.clone();
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        store.set(|state| state.full = full);
        assert!(producer.poll_ready_unpin(&mut noop()).is_pending());
        store.set(|state| {
            state.full = false;
            state.shut = false;
        });
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = polls.clone();
        let worker = tokio::spawn(poll_fn(move |cx| {
            counted.fetch_add(1, Ordering::Relaxed);
            assert!(poll_worker(&mut pipe, cx).is_none());
            Poll::<()>::Pending
        }));
        tokio::time::sleep(Duration::from_millis(50)).await;
        worker.abort();
        assert!(polls.load(Ordering::Relaxed) < 20, "{full}: {polls:?}");
    }
}

/// The pipe waited first, but finds out that its source has ended. Its flush takes a while.
#[tokio::test]
async fn an_ended_pipe_leaves_the_line_before_its_flush_is_over() {
    let store = Store::default();
    store.set(|state| state.full = true);
    let source = stream::empty::<Result<u32, std::io::Error>>();
    let mut pipe = source.pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    store.set(|state| {
        state.full = false;
        state.flush_polls = 10;
    });
    for _ in 0..2 {
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    }
    assert!(pipe.poll_ready_unpin(&mut noop()).is_ready());
}

/// A producer waits as well, but could not use the room before the pipe has flushed.
#[tokio::test]
async fn a_pipe_that_has_sent_a_task_does_not_give_way() {
    let store = Store::default();
    store.set(|state| state.full = true);
    let mut pipe = source_of([1, 2]).pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    store.set(|state| state.full = false);
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert_eq!(store.stored(), [1, 2]);
}

#[tokio::test]
async fn a_pipe_that_gave_way_is_next() {
    let store = Store::default();
    store.set(|state| state.full = true);
    let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    store.set(|state| state.full = false);
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert!(pipe.poll_ready_unpin(&mut noop()).is_ready());
    pipe.start_send_unpin(Task::new(7)).unwrap();
    assert!(pipe.poll_flush_unpin(&mut noop()).is_ready());
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert_eq!(store.stored(), [7, 1]);
}

/// The time for which a producer gives way does not run on while producers do other things.
#[tokio::test]
async fn a_producer_gives_way_again_after_a_flush() {
    let store = Store::default();
    store.set(|state| state.full = true);
    let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    store.set(|state| state.full = false);
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    assert!(pipe.poll_flush_unpin(&mut noop()).is_ready());
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert_eq!(store.stored(), [1]);
}

/// The destination may keep the room it has found for the pipe. A worker that runs a task
/// would not come back for it. Once the pipe has stopped waiting for the producer, a slow
/// flush does not keep tasks from the worker.
#[tokio::test]
async fn a_pipe_that_gives_way_has_no_task_for_the_worker() {
    for flush_polls in [0, 5] {
        let store = Store::default();
        store.set(|state| {
            state.full = true;
            state.stored.push(9);
        });
        let mut pipe = source_of([1]).pipe_to(queue!(store.clone()));
        assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        store.set(|state| state.full = false);
        let worker = WorkerContext::new("worker");
        assert!(pipe.poll_next(&mut noop(), &worker).is_pending());
        store.set(|state| state.flush_polls = flush_polls);
        // It waits for about 1 ms, but the timer can be late on a busy machine.
        tokio::time::sleep(Duration::from_millis(300)).await;
        match pipe.poll_next(&mut noop(), &worker) {
            Poll::Ready(Some(Ok(task))) => assert_eq!(task.args, 9),
            other => panic!("{other:?}"),
        }
    }
}

/// The pipe does not ask a source without tasks again while a producer needs the
/// destination. But that producer may have given up, and the source may wake nobody.
#[tokio::test]
async fn a_pipe_finds_the_task_of_a_source_that_does_not_wake_it() {
    for full in [false, true] {
        let store = Store::default();
        store.set(|state| state.needs_event = true);
        let (sender, source) = quiet_source();
        let mut pipe = source.pipe_to(backend!(store.clone()));
        let work = async {
            while store.stored().is_empty() {
                // The worker also has other reasons to look for tasks.
                assert!(poll_worker(&mut pipe, &mut noop()).is_none());
                tokio::time::sleep(Duration::from_millis(1)).await;
                store.event();
            }
        };
        let idle = tokio::time::timeout(Duration::from_millis(30), work).await;
        assert!(idle.is_err());
        // After the flush for room, it waits for the next event.
        for _ in 0..2 {
            assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        }
        if !full {
            store.event();
        }
        sender.send(7).unwrap();
        soon(async {
            while store.stored().is_empty() {
                assert!(poll_worker(&mut pipe, &mut noop()).is_none());
                tokio::time::sleep(Duration::from_millis(1)).await;
                store.event();
            }
        })
        .await;
        assert_eq!(store.stored(), [7]);
    }
}

/// The producer waits for readiness, and the pipe is polled first when it is there. A flush
/// would take it back.
#[tokio::test]
async fn a_pipe_leaves_the_readiness_to_a_producer_that_waited_longer() {
    let leaves_it = |source: fn() -> Tasks, was_asked: bool| {
        let store = Store::default();
        let mut pipe = PipeExt::<_, u32>::pipe_to(source(), backend!(store.clone())).shared();
        let mut producer = pipe.clone();
        if was_asked {
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        }
        store.set(|state| {
            state.needs_event = true;
            state.undoes_steps = true;
        });
        // The first time, each of them also tries whether a flush makes room.
        assert!(producer.poll_ready_unpin(&mut noop()).is_pending());
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        assert!(producer.poll_ready_unpin(&mut noop()).is_pending());
        store.event();
        for _ in 0..2 {
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            // The producer runs in another thread and needs some time.
            std::thread::sleep(Duration::from_micros(300));
        }
        producer.poll_ready_unpin(&mut noop()).is_ready()
    };
    for (name, source) in SOURCES {
        // A pipe that has just sent its own tasks lets the producer go first anyway.
        for was_asked in [false, true]
            .into_iter()
            .filter(|asked| !asked || name != "endless")
        {
            // If this takes more than 1 ms, the time for another flush can be over.
            let left = (0..20).any(|_| leaves_it(source, was_asked));
            assert!(left, "{name}, asked before: {was_asked}");
        }
    }
}

/// The destination wakes both sides when it is ready, and every flush makes it start again.
/// The readiness must not always go to the pipe, above all if that has no task for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipe_leaves_a_producer_readiness_that_takes_long() {
    let cases = SOURCES.iter().flat_map(|source| [(source, 1), (source, 4)]);
    let runs = cases.map(|((name, source), step_times)| async move {
        let store = Store::default();
        store.set(|state| {
            state.step_times = step_times;
            state.step_time = Some(Duration::from_millis(20) / step_times as u32);
            state.undoes_steps = true;
        });
        let mut pipe = PipeExt::<_, u32>::pipe_to(source(), backend!(store.clone())).shared();
        let mut producer = pipe.clone();
        let worker = tokio::spawn(poll_fn(move |cx| {
            assert!(poll_worker(&mut pipe, cx).is_none());
            Poll::<()>::Pending
        }));
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        let sending = tokio::spawn(async move {
            for _ in 0..8 {
                producer.send(Task::new(u32::MAX)).await.unwrap();
                counter.fetch_add(1, Ordering::Relaxed);
            }
        });
        let done = tokio::time::timeout(Duration::from_secs(10), sending).await;
        worker.abort();
        (done.is_err()).then(|| (*name, step_times, sent.load(Ordering::Relaxed)))
    });
    let stuck = futures_util::future::join_all(runs).await;
    let stuck: Vec<_> = stuck.into_iter().flatten().collect();
    assert!(stuck.is_empty(), "sent only: {stuck:?}");
}

/// A flush drops what the destination has done to get ready. That takes longer than the pipe
/// lets a worker wait after a wake-up, but there is none before it is ready.
#[tokio::test]
async fn a_producer_gets_readiness_that_takes_longer_beside_a_worker() {
    let store = Store::default();
    store.set(|state| {
        state.step_times = 1;
        state.step_time = Some(Duration::from_millis(1200));
        state.undoes_steps = true;
    });
    let mut pipe = no_source().pipe_to(backend!(store.clone())).shared();
    let mut producer = pipe.clone();
    let worker = tokio::spawn(poll_fn(move |cx| {
        assert!(poll_worker(&mut pipe, cx).is_none());
        Poll::<()>::Pending
    }));
    let sent = tokio::time::timeout(Duration::from_secs(10), producer.send(Task::new(1))).await;
    worker.abort();
    assert!(matches!(sent, Ok(Ok(()))), "{sent:?}");
}

/// The destination wakes it all the time, but only the last of several flushes makes room.
#[tokio::test]
async fn wake_ups_do_not_put_a_flush_off() {
    let store = Store::default();
    store.set(|state| {
        state.needs_flush = true;
        state.skips_flushes = 12;
    });
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    let ready = soon(poll_fn(|cx| pipe.poll_ready_unpin(cx)));
    let wake_ups = async {
        loop {
            tokio::time::sleep(Duration::from_millis(5)).await;
            store.set(|_| ());
        }
    };
    tokio::select! {
        ready = ready => ready.unwrap(),
        () = wake_ups => {}
    }
}

/// Whoever asks first gets no readiness yet, and the other side must not take it, nor
/// make the destination start again.
#[tokio::test]
async fn both_sides_send_when_readiness_takes_two_polls() {
    for producers in [1, 2] {
        let store = Store::default();
        store.set(|state| {
            state.two_steps = true;
            state.undoes_steps = true;
            state.delay = Some(Duration::from_millis(1));
        });
        let mut pipe = stream::iter((0..).map(Ok::<u32, std::io::Error>))
            .pipe_to(backend!(store.clone()))
            .shared();
        let sent = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..producers {
            let (mut producer, sent) = (pipe.clone(), sent.clone());
            tasks.push(tokio::spawn(async move {
                loop {
                    producer.send(Task::new(u32::MAX)).await.unwrap();
                    sent.fetch_add(1, Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
            }));
        }
        tasks.push(tokio::spawn(poll_fn(move |cx| {
            assert!(poll_worker(&mut pipe, cx).is_none());
            Poll::Pending
        })));
        let counts = || {
            let sent = sent.load(Ordering::Relaxed);
            (sent, store.stored().len() - sent)
        };
        let both = async {
            while counts().0 < 20 || counts().1 < 20 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let both = tokio::time::timeout(Duration::from_secs(5), both).await;
        for task in tasks {
            task.abort();
        }
        assert!(both.is_ok(), "{producers}: {:?}", counts());
    }
}

/// Every flush makes the destination start again, so there must be a longer time between
/// two of them than it takes.
#[tokio::test]
async fn a_producer_gets_readiness_that_takes_long() {
    for step_times in [1, 5] {
        let store = Store::default();
        store.set(|state| {
            state.step_times = step_times;
            state.step_time = Some(Duration::from_millis(400) / step_times as u32);
            state.undoes_steps = true;
        });
        let mut pipe = no_source().pipe_to(backend!(store.clone()));
        let started = std::time::Instant::now();
        soon(pipe.send(Task::new(1))).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(5), "{step_times}");
    }
}

/// Nobody needs room any more. If each flush led to the next one, a worker would never
/// rest.
#[tokio::test]
async fn an_idle_pipe_rests_when_every_flush_wakes_it() {
    for ended in [false, true] {
        let store = Store::default();
        let source = no_source().take(if ended { 0 } else { 1 });
        let mut pipe = source.pipe_to(backend!(store.clone()));
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        store.set(|state| {
            state.full = true;
            state.wakes_always = true;
        });
        assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = polls.clone();
        let worker = tokio::spawn(poll_fn(move |cx| {
            counted.fetch_add(1, Ordering::Relaxed);
            assert!(poll_worker(&mut pipe, cx).is_none());
            Poll::<()>::Pending
        }));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let polls = polls.load(Ordering::Relaxed);
        assert!(polls < 50, "{ended}: {polls}");
        worker.abort();
    }
}

/// The destination is full, and the flush of one producer is on its way when another
/// one completes it. Then the destination has forgotten who waits.
#[tokio::test]
async fn an_idle_flush_leaves_another_producer_its_wake_up() {
    let store = Store::default();
    store.set(|state| {
        state.room = Some(1);
        state.shut = true;
    });
    store.clone().start_send_unpin(Task::new(1)).unwrap();
    let mut a = shared_pipe!(no_source(), store.clone());
    let mut b = a.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let ready = a.poll_ready_unpin(&mut Context::from_waker(&waker));
    assert!(ready.is_pending());
    store.0.lock().unwrap().shut = false;
    assert!(b.poll_flush_unpin(&mut noop()).is_ready());
    assert!(woken.0.load(Ordering::Relaxed));
}

/// Its task runs already, and would lose its place in the queue of the runtime.
#[tokio::test]
async fn a_producer_that_is_ready_is_not_woken() {
    let store = Store::default();
    let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let ready = pipe.poll_ready_unpin(&mut Context::from_waker(&waker));
    assert!(ready.is_ready());
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert_eq!(store.stored(), [1]);
    assert!(!woken.0.load(Ordering::Relaxed));
}

type Pause = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Is not ready for a moment before each task.
struct Pausing {
    store: Store,
    pause: fn() -> Pause,
    now: Option<Pause>,
    ready: bool,
}

impl Sink<Task<u32>> for Pausing {
    type Error = MemoryStorageError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if !self.ready {
            let pause = self.pause;
            std::task::ready!(self.now.get_or_insert_with(pause).as_mut().poll(cx));
            self.now = None;
            self.ready = true;
        }
        self.store.poll_ready_unpin(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        self.ready = false;
        self.store.start_send_unpin(task)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.store.poll_flush_unpin(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.store.poll_close_unpin(cx)
    }
}

/// Tokio makes a task yield from time to time. The destination has room all the same.
#[tokio::test]
async fn a_batch_of_a_producer_stays_whole_if_the_destination_pauses() {
    let pauses: [fn() -> Pause; 3] = [
        || Box::pin(tokio::task::yield_now()),
        || {
            Box::pin(async {
                for _ in 0..3 {
                    tokio::task::yield_now().await;
                }
            })
        },
        || Box::pin(tokio::time::sleep(Duration::from_micros(100))),
    ];
    for pause in pauses {
        let store = Store::default();
        let destination = BackendBuilder::new()
            .database(store.clone())
            .fetcher(|_, _, _| stream::pending::<Result<Option<Task<u32>>, MemoryStorageError>>())
            .sink(move |store: &mut Store, _| Pausing {
                store: store.clone(),
                pause,
                now: None,
                ready: false,
            })
            .build()
            .unwrap()
            .with_codec(Identity);
        let mut producer = no_source().pipe_to(destination).shared();
        let mut has_waited = false;
        for task in 0..20 {
            let started = std::time::Instant::now();
            soon(producer.feed(Task::new(task))).await.unwrap();
            has_waited |= started.elapsed() > Duration::from_millis(80);
        }
        soon(producer.flush()).await.unwrap();
        assert_eq!(store.stored(), Vec::from_iter(0..20));
        // On a busy machine, a pause can take as long as the producer waits for room.
        assert!(has_waited || store.0.lock().unwrap().writes == 1);
    }
}

/// The destination has no room because of a task that it could not write, whose sender
/// knows that. A producer waits until there is room. The pipe tells its worker each time.
#[tokio::test]
async fn only_a_pipe_gets_the_error_of_making_room_for_others() {
    for producer in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.keeps_failed = true;
            state.fail_next = true;
        });
        let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
        if producer {
            assert!(poll_worker(&mut pipe, &mut noop()).is_some());
        } else {
            pipe.send(Task::new(2)).await.unwrap_err();
        }
        fail_leftover(&store, &mut pipe);
        // The write fails, but then there is room.
        store.set(|state| {
            state.fail_next = true;
            state.needs_flush = true;
        });
        if producer {
            assert!(ask_for_room(&mut pipe).await.is_pending());
            assert!(!store.0.lock().unwrap().fail_next);
            let ready = pipe.poll_ready_unpin(&mut noop());
            assert!(matches!(ready, Poll::Ready(Ok(()))));
        } else {
            assert!(poll_worker(&mut pipe, &mut noop()).is_some());
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            assert_eq!(store.stored(), [2, 1]);
        }
    }
}

/// The destination keeps the failed task of a producer and connects again by itself. A
/// worker may also try to write that task and gets the errors.
#[tokio::test]
async fn a_producer_that_knows_its_error_waits_for_the_connection() {
    for (worker, restarts) in [(false, false), (false, true), (true, false)] {
        let store = Store::default();
        let mut producer = source_of([9]).pipe_to(backend!(store.clone())).shared();
        let mut pipe = producer.clone();
        soon(producer.feed(Task::new(0))).await.unwrap();
        store.set(|state| {
            state.keeps_failed = true;
            state.connects = Some(Duration::from_millis(250));
            state.restarts = restarts;
        });
        soon(producer.flush()).await.unwrap_err();
        let send = producer.send(Task::new(1));
        let work = async {
            for _ in 0..40 {
                if worker {
                    let _ = poll_worker(&mut pipe, &mut noop());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let (sent, ()) = soon(async { futures_util::join!(send, work) }).await;
        sent.unwrap_or_else(|error| panic!("{worker}, {restarts}: {error:?}"));
        let stored = store.stored();
        assert!(stored.contains(&0) && stored.contains(&1), "{stored:?}");
    }
}

/// The destination was full for long. Later it is not ready for a moment, which must not
/// cut a batch in two.
#[tokio::test]
async fn a_producer_that_got_room_is_patient_again() {
    let store = Store::default();
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    store.set(|state| state.full = true);
    assert!(ask_for_room(&mut pipe).await.is_pending());
    store.set(|state| state.full = false);
    pipe.feed(Task::new(1)).await.unwrap();

    store.set(|state| state.full = true);
    let recovers = async {
        tokio::time::sleep(Duration::from_millis(5)).await;
        store.set(|state| state.full = false);
    };
    let (fed, ()) = futures_util::join!(soon(pipe.feed(Task::new(2))), recovers);
    fed.unwrap();
    pipe.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
    assert_eq!(store.0.lock().unwrap().writes, 1);
}

/// The result of that write is its own anyway.
#[tokio::test]
async fn a_producer_sends_on_while_the_destination_writes_its_tasks() {
    let store = Store::default();
    store.set(|state| {
        state.buffers = Some(1);
        state.delay = Some(Duration::from_secs(1));
    });
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(1)).await.unwrap();
    soon(pipe.feed(Task::new(2))).await.unwrap();
    assert!(store.0.lock().unwrap().writing.is_some());
    soon(pipe.flush()).await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
}

/// The flush that a producer or the pipe makes for room writes a task of others. While it
/// runs, there is room for the next one.
#[tokio::test]
async fn whoever_makes_room_gets_no_result_of_an_earlier_write() {
    for first_is_pipe in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.buffers = Some(1);
            state.buffer = vec![0];
            state.keeps_failed = true;
            state.fail_next = true;
            state.delay = Some(Duration::from_millis(5));
        });
        let mut producer = source_of([9]).pipe_to(backend!(store.clone())).shared();
        let mut pipe = producer.clone();
        if first_is_pipe {
            assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            assert!(store.0.lock().unwrap().writing.is_some());
        }
        soon(producer.send(Task::new(1))).await.unwrap();
        assert_eq!(store.stored(), [0, 1], "{first_is_pipe}");
        assert!(!store.0.lock().unwrap().fail_next);
    }
}

/// The producer gets the result of the running write anyway.
#[tokio::test]
async fn room_during_a_flush_of_own_tasks_is_used_at_once() {
    let store = Store::default();
    store.set(|state| {
        state.buffers = Some(1);
        state.delay = Some(Duration::from_secs(1000));
    });
    let mut producer = source_of([9]).pipe_to(backend!(store.clone())).shared();
    producer.feed(Task::new(1)).await.unwrap();
    // It begins the flush. The store wakes nobody for the room that this makes, but the end
    // of this time makes the producer ask again.
    let time = Duration::from_millis(200);
    let wait = tokio::time::timeout(time, producer.feed(Task::new(2)));
    wait.await.expect("there is room").unwrap();
    assert_eq!(store.0.lock().unwrap().writing, Some(vec![1]));
}

/// The same after an earlier flush for room, which has taken long.
#[tokio::test]
async fn whoever_makes_room_again_gets_no_result_of_an_earlier_write() {
    let store = Store::default();
    let mut producer = source_of([9]).pipe_to(backend!(store.clone())).shared();
    for (round, delay) in [(1, 1200), (2, 200)] {
        store.set(|state| {
            state.buffers = Some(1);
            state.buffer = vec![0];
            state.keeps_failed = true;
            state.fail_next = round == 2;
            state.delay = Some(Duration::from_millis(delay));
        });
        soon(producer.send(Task::new(round))).await.unwrap();
        assert_eq!(store.stored().last(), Some(&round));
    }
}

/// The same if somebody completes the flush of the producer after the slow one.
#[tokio::test]
async fn whoever_makes_room_after_its_own_flush_gets_no_result_of_an_earlier_write() {
    room_after_a_flush_in_turn(false).await;
}

#[tokio::test]
async fn whoever_makes_room_after_the_flush_of_a_worker_gets_no_result_of_an_earlier_write() {
    room_after_a_flush_in_turn(true).await;
}

async fn room_after_a_flush_in_turn(by_worker: bool) {
    let store = Store::default();
    store.set(|state| {
        state.buffers = Some(1);
        state.buffer = vec![0];
        state.delay = Some(Duration::from_millis(1400));
    });
    let source = stream::iter((!by_worker).then_some(Ok(9))).chain(no_source());
    let mut producer = source.pipe_to(backend!(store.clone())).shared();
    soon(producer.feed(Task::new(1))).await.unwrap();
    store.set(|state| {
        state.delay = Some(Duration::from_millis(200));
        state.sent_by_others = Some((2, 7));
        state.bad = Some(7);
    });
    // The pipe waits for the flush of the producer. Its worker does not come back, unless
    // it completes that flush.
    let mut pipe = producer.clone();
    let polls = poll_fn(|cx| {
        assert!(poll_worker(&mut pipe, cx).is_none());
        if by_worker && store.stored() != [0, 1] {
            return Poll::Pending;
        }
        Poll::Ready(())
    });
    soon(polls).await;
    // The destination has room as soon as it writes, which this notices at once.
    let ticks = async {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        result = soon(producer.send(Task::new(2))) => result.unwrap(),
        () = ticks => {}
    }
    assert_eq!(store.stored(), [0, 1, 2]);
}

/// Whoever needs room does not wait for the end of a pause then.
#[tokio::test]
async fn the_end_of_a_long_flush_for_room_is_noticed_at_once() {
    // It ends at the beginning of a long pause.
    let time = Duration::from_millis(2250);
    let run = async |has_worker: bool, has_one_waker: bool, wakes_often: bool| {
        let store = Store::default();
        store.set(|state| {
            state.needs_flush = true;
            state.flushes_wait = has_one_waker;
            state.fetches = has_one_waker;
            state.flush_polls = 1;
            state.flush_time = (!has_one_waker).then_some(time);
        });
        let ends = store.clone();
        tokio::spawn(async move {
            let end = tokio::time::Instant::now() + time;
            // It may wake whoever waits before that, too.
            while wakes_often && end.elapsed().is_zero() {
                let next = tokio::time::Instant::now() + Duration::from_millis(120);
                tokio::time::sleep_until(next.min(end)).await;
                ends.set(|_| {});
            }
            tokio::time::sleep_until(end).await;
            ends.set(|state| state.flushes_wait = false);
        });
        let source = stream::iter(has_worker.then_some(Ok(1))).chain(no_source());
        let mut producer = source.pipe_to(backend!(store.clone())).shared();
        let started = std::time::Instant::now();
        if has_worker {
            let worker = WorkerContext::new("pipe");
            let sent = poll_fn(|cx| {
                assert!(producer.poll_next(cx, &worker).is_pending());
                if store.0.lock().unwrap().needs_flush {
                    return Poll::Pending;
                }
                Poll::Ready(())
            });
            soon(sent).await;
        } else {
            soon(producer.feed(Task::new(1))).await.unwrap();
        }
        let late = started.elapsed() - time;
        assert!(
            late < Duration::from_millis(200),
            "{late:?}, {has_worker}, {has_one_waker}, {wakes_often}"
        );
    };
    tokio::join!(
        run(false, false, false),
        run(false, true, false),
        run(false, true, true),
        run(true, false, false),
        run(true, true, false),
        run(true, true, true),
    );
}

/// The destination needs a while to get ready, and a flush makes it start again. A worker
/// that comes about as late does not keep the producer out all the time.
#[tokio::test]
async fn a_late_worker_leaves_room_to_a_producer() {
    let store = Store::default();
    store.set(|state| {
        state.two_steps = true;
        state.undoes_steps = true;
        state.step_times = 1;
        state.step_time = Some(Duration::from_millis(20));
        state.delay = Some(Duration::from_millis(5));
    });
    let source = stream::repeat(1).then(async |task| {
        tokio::time::sleep(Duration::from_millis(2)).await;
        Ok::<_, std::io::Error>(task)
    });
    let pipe = PipeExt::pipe_to(source.boxed(), backend!(store.clone())).shared();
    let (mut piped, mut producer) = (pipe.clone(), pipe);
    let worker = async {
        let notify = Arc::new(Notify::default());
        let waker = futures_util::task::waker(notify.clone());
        loop {
            let _ = poll_worker(&mut piped, &mut Context::from_waker(&waker));
            notify.0.notified().await;
            tokio::time::sleep(Duration::from_millis(12)).await;
        }
    };
    let sends = async {
        for task in 100..110 {
            producer.send(Task::new(task)).await.unwrap();
        }
    };
    let time = Duration::from_secs(5);
    let result = tokio::time::timeout(time, async {
        tokio::select! {
            () = worker => {}
            () = sends => {}
        }
    });
    assert!(result.await.is_ok(), "it stored {:?}", store.stored());
}

/// The destination needs several steps to get room, and each poll of the flush that goes on
/// makes it start again.
#[tokio::test]
async fn a_destination_can_get_room_in_steps_during_a_flush() {
    can_get_room_in_steps(None).await;
}

/// The flush also wakes whoever polled it last all the time.
#[tokio::test]
async fn a_destination_can_get_room_in_steps_during_a_flush_with_steps() {
    can_get_room_in_steps(Some(Duration::from_millis(20))).await;
}

async fn can_get_room_in_steps(flush_time: Option<Duration>) {
    let run = async |has_own_task: bool, has_producer: bool, has_worker: bool| {
        let store = Store::default();
        let task = if has_producer { None } else { Some(Ok(9)) };
        let source = stream::iter(task).chain(no_source());
        let mut producer = source.pipe_to(backend!(store.clone())).shared();
        if has_own_task {
            producer.feed(Task::new(0)).await.unwrap();
        }
        store.set(|state| {
            state.buffer = vec![0];
            state.delay = Some(Duration::from_secs(1000));
            state.undoes_steps = true;
            state.step_time = Some(Duration::from_millis(30));
            state.step_times = 5;
            state.flush_time = flush_time;
            state.flush_polls = flush_time.map_or(0, |_| usize::MAX);
        });
        let mut pipe = producer.clone();
        let feed = async {
            if has_producer {
                producer.feed(Task::new(9)).await.unwrap();
            }
        };
        let is_sent = poll_fn(|cx| {
            if has_worker {
                let next = pipe.poll_next(cx, &WorkerContext::new("pipe"));
                assert!(next.is_pending());
            }
            if store.0.lock().unwrap().buffer.ends_with(&[9]) {
                return Poll::Ready(());
            }
            Poll::Pending
        });
        // This looks at the second one after the first one, unlike `tokio::join!`.
        let sent = futures_util::future::join(feed, is_sent);
        let sent = tokio::time::timeout(Duration::from_secs(10), sent).await;
        sent.unwrap_or_else(|_| panic!("{has_own_task}, {has_producer}, {has_worker}"));
    };
    tokio::join!(
        run(false, true, false),
        run(true, true, false),
        run(false, false, true),
        run(false, true, true),
    );
}

/// Each of its polls writes a part.
#[tokio::test]
async fn a_flush_for_room_can_take_many_steps() {
    let store = Store::default();
    store.set(|state| {
        state.needs_flush = true;
        state.flush_polls = 60;
        state.flush_time = Some(Duration::from_millis(30));
    });
    let mut producer = no_source().pipe_to(backend!(store.clone())).shared();
    soon(producer.feed(Task::new(1))).await.unwrap();
    assert_eq!(store.0.lock().unwrap().flush_polls, 0);
}

/// Some flushes end only once a worker has taken every task.
#[tokio::test]
async fn room_during_a_flush_for_room_is_used() {
    for first_is_pipe in [false, true] {
        for next_is_pipe in [false, true] {
            let store = Store::default();
            store.set(|state| {
                state.buffers = Some(1);
                state.buffer = vec![0];
                state.delay = Some(Duration::from_secs(1000));
            });
            let mut producer = source_of([9]).pipe_to(backend!(store.clone())).shared();
            let mut pipe = producer.clone();
            let started = std::time::Instant::now();
            if first_is_pipe {
                assert!(poll_worker(&mut pipe, &mut noop()).is_none());
                assert!(store.0.lock().unwrap().writing.is_some());
            }
            if next_is_pipe {
                let worker = WorkerContext::new("pipe");
                let run = poll_fn(|cx| pipe.poll_next(cx, &worker));
                let time = Duration::from_millis(1500);
                assert!(tokio::time::timeout(time, run).await.is_err());
            } else {
                soon(producer.feed(Task::new(1))).await.unwrap();
            }
            let time = started.elapsed();
            assert!(time < Duration::from_secs(2), "it took {time:?}");
            let sent = store.0.lock().unwrap().buffer.clone();
            assert_eq!(sent, [if next_is_pipe { 9 } else { 1 }], "{first_is_pipe}");
        }
    }
}

/// The destination has no room and still holds the failed task of the producer.
#[tokio::test]
async fn a_flush_of_a_full_destination_is_not_ok_while_a_task_is_not_stored() {
    let store = Store::default();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
        state.room = Some(1);
    });
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(1)).await.unwrap();
    pipe.flush().await.unwrap_err();
    assert!(ask_for_room(&mut pipe).await.is_pending());
    pipe.flush().await.unwrap_err();
    store.set(|state| state.down = false);
    pipe.flush().await.unwrap();
    assert_eq!(store.stored(), [1]);
}

/// It gets the error whenever it asks, not after longer and longer times.
#[test]
fn a_pipe_without_room_reports_each_failed_write() {
    let store = Store::default();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
        state.room = Some(1);
    });
    let mut pipe = source_of([1, 2]).pipe_to(backend!(store.clone()));
    for _ in 0..20 {
        assert!(poll_worker(&mut pipe, &mut noop()).is_some());
    }
    store.set(|state| state.down = false);
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    assert_eq!(store.stored(), [1]);
}

/// The destination holds failed tasks of the pipe as well.
#[tokio::test]
async fn a_producer_that_makes_room_gets_its_own_error() {
    for flushed in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.keeps_failed = true;
            state.down = true;
        });
        let mut pipe = source_of([1]).pipe_to(backend!(store.clone()));
        assert!(poll_worker(&mut pipe, &mut noop()).is_some());
        pipe.feed(Task::new(2)).await.unwrap();
        if flushed {
            pipe.flush().await.unwrap_err();
            fail_leftover(&store, &mut pipe);
        }
        store.set(|state| state.needs_flush = true);
        let ready = ask_for_room(&mut pipe).await;
        // If it has flushed, it knows the error.
        assert_eq!(matches!(ready, Poll::Ready(Err(_))), !flushed, "{flushed}");
        assert_eq!(ready.is_pending(), flushed);
    }
}

/// The failed task of another user fills the destination, which can write again later.
#[tokio::test]
async fn a_pipe_and_a_producer_flush_again_after_the_destination_woke_them() {
    for producer in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.keeps_failed = true;
            state.down = true;
            state.room = Some(1);
        });
        let inner = backend!(store.clone()).shared();
        let mut other = inner.clone();
        other.send(Task::new(1)).await.unwrap_err();
        let mut pipe = no_source().pipe_to(inner);
        for down in [true, false] {
            store.set(|state| state.down = down);
            assert_eq!(store.stored(), [0; 0]);
            for _ in 0..5 {
                if producer {
                    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
                    tokio::time::sleep(Duration::from_millis(50)).await;
                } else {
                    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
                }
            }
        }
        assert_eq!(store.stored(), [1], "{producer}");
    }
}

/// A push finds no room and is cancelled. Then the destination gets room, which
/// another user takes, or grants the push its readiness.
#[tokio::test]
async fn an_idle_pipe_flushes_a_full_destination_after_it_woke_it() {
    for ended in [false, true] {
        let source = || no_source().take(if ended { 0 } else { 1 });
        let store = Store::default();
        let mut pipe = source().pipe_to(backend!(store.clone()));
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        store.set(|state| state.full = true);
        for _ in 0..3 {
            assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        }
        store.clone().start_send_unpin(Task::new(1)).unwrap();
        store.set(|_| ());
        soon(poll_fn(|cx| {
            assert!(poll_worker(&mut pipe, cx).is_none());
            if store.stored() == [1] {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
        .await;

        let store = Store::default();
        let mut pipe = source().pipe_to(backend!(store.clone()));
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        store.set(|state| state.needs_event = true);
        for _ in 0..3 {
            assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        }
        store.event();
        soon(poll_fn(|cx| {
            assert!(poll_worker(&mut pipe, cx).is_none());
            if store.0.lock().unwrap().steps == 2 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }))
        .await;
    }
}

/// The destination is full with a task from before the pipe, and the flush that a
/// cancelled push began has not written it.
#[tokio::test]
async fn a_flush_of_a_full_destination_writes_what_it_held_before() {
    for fails in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.room = Some(1);
            state.shut = true;
        });
        let mut destination = backend!(store.clone());
        destination.feed(Task::new(1)).await.unwrap();
        let mut pipe = no_source().pipe_to(destination);
        assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        store.set(|state| {
            state.shut = false;
            state.fail_next = fails;
        });
        assert_eq!(pipe.flush().await.is_err(), fails);
        assert_eq!(store.stored().is_empty(), fails);
    }
}

/// Two producers wait for room, and one of them gets an error.
#[tokio::test]
async fn an_error_of_one_producer_leaves_another_its_wake_up() {
    let store = Store::default();
    store.set(|state| state.full = true);
    let mut a = shared_pipe!(no_source(), store.clone());
    let mut b = a.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    for _ in 0..3 {
        let ready = a.poll_ready_unpin(&mut Context::from_waker(&waker));
        assert!(ready.is_pending());
    }
    woken.0.store(false, Ordering::Relaxed);
    store.0.lock().unwrap().closed = true;
    let ready = b.poll_ready_unpin(&mut noop());
    assert!(matches!(ready, Poll::Ready(Err(_))));
    store.set(|state| state.closed = false);
    assert!(woken.0.load(Ordering::Relaxed));
}

/// Between the readiness of a producer and its task, the worker finds no room and
/// flushes. The task still needs a flush after that.
#[tokio::test]
async fn a_task_sent_after_a_flush_for_room_is_flushed() {
    for flushes in [false, true] {
        let store = Store::default();
        let mut pipe = no_source().pipe_to(backend!(store.clone()));
        assert!(pipe.poll_ready_unpin(&mut noop()).is_ready());
        store.set(|state| state.full = true);
        assert!(poll_worker(&mut pipe, &mut noop()).is_none());
        pipe.start_send_unpin(Task::new(1)).unwrap();
        if flushes {
            assert!(pipe.poll_flush_unpin(&mut noop()).is_ready());
        } else {
            assert!(ask_for_room(&mut pipe).await.is_pending());
        }
        assert_eq!(store.stored(), [1], "{flushes}");
    }
}

/// Its handles wake each other after every flush.
#[tokio::test]
async fn an_idle_pipe_rests_when_its_shared_destination_is_full() {
    let full = || {
        let store = Store::default();
        store.set(|state| state.full = true);
        backend!(store)
    };
    macro_rules! rests {
        ($pipe:expr) => {
            let mut pipe = $pipe;
            let woken = Arc::new(Woken(AtomicBool::new(true)));
            let waker = Waker::from(woken.clone());
            let mut polls = 0;
            while woken.0.swap(false, Ordering::Relaxed) {
                polls += 1;
                assert!(polls < 10);
                assert!(poll_worker(&mut pipe, &mut Context::from_waker(&waker)).is_none());
            }
        };
    }
    rests!(source_of([1]).pipe_to(full().shared()));
    rests!(source_of([1]).pipe_to(full().shared()).shared());
    rests!(source_of([1]).pipe_to(no_source().pipe_to(full()).shared()));

    let store = Store::default();
    let mut ended = no_source()
        .take(0)
        .pipe_to(backend!(store.clone()).shared());
    assert!(poll_worker(&mut ended, &mut noop()).is_none());
    store.set(|state| state.full = true);
    assert!(ended.poll_ready_unpin(&mut noop()).is_pending());
    rests!(ended);
}

#[tokio::test]
async fn whoever_has_no_tasks_leaves_a_full_destination_alone() {
    for producer in [false, true] {
        let store = Store::default();
        let source = source_of([1]).take(usize::from(producer));
        let mut pipe = source.pipe_to(backend!(store.clone())).shared();
        let mut idle = pipe.clone();
        assert!(producer || poll_worker(&mut idle, &mut noop()).is_none());
        store.set(|state| state.full = true);
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        for _ in 0..3 {
            if producer {
                assert!(poll_worker(&mut pipe, &mut cx).is_none());
            } else {
                assert!(pipe.poll_ready_unpin(&mut cx).is_pending());
            }
        }
        woken.0.store(false, Ordering::Relaxed);
        for _ in 0..3 {
            if producer {
                assert!(idle.poll_flush_unpin(&mut noop()).is_ready());
            } else {
                assert!(poll_worker(&mut idle, &mut noop()).is_none());
            }
        }
        assert!(!woken.0.load(Ordering::Relaxed), "{producer}");
        store.set(|state| state.full = false);
        assert!(woken.0.load(Ordering::Relaxed), "{producer}");
    }
}

/// The destination fails when the worker asks, and forgets who waits for room.
#[tokio::test]
async fn an_error_of_the_destination_leaves_a_producer_its_wake_up() {
    let store = Store::default();
    store.set(|state| state.full = true);
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    for _ in 0..3 {
        let ready = pipe.poll_ready_unpin(&mut Context::from_waker(&waker));
        assert!(ready.is_pending());
    }
    woken.0.store(false, Ordering::Relaxed);
    // This wakes nobody.
    store.0.lock().unwrap().not_ready = true;
    assert!(poll_worker(&mut pipe, &mut noop()).is_some());
    assert!(woken.0.load(Ordering::Relaxed));
}

/// The destination gets ready between two polls. A flush would take that back, so
/// whoever is woken asks first.
#[tokio::test]
async fn a_pipe_and_a_producer_ask_for_room_before_they_flush() {
    for producer in [false, true] {
        let store = Store::default();
        store.set(|state| state.needs_event = true);
        let source = source_of([1]).take(usize::from(!producer));
        let mut pipe = source.pipe_to(backend!(store.clone()));
        let mut polls = 0;
        while store.stored().is_empty() {
            polls += 1;
            assert!(polls < 10, "{producer}");
            if producer {
                if pipe.poll_ready_unpin(&mut noop()).is_ready() {
                    pipe.start_send_unpin(Task::new(1)).unwrap();
                    assert!(pipe.poll_flush_unpin(&mut noop()).is_ready());
                }
            } else {
                assert!(poll_worker(&mut pipe, &mut noop()).is_none());
            }
            store.event();
        }
    }
}

/// Several workers of a full destination do not wake each other.
#[tokio::test]
async fn workers_of_a_shared_pipe_wait_quietly_for_room() {
    for ended in [false, true] {
        let store = Store::default();
        let source = no_source().take(if ended { 0 } else { usize::MAX });
        let mut producer = shared_pipe!(source, store.clone());
        assert!(poll_worker(&mut producer, &mut noop()).is_none());
        store.set(|state| state.full = true);
        let polls = Arc::new(AtomicUsize::new(0));
        let workers = [(), (), ()].map(|()| {
            let mut pipe = producer.clone();
            let polls = polls.clone();
            tokio::spawn(poll_fn(move |cx| {
                polls.fetch_add(1, Ordering::Relaxed);
                assert!(poll_worker(&mut pipe, cx).is_none());
                Poll::<()>::Pending
            }))
        });
        let send = tokio::spawn(async move { producer.send(Task::new(1)).await });
        tokio::time::sleep(Duration::from_millis(5)).await;
        store.set(|_| {});
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(polls.load(Ordering::Relaxed) < 100, "{ended}: {polls:?}");
        store.set(|state| state.full = false);
        soon(send).await.unwrap().unwrap();
        workers.iter().for_each(|worker| worker.abort());
    }
}

/// The same after every task. The destination yields none, so nothing else makes the
/// worker poll the pipe again.
#[tokio::test]
async fn a_pipe_goes_on_when_each_task_needs_a_flush() {
    let store = Store::default();
    store.set(|state| state.one_by_one = true);
    let mut pipe = source_of([1, 2, 3]).pipe_to(backend!(store.clone()));
    let stored = poll_fn(|cx| {
        assert!(poll_worker(&mut pipe, cx).is_none());
        if store.stored() == [1, 2, 3] {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    soon(stored).await;
}

#[tokio::test]
async fn a_pipe_does_not_repeat_its_failed_write_by_itself() {
    let store = Store::default();
    store.set(|state| {
        state.one_by_one = true;
        state.keeps_failed = true;
        state.fail_next = true;
    });
    let mut pipe = source_of([1]).pipe_to(queue!(store.clone()));
    let worker = WorkerContext::new("worker");
    let next = soon(poll_fn(|cx| pipe.poll_next(cx, &worker))).await;
    assert!(next.unwrap().is_err());
    assert_eq!(store.stored(), [0; 0], "nobody asked for another write");
}

/// A producer fills the destination and then needs room, which only a flush makes. The
/// worker has nothing to do and waits.
#[tokio::test]
async fn a_producer_flushes_its_own_tasks_when_it_needs_room() {
    for fails in [false, true] {
        let store = Store::default();
        let mut producer = no_source().pipe_to(queue!(store.clone())).shared();
        let mut worker = producer.clone();
        store.set(|state| {
            state.room = Some(1);
            state.fail_next = fails;
        });
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
        producer.feed(Task::new(1)).await.unwrap();
        let ready = ask_for_room(&mut producer).await;
        if fails {
            // The task is gone, and the producer has to know.
            assert!(matches!(ready, Poll::Ready(Err(_))));
            assert_eq!(store.stored(), [0; 0]);
        } else {
            assert!(ready.is_pending());
            assert_eq!(store.stored(), [1]);
            assert!(poll_worker(&mut worker, &mut noop()).is_none());
        }
        assert!(producer.poll_ready_unpin(&mut noop()).is_ready());
    }
}

/// The destination is full of tasks that it could not write, so there is no room until
/// somebody flushes it again.
#[tokio::test]
async fn a_producer_whose_tasks_failed_retries_them_when_it_needs_room() {
    let store = Store::default();
    let mut producer = no_source().pipe_to(queue!(store.clone())).shared();
    let mut worker = producer.clone();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
        state.room = Some(1);
    });
    producer.feed(Task::new(1)).await.unwrap();
    producer.flush().await.unwrap_err();
    assert!(poll_worker(&mut worker, &mut noop()).is_some());
    // It knows the error, so it only waits.
    let waits = poll_fn(|cx| producer.poll_ready_unpin(cx));
    let waits = tokio::time::timeout(Duration::from_millis(400), waits).await;
    assert!(waits.is_err());

    // The next flush writes the task, but it takes up the room until a worker takes it.
    store.set(|state| state.down = false);
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let ready = ask_for_room_with(&woken, &mut producer).await;
    assert!(ready.is_pending());
    assert_eq!(store.stored(), [1]);
    assert!(woken.0.swap(false, Ordering::Relaxed), "it asks again");
    assert!(producer.poll_ready_unpin(&mut cx).is_pending());
    assert!(!woken.0.load(Ordering::Relaxed), "it waits quietly");
    assert!(poll_worker(&mut worker, &mut noop()).is_none());
    assert!(woken.0.load(Ordering::Relaxed));
    assert!(producer.poll_ready_unpin(&mut cx).is_ready());
}

/// Only producers need the destination sink of such a pipe.
#[tokio::test]
async fn an_ended_pipe_goes_on_when_its_destination_accepts_nothing() {
    let store = Store::default();
    let mut pipe = stream::empty::<Result<u32, std::io::Error>>().pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    store.set(|state| {
        state.needs_flush = true;
        state.not_ready = true;
    });
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
}

/// The pipe asks for room again after a flush, but may have no task to send.
#[tokio::test]
async fn an_idle_shared_pipe_keeps_no_readiness_that_it_asked_for_again() {
    for (flushes, ended) in [(true, false), (false, false), (false, true)] {
        let sink = memory_sink(Store::default());
        let mut first = sink.clone();
        let mut last = sink.clone();
        let storage = MemoryStorage::new_with(sink, stream::pending().boxed());
        let source = if ended {
            stream::empty().left_stream()
        } else {
            no_source().right_stream()
        };
        let mut producer =
            PipeExt::<_, u32>::pipe_to(source, storage.with_codec(Identity)).shared();
        let mut worker = producer.clone();
        assert!(poll_worker(&mut worker, &mut noop()).is_none());
        poll_fn(|cx| first.poll_ready_unpin(cx)).await.unwrap();
        let ready: Poll<Result<(), _>> = producer.poll_ready_unpin(&mut noop());
        assert!(ready.is_pending());
        drop(first);
        // Each is used only once more.
        if flushes {
            assert!(producer.poll_flush_unpin(&mut noop()).is_ready());
        } else {
            assert!(poll_worker(&mut worker, &mut noop()).is_none());
        }
        let ready = tokio::time::timeout(
            Duration::from_secs(1),
            poll_fn(|cx| last.poll_ready_unpin(cx)),
        );
        assert!(ready.await.is_ok(), "{flushes} {ended}");
    }
}

/// One task that uses a pipe as a backend and as a sink is not woken by itself.
#[tokio::test]
async fn a_task_that_uses_both_ends_of_a_pipe_does_not_wake_itself() {
    for closes in [true, false] {
        let store = Store::default();
        let mut pipe = no_source().pipe_to(backend!(store.clone()));
        store.set(|state| {
            state.shut = closes;
            state.full = true;
        });
        // It waited for room and gave up.
        assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
        store.set(|state| state.full = !closes);
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = polls.clone();
        let task = tokio::spawn(poll_fn(move |cx| -> Poll<()> {
            counted.fetch_add(1, Ordering::Relaxed);
            if closes {
                assert!(SinkExt::<Task<u32>>::poll_close_unpin(&mut pipe, cx).is_pending());
            } else {
                // As `forward` does whenever its stream is pending.
                assert!(SinkExt::<Task<u32>>::poll_flush_unpin(&mut pipe, cx).is_ready());
            }
            assert!(poll_worker(&mut pipe, cx).is_none());
            Poll::Pending
        }));
        tokio::time::sleep(Duration::from_millis(50)).await;
        task.abort();
        assert!(polls.load(Ordering::Relaxed) < 30, "{closes}: {polls:?}");
    }
}

/// A pipe whose source ended needs no room, so nobody lets it go first.
#[tokio::test]
async fn an_ended_pipe_does_not_wait_for_room() {
    let store = Store::default();
    let mut pipe = stream::empty::<Result<u32, std::io::Error>>().pipe_to(backend!(store.clone()));
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    store.set(|state| state.full = true);
    assert!(pipe.poll_ready_unpin(&mut noop()).is_pending());
    assert!(poll_worker(&mut pipe, &mut noop()).is_none());
    store.set(|state| state.full = false);
    for task in 1..4 {
        assert!(pipe.poll_ready_unpin(&mut noop()).is_ready());
        pipe.start_send_unpin(Task::new(task)).unwrap();
        assert!(pipe.poll_flush_unpin(&mut noop()).is_ready());
    }
}

/// A `MemorySink` that waits for another clone looks again after a moment, but
/// forgets to when it is polled in the meantime and finds the sink free.
#[tokio::test]
async fn users_of_a_shared_pipe_leave_each_other_their_wake_ups() {
    for case in [
        "idle worker",
        "ended worker",
        "failed source",
        "flush",
        "readiness",
    ] {
        let worker_waits = matches!(case, "flush" | "readiness");
        let sink = memory_sink(Store::default());
        let mut other = sink.clone();
        let storage = MemoryStorage::new_with(sink, stream::pending().boxed());
        let (sender, source) = source_by_hand();
        let source = match case {
            "ended worker" => stream::empty().boxed(),
            "failed source" => source
                .map(|_| Err(std::io::Error::other("source failed")))
                .boxed(),
            _ => source.boxed(),
        };
        if worker_waits {
            sender.send(1).unwrap();
        }
        let mut producer =
            PipeExt::<_, u32>::pipe_to(source, storage.with_codec(Identity)).shared();
        let mut worker = producer.clone();
        assert!(worker_waits || poll_worker(&mut worker, &mut noop()).is_none());
        poll_fn(|cx| other.poll_ready_unpin(cx)).await.unwrap();

        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        if worker_waits {
            assert!(poll_worker(&mut worker, &mut cx).is_none());
        } else {
            let ready: Poll<Result<(), _>> = producer.poll_ready_unpin(&mut cx);
            assert!(ready.is_pending());
        }
        // This wakes nobody.
        drop(other);
        match case {
            "flush" => assert!(producer.poll_flush_unpin(&mut noop()).is_ready()),
            "readiness" => soon(poll_fn(|cx| producer.poll_ready_unpin(cx)))
                .await
                .unwrap(),
            "failed source" => {
                sender.send(1).unwrap();
                soon(poll_fn(|cx| match poll_worker(&mut worker, cx) {
                    Some(_) => Poll::Ready(()),
                    None => Poll::Pending,
                }))
                .await;
            }
            _ => assert!(poll_worker(&mut worker, &mut noop()).is_none()),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(woken.0.load(Ordering::Relaxed), "{case}");
    }
}

/// Room in a full destination appears when the worker takes a task. Whoever comes
/// first then, the pipe and the producers both get some of it.
#[tokio::test]
async fn a_shared_pipe_and_producers_share_the_room_of_a_full_destination() {
    for (room, yields) in [(1, true), (1, false), (10, true), (10, false)] {
        let store = Store::default();
        store.set(|state| state.room = Some(room));
        let source = stream::iter(1_000_000..).map(Ok::<_, std::io::Error>);
        let handle = source.pipe_to(queue!(store.clone())).shared();
        let producers: Vec<_> = (0..3)
            .map(|value| {
                let mut handle = handle.clone();
                tokio::spawn(async move { while handle.send(Task::new(value)).await.is_ok() {} })
            })
            .collect();
        let mut pipe = handle.clone();
        let worker = tokio::spawn(async move {
            let worker = WorkerContext::new("worker");
            let mut taken = [0, 0];
            while taken[0] + taken[1] < 1_000 {
                let task = poll_fn(|cx| pipe.poll_next(cx, &worker)).await;
                let task = task.unwrap().unwrap();
                taken[usize::from(task.args >= 1_000_000)] += 1;
                if yields {
                    tokio::task::yield_now().await;
                }
            }
            taken
        });
        let [pushed, piped] = soon(worker).await.unwrap();
        producers.iter().for_each(|producer| producer.abort());
        println!("room {room} {yields}: {pushed} pushed, {piped} piped");
        assert!(
            pushed >= 20 && piped >= 20,
            "{room} {yields}: {pushed} {piped}"
        );
    }
}

/// Lets producers send in a loop beside a pipe whose source is always ready, on one
/// thread. Returns how often each producer and the pipe wrote. `polls` is how often
/// the worker polls each time it runs, as one does that has tasks to run.
async fn loops_beside_a_pipe(
    producers: u32,
    producer_blocks: Duration,
    polls: usize,
    worker_blocks: Duration,
) -> (Vec<usize>, usize) {
    let store = Store::default();
    store.set(|state| state.delay = Some(Duration::from_millis(1)));
    let source = stream::iter(1_000_000..).map(Ok::<_, std::io::Error>);
    let handle = shared_pipe!(source, store.clone());
    let mut pipe = handle.clone();
    let worker = tokio::spawn(async move {
        poll_fn(|cx| -> Poll<()> {
            for poll in 0..polls {
                if poll > 0 {
                    std::thread::sleep(worker_blocks);
                }
                assert!(poll_worker(&mut pipe, cx).is_none());
            }
            Poll::Pending
        })
        .await;
    });
    // Not for a fixed time, so that a slow machine only takes longer.
    let left = Arc::new(AtomicI64::new(15 * i64::from(producers)));
    let producers: Vec<_> = (0..producers)
        .map(|value| {
            let mut handle = handle.clone();
            let left = left.clone();
            tokio::spawn(async move {
                let mut sent = 0;
                while left.fetch_sub(1, Ordering::Relaxed) > 0 {
                    handle.send(Task::new(value)).await.unwrap();
                    sent += 1;
                    std::thread::sleep(producer_blocks);
                }
                sent
            })
        })
        .collect();
    let mut counts = Vec::new();
    for producer in producers {
        counts.push(soon(producer).await.unwrap());
    }
    worker.abort();
    let piped = store.0.lock().unwrap().writes - counts.iter().sum::<usize>();
    (counts, piped)
}

#[tokio::test]
async fn a_shared_pipe_and_looping_producers_all_advance() {
    let (none, some) = (Duration::ZERO, Duration::from_millis(2));
    for (producers, producer_blocks, polls, worker_blocks) in [
        (1, none, 1, none),
        (4, none, 1, none),
        (4, none, 3, none),
        (2, some, 1, none),
        (2, none, 3, some),
    ] {
        let case = format!("{producers} {producer_blocks:?} {polls} {worker_blocks:?}");
        let (counts, piped) =
            loops_beside_a_pipe(producers, producer_blocks, polls, worker_blocks).await;
        let (least, most) = (counts.iter().min().unwrap(), counts.iter().max().unwrap());
        println!("{case}: {counts:?} {piped}");
        assert!(piped.min(*least) * 4 >= *most, "{case}: {piped} {counts:?}");
    }
}

/// The worker and producers use a pipe at random on several threads: a write never
/// has tasks of both, and each gets the errors of its own writes only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_use_of_a_shared_pipe() {
    const PIPED: u32 = 1_000_000;
    let store = Store::default();
    store.set(|state| state.random = Some(Random(0x9e37_79b9_7f4a_7c15)));
    let taken = Arc::new(AtomicU32::new(0));
    let (count, mut random) = (taken.clone(), Random(0x1234_5678_9abc_def1));
    let source = stream::poll_fn(move |cx| {
        if random.below(3) == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let next = count.fetch_add(1, Ordering::Relaxed);
        Poll::Ready((next < 2_000).then_some(Ok::<_, std::io::Error>(PIPED + next)))
    });
    let handle = shared_pipe!(source, store.clone());
    let mut pipe = handle.clone();
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let worker = tokio::spawn(async move {
        // How many errors there were, and the tasks taken until the last one.
        let mut errors = (0, 0);
        let mut report = |error: Option<_>| {
            if error.is_some() {
                errors = (errors.0 + 1, taken.load(Ordering::Relaxed));
            }
            errors
        };
        poll_fn(|cx| {
            while let Some(error) = poll_worker(&mut pipe, cx) {
                report(Some(error));
            }
            stopped.poll_unpin(cx).map(drop)
        })
        .await;
        let context = WorkerContext::new("worker");
        let closed = poll_fn(|cx| Backend::poll_close(&mut pipe, cx, &context)).await;
        report(closed.err())
    });
    random_use(store.clone(), handle).await;
    stop.send(()).unwrap();
    let (errors, reported) = soon(worker).await.unwrap();

    let state = store.0.lock().unwrap();
    let mut lost: Vec<u32> = Vec::new();
    let mut failures = 0;
    for write in &state.lost {
        let piped = write.iter().filter(|id| **id >= PIPED).count();
        assert!(piped == 0 || piped == write.len(), "mixed: {write:?}");
        if piped > 0 {
            failures += 1;
            lost.extend(write);
        }
    }
    assert!(failures > 10 && errors > 10, "{failures} {errors}");
    assert!(errors <= failures, "{errors} errors for {failures} writes");
    assert!(
        lost.iter().all(|id| *id < PIPED + reported),
        "no error after a lost task"
    );
}

#[tokio::test]
async fn pushes_do_not_wake_idle_workers() {
    let mut producer = backend!(Store::default()).shared();
    let polls = Arc::new(AtomicUsize::new(0));
    let workers: Vec<_> = (0..10)
        .map(|_| {
            let (mut handle, polls) = (producer.clone(), polls.clone());
            tokio::spawn(async move {
                let worker = WorkerContext::new("idle");
                poll_fn(|cx| {
                    polls.fetch_add(1, Ordering::Relaxed);
                    Backend::poll_next(&mut handle, cx, &worker).map(drop)
                })
                .await;
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(20)).await;
    for value in 0..20 {
        producer.send(Task::new(value)).await.unwrap();
        tokio::task::yield_now().await;
    }
    assert_eq!(polls.load(Ordering::Relaxed), 10);
    workers.iter().for_each(tokio::task::JoinHandle::abort);
}

fn keyed(value: u32) -> Task<u32> {
    TaskBuilder::new(value).idempotency_key("key").build()
}

#[tokio::test]
async fn a_duplicate_gets_the_result_of_the_first_write() {
    for (ready_first, fails) in [(false, false), (false, true), (true, false), (true, true)] {
        let store = Store::default();
        store.set(|state| state.shut = true);
        let mut a = memory_sink(store.clone());
        let mut b = a.clone();
        let mut first = a.send(keyed(1));
        assert!(poll_once(&mut first).is_pending());

        let second = if ready_first {
            b.send(keyed(2)).left_future()
        } else {
            b.start_send_unpin(keyed(2)).unwrap();
            b.flush().right_future()
        };
        let mut second = Box::pin(second);
        assert!(poll_once(&mut second).is_pending(), "not stored yet");
        store.set(|state| {
            state.shut = false;
            state.fail_next = fails;
        });
        // After readiness the key of a failed task is free again, so b sends its own.
        let expected = !fails || ready_first;
        assert_eq!(
            soon(second).await.is_ok(),
            expected,
            "{ready_first} {fails}"
        );
        assert_eq!(soon(first).await.is_ok(), !fails);
        assert_eq!(store.stored().len(), usize::from(expected));
    }
}

#[tokio::test]
async fn a_duplicate_does_not_wait_for_an_idle_handle() {
    let store = Store::default();
    let mut a = memory_sink(store.clone());
    let mut b = a.clone();
    a.feed(keyed(1)).await.unwrap();
    // a reserves the next send and idles.
    assert!(a.poll_ready_unpin(&mut noop()).is_ready());
    b.start_send_unpin(keyed(2)).unwrap();
    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), [1]);
}

#[tokio::test]
async fn a_duplicate_does_not_take_the_readiness_of_another_handle() {
    let store = Store::default();
    let mut a = memory_sink(store.clone());
    let mut b = a.clone();
    a.feed(keyed(1)).await.unwrap();
    // a reserves the next send and idles.
    assert!(a.poll_ready_unpin(&mut noop()).is_ready());
    b.start_send_unpin(keyed(2)).unwrap();
    assert!(b.poll_ready_unpin(&mut noop()).is_pending());

    a.start_send_unpin(Task::new(3)).unwrap();
    soon(b.send(Task::new(4))).await.unwrap();
    a.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 3, 4]);
}

#[tokio::test]
async fn a_shared_task_that_was_promised_readiness_stays_apart() {
    for dropped in [false, true] {
        let store = Store::default();
        store.set(|state| {
            state.shut = true;
            state.bad = Some(13);
        });
        let mut a = backend!(store.clone()).shared();
        let mut b = a.clone();
        a.feed(Task::new(1)).await.unwrap();
        assert!(poll_once(&mut a.flush()).is_pending());
        a.feed(Task::new(13)).await.unwrap();
        // b keeps its task until the turn of a is over, which is before it sends.
        assert!(b.poll_ready_unpin(&mut noop()).is_ready());
        store.set(|state| {
            state.shut = false;
            state.fail_next = !dropped;
        });
        if dropped {
            drop(a);
        } else {
            assert!(a.flush().await.is_err());
        }
        b.start_send_unpin(Task::new(2)).unwrap();
        soon(b.flush()).await.unwrap();
        assert!(store.stored().ends_with(&[2]));
        assert!(!store.stored().contains(&13));
    }
}

#[tokio::test]
async fn a_memory_sink_send_that_was_promised_readiness_is_accepted() {
    for retry in [false, true] {
        let store = Store::default();
        let mut a = memory_sink(store.clone());
        let mut b = a.clone();
        if retry {
            store.set(|state| {
                state.keeps_failed = true;
                state.down = true;
            });
            assert!(b.send(Task::new(9)).await.is_err());
        }
        a.feed(keyed(1)).await.unwrap();
        assert!(a.poll_ready_unpin(&mut noop()).is_ready());
        store.set(|state| {
            state.down = false;
            state.shut = true;
        });
        if !retry {
            b.start_send_unpin(keyed(2)).unwrap();
        }
        let promised = TaskBuilder::new(3);
        let promised = if retry {
            promised.build()
        } else {
            promised.idempotency_key("another key").build()
        };
        // b needs the flush of a, and needs no permit for it.
        let mut flush = b.flush();
        assert!(poll_once(&mut flush).is_pending());
        a.start_send_unpin(promised).unwrap();
        // The next one waits for that flush.
        assert!(a.start_send_unpin(Task::new(4)).is_err());
        assert!(a.poll_ready_unpin(&mut noop()).is_pending());
        store.set(|state| state.shut = false);
        soon(flush).await.unwrap();
        soon(a.flush()).await.unwrap();
        let expected: &[_] = if retry { &[9, 1, 3] } else { &[1, 3] };
        assert_eq!(store.stored(), expected);
    }
}

/// Runs its action when the context of a task is cloned, which `start_send` does
/// between looking at the key of a task and sending that task.
struct OnClone(Arc<Mutex<dyn FnMut() + Send>>);

impl Clone for OnClone {
    fn clone(&self) -> Self {
        (self.0.lock().unwrap())();
        Self(self.0.clone())
    }
}

#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn a_duplicate_of_a_task_on_its_way_waits_for_that_task() {
    for (earlier, refused, fails) in [
        (false, false, false),
        (false, false, true),
        (false, true, false),
        (true, false, false),
        (true, false, true),
        (true, true, false),
    ] {
        let case = format!("earlier {earlier}, refused {refused}, fails {fails}");
        let store = Store::default();
        let mut a = memory_sink(store.clone());
        let b = Arc::new(Mutex::new(a.clone()));
        if earlier {
            let task = |value| TaskBuilder::new(value).idempotency_key("earlier").build();
            a.feed(task(5)).await.unwrap();
            b.lock().unwrap().start_send_unpin(task(6)).unwrap();
        }
        assert!(a.poll_ready_unpin(&mut noop()).is_ready());

        let woken = Arc::new(Woken::default());
        let (peer, seen) = (b.clone(), woken.clone());
        let duplicate = move || {
            let mut b = peer.lock().unwrap();
            b.start_send_unpin(keyed(2)).unwrap();
            let waker = seen.clone().into();
            let result = b.poll_flush_unpin(&mut Context::from_waker(&waker));
            assert!(!matches!(result, Poll::Ready(Ok(()))), "not sent yet");
        };
        let mut data = Extensions::default();
        data.insert(OnClone(Arc::new(Mutex::new(duplicate))));
        let task = TaskBuilder::new(1)
            .idempotency_key("key")
            .with_data(data)
            .build();
        let _shared_context = task.clone();
        store.set(|state| {
            state.refused = refused.then_some(1);
            state.fail_next = fails;
        });
        // The first write is that of the earlier task.
        let earlier_fails = earlier && fails;
        assert_eq!(
            a.start_send_unpin(task).is_err(),
            refused || earlier_fails,
            "{case}"
        );

        if !earlier_fails {
            assert!(woken.0.load(Ordering::Relaxed), "{case}");
        }
        let flush = poll_fn(|cx| b.lock().unwrap().poll_flush_unpin(cx));
        assert_eq!(soon(flush).await.is_err(), refused || fails, "{case}");
        assert_eq!(soon(a.flush()).await.is_err(), fails && !earlier, "{case}");
        let stored = store.stored().contains(&1);
        assert_eq!(stored, !refused && !fails, "{case}");
    }
}

#[tokio::test]
async fn a_later_success_does_not_hide_that_a_duplicate_failed() {
    let store = Store::default();
    store.set(|state| state.refused = Some(2));
    let mut a = memory_sink(store.clone());
    let peer = Arc::new(Mutex::new(a.clone()));
    let duplicate = peer.clone();
    let task = |value, key| TaskBuilder::new(value).idempotency_key(key);
    a.feed(task(1, "one").build()).await.unwrap();
    let mut b = peer.lock().unwrap().clone();
    b.start_send_unpin(task(11, "one").build()).unwrap();
    *peer.lock().unwrap() = b;
    let mut data = Extensions::default();
    data.insert(OnClone(Arc::new(Mutex::new(move || {
        let mut peer = duplicate.lock().unwrap();
        peer.start_send_unpin(task(12, "two").build()).unwrap();
    }))));
    let refused = task(2, "two").with_data(data).build();
    // Sharing the context makes start_send clone it.
    let _shared_context = refused.clone();
    assert!(a.start_send_unpin(refused).is_err());
    a.flush().await.unwrap();

    let flush = poll_fn(|cx| peer.lock().unwrap().poll_flush_unpin(cx));
    assert!(soon(flush).await.is_err(), "the second task was not stored");
    assert_eq!(store.stored(), [1]);
}

#[tokio::test]
async fn a_send_that_panics_releases_its_key() {
    let store = Store::default();
    let mut a = memory_sink(store.clone());
    let mut b = a.clone();
    let peer = Arc::new(Mutex::new(a.clone()));
    let duplicate = peer.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut data = Extensions::default();
    data.insert(OnClone(Arc::new(Mutex::new(move || {
        let mut peer = duplicate.lock().unwrap();
        peer.start_send_unpin(keyed(2)).unwrap();
        let flush = peer.poll_flush_unpin(&mut Context::from_waker(&waker));
        drop(peer);
        assert!(flush.is_pending(), "it waits for the first task");
        panic!("cannot be cloned");
    }))));
    let task = TaskBuilder::new(1)
        .idempotency_key("key")
        .with_data(data)
        .build();
    // Sharing the context makes start_send clone it.
    let _shared_context = task.clone();
    assert!(catch_unwind(AssertUnwindSafe(|| a.start_send_unpin(task))).is_err());
    assert!(woken.0.load(Ordering::Relaxed));

    let flush = poll_fn(|cx| peer.lock().unwrap().poll_flush_unpin(cx));
    assert!(soon(flush).await.is_err(), "the task was not stored");
    soon(b.send(keyed(3))).await.unwrap();
    assert_eq!(store.stored(), [3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicates_from_several_threads_are_stored_before_they_succeed() {
    const ROUNDS: u32 = 500;
    let store = Store::default();
    store.set(|state| state.random = Some(Random(0x9e37_79b9_7f4a_7c15)));
    let sink = memory_sink(store.clone());
    let start = Arc::new(tokio::sync::Barrier::new(4));
    let handles: Vec<_> = (0..4)
        .map(|n| {
            let (mut sink, store, start) = (sink.clone(), store.clone(), start.clone());
            tokio::spawn(async move {
                for round in 0..ROUNDS {
                    start.wait().await;
                    // In opposite orders, so a handle follows one task and sends the other.
                    let first = 2 * round + n % 2;
                    let keys = [first, first ^ 1];
                    loop {
                        let mut sent = true;
                        for key in keys {
                            let task = TaskBuilder::new(key).idempotency_key(key.to_string());
                            sent &= sink.start_send_unpin(task.build()).is_ok();
                        }
                        sent &= sink.flush().await.is_ok();
                        if sent {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                    let stored = store.stored();
                    assert!(keys.iter().all(|key| stored.contains(key)), "{round}");
                }
            })
        })
        .collect();
    for handle in handles {
        soon(handle).await.unwrap();
    }
    assert_eq!(store.stored().len(), 2 * ROUNDS as usize);
}

#[tokio::test]
async fn a_memory_sink_that_is_not_ready_releases_its_keys() {
    let store = Store::default();
    let mut a = memory_sink(store.clone());
    a.feed(keyed(1)).await.unwrap();
    store.set(|state| state.not_ready = true);
    assert!(a.feed(Task::new(2)).await.is_err());
    // The sink may have lost the first task, so this is not a duplicate.
    a.send(keyed(3)).await.unwrap();
    assert_eq!(store.stored(), [1, 3]);
}

#[tokio::test]
async fn an_owner_is_told_that_another_handle_completed_its_flush() {
    let store = Store::default();
    let mut a = memory_sink(store.clone());
    let mut b = a.clone();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    store.set(|state| state.shut = true);
    let mut send = a.send(Task::new(1));
    assert!(
        send.poll_unpin(&mut Context::from_waker(&waker))
            .is_pending()
    );
    open_silently(&store);
    assert!(b.poll_ready_unpin(&mut noop()).is_ready());
    assert!(woken.0.load(Ordering::Relaxed));
}

#[tokio::test]
async fn a_memory_sink_send_without_readiness_stays_apart() {
    let store = Store::default();
    let mut a = memory_sink(store.clone());
    let mut b = a.clone();
    a.feed(Task::new(1)).await.unwrap();
    assert!(b.start_send_unpin(Task::new(2)).is_err(), "a has the turn");
    a.flush().await.unwrap();
    b.start_send_unpin(Task::new(2)).unwrap();
    b.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
}

#[tokio::test]
async fn closing_a_memory_sink_leaves_the_owner_its_result() {
    let store = Store::default();
    store.set(|state| state.bad = Some(13));
    let mut a = memory_sink(store.clone());
    let mut closer = a.clone();
    a.feed(Task::new(13)).await.unwrap();
    // a reserves the next send and idles.
    let _ = a.poll_ready_unpin(&mut noop());

    soon(closer.close()).await.unwrap();
    assert!(store.0.lock().unwrap().closed);
    assert!(soon(a.flush()).await.is_err());
}

#[tokio::test]
async fn closing_a_memory_sink_reports_every_error_and_closes() {
    // An error of closing, for a handle that sent nothing.
    let store = Store::default();
    store.set(|state| state.close_fails = true);
    assert!(memory_sink(store).close().await.is_err());

    // The error of an earlier write that another handle completed.
    let store = Store::default();
    store.set(|state| state.bad = Some(13));
    let mut a = memory_sink(store.clone());
    let mut b = a.clone();
    a.feed(Task::new(13)).await.unwrap();
    b.send(Task::new(2)).await.unwrap();
    assert!(a.close().await.is_err());
    assert!(store.0.lock().unwrap().closed);
}

#[tokio::test]
async fn one_task_can_feed_two_handles_before_it_reads() {
    let (sender, mut receiver) = futures_channel::mpsc::channel::<Task<u32>>(8);
    let mut a = memory_sink(sender.sink_map_err(MemoryStorageError::SendError));
    let mut b = a.clone();
    soon(async {
        for value in 0..3 {
            a.feed(Task::new(value)).await.unwrap();
            b.feed(Task::new(value)).await.unwrap();
        }
        for _ in 0..6 {
            receiver.next().await.unwrap();
        }
    })
    .await;
}

async fn stale_failed_leftover<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.bad = Some(1));
    assert!(a.send(Task::new(1)).await.is_err());

    // `b` flushes `a`'s empty leftover cleanly, then fails with its own leftover task 2.
    store.set(|state| {
        state.bad = Some(2);
        state.keeps_failed = true;
    });
    assert!(soon(b.send(Task::new(2))).await.is_err());

    // `a`'s earlier failure was already cleared by `b`'s successful flush; `a.flush()` must
    // neither steal `b`'s error nor clear `b`'s leftover.
    soon(a.flush())
        .await
        .expect("stale failed handle must not steal another handle's leftover error");
    assert!(
        soon(b.flush()).await.is_err(),
        "b must still observe its own leftover failure"
    );
    store.set(|state| state.bad = None);
    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

async fn stale_failed_active_owner<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.bad = Some(1));
    assert!(a.send(Task::new(1)).await.is_err());

    // `b` flushes cleanly, then holds an unflushed batch while the store is shut.
    store.set(|state| state.bad = None);
    soon(b.send(Task::new(2))).await.unwrap();
    store.set(|state| state.shut = true);
    b.feed(Task::new(3)).await.unwrap();

    // `a` is idle with a stale failure and must not barge into `b`'s active flush.
    assert!(
        matches!(poll_once(&mut a.flush()), Poll::Ready(Ok(()))),
        "stale failed handle barged into another handle's active batch"
    );
    assert_eq!(store.stored(), [2]);
    store.set(|state| state.shut = false);
    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), [2, 3]);
}

async fn collected_stale_failure<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    store.set(|state| state.bad = Some(1));
    a.feed(Task::new(1)).await.unwrap();

    // `b` flushes `a`'s task 1 (settling `a` with an error), then flushes cleanly and sends 2.
    soon(b.send(Task::new(2))).await.unwrap();

    // `b` now fails with its own kept leftover task 3.
    store.set(|state| {
        state.bad = Some(3);
        state.keeps_failed = true;
    });
    assert!(soon(b.send(Task::new(3))).await.is_err());

    // `a` collects its own settled error for task 1, then retries flush: it must not steal
    // `b`'s leftover error for task 3.
    assert!(soon(a.flush()).await.is_err());
    soon(a.flush())
        .await
        .expect("collected stale failure must not steal later handle's error");
    assert!(
        soon(b.flush()).await.is_err(),
        "b must still observe its own leftover failure"
    );
    store.set(|state| state.bad = None);
    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), [2, 3]);
}

#[tokio::test]
async fn three_shared_producers_all_advance_on_two_step_readiness() {
    async fn run<H: Handle>(store: Store, mut p1: H) {
        let mut p2 = p1.clone();
        let mut p3 = p1.clone();

        // Put all three handles in waiting.line in order: p1 (1), p2 (2), p3 (3).
        store.set(|state| state.full = true);
        assert!(p1.poll_ready_unpin(&mut noop()).is_pending());
        assert!(p2.poll_ready_unpin(&mut noop()).is_pending());
        assert!(p3.poll_ready_unpin(&mut noop()).is_pending());

        // Switch to 2-step readiness where flushing resets preparation and takes 1ms.
        store.set(|state| {
            state.full = false;
            state.two_steps = true;
            state.undoes_steps = true;
            state.delay = Some(Duration::from_millis(1));
        });

        let done = Arc::new(AtomicBool::new(false));
        let start = |mut p: H, base: u32, done: Arc<AtomicBool>| {
            tokio::spawn(async move {
                let mut i = 0u32;
                while !done.load(Ordering::Acquire) {
                    p.send(Task::new(base + i)).await.unwrap();
                    i = i.wrapping_add(1);
                }
            })
        };

        let t2 = start(p2, 2000, Arc::clone(&done));
        let t3 = start(p3, 3000, Arc::clone(&done));

        let res = tokio::time::timeout(Duration::from_secs(2), async {
            for i in 0..5u32 {
                p1.send(Task::new(1000 + i)).await.unwrap();
            }
        })
        .await;

        done.store(true, Ordering::Release);
        let _ = t2.await;
        let _ = t3.await;

        res.expect("producer 1 starved behind other producers on 2-step readiness");
    }

    let store = Store::default();
    run(store.clone(), backend!(store).shared()).await;
    let store = Store::default();
    run(store.clone(), memory_sink(store)).await;
    let store = Store::default();
    run(store.clone(), shared_pipe!(no_source(), store)).await;
}

#[tokio::test]
async fn nested_shared_double_flush_failure_does_not_mix_batches() {
    // Variant A: second failure clears after one poll_ready error; o2 must not mix with [1, 2].
    let store = Store::default();
    let lower = backend!(store.clone()).shared();
    let mut holder = lower.clone();
    let outer = lower.clone().shared();
    let mut o1 = outer.clone();
    let mut o2 = outer.clone();

    store.set(|state| state.shut = true);
    let mut hold = holder.send(Task::new(10));
    assert!(poll_once(&mut hold).is_pending());

    o1.feed(Task::new(1)).await.unwrap();
    o1.feed(Task::new(2)).await.unwrap();
    store.set(|state| state.shut = false);
    soon(hold).await.unwrap();

    store.set(|state| state.not_ready = true);
    assert!(soon(o1.flush()).await.is_err());

    store.set(|state| {
        state.not_ready = true;
        state.bad = Some(1);
    });
    soon(o2.send(Task::new(3)))
        .await
        .expect("o2 must not fail with or mix into o1's leftover batch");
    assert_eq!(store.stored(), [10, 3]);
    assert_eq!(store.0.lock().unwrap().lost, vec![vec![1, 2]]);

    // Variant B: repeated failure without bad task must still flush [1, 2] and [3] separately.
    let store = Store::default();
    let lower = backend!(store.clone()).shared();
    let mut holder = lower.clone();
    let outer = lower.clone().shared();
    let mut o1 = outer.clone();
    let mut o2 = outer.clone();

    store.set(|state| state.shut = true);
    let mut hold = holder.send(Task::new(10));
    assert!(poll_once(&mut hold).is_pending());

    o1.feed(Task::new(1)).await.unwrap();
    o1.feed(Task::new(2)).await.unwrap();
    store.set(|state| state.shut = false);
    soon(hold).await.unwrap();

    store.set(|state| state.not_ready = true);
    assert!(soon(o1.flush()).await.is_err());

    store.set(|state| state.not_ready = true);
    soon(o2.send(Task::new(3))).await.unwrap();
    assert_eq!(store.stored(), [10, 1, 2, 3]);
    assert_eq!(store.0.lock().unwrap().writes, 3);
}

#[tokio::test]
async fn shared_and_memory_sink_report_failure_of_tasks_held_before() {
    for closes in [false, true] {
        let store = Store::default();
        store.set(|state| state.bad = Some(13));
        let mut destination = backend!(store.clone());
        destination.feed(Task::new(13)).await.unwrap();
        let mut shared = destination.shared();
        let res = if closes {
            soon(shared.close()).await
        } else {
            soon(shared.flush()).await
        };
        assert!(res.is_err(), "shared closes={closes} swallowed error");
    }

    let store = Store::default();
    store.set(|state| state.bad = Some(13));
    let mut raw = store.clone();
    raw.feed(Task::new(13)).await.unwrap();
    let mut mem = memory_sink(store);
    assert!(
        soon(mem.flush()).await.is_err(),
        "memory sink swallowed error"
    );
}

#[tokio::test]
async fn closing_a_pipe_sink_beside_a_worker_is_woken_when_destination_opens() {
    // Same-task variant.
    let store = Store::default();
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    store.set(|state| state.shut = true);
    let mut closed = false;
    let store_open = store.clone();
    let open = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        store_open.set(|state| state.shut = false);
    });
    let res = tokio::time::timeout(
        Duration::from_millis(500),
        poll_fn(|cx| {
            if !closed && SinkExt::<Task<u32>>::poll_close_unpin(&mut pipe, cx).is_ready() {
                closed = true;
            }
            if !closed {
                assert!(poll_worker(&mut pipe, cx).is_none());
                return Poll::Pending;
            }
            Poll::Ready(())
        }),
    )
    .await;
    open.await.unwrap();
    res.expect("same-task pipe sink close missed wakeup when destination opened");

    // Two-task variant.
    let store = Store::default();
    let pipe = Arc::new(AsyncMutex::new(
        no_source().pipe_to(backend!(store.clone())),
    ));
    store.set(|state| state.shut = true);
    {
        let mut guard = pipe.lock().await;
        assert!(SinkExt::<Task<u32>>::poll_close_unpin(&mut *guard, &mut noop()).is_pending());
    }
    let pipe_close = Arc::clone(&pipe);
    let closer = tokio::spawn(async move {
        poll_fn(|cx| {
            let mut lock = pipe_close.lock();
            let mut guard = match lock.poll_unpin(cx) {
                Poll::Ready(g) => g,
                Poll::Pending => return Poll::Pending,
            };
            SinkExt::<Task<u32>>::poll_close_unpin(&mut *guard, cx)
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    {
        let mut guard = pipe.lock().await;
        assert!(poll_worker(&mut *guard, &mut noop()).is_none());
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    store.set(|state| state.shut = false);
    tokio::time::timeout(Duration::from_millis(500), closer)
        .await
        .expect("two-task pipe sink close missed wakeup when destination opened")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn pipe_source_error_releases_reserved_memory_sink_readiness() {
    for emit_first in [false, true] {
        let store = Store::default();
        let mut sink = memory_sink(store.clone());
        let storage = MemoryStorage::new_with(sink.clone(), stream::pending().boxed());
        let items: Vec<Result<u32, std::io::Error>> = if emit_first {
            vec![Ok(1u32), Err(std::io::Error::other("source failed"))]
        } else {
            vec![Err(std::io::Error::other("source failed"))]
        };
        let mut pipe = stream::iter(items).pipe_to(storage);

        let worker = WorkerContext::new("worker");
        let err = poll_fn(|cx| {
            if let Poll::Ready(Err(e)) = pipe.poll_ready(cx, &worker) {
                return Poll::Ready(e);
            }
            match pipe.poll_next(cx, &worker) {
                Poll::Ready(Some(Err(e))) => Poll::Ready(e),
                Poll::Ready(other) => panic!("expected source error, got {other:?}"),
                Poll::Pending => Poll::Pending,
            }
        });
        let _ = tokio::time::timeout(Duration::from_millis(500), err)
            .await
            .expect("pipe did not yield source error");

        // Keep `pipe` alive; sibling `MemorySink` clone must still be able to send.
        tokio::time::timeout(Duration::from_millis(500), sink.send(Task::new(7)))
            .await
            .unwrap_or_else(|_| panic!("sibling MemorySink deadlocked (emit_first={emit_first})"))
            .unwrap();
        drop(pipe);
        if emit_first {
            assert_eq!(store.stored(), [1, 7]);
        } else {
            assert_eq!(store.stored(), [7]);
        }
    }
}

#[tokio::test]
async fn closing_one_shared_pipe_worker_is_not_starved_by_another_worker_sending() {
    for (delay_ms, timeout_ms) in [(10, 300), (115, 900)] {
        let store = Store::default();
        store.set(|state| state.delay = Some(Duration::from_millis(delay_ms)));
        let mut w1 = stream::repeat_with(|| Ok::<_, std::io::Error>(1u32))
            .pipe_to(queue!(store.clone()))
            .max_waiting(1024)
            .shared();
        let mut w2 = w1.clone();

        // Prime w2 so piped.is_due() == true and an async flush is in-flight.
        assert!(poll_worker(&mut w2, &mut noop()).is_none());

        let done = Arc::new(AtomicBool::new(false));
        let done_w2 = Arc::clone(&done);
        let sender = tokio::spawn(async move {
            let worker = WorkerContext::new("worker-2");
            while !done_w2.load(Ordering::Acquire) {
                let _ = poll_fn(|cx| {
                    if let Poll::Ready(Err(e)) = w2.poll_ready(cx, &worker) {
                        return Poll::Ready(Some(e));
                    }
                    match w2.poll_next(cx, &worker) {
                        Poll::Ready(Some(Err(e))) => Poll::Ready(Some(e)),
                        Poll::Ready(_) => Poll::Ready(None),
                        Poll::Pending => Poll::Pending,
                    }
                })
                .await;
                tokio::task::yield_now().await;
            }
        });

        let worker1 = WorkerContext::new("worker-1");
        let closed = tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            poll_fn(|cx| Backend::poll_close(&mut w1, cx, &worker1)),
        )
        .await;

        done.store(true, Ordering::Release);
        let _ = sender.await;

        closed
            .unwrap_or_else(|_| panic!("closing worker 1 starved (delay_ms={delay_ms})"))
            .unwrap();
        let stored = store.stored().len();
        assert!(
            stored <= 128,
            "closing worker 1 waited for too many extra tasks (delay_ms={delay_ms}): {stored}"
        );
    }

    // Cancelled poll_close while room.has_room == true and flushes_wait == true must not
    // permanently freeze source consumption once flushes_wait clears and PATIENCE elapses.
    let store = Store::default();
    let (tx, rx) = futures_channel::mpsc::unbounded::<Result<u32, std::io::Error>>();
    let mut w1 = rx.pipe_to(queue!(store.clone())).shared();
    let mut w2 = w1.clone();
    let mut producer = w1.clone();

    // Reserve room.has_room = true via producer poll_ready.
    assert!(producer.poll_ready_unpin(&mut noop()).is_ready());
    store.set(|state| state.flushes_wait = true);

    // Poll close once (arms closing_grace and registers SinkClose), then drop/cancel it.
    let worker1 = WorkerContext::new("worker-1");
    assert!(Backend::poll_close(&mut w1, &mut noop(), &worker1).is_pending());
    drop(w1);

    // Clear flushes_wait without waking Pipe's relay, wait past PATIENCE (100ms), then push.
    {
        let mut state = store.0.lock().unwrap();
        state.flushes_wait = false;
        state.waker = None;
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    tx.unbounded_send(Ok(42)).unwrap();

    let worker2 = WorkerContext::new("worker-2");
    let got = tokio::time::timeout(
        Duration::from_millis(500),
        poll_fn(|cx| {
            let _ = w2.poll_ready(cx, &worker2);
            match w2.poll_next(cx, &worker2) {
                Poll::Ready(Some(Ok(task))) => Poll::Ready(task.args),
                Poll::Ready(Some(Err(e))) => panic!("unexpected worker error: {e:?}"),
                Poll::Ready(None) => panic!("unexpected EOF"),
                Poll::Pending => Poll::Pending,
            }
        }),
    )
    .await
    .expect("surviving worker stayed frozen after cancelled poll_close");
    assert_eq!(got, 42);
}

#[tokio::test]
async fn idle_pipe_worker_does_not_hammer_or_crash_on_producer_failed_full_destination() {
    let store = Store::default();
    let mut producer = no_source().pipe_to(queue!(store.clone())).shared();
    let mut worker = producer.clone();
    store.set(|state| {
        state.keeps_failed = true;
        state.down = true;
        state.room = Some(1);
    });

    // Poll worker once first so source_waker.may_have_task becomes false.
    assert!(poll_worker(&mut worker, &mut noop()).is_none());

    producer.feed(Task::new(1)).await.unwrap();
    producer.flush().await.unwrap_err();
    // Vector A: idle worker polled BEFORE producer re-enters waiting.line must not crash.
    assert!(poll_worker(&mut worker, &mut noop()).is_none());

    // Put producer in waiting.line before starting the concurrent idle worker poll.
    assert!(producer.poll_ready_unpin(&mut noop()).is_pending());
    let before = store.0.lock().unwrap().writes;

    // Vector B: run longer than LONGEST_WAIT_OF_WORKER (1s).
    let worker_ctx = WorkerContext::new("worker");
    let run = tokio::time::timeout(Duration::from_millis(1200), async {
        let p = poll_fn(|cx| producer.poll_ready_unpin(cx));
        let w = poll_fn(|cx| {
            let _ = worker.poll_ready(cx, &worker_ctx);
            match worker.poll_next(cx, &worker_ctx) {
                Poll::Ready(Some(Err(e))) => Poll::Ready(Some(e)),
                Poll::Ready(Some(Ok(_)) | None) | Poll::Pending => Poll::Pending,
            }
        });
        tokio::select! {
            r = p => panic!("producer unexpectedly resolved: {r:?}"),
            e = w => e.expect("worker stopped unexpectedly"),
        }
    })
    .await;

    assert!(
        run.is_err(),
        "worker crashed or producer returned early: {run:?}"
    );
    let after = store.0.lock().unwrap().writes;
    assert!(
        after - before < 25,
        "idle worker hammered failing flush: {} writes in 1200ms",
        after - before
    );

    // Recovery: once destination comes back, producer completes cleanly and worker drains task 1.
    store.set(|state| state.down = false);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(500),
            poll_fn(|cx| {
                let _ = worker.poll_ready(cx, &worker_ctx);
                if let Poll::Ready(Some(Ok(task))) = worker.poll_next(cx, &worker_ctx) {
                    return Poll::Ready(task.args);
                }
                let _ = producer.poll_ready_unpin(cx);
                Poll::Pending
            }),
        )
        .await
        .expect("worker did not recover task after destination opened")
            == 1
    );
}

#[tokio::test]
async fn pipe_poll_close_does_not_steal_producer_unflushed_or_kept_error() {
    // Variant A: producer has unflushed task 13 and reserved room.has_room = true.
    let store = Store::default();
    store.set(|state| state.bad = Some(13));
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    pipe.feed(Task::new(13)).await.unwrap();
    assert!(pipe.poll_ready_unpin(&mut noop()).is_ready());
    let worker = WorkerContext::new("worker");
    soon(poll_fn(|cx| Backend::poll_close(&mut pipe, cx, &worker)))
        .await
        .expect("Backend::poll_close must not steal producer's unflushed batch error");
    assert!(
        soon(pipe.flush()).await.is_err(),
        "producer must still observe its own write error on flush"
    );

    // Variant B: producer has a kept failed batch and reserved room.has_room = true.
    let store = Store::default();
    store.set(|state| {
        state.bad = Some(13);
        state.keeps_failed = true;
    });
    let mut pipe = no_source().pipe_to(backend!(store.clone()));
    pipe.send(Task::new(13)).await.unwrap_err();
    assert!(pipe.poll_ready_unpin(&mut noop()).is_ready());
    soon(poll_fn(|cx| Backend::poll_close(&mut pipe, cx, &worker)))
        .await
        .expect("Backend::poll_close must not leak producer's kept-batch error");
}

#[tokio::test]
async fn two_step_poll_room_self_wake_does_not_clobber_backend_wakeup() {
    struct HookBackend {
        store: Store,
        backend_waker: Arc<Mutex<Option<Waker>>>,
        trigger: Arc<AtomicBool>,
        ready_task: Arc<Mutex<Option<u32>>>,
    }

    impl Backend for HookBackend {
        type Task = Task<u32>;
        type Error = MemoryStorageError;

        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
            _ctx: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn poll_next(
            &mut self,
            cx: &mut Context<'_>,
            _ctx: &WorkerContext,
        ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
            if let Some(id) = self.ready_task.lock().unwrap().take() {
                return Poll::Ready(Some(Ok(Task::new(id))));
            }
            *self.backend_waker.lock().unwrap() = Some(cx.waker().clone());
            Poll::Pending
        }

        fn poll_close(
            &mut self,
            _cx: &mut Context<'_>,
            _ctx: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    impl miju_core::backend::BackendConfig for HookBackend {
        type Id = miju_core::task::task_id::TaskId;
        type Args = u32;
        type Kind = ();
        type Config = ();
        type Layer = ();
        fn config(&self) -> &Self::Config {
            &()
        }
        fn middleware(&mut self, _worker: &mut WorkerContext) -> Self::Layer {}
    }

    impl miju_core::backend::WireFormatBackend for HookBackend {
        type Codec = Identity;
        type Compact = u32;
        fn codec(&self) -> &Self::Codec {
            &Identity
        }
    }

    impl Sink<Task<u32>> for HookBackend {
        type Error = MemoryStorageError;

        fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            let this = self.get_mut();
            let answer = Pin::new(&mut this.store).poll_ready(cx);
            if answer.is_pending() && this.trigger.swap(false, Ordering::AcqRel) {
                *this.ready_task.lock().unwrap() = Some(99);
                if let Some(waker) = this.backend_waker.lock().unwrap().take() {
                    waker.wake();
                }
            }
            answer
        }

        fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
            Pin::new(&mut self.store).start_send(task)
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Pin::new(&mut self.store).poll_flush(cx)
        }

        fn poll_close(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Pin::new(&mut self.store).poll_close(cx)
        }
    }

    let store = Store::default();
    let trigger = Arc::new(AtomicBool::new(false));
    let shared = HookBackend {
        store: store.clone(),
        backend_waker: Arc::new(Mutex::new(None)),
        trigger: Arc::clone(&trigger),
        ready_task: Arc::new(Mutex::new(None)),
    }
    .shared();
    let mut p1 = shared.clone();
    let mut p2 = shared.clone();
    let mut worker = shared;

    // Park worker in relay.waiting.backend.
    let worker_ctx = WorkerContext::new("worker");
    let worker_task = tokio::spawn(async move {
        poll_fn(|cx| {
            let _ = worker.poll_ready(cx, &worker_ctx);
            match worker.poll_next(cx, &worker_ctx) {
                Poll::Ready(Some(Ok(task))) => Poll::Ready(task.args),
                Poll::Ready(other) => panic!("unexpected worker result: {other:?}"),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Put p1 and p2 into waiting.line so others_in_line(&p1) == true.
    store.set(|state| state.full = true);
    assert!(p1.poll_ready_unpin(&mut noop()).is_pending());
    assert!(p2.poll_ready_unpin(&mut noop()).is_pending());

    // Switch to 2-step readiness and arm trigger so backend wakes during p1's self-wake poll.
    store.set(|state| {
        state.full = false;
        state.two_steps = true;
    });
    trigger.store(true, Ordering::Release);

    assert!(p1.poll_ready_unpin(&mut noop()).is_ready());
    let task_id = tokio::time::timeout(Duration::from_millis(500), worker_task)
        .await
        .expect("parked worker hung because 2-step poll_room clobbered backend wakeup")
        .unwrap();
    assert_eq!(task_id, 99);
}
