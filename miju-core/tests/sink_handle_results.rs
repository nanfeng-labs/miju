//! Several handles over one sink: each handle gets the result of its own tasks,
//! and a handle that is idle, cancelled, or dropped holds up nobody.
#![cfg(feature = "shared")]

use std::{
    convert::Infallible,
    fmt::Debug,
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use futures_util::{
    FutureExt, Sink, SinkExt, StreamExt, lock::Mutex as AsyncMutex, stream, task::noop_waker_ref,
};
use miju_core::{
    backend::{
        Backend,
        codec::Codec,
        custom::BackendBuilder,
        dequeue::VecDequeBackend,
        ext::{BackendExt, pipe::PipeExt},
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
    close_fails: bool,
    closed: bool,
    /// Every write takes this long.
    delay: Option<Duration>,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
    /// Writes fail and stay pending at random.
    random: Option<Random>,
    waker: Option<Waker>,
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
            let failed = std::mem::take(&mut state.fail_next)
                || state.down
                || state.bad.is_some_and(|bad| batch.contains(&bad));
            if !failed {
                state.stored.append(&mut batch);
                continue;
            }
            if state.keeps_failed {
                batch.append(&mut state.buffer);
                state.buffer = batch;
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
            if std::mem::take(&mut state.not_ready) {
                return Poll::Ready(error("not ready"));
            }
            let held = state.buffer.len() + state.writing.as_ref().map_or(0, Vec::len);
            if state.capacity.is_none_or(|capacity| held < capacity) {
                return Poll::Ready(Ok(()));
            }
        }
        self.poll_write(cx)
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        let mut state = self.0.lock().unwrap();
        let refused = state.refused == Some(task.args);
        if !refused || state.keeps_refused {
            state.buffer.push(task.args);
        }
        if refused { error("refused") } else { Ok(()) }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_write(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let written = std::task::ready!(self.poll_write(cx));
        let mut state = self.0.lock().unwrap();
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
            .fetcher(|_, _, _| stream::pending::<Result<Option<Task<u32>>, MemoryStorageError>>())
            .sink(|store: &mut Store, _| store.clone())
            .build()
            .unwrap()
            .with_codec(Identity)
    };
}

/// Runs a scenario over clones of a `MemorySink` and over `Shared` handles.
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
    store.set(|state| state.bad = Some(13));
    assert!(b.send(Task::new(13)).await.is_err());
    a.send(Task::new(1)).await.unwrap();
    a.feed(Task::new(2)).await.unwrap();
    store.set(|state| state.shut = true);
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
            store.set(|state| state.fail_next = true);
            assert!(b.send(Task::new(9)).await.is_err());
        }
        a.feed(keyed(1)).await.unwrap();
        assert!(a.poll_ready_unpin(&mut noop()).is_ready());
        store.set(|state| state.shut = true);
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
        assert_eq!(store.stored(), [1, 3]);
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
