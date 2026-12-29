//! Several handles over one sink that is full: some sinks have room again only once
//! somebody flushes them, others as soon as a worker takes a task.
#![cfg(feature = "shared")]

use std::{
    cell::Cell,
    convert::Infallible,
    fmt::{self, Debug, Formatter},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker, ready},
    time::{Duration, Instant},
};

use futures_util::{
    FutureExt, Sink, SinkExt, Stream, StreamExt,
    future::{join, join_all, poll_fn},
    lock::Mutex as AsyncMutex,
    stream,
    task::noop_waker_ref,
};
use miju_core::{
    backend::{
        Backend,
        codec::Codec,
        custom::BackendBuilder,
        ext::{BackendExt, pipe::PipeExt},
        memory::{MemorySink, MemoryStorage, MemoryStorageError},
    },
    task::Task,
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

type Pause = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Default)]
struct State {
    buffer: Vec<u32>,
    writes: Vec<Vec<u32>>,
    flushes: usize,
    /// How many tasks fit into the buffer, together with the queue if there is one.
    room: usize,
    /// Written tasks wait here until a worker takes them.
    queue: Option<usize>,
    /// Writes stay pending.
    shut: bool,
    /// It wakes only whoever polled it last, also if that was for a task to work on.
    fetches: bool,
    /// It can close without writing.
    closes: bool,
    /// A write takes this long. Meanwhile the buffer has room for other tasks.
    write_time: Option<Duration>,
    writing: Option<(Vec<u32>, Pause)>,
    /// It writes the tasks one after the other, and has no room before the last is written.
    one_by_one: bool,
    /// A flush never ends, and wakes whoever polled it last with each of these.
    ticks: Option<Pin<Box<dyn Stream<Item = ()> + Send>>>,
    /// Others send these directly when the next flush ends.
    sent_by_others: Vec<u32>,
    /// A flush needs another poll, even if there is nothing to write.
    round_trip: bool,
    answers: bool,
    /// Writes fail, and the tasks stay in the buffer.
    down: bool,
    /// A write with this task fails, and its tasks are lost.
    bad: Option<u32>,
    /// It gets ready for each task only after this, and a flush starts it again.
    prepares: Option<fn() -> Pause>,
    preparing: Option<Pause>,
    prepared: bool,
    /// A flush does not start it again.
    goes_on: bool,
    /// Once it is ready, it can also write again, and needs no more time.
    connects: bool,
    /// While it is full, it wakes whoever asked at once.
    spins: bool,
    /// The next answer to whoever asks for room is an error.
    refuses: bool,
    /// Whoever asked last, unless it got an answer.
    waker: Option<Waker>,
}

/// Has room for a few tasks and never flushes by itself.
#[derive(Clone)]
struct Store(Arc<Mutex<State>>);

impl Debug for Store {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("Store")
    }
}

impl Store {
    fn new(room: usize) -> Self {
        let state = State {
            room,
            ..State::default()
        };
        Self(Arc::new(Mutex::new(state)))
    }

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

    fn get<T>(&self, read: impl FnOnce(&State) -> T) -> T {
        read(&self.0.lock().unwrap())
    }

    fn stored(&self) -> Vec<u32> {
        self.get(|state| state.writes.concat())
    }
}

fn error<T>(message: &'static str) -> Result<T, MemoryStorageError> {
    Err(MemoryStorageError::Other(message.into()))
}

impl Sink<Task<u32>> for Store {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let mut state = self.0.lock().unwrap();
        if std::mem::take(&mut state.refuses) {
            state.waker = None;
            return Poll::Ready(error("not now"));
        }
        let writes = state.one_by_one && (state.writing.is_some() || !state.buffer.is_empty());
        if writes || state.buffer.len() + state.queue.unwrap_or(0) >= state.room {
            if state.spins {
                cx.waker().wake_by_ref();
            }
            state.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if let Some(prepare) = state.prepares.filter(|_| !state.prepared) {
            ready!(
                state
                    .preparing
                    .get_or_insert_with(prepare)
                    .as_mut()
                    .poll(cx)
            );
            state.preparing = None;
            state.prepared = true;
            if state.connects {
                state.prepares = None;
                state.down = false;
            }
        }
        state.waker = None;
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        let mut state = self.0.lock().unwrap();
        assert!(
            state.buffer.len() + state.queue.unwrap_or(0) < state.room,
            "no room for {}",
            task.args
        );
        state.buffer.push(task.args);
        state.prepared = false;
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let mut state = self.0.lock().unwrap();
        state.flushes += 1;
        if !state.goes_on {
            state.preparing = None;
            state.prepared = false;
        }
        if let Some(ticks) = &mut state.ticks {
            while ticks.poll_next_unpin(cx).is_ready() {}
            return Poll::Pending;
        }
        while state.one_by_one && (state.writing.is_some() || !state.buffer.is_empty()) {
            if state.writing.is_none() {
                let pause = tokio::time::sleep(state.write_time.unwrap());
                state.writing = Some((vec![state.buffer.remove(0)], Box::pin(pause)));
            }
            ready!(state.writing.as_mut().unwrap().1.as_mut().poll(cx));
            let (written, _) = state.writing.take().unwrap();
            state.writes.push(written);
        }
        if state.round_trip {
            state.answers = !state.answers;
            if state.answers {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
        }
        if let Some(time) = state.write_time {
            if state.writing.is_none() && !state.buffer.is_empty() {
                let batch = std::mem::take(&mut state.buffer);
                state.writing = Some((batch, Box::pin(tokio::time::sleep(time))));
                if let Some(waker) = state.waker.take() {
                    waker.wake();
                }
            }
            if let Some((_, pause)) = &mut state.writing {
                ready!(pause.as_mut().poll(cx));
                let (mut batch, _) = state.writing.take().unwrap();
                batch.append(&mut state.buffer);
                state.buffer = batch;
            }
        }
        if state.buffer.is_empty() {
            return Poll::Ready(Ok(()));
        }
        if state.shut {
            state.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if state.down {
            return Poll::Ready(error("write failed"));
        }
        let batch = std::mem::take(&mut state.buffer);
        if state.bad.is_some_and(|bad| batch.contains(&bad)) {
            return Poll::Ready(error("bad task"));
        }
        if let Some(queue) = &mut state.queue {
            *queue += batch.len();
        }
        state.writes.push(batch);
        state.buffer = std::mem::take(&mut state.sent_by_others);
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.0.lock().unwrap().closes {
            return Poll::Ready(Ok(()));
        }
        self.poll_flush(cx)
    }
}

type Source = Pin<Box<dyn Stream<Item = Result<u32, Infallible>> + Send>>;
type Boxed = Box<dyn Sink<Task<u32>, Error = MemoryStorageError> + Send + Sync + Unpin>;

fn memory_sink(store: Store) -> MemorySink<u32> {
    MemorySink::new(Arc::new(AsyncMutex::new(Box::new(store) as Boxed)))
}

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

macro_rules! shared {
    ($store:expr) => {
        backend!($store).shared()
    };
}

/// Runs a scenario over clones of a `MemorySink`, over `Shared` handles, and over
/// handles of a `Shared` that is shared again.
macro_rules! each {
    ($($scenario:ident($room:expr) => $memory:ident, $shared:ident, $nested:ident;)*) => {
        $(
            #[tokio::test]
            async fn $memory() {
                let store = Store::new($room);
                $scenario(store.clone(), memory_sink(store)).await;
            }

            #[tokio::test]
            async fn $shared() {
                let store = Store::new($room);
                $scenario(store.clone(), shared!(store)).await;
            }

            #[tokio::test]
            async fn $nested() {
                let store = Store::new($room);
                $scenario(store.clone(), shared!(store).shared()).await;
            }
        )*
    };
}

each! {
    more_than_fits(3) => a_memory_sink_handle_feeds_more_than_fits, a_shared_handle_feeds_more_than_fits, a_nested_handle_feeds_more_than_fits;
    spins_while_full(3) => a_full_memory_sink_can_wake_its_handles_at_once, a_full_shared_sink_can_wake_its_handles_at_once, a_full_nested_sink_can_wake_its_handles_at_once;
    failed_tasks_fill_it(2) => a_memory_sink_full_of_failed_tasks_can_go_on, a_shared_sink_full_of_failed_tasks_can_go_on, a_nested_sink_full_of_failed_tasks_can_go_on;
    filled_before(2) => a_full_sink_can_become_a_memory_sink, a_full_sink_can_be_shared, a_full_sink_can_be_shared_twice;
    waits_for_a_worker(3) => memory_sink_handles_wait_quietly_for_a_worker, shared_handles_wait_quietly_for_a_worker, nested_handles_wait_quietly_for_a_worker;
    larger_than_the_queue(3) => a_memory_sink_batch_can_be_larger_than_the_queue, a_shared_batch_can_be_larger_than_the_queue, a_nested_batch_can_be_larger_than_the_queue;
    prepares_again(100) => a_memory_sink_can_take_long_to_prepare, a_shared_sink_can_take_long_to_prepare, a_nested_sink_can_take_long_to_prepare;
    prepares_for_longer(100) => a_memory_sink_can_prepare_for_longer_than_a_flush, a_shared_sink_can_prepare_for_longer_than_a_flush, a_nested_sink_can_prepare_for_longer_than_a_flush;
    prepares_during_a_flush(100) => a_memory_sink_can_prepare_while_a_flush_goes_on, a_shared_sink_can_prepare_while_a_flush_goes_on, a_nested_sink_can_prepare_while_a_flush_goes_on;
    writes_one_by_one(100) => a_memory_sink_can_write_for_long, a_shared_sink_can_write_for_long, a_nested_sink_can_write_for_long;
    ready_in_a_moment(100) => a_memory_sink_keeps_batches_whole, a_shared_sink_keeps_batches_whole, a_nested_sink_keeps_batches_whole;
    filled_by_others(2) => others_can_fill_a_memory_sink, others_can_fill_a_shared_sink, others_can_fill_a_nested_sink;
    connects_again(100) => a_memory_sink_handle_waits_for_a_connection, a_shared_handle_waits_for_a_connection, a_nested_handle_waits_for_a_connection;
    written_for_others(2) => a_memory_sink_handle_gets_no_error_of_an_earlier_write, a_shared_handle_gets_no_error_of_an_earlier_write, a_nested_handle_gets_no_error_of_an_earlier_write;
    written_for_others_again(2) => a_memory_sink_handle_gets_no_error_of_a_write_after_a_slow_one, a_shared_handle_gets_no_error_of_a_write_after_a_slow_one, a_nested_handle_gets_no_error_of_a_write_after_a_slow_one;
    room_before_the_flush_ends(2) => a_memory_sink_handle_can_get_room_during_a_flush, a_shared_handle_can_get_room_during_a_flush, a_nested_handle_can_get_room_during_a_flush;
    room_during_a_long_flush(2) => a_memory_sink_handle_can_get_room_during_a_long_flush, a_shared_handle_can_get_room_during_a_long_flush, a_nested_handle_can_get_room_during_a_long_flush;
    noticed_at_once(2) => a_memory_sink_handle_notices_the_end_of_a_long_flush, a_shared_handle_notices_the_end_of_a_long_flush, a_nested_handle_notices_the_end_of_a_long_flush;
    noticed_with_one_waker(2) => a_memory_sink_handle_notices_the_end_with_one_waker, a_shared_handle_notices_the_end_with_one_waker, a_nested_handle_notices_the_end_with_one_waker;
    noticed_after_wake_ups(2) => a_memory_sink_handle_notices_the_end_after_wake_ups, a_shared_handle_notices_the_end_after_wake_ups, a_nested_handle_notices_the_end_after_wake_ups;
    fails_after_long(2) => a_memory_sink_handle_gets_the_error_of_its_long_flush, a_shared_handle_gets_the_error_of_its_long_flush, a_nested_handle_gets_the_error_of_its_long_flush;
    written_after_giving_up(2) => a_memory_sink_handle_can_flush_after_it_gave_up, a_shared_handle_can_flush_after_it_gave_up, a_nested_handle_can_flush_after_it_gave_up;
    prepares_during_a_flush_with_steps(100) => a_memory_sink_can_prepare_while_a_flush_wakes, a_shared_sink_can_prepare_while_a_flush_wakes, a_nested_sink_can_prepare_while_a_flush_wakes;
    waits_again(2) => a_memory_sink_handle_waits_again_after_the_flush_of_another, a_shared_handle_waits_again_after_the_flush_of_another, a_nested_handle_waits_again_after_the_flush_of_another;
    written_late(2) => a_memory_sink_handle_gets_the_error_of_a_slow_write, a_shared_handle_gets_the_error_of_a_slow_write, a_nested_handle_gets_the_error_of_a_slow_write;
    answered_and_gone(2) => a_memory_sink_handle_can_leave_with_an_answer, a_shared_handle_can_leave_with_an_answer, a_nested_handle_can_leave_with_an_answer;
    flushed_on_request(2) => a_flush_of_a_memory_sink_handle_writes_what_was_there, a_flush_of_a_shared_handle_writes_what_was_there, a_flush_of_a_nested_handle_writes_what_was_there;
    written_by_another(2) => a_memory_sink_handle_makes_no_flush_twice, a_shared_handle_makes_no_flush_twice, a_nested_handle_makes_no_flush_twice;
    gives_up(2) => a_memory_sink_handle_that_gave_up_holds_up_nobody, a_shared_handle_that_gave_up_holds_up_nobody, a_nested_handle_that_gave_up_holds_up_nobody;
}

/// What the scenarios need from a handle.
trait Handle: Sink<Task<u32>, Error: Debug + Send> + Clone + Unpin + Send + 'static {}
impl<H: Sink<Task<u32>, Error: Debug + Send> + Clone + Unpin + Send + 'static> Handle for H {}

async fn soon<F: Future>(future: F) -> F::Output {
    let limit = Duration::from_secs(5);
    let started = Instant::now();
    let output = tokio::time::timeout(limit, future)
        .await
        .expect("nothing holds it up");
    // At its end, the timeout polls the future once more, although nothing woke it.
    assert!(started.elapsed() < limit, "it was woken");
    output
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    future.poll_unpin(&mut Context::from_waker(noop_waker_ref()))
}

async fn feed_all<H: Handle>(handle: &mut H, tasks: impl IntoIterator<Item = u32>) {
    for task in tasks {
        soon(handle.feed(Task::new(task))).await.unwrap();
    }
}

async fn more_than_fits<H: Handle>(store: Store, mut a: H) {
    let started = Instant::now();
    feed_all(&mut a, 1..=10).await;
    // Nobody waits longer than it takes to see that only a flush makes room.
    let time = started.elapsed();
    assert!(time < Duration::from_millis(1500), "it took {time:?}");
    soon(a.flush()).await.unwrap();
    assert_eq!(store.stored(), Vec::from_iter(1..=10));
}

async fn spins_while_full<H: Handle>(store: Store, mut a: H) {
    store.set(|state| state.spins = true);
    feed_all(&mut a, 1..=10).await;
    soon(a.flush()).await.unwrap();
    assert_eq!(store.stored(), Vec::from_iter(1..=10));
}

async fn failed_tasks_fill_it<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    feed_all(&mut a, [1, 2]).await;
    store.set(|state| state.down = true);
    assert!(soon(a.flush()).await.is_err());

    // Behind another `Shared`, both use the same handle of the inner one.
    let sends = async {
        while b.send(Task::new(3)).await.is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let store = &store;
    let recovers = async {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(store.stored().is_empty());
        store.set(|state| state.down = false);
    };
    let started = Instant::now();
    soon(async { tokio::join!(sends, recovers) }).await;
    assert_eq!(store.stored(), [1, 2, 3]);
    let time = started.elapsed();
    assert!(time < Duration::from_millis(900), "it took {time:?}");
}

async fn filled_before<H: Handle>(store: Store, mut a: H) {
    store.set(|state| state.buffer = vec![1, 2]);
    let started = Instant::now();
    soon(a.send(Task::new(3))).await.unwrap();
    let time = started.elapsed();
    assert!(time < Duration::from_millis(900), "it took {time:?}");
    assert_eq!(store.stored(), [1, 2, 3]);
}

async fn waits_for_a_worker<H: Handle>(store: Store, a: H) {
    store.set(|state| state.queue = Some(0));
    let sends = (0..5u32).map(|producer| {
        let mut handle = a.clone();
        tokio::spawn(async move {
            for task in 0..4 {
                handle.send(Task::new(10 * producer + task)).await.unwrap();
            }
        })
    });
    let sends = join_all(sends.collect::<Vec<_>>());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let flushes = store.get(|state| state.flushes);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(store.stored().len(), 3);
    assert_eq!(
        store.get(|state| state.flushes),
        flushes,
        "a flush makes no room"
    );

    let worker = async {
        while store.stored().len() < 20 {
            store.set(|state| state.queue = state.queue.map(|queue| queue.saturating_sub(1)));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let (sent, ()) = soon(async { tokio::join!(sends, worker) }).await;
    assert!(sent.iter().all(Result::is_ok));
}

async fn larger_than_the_queue<H: Handle>(store: Store, mut a: H) {
    store.set(|state| state.queue = Some(0));
    let sends = async {
        for task in 1..=10 {
            a.feed(Task::new(task)).await.unwrap();
        }
        a.flush().await.unwrap();
    };
    let worker = async {
        while store.stored().len() < 10 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            store.set(|state| state.queue = state.queue.map(|queue| queue.saturating_sub(1)));
        }
    };
    soon(async { tokio::join!(sends, worker) }).await;
    assert_eq!(store.stored(), Vec::from_iter(1..=10));
}

/// The tasks of `a` fill the store, which cannot write them for a while.
async fn reported_to_its_handle<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    feed_all(&mut a, [1, 2]).await;
    store.set(|state| state.down = true);
    let started = Instant::now();
    assert!(soon(a.feed(Task::new(3))).await.is_err());
    let time = started.elapsed();
    assert!(
        (Duration::from_millis(90)..Duration::from_millis(900)).contains(&time),
        "a waited for {time:?}"
    );

    // Now `a` knows, and the store may get room by itself.
    let flushes = store.get(|state| state.flushes);
    let waits = tokio::time::timeout(Duration::from_millis(300), a.feed(Task::new(3)));
    assert!(waits.await.is_err(), "a knows of its error");
    let mut send = b.send(Task::new(4));
    let waits = tokio::time::timeout(Duration::from_millis(500), &mut send);
    assert!(waits.await.is_err(), "it is not an error of b");
    let flushes = store.get(|state| state.flushes) - flushes;
    assert!((1..5).contains(&flushes), "{flushes} flushes in 800 ms");
    store.set(|state| state.down = false);
    soon(send).await.unwrap();
    assert!(soon(a.flush()).await.is_ok(), "a knows of its error");
    assert_eq!(store.stored(), [1, 2, 4]);
}

async fn prepares_again<H: Handle>(store: Store, a: H) {
    store.set(|state| {
        state.prepares = Some(|| Box::pin(tokio::time::sleep(Duration::from_millis(150))));
    });
    let sends = (0..3u32).map(|producer| {
        let mut handle = a.clone();
        async move {
            feed_all(&mut handle, 10 * producer..10 * producer + 2).await;
            handle.flush().await
        }
    });
    for sent in soon(join_all(sends)).await {
        sent.unwrap();
    }
    assert_eq!(store.stored().len(), 6);
}

/// Each flush makes it start again, and takes a moment itself.
async fn prepares_for_longer<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.prepares = Some(|| Box::pin(tokio::time::sleep(Duration::from_millis(1300))));
        state.round_trip = true;
    });
    soon(a.feed(Task::new(1))).await.unwrap();
}

/// It wakes whoever asked with every step, and each poll of the flush makes it start again.
async fn prepares_during_a_flush<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.buffer = vec![9];
        state.shut = true;
        state.prepares = Some(|| {
            Box::pin(async {
                for _ in 0..5 {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            })
        });
    });
    soon(a.feed(Task::new(1))).await.unwrap();
    assert!(store.get(|state| state.flushes) > 0);
}

/// Every write needs another poll of the flush.
async fn writes_one_by_one<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.buffer = (0..30).collect();
        state.one_by_one = true;
        state.write_time = Some(Duration::from_millis(50));
    });
    soon(a.feed(Task::new(30))).await.unwrap();
    assert_eq!(store.stored(), Vec::from_iter(0..30));
}

/// A sink that is not ready for a moment is not full.
async fn ready_in_a_moment<H: Handle>(store: Store, a: H) {
    let moments: [fn() -> Pause; 3] = [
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
    for moment in moments {
        store.set(|state| {
            state.prepares = Some(moment);
            state.writes.clear();
        });
        let mut handle = a.clone();
        feed_all(&mut handle, 1..=20).await;
        soon(handle.flush()).await.unwrap();
        assert_eq!(
            store.get(|state| state.writes.clone()),
            [Vec::from_iter(1..=20)]
        );
    }
}

/// Tasks can reach the sink without a handle, for example when a backend that is shared
/// writes a task back.
async fn filled_by_others<H: Handle>(store: Store, mut a: H) {
    soon(a.send(Task::new(1))).await.unwrap();
    store.set(|state| state.buffer = vec![2, 3]);
    soon(a.send(Task::new(4))).await.unwrap();
    assert_eq!(store.stored(), [1, 2, 3, 4]);
}

/// The store loses its connection during a write, keeps the task, and connects again by
/// itself. Until then a flush fails.
async fn connects_again<H: Handle>(store: Store, mut a: H) {
    for (is_same, goes_on) in [(true, true), (true, false), (false, true), (false, false)] {
        soon(a.feed(Task::new(1))).await.unwrap();
        store.set(|state| {
            state.writes.clear();
            state.down = true;
            state.connects = true;
            state.goes_on = goes_on;
            state.prepared = false;
            state.prepares = Some(|| Box::pin(tokio::time::sleep(Duration::from_millis(150))));
        });
        assert!(soon(a.flush()).await.is_err());
        let mut b = a.clone();
        let handle = if is_same { &mut a } else { &mut b };
        let sent = soon(handle.send(Task::new(2))).await;
        assert!(
            sent.is_ok(),
            "same: {is_same}, goes on: {goes_on}, {sent:?}"
        );
        assert_eq!(store.stored(), [1, 2]);
    }
}

/// The flush that `b` makes for room writes only the tasks of `a`. Once that write has
/// begun, there is room for the task of `b`.
async fn written_for_others<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    feed_all(&mut a, [1, 2]).await;
    store.set(|state| {
        state.down = true;
        state.write_time = Some(Duration::from_millis(5));
    });
    assert!(soon(a.flush()).await.is_err());
    let recovers = async {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let flushes = store.get(|state| state.flushes);
        assert!(flushes < 15, "it was polled {flushes} times for flushes");
        store.set(|state| state.down = false);
    };
    let (sent, ()) = soon(async { tokio::join!(b.send(Task::new(3)), recovers) }).await;
    sent.unwrap();
    assert_eq!(store.stored(), [1, 2, 3]);
}

/// The second flush for room takes long, so the handle does not wait for its end.
async fn written_for_others_again<H: Handle>(store: Store, mut a: H) {
    for (task, bad, time) in [(1, Some(9), 500), (2, None, 1300), (3, Some(9), 200)] {
        store.set(|state| {
            state.buffer = vec![8, 9];
            state.bad = bad;
            state.write_time = Some(Duration::from_millis(time));
        });
        soon(a.feed(Task::new(task))).await.unwrap();
        soon(a.flush()).await.unwrap();
        assert_eq!(store.stored().last(), Some(&task));
    }
}

/// There is room for the next task as soon as the write of the first two has begun.
/// The flush of some sinks ends only once a worker has taken every task.
async fn room_before_the_flush_ends<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.buffer = vec![8, 9];
        state.shut = true;
    });
    let task = tokio::spawn(async move {
        a.feed(Task::new(1)).await.unwrap();
        a
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(store.get(|state| state.flushes) > 0);
    store.set(|state| state.room = 3);
    let started = Instant::now();
    soon(task).await.unwrap();
    let time = started.elapsed();
    assert!(time < Duration::from_millis(1200), "it took {time:?}");
}

/// Nobody waits for the end of that flush any more.
async fn room_during_a_long_flush<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.buffer = vec![8, 9];
        state.shut = true;
    });
    let mut b = a.clone();
    let task = tokio::spawn(async move { feed_all(&mut a, [1, 2]).await });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(poll_once(&mut b.feed(Task::new(3))).is_pending());
    tokio::time::sleep(Duration::from_millis(1200)).await;
    store.set(|state| state.room = 4);
    let started = Instant::now();
    soon(task).await.unwrap();
    let time = started.elapsed();
    assert!(time < Duration::from_millis(400), "it took {time:?}");
}

/// Whoever needs room does not wait for the end of a pause.
async fn noticed_at_once<H: Handle>(store: Store, mut a: H) {
    // It ends at the beginning of a long pause.
    let time = Duration::from_millis(2350);
    store.set(|state| {
        state.buffer = vec![9];
        state.one_by_one = true;
        state.write_time = Some(time);
    });
    let mut b = a.clone();
    // Another handle polls the flush last, and does not wait for it.
    let gives_up = async move {
        tokio::time::sleep(time - Duration::from_millis(100)).await;
        let flushed = tokio::time::timeout(Duration::from_millis(10), b.flush()).await;
        assert!(flushed.is_err());
    };
    let started = Instant::now();
    let fed = async {
        soon(a.feed(Task::new(1))).await.unwrap();
        started.elapsed() - time
    };
    let (late, ()) = tokio::join!(fed, gives_up);
    assert!(late < Duration::from_millis(250), "{late:?} too late");
}

/// The sink wakes only whoever polled it last, for room or for the flush.
async fn noticed_with_one_waker<H: Handle>(store: Store, a: H) {
    noticed(store, a, false).await;
}

/// It also wakes it before the flush ends, again and again.
async fn noticed_after_wake_ups<H: Handle>(store: Store, a: H) {
    noticed(store, a, true).await;
}

async fn noticed<H: Handle>(store: Store, mut a: H, wakes_often: bool) {
    store.set(|state| {
        state.buffer = vec![8, 9];
        state.shut = true;
    });
    let task = tokio::spawn(async move { feed_all(&mut a, [1]).await });
    // This is at the beginning of a long pause.
    let end = tokio::time::Instant::now() + Duration::from_millis(2350);
    while wakes_often && end.elapsed().is_zero() {
        let next = tokio::time::Instant::now() + Duration::from_millis(120);
        tokio::time::sleep_until(next.min(end)).await;
        store.set(|_| {});
    }
    tokio::time::sleep_until(end).await;
    store.set(|state| state.shut = false);
    let started = Instant::now();
    soon(task).await.unwrap();
    let late = started.elapsed();
    assert!(late < Duration::from_millis(250), "{late:?} too late");
}

/// The flush for room also writes the tasks of the handle that waits.
async fn fails_after_long<H: Handle>(store: Store, mut a: H) {
    feed_all(&mut a, [1, 2]).await;
    store.set(|state| {
        state.shut = true;
        state.bad = Some(1);
    });
    let task = tokio::spawn(async move {
        let is_fed = soon(a.feed(Task::new(3))).await.is_ok();
        is_fed && soon(a.flush()).await.is_ok()
    });
    tokio::time::sleep(Duration::from_millis(1600)).await;
    store.set(|state| state.shut = false);
    assert!(!task.await.unwrap(), "nobody knows of the error");
}

/// A handle gives up while it waits for room, and completes that flush. This says nothing
/// about the next one, which writes what others sent.
async fn written_after_giving_up<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.one_by_one = true;
        state.write_time = Some(Duration::from_millis(150));
    });
    let mut b = a.clone();
    a.feed(Task::new(1)).await.unwrap();
    // The first one leaves no room.
    let time = Duration::from_millis(200);
    let fed = tokio::time::timeout(time, a.feed(Task::new(2))).await;
    assert!(fed.is_err());
    soon(a.flush()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    store.set(|state| {
        state.one_by_one = false;
        state.write_time = Some(Duration::from_millis(300));
        state.buffer = vec![8, 9];
        state.bad = Some(8);
    });
    soon(b.send(Task::new(3))).await.unwrap();
    assert_eq!(store.stored(), [1, 3]);
}

/// As `prepares_during_a_flush`, but the flush also wakes whoever polled it last all the time.
async fn prepares_during_a_flush_with_steps<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.buffer = vec![9];
        state.ticks = Some(Box::pin(stream::unfold((), |()| async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Some(((), ()))
        })));
        state.prepares = Some(|| Box::pin(tokio::time::sleep(Duration::from_millis(150))));
    });
    soon(a.feed(Task::new(1))).await.unwrap();
}

/// Another handle may complete a flush for room that takes long, and that pause is over then.
async fn waits_again<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.buffer = vec![8, 9];
        state.shut = true;
    });
    let mut b = a.clone();
    let task = tokio::spawn(async move { feed_all(&mut a, [1]).await });
    // This is in the pause of 400 ms.
    tokio::time::sleep(Duration::from_millis(2350)).await;
    {
        // It wakes nobody, and is full again when the other handle has flushed it.
        let mut state = store.0.lock().unwrap();
        (state.shut, state.waker) = (false, None);
        state.sent_by_others = vec![6, 7];
    }
    soon(b.flush()).await.unwrap();
    let started = Instant::now();
    soon(task).await.unwrap();
    let time = started.elapsed();
    assert!(time < Duration::from_millis(200), "it took {time:?}");
}

async fn written_late<H: Handle>(store: Store, mut a: H) {
    store.set(|state| {
        state.bad = Some(1);
        state.write_time = Some(Duration::from_millis(5));
    });
    feed_all(&mut a, [1, 2]).await;
    let fed = soon(a.feed(Task::new(3))).await;
    let flushed = soon(a.flush()).await;
    assert!(
        fed.is_err() || flushed.is_err(),
        "nobody knows of the error"
    );
}

/// The sink owes nobody a wake-up after it has answered.
async fn answered_and_gone<H: Handle>(store: Store, a: H) {
    for refuses in [false, true] {
        store.set(|state| state.queue = Some(2));
        let mut waits = a.clone();
        let mut waits = tokio::spawn(async move { waits.send(Task::new(1)).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        {
            let mut state = store.0.lock().unwrap();
            state.refuses = refuses;
            state.queue = Some(if refuses { 2 } else { 0 });
        }
        let mut leaves = a.clone();
        let answer = leaves.poll_ready_unpin(&mut Context::from_waker(noop_waker_ref()));
        assert!(answer.is_ready());
        drop(leaves);
        if refuses {
            tokio::time::sleep(Duration::from_millis(20)).await;
            store.set(|state| state.queue = Some(0));
        }
        // Later it would ask again by itself.
        let sent = tokio::time::timeout(Duration::from_millis(500), &mut waits).await;
        sent.expect("somebody woke it").unwrap().unwrap();
    }
}

/// Whoever waits for room flushes the store soon, but somebody asks for a flush now, and has
/// to know that the store has written everything.
async fn flushed_on_request<H: Handle>(store: Store, mut a: H) {
    store.set(|state| state.buffer = vec![8, 9]);
    let mut b = a.clone();
    let mut feed = a.feed(Task::new(1));
    assert!(poll_once(&mut feed).is_pending());
    assert!(matches!(poll_once(&mut b.flush()), Poll::Ready(Ok(()))));
    assert_eq!(store.stored(), [8, 9]);
    soon(feed).await.unwrap();
}

/// Another handle has written the task already. One more flush could take back what the store
/// has prepared, and may not end before the store has room. If the handle has found room, it
/// gives that back.
async fn written_by_another<H: Handle>(store: Store, mut a: H) {
    let flushes = || store.get(|state| state.flushes);
    let mut b = a.clone();
    for finds_room in [false, true] {
        feed_all(&mut a, [1]).await;
        soon(b.send(Task::new(2))).await.unwrap();
        if finds_room {
            soon(poll_fn(|cx| a.poll_ready_unpin(cx))).await.unwrap();
        }
        let before = flushes();
        soon(a.flush()).await.unwrap();
        assert_eq!(flushes(), before + usize::from(finds_room));
        let before = flushes();
        soon(a.flush()).await.unwrap();
        assert_eq!(flushes(), before + 1, "somebody asks for another one");
    }
    assert_eq!(store.stored(), [1, 2, 1, 2]);
}

async fn gives_up<H: Handle>(store: Store, mut a: H) {
    let mut b = a.clone();
    feed_all(&mut a, [1, 2]).await;
    store.set(|state| state.shut = true);
    assert!(poll_once(&mut a.feed(Task::new(3))).is_pending());

    store.set(|state| state.shut = false);
    soon(b.send(Task::new(4))).await.unwrap();
    assert_eq!(store.stored(), [1, 2, 4]);
    soon(a.flush()).await.unwrap();
}

/// Another handle has written its task, so it has nothing to flush, but then closing fails.
#[tokio::test]
async fn a_memory_sink_handle_flushes_again_after_a_failed_close() {
    let store = Store::new(3);
    let mut a = memory_sink(store.clone());
    let mut b = a.clone();
    feed_all(&mut a, [1]).await;
    soon(b.send(Task::new(2))).await.unwrap();
    store.set(|state| {
        state.buffer = vec![9];
        state.down = true;
    });
    soon(a.close()).await.unwrap_err();
    soon(a.flush()).await.unwrap_err();
    store.set(|state| state.down = false);
    soon(a.flush()).await.unwrap();
    assert_eq!(store.stored(), [1, 2, 9]);
}

/// A layer around a `MemorySink`, which reserves room for whoever asks until a flush.
struct Around {
    sink: MemorySink<u32>,
    /// It has more to do after the sink has reserved room for it.
    answers_later: bool,
    has_room: bool,
}

fn around(sink: &MemorySink<u32>, answers_later: bool) -> MemorySink<u32> {
    let layer = Around {
        sink: sink.clone(),
        answers_later,
        has_room: false,
    };
    MemorySink::new(Arc::new(AsyncMutex::new(Box::new(layer) as Boxed)))
}

impl Sink<Task<u32>> for Around {
    type Error = MemoryStorageError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        ready!(self.sink.poll_ready_unpin(cx))?;
        if std::mem::replace(&mut self.has_room, true) || !self.answers_later {
            return Poll::Ready(Ok(()));
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        self.has_room = false;
        self.sink.start_send_unpin(task)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.has_room = false;
        self.sink.poll_flush_unpin(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }
}

/// `handle` has nothing to flush, but it asks for room once before it flushes.
async fn gives_back_room<H>(mut sink: MemorySink<u32>, mut handle: H, answers_later: bool)
where
    H: Sink<Task<u32>, Error: Debug> + Unpin,
{
    let asked = poll_fn(|cx| Poll::Ready(handle.poll_ready_unpin(cx))).await;
    assert_eq!(asked.is_pending(), answers_later);
    soon(handle.flush()).await.unwrap();
    soon(sink.send(Task::new(3))).await.unwrap();
}

/// Another handle has written the task of this one.
#[tokio::test]
async fn a_handle_gives_back_room_after_another_one_has_written_its_task() {
    async fn written_by_another<H: Handle>(mut a: H) -> H {
        let mut b = a.clone();
        feed_all(&mut a, [1]).await;
        soon(b.send(Task::new(2))).await.unwrap();
        a
    }
    for answers_later in [false, true] {
        let sink = memory_sink(Store::new(100));
        let layer = around(&sink, answers_later);
        gives_back_room(sink, written_by_another(layer).await, answers_later).await;

        let sink = memory_sink(Store::new(100));
        let layer = around(&sink, answers_later);
        let queue = MemoryStorage::new_with(layer, Box::pin(stream::pending()));
        let shared = queue.with_codec(Identity).shared();
        gives_back_room(sink, written_by_another(shared).await, answers_later).await;
    }
}

/// The worker of a pipe has written the task of the producer.
#[tokio::test]
async fn a_producer_gives_back_room_after_the_worker_has_written_its_task() {
    for answers_later in [false, true] {
        let store = Store::new(100);
        let sink = memory_sink(store.clone());
        let layer = around(&sink, answers_later);
        let queue = MemoryStorage::new_with(layer, Box::pin(stream::pending()));
        let (add, source) = futures_channel::mpsc::unbounded();
        let source = source.map(Ok::<u32, Infallible>);
        let mut pipe = source.pipe_to(queue.with_codec(Identity));
        let worker = WorkerContext::new("worker");

        soon(pipe.feed(Task::new(1))).await.unwrap();
        add.unbounded_send(2).unwrap();
        soon(poll_fn(|cx| {
            let _ = Backend::poll_ready(&mut pipe, cx, &worker);
            let _ = pipe.poll_next(cx, &worker);
            cx.waker().wake_by_ref();
            if store.stored().len() == 2 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
        .await;
        gives_back_room(sink, pipe, answers_later).await;
    }
}

/// The flush for room of a handle writes only what somebody else sent to the store.
#[tokio::test]
async fn a_memory_sink_can_close_while_a_flush_for_room_goes_on() {
    for gives_up in [false, true] {
        let store = Store::new(2);
        store.set(|state| {
            state.buffer = vec![8, 9];
            (state.shut, state.closes) = (true, true);
        });
        let mut a = memory_sink(store.clone());
        let mut b = a.clone();
        let mut feed = Box::pin(b.feed(Task::new(1)));
        let time = Duration::from_millis(300);
        assert!(tokio::time::timeout(time, &mut feed).await.is_err());
        assert!(store.get(|state| state.flushes) > 0);
        if gives_up {
            drop(feed);
        }
        let started = Instant::now();
        soon(a.close()).await.unwrap();
        let time = started.elapsed();
        assert!(time < Duration::from_millis(500), "it took {time:?}");
    }
}

#[tokio::test]
async fn a_failed_flush_for_room_concerns_one_memory_sink_handle() {
    let store = Store::new(2);
    reported_to_its_handle(store.clone(), memory_sink(store)).await;
}

#[tokio::test]
async fn a_failed_flush_for_room_concerns_one_shared_handle() {
    let store = Store::new(2);
    reported_to_its_handle(store.clone(), shared!(store)).await;
}

/// A handle keeps its tasks while the sink holds those of another one, so that it can
/// have more of them than fit.
#[tokio::test]
async fn a_shared_handle_sends_more_than_fits_after_another_one() {
    let store = Store::new(3);
    let mut a = shared!(store.clone());
    let mut b = a.clone();
    feed_all(&mut a, [1]).await;
    feed_all(&mut b, 2..=10).await;
    assert!(store.stored().is_empty());

    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), Vec::from_iter(1..=10));
    soon(a.flush()).await.unwrap();
}

#[tokio::test]
async fn closing_a_shared_handle_sends_more_than_fits() {
    let store = Store::new(3);
    let mut a = shared!(store.clone());
    let mut b = a.clone();
    feed_all(&mut a, [1]).await;
    feed_all(&mut b, 2..=10).await;

    soon(b.close()).await.unwrap();
    assert_eq!(store.stored(), Vec::from_iter(1..=10));
}

/// The backend wakes only whoever polled it last, which is its worker.
#[tokio::test]
async fn a_worker_hears_of_the_end_of_a_flush_for_room() {
    let run = async |is_nested: bool| {
        let store = Store::new(2);
        store.set(|state| {
            state.buffer = vec![8, 9];
            state.shut = true;
            state.fetches = true;
        });
        let a = shared!(store.clone());
        if is_nested {
            noticed_beside_a_worker(store, a.shared()).await;
        } else {
            noticed_beside_a_worker(store, a).await;
        }
    };
    tokio::join!(run(false), run(true));
}

async fn noticed_beside_a_worker<B>(store: Store, mut a: B)
where
    B: Handle + Backend,
{
    let mut worker = a.clone();
    let task = tokio::spawn(async move { feed_all(&mut a, [1]).await });
    // This is at the beginning of a long pause.
    tokio::time::sleep(Duration::from_millis(2350)).await;
    let cx = &mut Context::from_waker(noop_waker_ref());
    let context = WorkerContext::new("worker");
    assert!(worker.poll_next(cx, &context).is_pending());
    store.set(|state| state.shut = false);
    let started = Instant::now();
    soon(task).await.unwrap();
    let late = started.elapsed();
    assert!(late < Duration::from_millis(250), "{late:?} too late");
}

#[tokio::test]
async fn a_failed_write_for_room_concerns_only_its_handle() {
    let store = Store::new(3);
    let mut a = shared!(store.clone());
    let mut b = a.clone();
    store.set(|state| state.bad = Some(5));
    feed_all(&mut a, [1]).await;
    feed_all(&mut b, 2..=9).await;

    assert!(soon(b.flush()).await.is_err());
    soon(a.flush()).await.unwrap();
    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), [1, 2, 3, 4, 8, 9]);
}

/// It would get the result of the flush for room of another handle.
#[tokio::test]
async fn a_task_sent_without_readiness_waits_for_a_flush_for_room() {
    let store = Store::new(2);
    store.set(|state| {
        state.buffer = vec![8, 9];
        state.bad = Some(9);
        state.write_time = Some(Duration::from_millis(300));
    });
    let mut a = shared!(store.clone());
    let mut b = a.clone();
    let mut feed = Box::pin(a.feed(Task::new(1)));
    let time = Duration::from_millis(200);
    assert!(tokio::time::timeout(time, &mut feed).await.is_err());
    assert!(store.get(|state| state.writing.is_some()));
    b.start_send_unpin(Task::new(2)).unwrap();
    soon(b.flush()).await.unwrap();
    assert_eq!(store.stored(), [2]);
}

/// `start_send` asks the store as well if it was called without waiting for the store.
#[tokio::test]
async fn others_hear_of_an_answer_to_start_send() {
    let store = Store::new(2);
    store.set(|state| state.queue = Some(0));
    let mut a = shared!(store.clone());
    let mut b = a.clone();
    let mut waits = a.clone();
    feed_all(&mut a, [1]).await;
    let mut cx = Context::from_waker(noop_waker_ref());
    assert!(b.poll_ready_unpin(&mut cx).is_ready());
    soon(a.flush()).await.unwrap();

    store.set(|state| state.queue = Some(2));
    let mut waits = tokio::spawn(async move { waits.send(Task::new(3)).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    store.0.lock().unwrap().queue = Some(0);
    b.start_send_unpin(Task::new(2)).unwrap();
    // Later it would ask again by itself.
    let sent = tokio::time::timeout(Duration::from_millis(500), &mut waits).await;
    sent.expect("somebody woke it").unwrap().unwrap();
}

/// Asks for tasks to work on, which nobody has.
async fn work<B: Backend>(mut backend: B) {
    let worker = WorkerContext::new("worker");
    loop {
        let _ = poll_fn(|cx| {
            ready!(backend.poll_ready(cx, &worker))?;
            backend.poll_next(cx, &worker)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn feed_one<H: Handle>(mut handle: H) {
    handle.feed(Task::new(1)).await.unwrap();
}

/// Below one layer, it takes less than five seconds.
const LIMIT: Duration = Duration::from_secs(20);

/// Starts to use one layer, and later another one. As in `prepares_during_a_flush`, each poll
/// of a flush makes the store start again. Returns how long it takes to get room.
async fn time_without_room<A, B>(layers: impl FnOnce(Store) -> (A, B)) -> Duration
where
    A: Future<Output = ()> + Send + 'static,
    B: Future<Output = ()> + Send + 'static,
{
    let store = Store::new(100);
    store.set(|state| {
        state.buffer = vec![9];
        state.shut = true;
        state.prepares = Some(|| {
            Box::pin(async {
                for _ in 0..5 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
        });
    });
    let (first, second) = layers(store.clone());
    let started = Instant::now();
    let first = tokio::spawn(first);
    let second = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        second.await;
    });
    while store.get(|state| state.buffer.len()) == 1 && started.elapsed() < LIMIT {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let time = started.elapsed();
    first.abort();
    second.abort();
    time
}

/// Each layer flushes the sink below it when it waits for room, and makes pauses, because the
/// sink may start again with each flush. The pauses of one layer are enough, no matter when
/// somebody started to use the others.
#[tokio::test]
async fn layers_do_not_cut_the_pauses_of_each_other_short() {
    let tasks = || stream::iter(1..).map(Ok::<u32, Infallible>);
    let times: [Duration; 8] = tokio::join!(
        time_without_room(|store| {
            let inner = shared!(store);
            (feed_one(inner.clone()), feed_one(inner.shared()))
        }),
        time_without_room(|store| {
            let inner = shared!(store);
            (feed_one(inner.clone().shared()), feed_one(inner))
        }),
        time_without_room(|store| {
            let inner = memory_sink(store);
            let outer = Box::new(inner.clone()) as Boxed;
            let outer = MemorySink::new(Arc::new(AsyncMutex::new(outer)));
            (feed_one(inner), feed_one(outer))
        }),
        time_without_room(|store| {
            let a = tasks().pipe_to(backend!(store)).shared();
            (work(a.clone()), feed_one(a))
        }),
        time_without_room(|store| {
            // The worker only waits for tasks of others.
            let a = tasks().take(0).pipe_to(backend!(store)).shared();
            (work(a.clone()), feed_one(a))
        }),
        time_without_room(|store| {
            let inner = shared!(store);
            (work(tasks().pipe_to(inner.clone())), feed_one(inner))
        }),
        time_without_room(|store| {
            let inner = shared!(store);
            (feed_one(inner.clone()), work(tasks().pipe_to(inner)))
        }),
        time_without_room(|store| {
            let a = tasks().pipe_to(shared!(store)).shared();
            (work(a.clone()), feed_one(a))
        }),
    )
    .into();
    assert!(times.iter().all(|time| *time < LIMIT), "{times:?}");
}

/// The flush for room of the outer layer also writes what a handle of it has sent, so the
/// layer below does not leave that to others.
#[tokio::test]
async fn a_handle_that_makes_room_below_several_layers_gets_its_own_error() {
    async fn fails<H: Handle>(store: Store, mut a: H) {
        store.set(|state| {
            state.bad = Some(1);
            state.shut = true;
        });
        let mut b = a.clone();
        feed_all(&mut a, [1]).await;
        let waits = tokio::time::timeout(Duration::from_millis(300), a.feed(Task::new(2)));
        assert!(waits.await.is_err(), "there is no room");
        store.set(|state| state.shut = false);
        soon(b.send(Task::new(3))).await.unwrap();
        soon(a.flush()).await.unwrap_err();
        assert_eq!(store.stored(), [3]);
    }
    let source = stream::pending::<Result<u32, Infallible>>;
    let store = Store::new(1);
    fails(store.clone(), source().pipe_to(backend!(store)).shared()).await;
    let store = Store::new(1);
    fails(store.clone(), source().pipe_to(shared!(store)).shared()).await;
    let store = Store::new(1);
    fails(store.clone(), shared!(store).shared()).await;
}

/// The layer below leaves the flush for room of the outer one to its own handle, which has
/// not flushed the store yet. The outer layer does not take that for a flush of the store.
#[tokio::test]
async fn a_flush_on_request_reaches_the_store_below_several_layers() {
    async fn flushes<H: Handle>(
        store: Store,
        mut inner: H,
        mut outer: impl Sink<Task<u32>, Error: Debug> + Unpin,
    ) {
        store.set(|state| {
            state.buffer = vec![9];
            state.shut = true;
        });
        // The flush for room of the inner handle begins first.
        let mut feed = inner.feed(Task::new(1));
        assert!(poll_once(&mut feed).is_pending());
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut ready = poll_fn(|cx| outer.poll_ready_unpin(cx));
        for _ in 0..20 {
            assert!(poll_once(&mut feed).is_pending());
            assert!(poll_once(&mut ready).is_pending());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut flush = outer.flush();
        for _ in 0..3 {
            assert!(poll_once(&mut flush).is_pending(), "nothing is written");
        }
        // It wakes nobody.
        store.0.lock().unwrap().shut = false;
        assert!(matches!(poll_once(&mut flush), Poll::Ready(Ok(()))));
        assert_eq!(store.stored(), [9]);
    }
    let source = stream::pending::<Result<u32, Infallible>>;
    let store = Store::new(1);
    let inner = shared!(store.clone());
    flushes(store, inner.clone(), source().pipe_to(inner)).await;
    let store = Store::new(1);
    let inner = shared!(store.clone());
    flushes(store, inner.clone(), inner.shared()).await;
}

/// The same with the flush of an idle worker.
#[tokio::test]
async fn a_worker_does_not_take_an_answer_of_the_layer_below_for_a_flush() {
    let store = Store::new(1);
    let mut inner = shared!(store.clone());
    let ended = stream::empty::<Result<u32, Infallible>>();
    let mut pipe = ended.pipe_to(inner.clone());
    let worker = WorkerContext::new("worker");
    let work = |pipe: &mut _| {
        let cx = &mut Context::from_waker(noop_waker_ref());
        assert!(Backend::poll_next(pipe, cx, &worker).is_pending());
    };
    work(&mut pipe);
    store.set(|state| {
        state.buffer = vec![9];
        state.shut = true;
    });
    let mut feed = inner.feed(Task::new(1));
    assert!(poll_once(&mut feed).is_pending());
    assert!(poll_once(&mut poll_fn(|cx| pipe.poll_ready_unpin(cx))).is_pending());
    let before = store.get(|state| state.flushes);
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        work(&mut pipe);
    }
    assert_eq!(store.get(|state| state.flushes), before);
    let mut flush = pipe.flush();
    for _ in 0..3 {
        assert!(poll_once(&mut flush).is_pending(), "nothing is written");
    }
    // It wakes nobody.
    store.0.lock().unwrap().shut = false;
    assert!(matches!(poll_once(&mut flush), Poll::Ready(Ok(()))));
    assert_eq!(store.stored(), [9]);
}

/// A worker of an idle pipe is woken first when the store gets room, and has no task for it. A
/// flush would take the room back.
#[tokio::test]
async fn an_idle_pipe_leaves_the_room_it_has_found_to_others() {
    async fn leaves_room<H: Handle, B: Backend + Unpin>(store: Store, mut a: H, mut pipe: B) {
        let worker = WorkerContext::new("worker");
        let mut work = || {
            let cx = &mut Context::from_waker(noop_waker_ref());
            assert!(pipe.poll_next(cx, &worker).is_pending());
        };
        store.set(|state| {
            state.prepares = Some(|| Box::pin(tokio::time::sleep(Duration::from_millis(20))));
        });
        let mut feed = a.feed(Task::new(1));
        for _ in 0..2 {
            work();
            assert!(poll_once(&mut feed).is_pending());
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        let before = store.get(|state| state.flushes);
        work();
        assert!(matches!(poll_once(&mut feed), Poll::Ready(Ok(()))));
        assert_eq!(store.get(|state| state.flushes), before);

        // Whoever has given up does not use the room, which may belong to the pipe now.
        soon(a.flush()).await.unwrap();
        assert!(poll_once(&mut a.feed(Task::new(2))).is_pending());
        tokio::time::sleep(Duration::from_millis(30)).await;
        let before = store.get(|state| state.flushes);
        soon(async {
            while store.get(|state| state.flushes) == before {
                work();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    }
    let source = stream::pending::<Result<u32, Infallible>>;
    let store = Store::new(100);
    let inner = shared!(store.clone());
    leaves_room(store, inner.clone(), source().pipe_to(inner)).await;
    let store = Store::new(100);
    let inner = shared!(store.clone());
    leaves_room(store, inner.clone(), source().pipe_to(inner.shared())).await;
    let store = Store::new(100);
    let inner = shared!(store.clone());
    let pipes = source().pipe_to(source().pipe_to(inner.clone()));
    leaves_room(store, inner, pipes).await;
    let store = Store::new(100);
    let inner = memory_sink(store.clone());
    let queue = MemoryStorage::new_with(inner.clone(), Box::pin(stream::pending()));
    leaves_room(store, inner, source().pipe_to(queue)).await;
}

/// A `MemorySink` reserves room for whoever asks. The idle pipe on top asks through another
/// pipe, whose worker may be busy or gone, and gives the room back with a flush.
#[tokio::test]
async fn an_idle_pipe_gives_back_the_room_it_has_found_below_another_pipe() {
    let source = stream::pending::<Result<u32, Infallible>>;
    let queue =
        |sink: &MemorySink<u32>| MemoryStorage::new_with(sink.clone(), Box::pin(stream::pending()));
    for has_worker in [false, true] {
        let mut sink = memory_sink(Store::new(100));
        let inner = source().pipe_to(queue(&sink).with_codec(Identity));
        let inner = inner.shared();
        let layer = inner.clone();
        let layer = layer.sink_map_err(|e| MemoryStorageError::Other(e.to_string().into()));
        let layer = MemorySink::new(Arc::new(AsyncMutex::new(Box::new(layer) as Boxed)));
        let mut workers = tokio::task::JoinSet::new();
        workers.spawn(work(source().pipe_to(queue(&layer))));
        if has_worker {
            workers.spawn(work(inner));
        }
        for task in 0..5 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            soon(sink.send(Task::new(task))).await.unwrap();
        }
    }
}

/// The store said that it had room before a write failed. Those who wait for the next write do
/// not let each other go first: nobody can use the room before the write ends.
#[tokio::test]
async fn handles_of_two_layers_wait_quietly_after_a_failed_write() {
    let store = Store::new(100);
    store.set(|state| {
        state.write_time = Some(Duration::from_millis(2500));
        state.down = true;
    });
    let mut a = shared!(store.clone());
    let (mut inner, mut outer) = (a.clone(), a.clone().shared());
    feed_all(&mut a, [1]).await;
    poll_fn(|cx| a.poll_ready_unpin(cx)).await.unwrap();
    soon(a.flush()).await.unwrap_err();

    let polls = Cell::new(0);
    let mut first = inner.send(Task::new(2));
    let first = poll_fn(|cx| {
        polls.set(polls.get() + 1);
        first.poll_unpin(cx)
    });
    let mut second = outer.send(Task::new(3));
    let second = poll_fn(|cx| {
        polls.set(polls.get() + 1);
        second.poll_unpin(cx)
    });
    let time = Duration::from_millis(2300);
    let waits = join(first, second);
    assert!(tokio::time::timeout(time, waits).await.is_err());
    assert!(polls.get() < 100, "{} polls", polls.get());
}

/// The store gets room while the flush for it goes on, and nobody has a task for it.
#[tokio::test]
async fn idle_pipes_rest_while_a_flush_for_room_goes_on() {
    let store = Store::new(1);
    store.set(|state| {
        state.buffer = vec![9];
        state.shut = true;
    });
    let source = stream::pending::<Result<u32, Infallible>>;
    let inner = source().pipe_to(backend!(store.clone()));
    let mut pipe = source().pipe_to(inner).shared();
    let worker = WorkerContext::new("worker");
    let mut polls = 0;
    let works = poll_fn(|cx| {
        polls += 1;
        assert!(polls < 1_000, "it does not rest");
        let _ = pipe.poll_ready(cx, &worker);
        pipe.poll_next(cx, &worker).map(drop)
    });
    let gets_room = async {
        // This is in a pause.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        store.set(|state| state.room = 2);
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    tokio::select! {
        () = works => panic!("there is no task"),
        () = gets_room => {}
    }
}

/// The worker of the lower pipe waits for the end of a write. That the store has room for more
/// tasks, as the upper pipe hears each time it asks, is nothing new for it.
#[tokio::test]
async fn pipes_rest_during_a_write() {
    async fn rests<B: Backend>(store: Store, pipe: impl FnOnce(Source) -> B) {
        store.set(|state| state.write_time = Some(Duration::from_millis(500)));
        let task = stream::once(async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(1)
        });
        let mut pipe = pipe(Box::pin(task.chain(stream::pending())));
        let worker = WorkerContext::new("worker");
        let mut polls = 0;
        let works = poll_fn(|cx| {
            polls += 1;
            assert!(polls < 1_000, "it does not rest");
            let _ = pipe.poll_ready(cx, &worker);
            pipe.poll_next(cx, &worker).map(drop)
        });
        // Each time also wakes the worker, as the end of a job does.
        let is_written = async {
            while store.stored().is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        soon(async {
            tokio::select! {
                () = works => panic!("there is no task"),
                () = is_written => {}
            }
        })
        .await;
    }
    let ended = stream::empty::<Result<u32, Infallible>>;
    let store = Store::new(100);
    let inner = ended().pipe_to(backend!(store.clone()));
    rests(store, |source| PipeExt::pipe_to(source, inner)).await;
    let store = Store::new(100);
    let inner = ended().pipe_to(shared!(store.clone())).shared();
    rests(store, |source| PipeExt::pipe_to(source, inner).shared()).await;
}

/// The pipe asks for room before it knows whether its source has a task.
#[tokio::test]
async fn a_worker_of_an_idle_pipe_does_not_stop_for_the_tasks_of_others() {
    let store = Store::new(2);
    let mut a = shared!(store.clone());
    let source = stream::pending::<Result<u32, Infallible>>();
    let mut pipe = source.pipe_to(a.clone());
    feed_all(&mut a, [1, 2]).await;
    store.set(|state| state.down = true);
    assert!(soon(a.flush()).await.is_err());

    let worker = WorkerContext::new("worker");
    let next = poll_fn(|cx| {
        ready!(pipe.poll_ready(cx, &worker)).unwrap();
        pipe.poll_next(cx, &worker)
    });
    let next = tokio::time::timeout(Duration::from_millis(400), next).await;
    assert!(
        next.is_err(),
        "it got {:?}",
        next.map(|next| next.map(|task| task.is_ok()))
    );
}
