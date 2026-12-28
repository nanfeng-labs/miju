//! Several handles over one sink that is full: some sinks have room again only once
//! somebody flushes them, others as soon as a worker takes a task.
#![cfg(feature = "shared")]

use std::{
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
    future::{join_all, poll_fn},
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
        memory::{MemorySink, MemoryStorageError},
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

type Boxed = Box<dyn Sink<Task<u32>, Error = MemoryStorageError> + Send + Sync + Unpin>;

fn memory_sink(store: Store) -> MemorySink<u32> {
    MemorySink::new(Arc::new(AsyncMutex::new(Box::new(store) as Boxed)))
}

macro_rules! shared {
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
            .shared()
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
