//! A pipe that has reached its limit shares the destination with producers, which send
//! through the sink of the pipe.

use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread::sleep,
    time::{Duration, Instant},
};

use futures_util::{Sink, SinkExt, Stream, StreamExt, stream};
#[cfg(feature = "shared")]
use miju_core::backend::{codec::Codec, ext::BackendExt, memory::MemoryStorage};
use miju_core::{
    backend::{
        Backend,
        custom::{BackendBuilder, CustomBackend},
        ext::pipe::{Pipe, PipeError, PipeExt},
    },
    error::BoxDynError,
    task::Task,
    worker::context::WorkerContext,
};

/// How long a pipe waits for somebody to take a task that the destination keeps.
const QUIET: Duration = Duration::from_secs(1);

/// The tasks of the pipe and those of the producer.
const PIPED: u32 = 1;
const PUSHED: u32 = 2;

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wakes {
    fn take(&self) -> usize {
        self.0.swap(0, Ordering::SeqCst)
    }
}

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
struct State {
    /// How many more tasks it accepts.
    room: usize,
    /// It does not finish a flush.
    is_slow: bool,
    /// Every flush ends with an event, even if there is nothing to write.
    has_rounds: bool,
    /// Whether the event of this flush has come.
    round: Option<bool>,
    /// Every flush fails.
    is_down: bool,
    /// Every flush wakes whoever asked last, even if there is nothing to write.
    is_loud: bool,
    /// Tasks of somebody else that it can hand out after the next flush.
    unseen: Vec<Task<u32>>,
    /// It returns an error for the next task.
    refuses: bool,
    /// The accepted tasks. It drops each one at once, unless it is told to keep them.
    sent: Vec<u32>,
    kept: Option<Vec<Task<u32>>>,
    /// Tasks that somebody else has sent. It hands out no others.
    others: VecDeque<Task<u32>>,
    /// If it has no task to hand out, it wants to be asked again at once.
    polls_itself: bool,
    /// Whoever asked last.
    waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<State>>);

impl Store {
    fn new(change: impl FnOnce(&mut State)) -> Self {
        let store = Self::default();
        store.set(|state| {
            state.room = usize::MAX;
            change(state);
        });
        store
    }

    fn set(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.0.lock().unwrap());
    }

    fn wake(&self) {
        let waker = self.0.lock().unwrap().waker.take();
        waker.expect("somebody waits").wake();
    }

    /// Ends the flush that is going on.
    fn event(&self) {
        self.set(|state| state.round = state.round.map(|_| true));
        self.wake();
    }

    fn sent(&self) -> Vec<u32> {
        self.0.lock().unwrap().sent.clone()
    }
}

impl Sink<Task<u32>> for Store {
    type Error = BoxDynError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let mut state = self.0.lock().unwrap();
        state.waker = Some(cx.waker().clone());
        if state.room > 0 {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        let mut state = self.0.lock().unwrap();
        if std::mem::take(&mut state.refuses) {
            return Err("the task was refused".into());
        }
        state.room = state.room.checked_sub(1).expect("there is room");
        state.sent.push(task.args);
        if let Some(kept) = &mut state.kept {
            kept.push(task);
        }
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let mut state = self.0.lock().unwrap();
        let last = state.waker.replace(cx.waker().clone());
        let unseen = std::mem::take(&mut state.unseen);
        state.others.extend(unseen);
        if let Some(last) = last.filter(|_| state.is_loud) {
            last.wake();
        }
        if state.is_slow || state.has_rounds && state.round != Some(true) {
            state.round.get_or_insert(false);
            Poll::Pending
        } else if state.is_down {
            Poll::Ready(Err("the store is down".into()))
        } else {
            state.round = None;
            Poll::Ready(Ok(()))
        }
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }
}

struct Fetch(Store);

impl Stream for Fetch {
    type Item = Result<Option<Task<u32>>, BoxDynError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut state = self.0.0.lock().unwrap();
        if let Some(task) = state.others.pop_front() {
            return Poll::Ready(Some(Ok(Some(task))));
        }
        if state.polls_itself {
            cx.waker().wake_by_ref();
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

type Source = stream::BoxStream<'static, Result<u32, PipeError>>;

type StorePipe = Pipe<CustomBackend<u32, Store, Fetch, Store>, Source>;

/// A pipe whose source always has a task.
fn endless(store: &Store, limit: usize) -> StorePipe {
    let source = stream::repeat_with(|| Ok::<_, io::Error>(PIPED));
    pipe(store, source, limit)
}

fn pipe<S>(store: &Store, source: S, limit: usize) -> StorePipe
where
    S: Stream<Item = io::Result<u32>> + Send + Unpin + 'static,
{
    let destination = BackendBuilder::new()
        .database(store.clone())
        .fetcher(|store: &mut Store, _, _| Fetch(store.clone()))
        .sink(|store: &mut Store, _| store.clone())
        .build()
        .unwrap();
    source.pipe_to(destination).max_waiting(limit)
}

struct Piped {
    pipe: StorePipe,
    worker: WorkerContext,
    store: Store,
    wakes: Arc<Wakes>,
    producer: Arc<Wakes>,
}

impl Piped {
    fn new(store: &Store, limit: usize) -> Self {
        Self::from(store, endless(store, limit))
    }

    fn from(store: &Store, pipe: StorePipe) -> Self {
        Self {
            pipe,
            worker: WorkerContext::new("pipe"),
            store: store.clone(),
            wakes: Arc::default(),
            producer: Arc::default(),
        }
    }

    /// Polls as a worker does.
    fn next(&mut self) -> Poll<Option<Result<Task<u32>, PipeError>>> {
        let waker = Waker::from(self.wakes.clone());
        self.pipe
            .poll_next(&mut Context::from_waker(&waker), &self.worker)
    }

    /// Nothing changes for longer than the pipe waits. Then the store has room and can write.
    fn stays_at<const N: usize>(&mut self, sent: [u32; N]) {
        let start = Instant::now();
        while start.elapsed() < QUIET * 3 / 2 {
            if self.next().is_pending() {
                sleep(QUIET / 1000);
            }
            assert_eq!(self.store.sent(), sent);
        }
        self.store.set(|state| {
            state.room = 100;
            (state.is_slow, state.is_down) = (false, false);
        });
        self.store.wake();
        // The pipe may still wait for its turn.
        for _ in 0..5 {
            let _ = self.next();
            sleep(Duration::from_millis(5));
        }
    }

    /// Polls as a producer does.
    fn push<T>(
        &mut self,
        poll: impl FnOnce(&mut dyn Producer, &mut Context<'_>) -> Poll<T>,
    ) -> Poll<T> {
        let waker = Waker::from(self.producer.clone());
        poll(&mut self.pipe, &mut Context::from_waker(&waker))
    }

    /// Polls the worker, and the producer that waits for room, whenever they are woken.
    /// Returns how often.
    fn run(&mut self, time: Duration, mut each: impl FnMut()) -> usize {
        let start = Instant::now();
        let mut polls = 0;
        while start.elapsed() < time {
            each();
            if self.wakes.take() > 0 {
                polls += 1;
                assert!(self.next().is_pending());
            }
            if self.producer.take() > 0 {
                polls += 1;
                assert!(self.push(|sink, cx| sink.poll_ready_unpin(cx)).is_pending());
            }
            sleep(Duration::from_micros(100));
        }
        polls
    }
}

trait Producer: Sink<Task<u32>, Error = PipeError> + Unpin {}

impl<S: Sink<Task<u32>, Error = PipeError> + Unpin> Producer for S {}

#[test]
fn a_pipe_at_its_limit_leaves_the_room_to_a_producer() {
    let store = Store::new(|state| {
        state.room = 1;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    assert_eq!(store.sent(), [PIPED]);
    assert!(
        piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
    );
    assert!(piped.next().is_pending());

    store.set(|state| state.room = 1);
    store.wake();
    assert!(piped.producer.take() > 0);
    assert!(piped.next().is_pending());
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
    assert_eq!(store.sent(), [PIPED, PUSHED]);
}

/// A producer that has just written gives way to those that want to send.
#[test]
fn a_producer_does_not_give_way_to_a_pipe_at_its_limit() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    store.set(|state| state.is_slow = true);
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
    assert!(
        piped
            .push(|sink, cx| sink.poll_flush_unpin(cx))
            .is_pending()
    );
    assert!(piped.next().is_pending());
    store.set(|state| state.is_slow = false);
    assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
}

/// The store drops each task at once, so nobody else wakes the pipe.
#[test]
fn a_pipe_goes_on_after_the_flush_that_it_waited_for() {
    let store = Store::new(|_| {});
    let mut piped = Piped::new(&store, 3);
    piped.wakes.wake_by_ref();
    for _ in 0..10 {
        assert!(piped.wakes.take() > 0, "the pipe may move tasks");
        assert!(piped.next().is_pending());
    }
    assert!(store.sent().len() >= 15);
}

#[test]
fn a_pipe_at_its_limit_rests_while_a_producer_needs_room() {
    let store = Store::new(|state| {
        state.room = 1;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(
        piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
    );
    piped.wakes.wake_by_ref();
    piped.producer.wake_by_ref();
    let polls = piped.run(QUIET / 4, || {});
    assert!(polls < 60, "{polls} polls");
}

/// Otherwise the pipe would wait for the next flush before it goes on.
#[test]
fn tasks_that_a_producer_flushed_for_the_pipe_do_not_count_as_unwritten() {
    let store = Store::new(|state| state.is_slow = true);
    let mut piped = Piped::new(&store, 3);
    for _ in 0..3 {
        assert!(piped.next().is_pending());
        assert_eq!(store.sent(), [PIPED; 3]);
    }
    store.set(|state| state.is_slow = false);
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    store.set(|state| state.is_slow = true);
    assert!(piped.next().is_pending());
    assert_eq!(store.sent(), [PIPED; 6]);
}

/// The store remembers only the producer, which asked last.
#[test]
fn a_producer_that_flushed_for_the_pipe_wakes_it() {
    let store = Store::new(|state| state.is_slow = true);
    let mut piped = Piped::new(&store, 3);
    assert!(piped.next().is_pending());
    assert!(
        piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
    );
    piped.wakes.take();
    store.set(|state| state.is_slow = false);
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    // It lets the producer go first for a moment.
    let start = Instant::now();
    while store.sent().len() < 6 && start.elapsed() < QUIET / 2 {
        if piped.wakes.take() > 0 {
            assert!(piped.next().is_pending());
        }
        sleep(Duration::from_micros(100));
    }
    assert!(store.sent().len() >= 6, "the pipe may move tasks");
}

#[test]
fn tasks_that_a_producer_could_not_flush_for_the_pipe_stay_unwritten() {
    let store = Store::new(|state| state.is_slow = true);
    let mut piped = Piped::new(&store, 3);
    assert!(piped.next().is_pending());
    store.set(|state| (state.is_slow, state.is_down) = (false, true));
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    for _ in 0..10 {
        assert!(matches!(piped.next(), Poll::Ready(Some(Err(_)))));
        assert_eq!(store.sent(), [PIPED; 3]);
    }
    store.set(|state| state.is_down = false);
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    assert!(store.sent().len() > 3);
}

/// The outer pipe flushes first, so the inner one never sees a flush end.
#[test]
fn a_flush_by_an_outer_pipe_counts_for_the_inner_one() {
    let store = Store::new(|state| state.has_rounds = true);
    let mut pipe = stream::pending::<io::Result<u32>>().pipe_to(endless(&store, 1));
    let worker = WorkerContext::new("pipe");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    for _ in 0..50 {
        assert!(
            pipe.poll_next(&mut Context::from_waker(&waker), &worker)
                .is_pending()
        );
        if wakes.take() == 0 {
            store.event();
            wakes.take();
        }
    }
    let sent = store.sent().len();
    assert!(sent > 10, "{sent} tasks sent");
}

/// Whoever flushes, the next task of the producer is on its way before the pipe is polled.
#[test]
fn a_pipe_goes_on_beside_a_producer_that_always_sends() {
    let store = Store::new(|state| state.is_slow = true);
    let mut piped = Piped::new(&store, 3);
    for _ in 0..50 {
        assert!(piped.next().is_pending());
        store.set(|state| state.is_slow = false);
        if piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready()
            && piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready()
        {
            piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
        }
        store.set(|state| state.is_slow = true);
    }
    let sent = store.sent();
    let moved = sent.iter().filter(|task| **task == PIPED).count();
    assert!(
        moved > 30,
        "{moved} of {} tasks are from the source",
        sent.len()
    );
}

/// The worker polls twice after the write of the pipe, before the producer runs again.
#[test]
fn a_producer_gets_its_turn_beside_a_pipe_that_stops_at_its_limit() {
    for limit in [1, 3, 64] {
        let store = Store::new(|state| state.is_slow = true);
        let mut piped = Piped::new(&store, limit);
        for _ in 0..30 {
            assert!(piped.next().is_pending());
            if piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready() {
                piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
            }
            store.set(|state| state.is_slow = false);
            let _ = piped.next();
            store.set(|state| state.is_slow = true);
            let _ = piped.next();
        }
        let sent = store.sent();
        let pushed = sent.iter().filter(|task| **task == PUSHED).count();
        assert!(pushed >= 10, "{pushed} of {} with {limit}", sent.len());
        assert!(sent.len() - pushed >= 10 * limit, "the pipe gets on too");
    }
}

#[test]
fn a_refused_task_does_not_wait() {
    let store = Store::new(|state| {
        state.refuses = true;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 1);
    assert!(matches!(piped.next(), Poll::Ready(Some(Err(_)))));
    assert!(piped.next().is_pending());
    assert_eq!(store.sent(), [PIPED]);
}

/// The destination wakes the pipe often, but has nothing to hand out. A producer that needed
/// room has given up.
#[test]
fn a_pipe_goes_on_after_a_producer_needed_room() {
    let store = Store::new(|state| {
        state.room = 2;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 2);
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    assert!(
        piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
    );
    store.set(|state| state.room = 100);
    let start = Instant::now();
    while store.sent().len() == 2 {
        assert!(start.elapsed() < 5 * QUIET, "the pipe goes on");
        store.wake();
        assert!(piped.next().is_pending());
        sleep(QUIET / 100);
    }
    assert!(start.elapsed() > QUIET, "the pipe waits for a while");
}

/// Somebody sends to the destination directly. While it writes these tasks, it can neither
/// finish a flush of the pipe nor hand out a task. Between two writes a task is taken.
#[test]
fn the_time_of_a_write_for_others_does_not_lift_the_limit() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 4);
    assert!(piped.next().is_pending());
    for _ in 0..2 {
        store.set(|state| state.is_slow = true);
        let start = Instant::now();
        while start.elapsed() < QUIET * 5 / 4 {
            assert!(piped.next().is_pending());
            sleep(QUIET / 1000);
        }
        store.set(|state| state.is_slow = false);
        store.wake();
        assert!(piped.next().is_pending());
        store.set(|state| drop(state.kept.as_mut().unwrap().remove(0)));
        assert!(piped.next().is_pending());
        let kept = store.0.lock().unwrap().kept.as_ref().unwrap().len();
        assert_eq!(kept, 4);
    }
}

/// The same, but nobody takes a task, and the worker is only polled after each write.
#[test]
fn the_time_of_short_writes_for_others_does_not_lift_the_limit() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    let start = Instant::now();
    while start.elapsed() < QUIET * 2 {
        assert!(piped.next().is_pending());
        store.set(|state| state.is_slow = true);
        store.wake();
        assert!(piped.next().is_pending());
        sleep(QUIET / 200);
        store.set(|state| state.is_slow = false);
        store.wake();
        assert!(piped.next().is_pending());
    }
    assert_eq!(store.sent(), [PIPED]);
}

/// Only the write counts, not the pause after it.
#[test]
fn a_producer_leaves_no_time_after_a_pause() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    store.set(|state| state.is_slow = true);
    piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
    assert!(piped.next().is_pending());
    store.set(|state| state.is_slow = false);
    // The worker completes the write, and the pipe is still at its limit.
    assert!(piped.next().is_pending());
    sleep(QUIET / 5);
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
}

/// The pipe needs a break, but a batch is better than many small writes.
#[test]
fn a_producer_adds_to_a_write_unless_it_takes_long() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    store.set(|state| state.is_slow = true);
    let start = Instant::now();
    let mut added = 0;
    while piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready() {
        assert!(start.elapsed() < QUIET * 5, "the write never ends");
        piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
        added += 1;
        assert!(piped.next().is_pending());
        sleep(QUIET / 1000);
    }
    assert!(start.elapsed() >= QUIET / 10, "only {added} tasks");
}

/// The worker has no capacity after it found nothing in the store, so it does not come to
/// see what the store has now.
#[test]
fn producers_hardly_wait_for_a_busy_worker() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    let (mut waits, mut written) = (0, Duration::ZERO);
    for _ in 0..500 {
        if piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
        {
            waits += 1;
            while piped
                .push(|sink, cx| sink.poll_ready_unpin(cx))
                .is_pending()
            {
                sleep(Duration::from_micros(100));
            }
        }
        let start = Instant::now();
        store.set(|state| state.is_slow = true);
        piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
        sleep(Duration::from_micros(50));
        store.set(|state| state.is_slow = false);
        assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
        written += start.elapsed();
    }
    // Mostly about a millisecond each time.
    let most = written.as_millis() / 4;
    assert!(waits > 0 && waits <= most, "{waits} waits, {written:?}");
}

/// The pipe was at its limit once, when it found nothing in the store.
#[test]
fn a_producer_leaves_no_time_to_a_pipe_below_its_limit() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::from(&store, pipe(&store, stream::iter([Ok(PIPED)]), 1));
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    store.set(|state| state.kept = None);
    // The source has no other task, so the pipe does not want to send either.
    assert!(piped.next().is_pending());
    let mut breaks = 0;
    for _ in 0..10 {
        while piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
        {
            breaks += 1;
            assert!(breaks <= 1, "{breaks} breaks");
            sleep(Duration::from_millis(20));
        }
        store.set(|state| state.is_slow = true);
        piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
        assert!(piped.next().is_pending());
        sleep(QUIET / 100);
        store.set(|state| state.is_slow = false);
        assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
    }
}

/// Whenever the worker is polled, the next flush of the producer has begun.
#[test]
fn a_pipe_goes_on_beside_a_producer_that_always_flushes() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 2);
    assert!(piped.next().is_pending());
    let start = Instant::now();
    while store.sent().len() == 2 {
        assert!(start.elapsed() < 5 * QUIET, "the pipe goes on");
        store.set(|state| state.is_slow = false);
        assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
        store.set(|state| state.is_slow = true);
        assert!(
            piped
                .push(|sink, cx| sink.poll_flush_unpin(cx))
                .is_pending()
        );
        assert!(piped.next().is_pending());
        sleep(QUIET / 100);
    }
    assert!(start.elapsed() > QUIET, "the pipe waits for a while");
}

/// The destination may be unable to hand out a task until it has written those of the producer.
#[test]
fn the_time_of_a_write_for_a_producer_does_not_lift_the_limit() {
    let store = Store::new(|state| {
        state.room = 2;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
    store.set(|state| state.is_slow = true);
    assert!(
        piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
    );
    piped.stays_at([PIPED, PUSHED]);
    assert_eq!(store.sent(), [PIPED, PUSHED]);
}

/// Whenever the worker is polled, the next write of the producer has begun, so the
/// destination never gets to hand out a task.
#[test]
fn the_time_of_many_writes_for_a_producer_does_not_lift_the_limit() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    let start = Instant::now();
    while start.elapsed() < QUIET * 3 / 2 {
        store.set(|state| state.is_slow = false);
        assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
        // It may leave the store some time without writes, but no worker comes.
        while piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
        {
            sleep(QUIET / 1000);
        }
        piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
        store.set(|state| state.is_slow = true);
        assert!(
            piped
                .push(|sink, cx| sink.poll_flush_unpin(cx))
                .is_pending()
        );
        assert!(piped.next().is_pending());
        sleep(QUIET / 100);
    }
    let sent = store.sent();
    assert_eq!(sent.iter().filter(|task| **task == PIPED).count(), 1);
}

#[test]
fn the_time_after_a_failed_write_does_not_lift_the_limit() {
    let store = Store::new(|state| {
        state.room = 1;
        state.is_slow = true;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    store.set(|state| (state.is_slow, state.is_down) = (false, true));
    // The producer gives the store a moment to get room before it flushes it.
    let start = Instant::now();
    while start.elapsed() < QUIET / 5 {
        let room = piped.push(|sink, cx| sink.poll_ready_unpin(cx));
        assert!(room.is_pending(), "it is not an error of the producer");
        sleep(Duration::from_millis(1));
    }
    piped.stays_at([PIPED]);
    assert_eq!(store.sent(), [PIPED]);
}

/// It begins right after the worker has found nothing in the store.
#[test]
fn the_time_of_a_write_after_a_poll_does_not_lift_the_limit() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    for _ in 0..4 {
        assert!(piped.next().is_pending());
        while piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
        {
            sleep(QUIET / 1000);
        }
        piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
        store.set(|state| state.is_slow = true);
        assert!(
            piped
                .push(|sink, cx| sink.poll_flush_unpin(cx))
                .is_pending()
        );
        sleep(QUIET / 2);
        store.set(|state| state.is_slow = false);
        store.wake();
        assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
    }
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    let sent = store.sent();
    assert_eq!(sent.iter().filter(|task| **task == PIPED).count(), 1);
}

/// A producer beside a pipe at its limit. Everybody is polled only when woken.
#[derive(Clone, Copy, Debug)]
struct Writer {
    /// How long the store writes. Tasks that it gets meanwhile make it write longer.
    write: Duration,
    /// How long the producer waits after a write.
    pause: Duration,
    flushes: bool,
    /// The store hands out the written tasks of the producer.
    hands_out: bool,
    /// The worker comes so long after it was woken.
    delay: Duration,
}

impl Writer {
    /// Returns how long it takes until the pipe goes on, and for how long the store writes
    /// until then.
    fn run(self) -> (Duration, Duration) {
        let store = Store::new(|state| state.kept = Some(Vec::new()));
        let mut piped = Piped::new(&store, 1);
        assert!(piped.next().is_pending());
        let start = Instant::now();
        let (mut pushed, mut unwritten, mut polls) = (0, 0, 0);
        let mut written = Duration::ZERO;
        let mut write_end = None;
        let mut worker_comes = None;
        let mut producer_runs = Some(start);
        let mut is_flushing = false;
        while store.sent().len() < pushed + 2 {
            let now = Instant::now();
            assert!(
                now - start < QUIET * 20,
                "the pipe stopped for good: {self:?}"
            );
            if let Some(end) = write_end.filter(|end| now >= *end) {
                written += self.write + (now - end);
                // It writes what has come since then.
                write_end = (unwritten > 0).then(|| now + self.write);
                unwritten = 0;
                store.set(|state| {
                    state.is_slow = write_end.is_some();
                    if self.hands_out {
                        state.others.push_back(Task::new(PUSHED));
                    }
                });
                let waker = store.0.lock().unwrap().waker.take();
                waker.into_iter().for_each(Waker::wake);
            }
            if piped.wakes.take() > 0 {
                worker_comes.get_or_insert(now + self.delay);
            }
            if worker_comes.take_if(|time| now >= *time).is_some() {
                polls += 1;
                while piped.next().is_ready() {}
            }
            if piped.producer.take() > 0 {
                producer_runs.get_or_insert(now);
            }
            if producer_runs.take_if(|time| now >= *time).is_some() {
                if is_flushing {
                    if piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready() {
                        is_flushing = false;
                        producer_runs = Some(now + self.pause);
                    }
                } else if piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready() {
                    piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
                    pushed += 1;
                    if write_end.is_some() {
                        unwritten += 1;
                    } else if !self.write.is_zero() {
                        write_end = Some(now + self.write);
                        store.set(|state| state.is_slow = true);
                    }
                    is_flushing = self.flushes;
                    producer_runs = Some(now);
                }
            }
            sleep(Duration::from_micros(100));
        }
        assert!(
            polls < pushed * 6 + 50,
            "{polls} polls, {pushed} tasks: {self:?}"
        );
        (start.elapsed(), written)
    }
}

/// The next write always begins before the worker comes, unless the producer waits for it.
#[test]
fn a_pipe_goes_on_beside_a_producer_that_always_writes() {
    let [none, short, late, long] = [0, 5, 40, 100].map(Duration::from_millis);
    let always = Writer {
        write: short,
        pause: none,
        flushes: true,
        hands_out: false,
        delay: none,
    };
    let runs = [
        (always, 15),
        (
            Writer {
                write: long,
                ..always
            },
            15,
        ),
        (
            Writer {
                flushes: false,
                ..always
            },
            15,
        ),
        (
            Writer {
                hands_out: true,
                ..always
            },
            15,
        ),
        (
            Writer {
                delay: short,
                ..always
            },
            15,
        ),
        (
            Writer {
                delay: late,
                ..always
            },
            10,
        ),
        (
            Writer {
                write: none,
                ..always
            },
            5,
        ),
        (
            Writer {
                pause: long,
                ..always
            },
            5,
        ),
    ]
    .map(|(writer, limit)| (writer, limit, std::thread::spawn(move || writer.run())));
    for (writer, limit, run) in runs {
        let (time, written) = run.join().unwrap();
        assert!(time > QUIET && time < QUIET * limit, "{time:?}: {writer:?}");
        if writer.write > writer.pause && writer.delay == none {
            // The producer gets most of the time, but this program may get only a part of it.
            assert!(written > time / 4, "{written:?} of {time:?}: {writer:?}");
        }
    }
}

/// The worker asks for a task after its flush, so it need not come back for that wake-up.
#[test]
fn a_destination_that_wakes_the_worker_with_every_flush_does_not_keep_it_busy() {
    for tasks in [0, 1, 5] {
        let store = Store::new(|state| {
            state.is_loud = true;
            state.kept = Some(Vec::new());
        });
        let source = stream::iter((0..tasks).map(|_| Ok(PIPED))).chain(stream::pending());
        let mut piped = Piped::from(&store, pipe(&store, source, 2));
        assert!(piped.next().is_pending());
        let polls = piped.run(QUIET / 2, || {});
        assert!(polls < 10, "{polls} polls with {tasks} tasks in the source");
    }
}

/// Another worker may have to take the second task.
#[test]
fn a_flush_that_brings_tasks_wakes_all_workers() {
    let store = Store::new(|state| {
        state.is_loud = true;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    piped.wakes.take();
    store.set(|state| state.unseen.extend([Task::new(PUSHED), Task::new(PUSHED)]));
    assert!(piped.next().is_ready());
    assert!(piped.wakes.take() > 0);
}

/// If the pipe is in a `Shared`, a wake-up for one of them reaches both.
#[test]
fn nobody_keeps_the_others_awake_while_a_producer_leaves_time() {
    for is_loud in [false, true] {
        leaves_time(is_loud);
    }
}

fn leaves_time(is_loud: bool) {
    let store = Store::new(|state| {
        state.is_loud = is_loud;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
    store.set(|state| state.is_slow = true);
    assert!(
        piped
            .push(|sink, cx| sink.poll_flush_unpin(cx))
            .is_pending()
    );
    assert!(piped.next().is_pending());
    sleep(QUIET / 5);
    store.set(|state| state.is_slow = false);
    assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
    let start = Instant::now();
    assert!(
        piped
            .push(|sink, cx| sink.poll_ready_unpin(cx))
            .is_pending()
    );
    let mut polls = 0;
    loop {
        if piped.wakes.take() + piped.producer.take() > 0 {
            polls += 1;
            assert!(piped.next().is_pending());
            if piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready() {
                break;
            }
        }
        sleep(Duration::from_micros(100));
    }
    let time = start.elapsed();
    assert!(time > QUIET / 25 && time < QUIET / 5, "{time:?}");
    assert!(polls < 10, "{polls} polls in {time:?}, loud: {is_loud}");
}

/// The store wakes nobody for the task of the producer, which sends no other.
#[test]
fn a_pipe_goes_on_after_a_single_task_of_a_producer() {
    for flushes in [true, false] {
        let store = Store::new(|state| state.kept = Some(Vec::new()));
        let mut piped = Piped::new(&store, 1);
        assert!(piped.next().is_pending());
        assert!(piped.next().is_pending());
        piped.wakes.take();
        sleep(QUIET / 10);
        assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
        piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
        if flushes {
            assert!(piped.push(|sink, cx| sink.poll_flush_unpin(cx)).is_ready());
        }
        // The time before and after the task counts, not only from the next poll on.
        let time = QUIET * if flushes { 3 } else { 5 } / 2;
        let polls = piped.run(time, || {});
        assert!(polls < 20, "{polls} polls, flushes: {flushes}");
        let sent = store.sent();
        let moved = sent.iter().filter(|task| **task == PIPED).count();
        assert!(moved > 1, "the pipe stopped for good, flushes: {flushes}");
    }
}

/// Such a store may wait for more tasks before it hands them out.
#[test]
fn a_pipe_goes_on_if_its_destination_polls_itself() {
    let store = Store::new(|state| {
        state.kept = Some(Vec::new());
        state.polls_itself = true;
    });
    let mut piped = Piped::new(&store, 1);
    let start = Instant::now();
    while store.sent().len() < 2 {
        assert!(start.elapsed() < QUIET * 4, "the pipe stopped for good");
        assert!(piped.next().is_pending());
        assert!(piped.wakes.take() > 0);
    }
    assert!(start.elapsed() >= QUIET);
}

/// Meanwhile the store may have had tasks to hand out.
#[test]
fn the_time_until_a_busy_worker_comes_back_does_not_lift_the_limit() {
    let store = Store::new(|state| {
        state.kept = Some(Vec::new());
        state.polls_itself = true;
    });
    let mut piped = Piped::new(&store, 1);
    for _ in 0..15 {
        assert!(piped.next().is_pending());
        sleep(QUIET / 10);
    }
    assert_eq!(store.sent(), [PIPED]);
}

/// The store always has another task of somebody else after a moment without any.
#[test]
fn the_time_of_handed_out_tasks_does_not_lift_the_limit() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    let start = Instant::now();
    while start.elapsed() < QUIET * 2 {
        assert!(piped.next().is_pending());
        store.set(|state| state.others.push_back(Task::new(PUSHED)));
        assert!(piped.next().is_ready());
        sleep(QUIET / 200);
    }
    assert_eq!(store.sent(), [PIPED]);
}

/// The store has no room for the other tasks.
#[test]
fn the_time_below_the_limit_does_not_lift_it() {
    let store = Store::new(|state| {
        state.room = 1;
        state.kept = Some(Vec::new());
    });
    let mut piped = Piped::new(&store, 3);
    piped.stays_at([PIPED]);
    assert_eq!(store.sent(), [PIPED; 3]);
}

/// The destination wakes only whoever asked last, which is a producer here.
#[test]
fn a_wake_up_for_a_producer_ends_the_idle_time_of_the_destination() {
    let store = Store::new(|state| state.kept = Some(Vec::new()));
    let mut piped = Piped::new(&store, 1);
    assert!(piped.next().is_pending());
    assert!(piped.next().is_pending());
    piped.wakes.take();
    assert!(piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready());
    store.set(|state| state.others.push_back(Task::new(PUSHED)));
    store.wake();
    assert!(piped.wakes.take() > 0, "the worker has something to do");

    // The worker has no capacity for a while.
    sleep(QUIET + QUIET / 4);
    assert!(piped.next().is_ready());
    for _ in 0..3 {
        assert!(piped.next().is_pending());
        assert_eq!(store.sent(), [PIPED]);
    }
}

#[cfg(feature = "shared")]
#[derive(Clone)]
struct Number;

#[cfg(feature = "shared")]
impl Codec<u32> for Number {
    type Compact = u32;
    type Error = std::convert::Infallible;

    fn encode(&self, input: &u32) -> Result<Self::Compact, Self::Error> {
        Ok(*input)
    }

    fn decode(&self, compact: &Self::Compact) -> Result<u32, Self::Error> {
        Ok(*compact)
    }
}

/// However low the limit is.
#[cfg(feature = "shared")]
#[tokio::test]
async fn a_pipe_at_its_limit_and_a_producer_both_get_on() {
    const TASKS: usize = 500;
    let source = stream::iter((0..TASKS).map(|_| Ok::<_, io::Error>(PIPED)));
    let pipe = source
        .pipe_to(MemoryStorage::new().with_codec(Number))
        .max_waiting(1);
    let mut worker = pipe.shared();
    let mut producer = worker.clone();
    let context = WorkerContext::new("pipe");
    let take = async {
        let mut taken = [0, 0];
        while taken != [TASKS, TASKS] {
            let task = std::future::poll_fn(|cx| worker.poll_next(cx, &context)).await;
            taken[task.unwrap().unwrap().args as usize - 1] += 1;
        }
    };
    let push = async {
        for _ in 0..TASKS {
            producer.send(Task::new(PUSHED)).await.unwrap();
        }
    };
    let both = async { tokio::join!(take, push) };
    tokio::time::timeout(20 * QUIET, both)
        .await
        .expect("both get on");
}

/// The pipe has room for its task. Nothing but its turn can keep it from sending it.
#[test]
fn a_worker_that_always_comes_late_gets_its_turn() {
    let run = |delay: Duration| {
        let write = Duration::from_millis(5);
        let store = Store::new(|_| {});
        let (source, tasks) = futures_channel::mpsc::unbounded();
        let mut piped = Piped::from(&store, pipe(&store, tasks, 1024));
        assert!(piped.next().is_pending());
        let start = Instant::now();
        let (mut write_end, mut worker_comes) = (None, None);
        let (mut moved, mut pushed, mut is_flushing) = (0, 0, false);
        let mut written = Duration::ZERO;
        while moved < 8 {
            let now = Instant::now();
            let limit = (delay + write) * 300;
            assert!(now - start < limit, "{moved} of 8, {delay:?}");
            if let Some(end) = write_end.take_if(|end| now >= *end) {
                written += write + (now - end);
                store.set(|state| state.is_slow = false);
                let waker = store.0.lock().unwrap().waker.take();
                waker.into_iter().for_each(Waker::wake);
            }
            if piped.producer.take() > 0 || pushed == 0 {
                if is_flushing {
                    is_flushing = piped
                        .push(|sink, cx| sink.poll_flush_unpin(cx))
                        .is_pending();
                }
                if !is_flushing && piped.push(|sink, cx| sink.poll_ready_unpin(cx)).is_ready() {
                    piped.pipe.start_send_unpin(Task::new(PUSHED)).unwrap();
                    pushed += 1;
                    store.set(|state| state.is_slow = true);
                    write_end = Some(now + write);
                    is_flushing = piped
                        .push(|sink, cx| sink.poll_flush_unpin(cx))
                        .is_pending();
                    // The next task comes while the producer writes.
                    if source.is_empty() {
                        source.unbounded_send(Ok(PIPED)).unwrap();
                    }
                }
            }
            if piped.wakes.take() > 0 {
                worker_comes.get_or_insert(now + delay);
            }
            if worker_comes.take_if(|time| now >= *time).is_some() {
                let _ = piped.next();
                moved = store.sent().len() - pushed;
            }
            sleep(Duration::from_micros(100));
        }
        let time = start.elapsed();
        assert!(written > time / 4, "{written:?} of {time:?}, {delay:?}");
    };
    std::thread::scope(|scope| {
        for delay in [2, 5, 20, 90] {
            scope.spawn(move || run(Duration::from_millis(delay)));
        }
    });
}
