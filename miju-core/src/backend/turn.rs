//! Gives each handle of a shared sink the result of its own tasks.
//!
//! A sink reports one result for everything it accepted since its last flush.
//! It therefore holds the unflushed tasks of one handle at a time. A handle that
//! needs the sink completes the flush of the handle before it and leaves the
//! result for that handle, so one that is idle or cancelled holds up nobody.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, HashMap},
    error::Error,
    num::NonZeroU64,
    ops::Bound,
    panic::{RefUnwindSafe, UnwindSafe},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use futures_sink::Sink;
use futures_timer::Delay;
use futures_util::{
    FutureExt, SinkExt,
    task::{ArcWake, WakerRef, waker_ref},
};

use crate::error::BoxDynError;

/// How long a side lets the other one go first at least, which may be idle.
const GRACE: Duration = Duration::from_millis(1);

/// Producers wait for a late worker for one part of so many of the time in which they write.
pub(super) const WRITES_PER_WAIT: u32 = 4;

/// How long a sink without room may take to get some before somebody flushes it. Many
/// sinks are only not ready for a moment, and a flush would cut the batch in two.
pub(super) const PATIENCE: Duration = Duration::from_millis(100);

/// The same if the last flush has written everything. Another one can only help if
/// tasks reach the sink in a way that nobody here knows of, and may make the sink start
/// again with what it does to get room.
const LONG_PATIENCE: Duration = Duration::from_secs(1);

/// The longest such time.
const LONGEST_PATIENCE: Duration = Duration::from_secs(60);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) enum Operation {
    BackendReady,
    BackendNext,
    BackendClose,
    SinkReady,
    SinkFlush,
    SinkClose,
}

impl Operation {
    pub(super) const ALL: [Self; 6] = [
        Self::BackendReady,
        Self::BackendNext,
        Self::BackendClose,
        Self::SinkReady,
        Self::SinkFlush,
        Self::SinkClose,
    ];

    fn uses_sink(self) -> bool {
        matches!(self, Self::SinkReady | Self::SinkFlush | Self::SinkClose)
    }
}

/// When a sink or backend that had nothing to do has woken somebody. The next poll may be
/// much later, for example because the worker has no capacity.
#[derive(Debug, Default)]
pub(super) struct IdleEnd {
    pub(super) at: OnceLock<Instant>,
}

/// Passes the wake-ups of one sink or backend, which may keep a single waker, on
/// to every handle that waits for it.
#[derive(Debug, Default)]
pub(super) struct WakeRelay {
    waiting: Mutex<Waiting>,
    pub(super) active: AtomicUsize,
    // Changed only by read-modify-write operations. A notification that finds the
    // relay active is then ordered before the last unlock's own check, which sees
    // it; a plain store could still be on its way when that check runs.
    pub(super) notified: AtomicBool,
    /// The same if the backend has been asked for a task since, and has none.
    has_no_task: AtomicBool,
    // The same for a sink that changed hands, which concerns only its users.
    released: AtomicBool,
    /// The sink or backend has woken somebody since [`Self::take_event`].
    event: AtomicBool,
    /// Gets the time of the next wake-up.
    idle_end: Mutex<Option<Arc<IdleEnd>>>,
}

#[derive(Debug, Default)]
struct Waiting {
    /// Handles that wait for the sink, and those that wait for tasks or anything
    /// else. Apart, because only the former need to know that the sink is free.
    sink: HashMap<(usize, Operation), Waker>,
    backend: HashMap<(usize, Operation), Waker>,
    // Since when a handle waits for its turn. Wake-ups go in this order, so a
    // handle that sends in a loop does not keep the others out.
    line: HashMap<usize, u64>,
    last: u64,
    worker: WorkerWait,
}

/// Producers that write all the time wait for the worker for a moment after each write. It
/// may always need longer to come, for example because its jobs block the thread, or it may
/// have no capacity, so that waiting is in vain. Therefore they wait longer only now and
/// then, for one part of the time in which they wrote.
///
/// If the worker comes only after that, they wait twice as long the next time. A producer
/// should not wait for the whole time of a long job, so from a second on, each time adds only
/// a part of a second. That still ends, so a worker gets its turn however late it is.
///
/// Until it comes, they wait again and again, but each time half as long. The first wait is
/// for a worker that takes a while after each wake-up. The others are for one that comes at
/// some time, for example when a job ends, and leaves with the next job.
#[derive(Debug, Default)]
struct WorkerWait {
    /// Zero at first.
    length: Duration,
    /// The length of the next long wait.
    next: Duration,
    /// How long the writes took since the last one.
    written: Duration,
    /// It was in vain, and the worker has not polled the pipe since.
    was_in_vain: bool,
    /// The same, but it has.
    is_late: bool,
    /// How often it was late since its last turn.
    missed: u32,
    /// Its place in the line, from which a producer has taken it.
    place: Option<(usize, u64)>,
}

impl WorkerWait {
    fn next(&self) -> Duration {
        self.next.max(GRACE * 2)
    }

    fn is_long(&self) -> bool {
        self.written >= self.next() * WRITES_PER_WAIT
    }

    fn note_poll(&mut self) {
        self.is_late |= std::mem::take(&mut self.was_in_vain);
    }

    /// The worker has not got its turn with its last poll.
    fn note_late(&mut self) {
        if std::mem::take(&mut self.is_late) {
            self.missed = self.missed.saturating_add(1);
            let most = Duration::from_secs(1) + Duration::from_secs(1) / 16 * self.missed;
            self.length = most.min(self.length.max(GRACE * 2) * 2);
            self.next = self.length;
        }
    }

    fn note_worker(&mut self, came: bool) {
        let was_long = self.is_long();
        if came {
            self.length = self.length * 7 / 8;
            self.next = self.length;
            (self.was_in_vain, self.is_late, self.missed) = (false, false, 0);
        } else if was_long {
            self.next = self.next() / 2;
            self.was_in_vain = true;
        }
        if was_long {
            self.written = Duration::ZERO;
        }
    }
}

impl Waiting {
    /// Gives the worker its place in the line back, for a long wait. Otherwise it waits
    /// behind a producer that has gone first and had to start again. A sink may take about
    /// as long to get ready as the worker to come, and nobody would ever send.
    fn recall_worker(&mut self) {
        if let Some((worker, place)) = self.worker.place.take() {
            self.line.insert(worker, place);
        }
    }
}

impl WakeRelay {
    /// Register before polling. A notification that began before the poll can also
    /// consume one that arrives during it, and wakes only registered handles.
    pub(super) fn register(
        self: &Arc<Self>,
        key: (usize, Operation),
        cx: &Context<'_>,
    ) -> WakerRef<'_> {
        let waker = cx.waker().clone();
        let replaced = {
            let mut waiting = lock(&self.waiting);
            if key.1 == Operation::BackendNext {
                waiting.worker.note_poll();
            }
            if key.1.uses_sink() {
                waiting.sink.insert(key, waker)
            } else {
                waiting.backend.insert(key, waker)
            }
        };
        drop(replaced);
        waker_ref(self)
    }

    pub(super) fn notify(&self) {
        if self.active.load(Ordering::Acquire) != 0 {
            return;
        }
        let all = self.notified.swap(false, Ordering::AcqRel);
        let has_no_task = self.has_no_task.swap(false, Ordering::AcqRel);
        if !self.released.swap(false, Ordering::AcqRel) && !all && !has_no_task {
            return;
        }
        let (sink, backend) = {
            let mut waiting = lock(&self.waiting);
            let Waiting {
                sink,
                backend,
                line,
                ..
            } = &mut *waiting;
            let mut sink: Vec<_> = sink
                .drain()
                .map(|((handle, _), waker)| (line.get(&handle).copied(), waker))
                .collect();
            sink.sort_by_key(|(place, _)| place.unwrap_or(u64::MAX));
            let mut woken = Vec::new();
            if all || has_no_task {
                backend.retain(|(_, operation), waker| {
                    let stays = !all && *operation != Operation::BackendClose;
                    if !stays {
                        woken.push(waker.clone());
                    }
                    stays
                });
            }
            let backend = woken;
            (sink, backend)
        };
        let sink = sink.into_iter().map(|(_, waker)| waker);
        for waker in sink.chain(backend) {
            waker.wake();
        }
    }

    /// Call this before the backend is asked for a task, and [`Self::note_answer`] after it.
    /// A sink may wake whoever waits with every flush. If each poll begins with a flush, a
    /// worker that is woken for it never rests.
    pub(super) fn ask_backend(&self) {
        if self.notified.swap(false, Ordering::AcqRel) {
            self.has_no_task.swap(true, Ordering::AcqRel);
        }
    }

    /// Others may find more if there `is_task`.
    pub(super) fn note_answer(&self, is_task: bool) {
        if is_task && self.has_no_task.swap(false, Ordering::AcqRel) {
            self.notified.swap(true, Ordering::AcqRel);
        }
    }

    /// Wakes everybody once the sink is unlocked, though the backend has not asked for it.
    pub(super) fn wake_all(&self) {
        self.notified.swap(true, Ordering::AcqRel);
    }

    pub(super) fn has_event(&self) -> bool {
        self.event.load(Ordering::Acquire)
    }

    pub(super) fn take_event(&self) -> bool {
        self.event.swap(false, Ordering::AcqRel)
    }

    /// Notes in `end` when the sink or backend next wakes somebody.
    pub(super) fn note_next_wake_up(&self, end: Arc<IdleEnd>) {
        *lock(&self.idle_end) = Some(end);
    }

    pub(super) fn wait_in_line(&self, handle: &mut Handle) {
        handle.in_line = true;
        handle.waits = true;
        let mut waiting = lock(&self.waiting);
        if !waiting.line.contains_key(&handle.id) {
            waiting.last += 1;
            let place = waiting.last;
            waiting.line.insert(handle.id, place);
        }
    }

    pub(super) fn leave_line(&self, handle: &mut Handle) {
        handle.waits = false;
        handle.grace = None;
        if std::mem::take(&mut handle.in_line) {
            let mut waiting = lock(&self.waiting);
            waiting.line.remove(&handle.id);
            if handle.is_worker {
                waiting.worker.place = None;
                waiting.worker.note_worker(true);
            }
        }
    }

    /// `handle` does not wait for the sink any more, but for something else.
    pub(super) fn stop_waiting(&self, handle: &mut Handle, operation: Operation) {
        self.leave_line(handle);
        let waker = lock(&self.waiting).sink.remove(&(handle.id, operation));
        drop(waker);
    }

    pub(super) fn others_in_line(&self, handle: &Handle) -> bool {
        let waiting = lock(&self.waiting);
        waiting.line.keys().any(|other| *other != handle.id)
    }

    pub(super) fn others_wait_longer(&self, handle: &Handle) -> bool {
        let line = &lock(&self.waiting).line;
        let place = line.get(&handle.id).copied().unwrap_or(u64::MAX);
        line.values().any(|other| *other < place)
    }

    /// Notes how long a write of the producers took.
    pub(super) fn note_write(&self, time: Duration) {
        lock(&self.waiting).worker.written += time;
    }

    /// How long producers wait now for the worker that was woken.
    pub(super) fn wait_for_worker(&self) -> Duration {
        let mut waiting = lock(&self.waiting);
        waiting.worker.note_late();
        if waiting.worker.is_long() {
            waiting.recall_worker();
            waiting.worker.next()
        } else {
            GRACE
        }
    }

    /// Notes whether the worker came in that time.
    pub(super) fn note_worker(&self, came: bool) {
        lock(&self.waiting).worker.note_worker(came);
    }

    /// Takes the others out of the line, until they wait for the sink again. The worker keeps
    /// its place, for the next time that a producer waits for it for long.
    pub(super) fn is_sink_closing(&self, handle: &Handle) -> bool {
        lock(&self.waiting)
            .sink
            .contains_key(&(handle.id, Operation::SinkClose))
    }

    pub(super) fn skip_others(&self, handle: &Handle) {
        let mut waiting = lock(&self.waiting);
        let place = waiting.line.remove(&handle.id);
        if !handle.is_worker {
            // There is one worker besides the producers, who have one handle.
            let worker = waiting.line.drain().next();
            waiting.worker.place = worker.or(waiting.worker.place);
        }
        waiting.line.clear();
        waiting.line.extend(place.map(|place| (handle.id, place)));
    }

    fn forget(&self, handle: usize) {
        let forgotten: Vec<_> = {
            let mut waiting = lock(&self.waiting);
            let Waiting {
                sink,
                backend,
                line,
                worker,
                ..
            } = &mut *waiting;
            line.remove(&handle);
            worker.place.take_if(|(id, _)| *id == handle);
            let keys = Operation::ALL.map(|operation| (handle, operation));
            keys.into_iter()
                .filter_map(|key| sink.remove(&key).or_else(|| backend.remove(&key)))
                .collect()
        };
        drop(forgotten);
    }
}

impl ArcWake for WakeRelay {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.event.store(true, Ordering::Release);
        if let Some(end) = lock(&arc_self.idle_end).take() {
            end.at.get_or_init(Instant::now);
        }
        arc_self.notified.swap(true, Ordering::AcqRel);
        arc_self.notify();
    }
}

/// A waker for one part of a backend, to know whether that part has woken anybody.
#[derive(Debug)]
pub(super) struct NotingWaker {
    relay: Arc<WakeRelay>,
    was_woken: AtomicBool,
    /// Separate latch so `Pipe` can detect backend wake-ups without disturbing `PausePolls`.
    backend_woken: AtomicBool,
}

impl ArcWake for NotingWaker {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.was_woken.store(true, Ordering::Release);
        arc_self.backend_woken.store(true, Ordering::Release);
        ArcWake::wake_by_ref(&arc_self.relay);
    }
}

const PROBE_DEFER: u8 = 0;
const PROBE_WOKEN: u8 = 1;
const PROBE_PASSTHROUGH: u8 = 2;

struct ReadyProbeWaker {
    inner: Waker,
    state: AtomicU8,
}

impl ArcWake for ReadyProbeWaker {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        match arc_self.state.compare_exchange(
            PROBE_DEFER,
            PROBE_WOKEN,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) | Err(PROBE_WOKEN) => {}
            Err(_) => arc_self.inner.wake_by_ref(),
        }
    }
}

struct ReadyProbeGuard(Arc<ReadyProbeWaker>);

impl ReadyProbeGuard {
    fn new(inner: Waker) -> Self {
        Self(Arc::new(ReadyProbeWaker {
            inner,
            state: AtomicU8::new(PROBE_DEFER),
        }))
    }

    fn finish(self, consume_for_repoll: bool) -> bool {
        let prev = self.0.state.swap(PROBE_PASSTHROUGH, Ordering::AcqRel);
        if prev == PROBE_WOKEN {
            if consume_for_repoll {
                return true;
            }
            self.0.inner.wake_by_ref();
        }
        false
    }
}

impl Drop for ReadyProbeGuard {
    fn drop(&mut self) {
        if self.0.state.swap(PROBE_PASSTHROUGH, Ordering::AcqRel) == PROBE_WOKEN {
            self.0.inner.wake_by_ref();
        }
    }
}

/// Everything in the backend has one of these wakers. Timers here have that of the relay,
/// so they do not count.
#[derive(Debug)]
pub(super) struct Wakers {
    relay: Arc<WakeRelay>,
    /// For every poll of the sink. It may keep only one waker, or that of a handle that has
    /// given up.
    pub(super) sink: Arc<NotingWaker>,
    /// For the rest of the backend, which may share the only waker of the sink.
    pub(super) backend: Arc<NotingWaker>,
}

impl Wakers {
    /// Returns whether the backend waker has fired since the last check.
    pub(super) fn take_backend_woken(&self) -> bool {
        self.backend.backend_woken.swap(false, Ordering::AcqRel)
    }
}

impl Default for Wakers {
    fn default() -> Self {
        let relay = Arc::default();
        let waker = || {
            Arc::new(NotingWaker {
                relay: Arc::clone(&relay),
                was_woken: AtomicBool::new(false),
                backend_woken: AtomicBool::new(false),
            })
        };
        Self {
            sink: waker(),
            backend: waker(),
            relay,
        }
    }
}

/// How often a flush for room is still polled in a pause after a wake-up by the sink, and
/// after one by the rest of the backend, which may wake often.
///
/// The flush may have ended. The wake-up may also mean something else, for example that the
/// sink may have room. Some sinks then start again with what they do to get room, so there
/// are only a few such polls, and none at all in some of the longest pauses.
#[derive(Debug, Default)]
pub(super) struct PausePolls(Option<[u8; 2]>);

impl PausePolls {
    /// A pause without polls gives the most time to a sink that needs long. While the pauses
    /// still grow, there is no need for one, and it would hide the end of the flush.
    pub(super) fn of_next_pause(&self, grows: bool) -> Self {
        let were_used = self.0.is_some_and(|left| left != [4; 2]);
        Self((grows || !were_used).then_some([4; 2]))
    }

    pub(super) fn is_due(&self, wakers: &Wakers) -> bool {
        let wakers = [&wakers.sink, &wakers.backend];
        let mut left = wakers.iter().zip(self.0.unwrap_or_default());
        left.any(|(waker, left)| left > 0 && waker.was_woken.load(Ordering::Acquire))
    }

    /// Call it before each poll of a flush for room, which may wake somebody.
    pub(super) fn note_poll(&mut self, wakers: &Wakers) {
        for (kind, waker) in [&wakers.sink, &wakers.backend].into_iter().enumerate() {
            let was_woken = waker.was_woken.swap(false, Ordering::AcqRel);
            if let Some(left) = &mut self.0 {
                left[kind] = left[kind].saturating_sub(was_woken.into());
            }
        }
    }
}

/// Holds wake-ups back while the sink is locked. Declare it before the guard.
pub(super) struct NotifyOnDrop<'a>(&'a WakeRelay);

impl<'a> NotifyOnDrop<'a> {
    pub(super) fn new(relay: &'a WakeRelay) -> Self {
        relay.active.fetch_add(1, Ordering::AcqRel);
        Self(relay)
    }
}

impl Drop for NotifyOnDrop<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
        self.0.notify();
    }
}

/// What one handle knows about its own tasks.
#[derive(Debug)]
pub(super) struct Handle {
    id: usize,
    /// It has sent tasks and has not got their result yet.
    due: bool,
    /// Epoch of the failed flush whose leftover tasks the sink may still hold for this handle.
    failed: Option<u64>,
    /// Another handle has written its tasks, and it has asked neither for a flush nor for
    /// room since. Its next flush has nothing to do, and in a sink without room it may not
    /// end before there is some.
    written: bool,
    /// It waits for its turn.
    in_line: bool,
    /// It waits for its turn or inside the sink, and [`Turns::wake`] has not woken it
    /// since.
    waits: bool,
    /// Others waited while it flushed. It lets them go first, once: they were
    /// woken, but this handle is running and would take the sink before them.
    gives_way: bool,
    /// Any number of tasks use it, see [`Turns::side`].
    is_side: bool,
    /// It is the side of the worker, which comes back whenever it is woken.
    is_worker: bool,
    /// Whoever uses it decides when to flush, so a flush for room can cut a batch in two.
    sends_batches: bool,
    /// How long a side still lets the other one go first.
    grace: Option<Delay>,
}

// The timer is only accessed through `&mut self`.
impl UnwindSafe for Handle {}
impl RefUnwindSafe for Handle {}

impl Handle {
    pub(super) fn id(&self) -> usize {
        self.id
    }

    /// Notes that it has asked the sink for room. Whatever the answer is, a sink further
    /// below may have reserved room for it until a flush, which has something to do then.
    pub(super) fn asked_for_room(&mut self) {
        self.written = false;
    }

    /// It has found room, and leaves it to one that waits longer.
    pub(super) fn leaves_room(&self) -> bool {
        self.grace.is_some()
    }

    pub(super) fn sending_batches(self) -> Self {
        Self {
            sends_batches: true,
            ..self
        }
    }

    pub(super) fn of_worker(self) -> Self {
        Self {
            is_worker: true,
            ..self
        }
    }

    pub(super) fn sends_batches(&self) -> bool {
        self.sends_batches
    }

    pub(super) fn is_due(&self) -> bool {
        self.due
    }
}

/// The key of a task that is about to be sent. Dropping it releases the key, so
/// that the task can be submitted again.
#[derive(Debug)]
pub(super) struct Reservation<'a> {
    turns: &'a Turns,
    key: Option<String>,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            lock(&self.turns.state).release_key(&key);
            self.turns.release();
            // Does nothing if the sink is locked; the unlock notifies then.
            self.turns.relay.notify();
        }
    }
}

/// What became of the key of a task that a handle wants to send.
#[derive(Debug)]
pub(super) enum Submission<'a> {
    New(Reservation<'a>),
    /// A task with this key was submitted before.
    Duplicate,
    /// It is not this handle's turn to send.
    Refused,
}

/// Why a handle needs the sink.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Purpose {
    Send,
    Flush,
    Close,
    /// It needs nothing, but completes the flush of whoever has tasks in the sink.
    Assist,
}

thread_local! {
    /// Exists during [`flush_for_room`], and tells whether a layer gave way.
    static FOR_ROOM: Cell<Option<bool>> = const { Cell::new(None) };
}

/// Runs `flush`, whose only purpose is to make room, so nobody asked for it. Also returns
/// whether another layer gave way, so that its answer does not mean that the sink is empty.
///
/// The sink can be another layer with users of its own, who may wait for room as well. Then
/// they flush the sink below, with pauses that this flush would cut short. A layer therefore
/// leaves such a flush to them and answers `Ok`, unless it has tasks of whoever flushes, or
/// has failed to write some. A flush that somebody has asked for always goes on.
pub(super) fn flush_for_room<T>(flush: impl FnOnce() -> T) -> (T, bool) {
    struct Reset(Option<bool>);
    impl Drop for Reset {
        fn drop(&mut self) {
            FOR_ROOM.set(self.0);
        }
    }
    let _reset = Reset(FOR_ROOM.replace(Some(false)));
    note_earlier(Earlier::Unknown);
    (flush(), FOR_ROOM.get() == Some(true))
}

/// Whether another layer runs this flush in [`flush_for_room`].
pub(super) fn is_for_room() -> bool {
    FOR_ROOM.get().is_some()
}

/// Notes that this layer leaves such a flush to its own users.
pub(super) fn give_way() {
    FOR_ROOM.set(Some(true));
}

/// What an error of a sink that was asked to accept a task means for the tasks that it has
/// accepted before.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) enum Earlier {
    /// The sink does not say, so they can be lost, stored or still in the sink.
    #[default]
    Unknown,
    /// Nothing, the error is only about the new task with this send id.
    Unaffected(Option<NonZeroU64>),
    /// Exact fates reported by lower `Turns` layers.
    Report(Report),
}

/// Exact per-task fates carried alongside an error from lower `Turns` layers.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Report {
    /// Tasks whose write failed and that were definitely not kept in a lower buffer.
    pub(super) lost: Vec<NonZeroU64>,
    /// Tasks still held in a lower layer's buffer, waiting for a later write.
    pub(super) kept: Vec<NonZeroU64>,
    /// Tasks whose fate is uncertain (neither safely retried nor assumed stored).
    pub(super) doubt: Vec<NonZeroU64>,
    /// Number of tasks still held in lower `Shared` buffers (including untracked ones).
    pub(super) kept_count: usize,
    /// Other tasks not named above may also be uncertain.
    pub(super) doubt_others: bool,
    /// This report passed through a layer that identifies tasks via thread-local probe (`Pipe`).
    pub(super) from_tls: bool,
}

#[derive(Clone, Copy, Debug, Default)]
struct SendProbe {
    id: Option<NonZeroU64>,
    accepted: usize,
    matched: bool,
    already_stored: bool,
    /// An inner `Turns` layer saw a mismatch, multiple accepts, or an earlier-id duplicate.
    tainted: bool,
}

thread_local! {
    /// Belongs to the last error. A [`Sink`] has no other way to tell, and layers between
    /// this one and the next can change the error.
    static EARLIER: RefCell<Earlier> = const { RefCell::new(Earlier::Unknown) };
    /// Tracks whether an inner `start_send` accepted the exact task sent by the outer layer.
    static SEND_PROBE: Cell<SendProbe> = const { Cell::new(SendProbe {
        id: None,
        accepted: 0,
        matched: false,
        already_stored: false,
        tainted: false,
    }) };
}

/// Call this with the meaning of an error. Not every sink does, so also call it with
/// [`Earlier::Unknown`] before asking one.
pub(super) fn note_earlier(earlier: Earlier) {
    EARLIER.with(|cell| *cell.borrow_mut() = earlier);
}

pub(super) fn take_earlier() -> Earlier {
    EARLIER.with(|cell| std::mem::take(&mut *cell.borrow_mut()))
}

pub(super) fn clone_earlier() -> Earlier {
    EARLIER.with(|cell| cell.borrow().clone())
}

pub(super) fn current_send_id() -> Option<NonZeroU64> {
    SEND_PROBE.get().id
}

pub(super) fn note_accepted(id: Option<NonZeroU64>, already_stored: bool) {
    let mut probe = SEND_PROBE.get();
    probe.accepted += 1;
    let matched = probe.id.is_some() && probe.id == id;
    probe.matched = matched;
    if probe.accepted > 1 || !matched {
        probe.tainted = true;
    }
    probe.already_stored |= already_stored;
    SEND_PROBE.set(probe);
}

pub(super) fn note_accepted_tls(already_stored: bool) -> Option<NonZeroU64> {
    let mut probe = SEND_PROBE.get();
    let id = probe.id;
    probe.accepted += 1;
    let matched = id.is_some();
    probe.matched = matched;
    if probe.accepted > 1 || !matched {
        probe.tainted = true;
    }
    probe.already_stored |= already_stored;
    SEND_PROBE.set(probe);
    id
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Sent {
    /// Whether the outer layer may treat `send_id` as directly tracked through this layer.
    pub(super) tainted: bool,
    pub(super) already_stored: bool,
}

struct ProbeGuard(SendProbe);

impl ProbeGuard {
    fn new(id: Option<NonZeroU64>) -> Self {
        let prev = SEND_PROBE.replace(SendProbe {
            id,
            accepted: 0,
            matched: false,
            already_stored: false,
            tainted: false,
        });
        Self(prev)
    }
}

fn probe_result() -> (bool, bool, bool) {
    let probe = SEND_PROBE.get();
    let direct = probe.accepted == 1 && probe.matched && !probe.tainted;
    (direct, probe.already_stored, probe.tainted)
}

impl Drop for ProbeGuard {
    fn drop(&mut self) {
        SEND_PROBE.set(self.0);
    }
}

/// Passes the meaning of an error on to whoever called an operation of a sink.
///
/// Declare it before everything that the operation drops. That can be a task or a waker,
/// which may use other sinks, and must not change what the error means.
#[derive(Debug, Default)]
pub(super) struct PassOn(pub(super) Earlier);

impl PassOn {
    /// Call this as soon as there is an error.
    pub(super) fn note(&mut self) {
        self.0 = clone_earlier();
    }

    /// The same for a failure from polling readiness of a `Turns` layer, so an outer
    /// layer's `poll_flush` does not mistake `Unknown` for all of its tasks being lost.
    pub(super) fn note_poll(&mut self) {
        self.note();
        if matches!(self.0, Earlier::Unknown) {
            self.0 = Earlier::Report(Report {
                doubt_others: true,
                ..Report::default()
            });
        }
    }

    /// The same, but these tasks still wait in a `Shared` buffer. If `is_poll_error` is true,
    /// an `Unknown` or `Unaffected` error came from polling/draining rather than the caller's
    /// immediate `start_send`.
    #[cfg(feature = "shared")]
    pub(super) fn note_with<A>(
        &mut self,
        waiting: &std::collections::VecDeque<crate::task::Task<A>>,
        is_poll_error: bool,
    ) {
        self.note();
        let waiting_ids: Vec<NonZeroU64> = waiting
            .iter()
            .filter_map(crate::task::Task::send_id)
            .collect();
        let has_untracked = waiting.len() != waiting_ids.len();
        match &mut self.0 {
            Earlier::Report(report) => {
                report.kept.extend(waiting_ids);
                report.kept_count = report.kept_count.saturating_add(waiting.len());
                report.doubt_others |= has_untracked;
            }
            Earlier::Unknown if !waiting.is_empty() || is_poll_error => {
                self.0 = Earlier::Report(Report {
                    kept: waiting_ids,
                    kept_count: waiting.len(),
                    doubt_others: true,
                    ..Report::default()
                });
            }
            Earlier::Unaffected(_) if is_poll_error => {
                self.0 = Earlier::Report(Report {
                    kept: waiting_ids,
                    kept_count: waiting.len(),
                    doubt_others: true,
                    ..Report::default()
                });
            }
            _ => {}
        }
    }
}

impl Drop for PassOn {
    fn drop(&mut self) {
        note_earlier(std::mem::take(&mut self.0));
    }
}

/// Runs code of a user, who gets an error before whoever called the sink does. It may use
/// other sinks, which must not change what the error or send probe means.
pub(super) fn with_error<T>(use_it: impl FnOnce() -> T) -> T {
    struct RestoreProbe(SendProbe);
    impl Drop for RestoreProbe {
        fn drop(&mut self) {
            SEND_PROBE.set(self.0);
        }
    }
    let mut meaning = PassOn::default();
    meaning.note();
    let _probe = RestoreProbe(SEND_PROBE.get());
    use_it()
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Owner {
    /// Nobody waits for the result of anything in the sink.
    #[default]
    Free,
    /// The sink holds unflushed tasks of this handle.
    Handle(usize),
    /// The same, but that handle was dropped, so nobody wants the result.
    Dropped,
    /// As `Free`, but the last flush failed. Some sinks still hold tasks then, such
    /// as those sent while the failed write ran. One more flush keeps them apart.
    Leftover,
    /// As `Free`, but a flush for room goes on. It writes what others sent, so whoever
    /// sends next completes it first and does not get its result.
    Room,
}

#[derive(Debug, Default)]
struct State {
    owner: Owner,
    /// The last flush succeeded, and nobody here has sent anything since. Not so at
    /// first: the sink may have been used before.
    is_empty: bool,
    /// Whether this layer has handled a send or non-room flush yet.
    used: bool,
    /// The last flush failed, so the sink may be full of tasks that only another one writes.
    has_failed: bool,
    /// Exists while the sink has no room.
    full: Option<Full>,
    /// There was some when somebody last asked, and nobody has used it yet.
    has_room: bool,
    /// The flush for room that goes on takes long. The sink may have room before it ends.
    is_slow: bool,
    /// Another handle waits for the owner's flush, so the owner sends nothing
    /// more before that flush is complete.
    awaited: bool,
    /// Incremented on every successful flush so earlier failed-flush markers expire once
    /// the sink has been flushed clean.
    flush_epoch: u64,
    /// Results that a handle has not collected yet, an error with what it means for the
    /// tasks of that handle and the flush epoch of the failure (if it owned the flush).
    settled: HashMap<usize, Result<(), (BoxDynError, Earlier, Option<u64>)>>,
    /// How many duplicates a handle still needs the result of. They are resolved
    /// before the handle can send, so it does not own the sink at that time.
    following: HashMap<usize, usize>,
    /// Idempotency keys of submitted tasks.
    keys: HashMap<String, Submitted>,
    /// Monotonic sequence number for tasks sent by the current owner.
    next_seq: u64,
    /// Tracked tasks sent by the owner since the last flush.
    sent: HashMap<NonZeroU64, SentInfo>,
    /// Whether any task sent by the owner since the last flush had no send id.
    has_untracked: bool,
    /// Whether any task sent by the owner since the last flush was accepted indirectly.
    has_indirect: bool,
    /// The keys of the owner's unflushed tasks, ordered by send sequence.
    unflushed: BTreeMap<u64, UnflushedKey>,
    /// Highest sequence already marked `InDoubt` by `mark_all_in_doubt`.
    all_in_doubt_up_to: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
struct SentInfo {
    seq: u64,
    direct: bool,
    from_tls: bool,
}

#[derive(Debug)]
struct UnflushedKey {
    id: NonZeroU64,
    key: String,
    direct: bool,
    already_stored: bool,
}

#[derive(Clone, Copy)]
enum DuplicateOutcome {
    Stored,
    Lost,
    InDoubt,
}

/// What is known about the task of a key.
#[derive(Debug)]
enum Submitted {
    /// Its result is open. These handles submitted a duplicate, each with its optional send id
    /// and the error it gets if the task is not stored.
    Open(Vec<(usize, Option<NonZeroU64>, BoxDynError)>),
    Stored,
    /// The sink did not accept a later task, and did not say whether it has lost this one.
    /// Another one with this key could be stored twice, and a duplicate never. A flush that
    /// fails releases the key, but one that succeeds does not tell more.
    InDoubt,
}

/// When to flush a sink without room.
///
/// A flush may need many polls, but some sinks start again with what they do to get room with
/// each of them. So if it does not end, there is a time with polls, and a pause with only
/// a few, which grows.
#[derive(Debug)]
struct Full {
    /// The end of the current time.
    timer: Delay,
    /// This is a time with polls of a flush.
    flushes: bool,
    /// The time from the end of a flush to the next one.
    patience: Duration,
    /// The last pause of a flush that goes on.
    pause: Duration,
    /// The polls that this pause still allows.
    polls: PausePolls,
}

impl Full {
    /// Waits for the next flush.
    fn wait(&mut self) {
        self.flushes = false;
        self.pause = PATIENCE;
        self.polls = PausePolls::default();
        self.timer.reset(self.patience);
    }
}

impl State {
    /// Whether to flush the sink, which has no room, now.
    fn may_flush(&mut self, wakers: &Wakers) -> bool {
        let relay = waker_ref(&wakers.relay);
        let cx = &mut Context::from_waker(&relay);
        loop {
            let full = self.full.get_or_insert_with(|| {
                let patience = if self.is_empty {
                    LONG_PATIENCE
                } else {
                    PATIENCE
                };
                Full {
                    timer: Delay::new(patience),
                    flushes: false,
                    patience,
                    pause: PATIENCE,
                    polls: PausePolls::default(),
                }
            });
            if full.timer.poll_unpin(cx).is_pending() {
                return full.flushes || full.polls.is_due(wakers);
            }
            if full.flushes {
                self.is_slow = true;
                if self.owner == Owner::Room {
                    (self.owner, self.awaited) = (Owner::Free, false);
                }
                full.flushes = false;
                full.polls = full.polls.of_next_pause(full.pause < LONGEST_PATIENCE);
                full.pause = LONGEST_PATIENCE.min(full.pause * 2);
                full.timer.reset(full.pause);
            } else {
                full.flushes = true;
                full.timer.reset(LONG_PATIENCE.max(full.pause * 4));
            }
        }
    }

    /// Starts to wait again after a flush for room.
    fn be_patient(&mut self) {
        if let Some(full) = &mut self.full {
            full.patience = LONGEST_PATIENCE.min(full.patience * 2);
            if self.is_empty {
                full.patience = full.patience.max(LONG_PATIENCE);
            }
            full.wait();
        }
    }

    fn is_owner(&self, handle: &Handle) -> bool {
        self.owner == Owner::Handle(handle.id)
    }

    fn may_send(&self, handle: &Handle, promised: bool) -> bool {
        match self.owner {
            Owner::Free => true,
            Owner::Handle(id) => id == handle.id && (promised || !self.awaited),
            Owner::Dropped | Owner::Leftover | Owner::Room => false,
        }
    }

    fn collect<E: Error + 'static>(&mut self, handle: &mut Handle) -> Result<(), E> {
        let Some(result) = self.settled.remove(&handle.id) else {
            return Ok(());
        };
        handle.due = self.following.contains_key(&handle.id);
        handle.written = result.is_ok() && !handle.due;
        match result {
            Ok(()) => {
                handle.failed = None;
                Ok(())
            }
            Err((error, earlier, failed_epoch)) => {
                handle.failed = failed_epoch.filter(|&epoch| epoch == self.flush_epoch);
                note_earlier(earlier);
                let error = error.downcast::<E>();
                Err(*error.expect("the handles of a sink share its error type"))
            }
        }
    }

    /// Records the result of a flush that covered everything in the sink. An
    /// error is left for a handle that has not collected its last one.
    fn settle(&mut self, handle: usize, result: Result<(), (BoxDynError, Earlier, Option<u64>)>) {
        let settled = self.settled.entry(handle).or_insert(Ok(()));
        if settled.is_ok() {
            *settled = result;
        }
    }

    fn settle_duplicates(
        &mut self,
        duplicates: Vec<(usize, Option<NonZeroU64>, BoxDynError)>,
        outcome: DuplicateOutcome,
    ) {
        for (handle, send_id, error) in duplicates {
            // The entry of a dropped handle is gone.
            let Some(open) = self.following.get_mut(&handle) else {
                continue;
            };
            *open -= 1;
            if *open == 0 {
                self.following.remove(&handle);
            }
            let result = match outcome {
                DuplicateOutcome::Stored => Ok(()),
                DuplicateOutcome::Lost => Err((
                    error,
                    Earlier::Report(Report {
                        lost: send_id.into_iter().collect(),
                        doubt_others: send_id.is_none(),
                        ..Report::default()
                    }),
                    None,
                )),
                DuplicateOutcome::InDoubt => Err((
                    error,
                    Earlier::Report(Report {
                        doubt: send_id.into_iter().collect(),
                        doubt_others: send_id.is_none(),
                        ..Report::default()
                    }),
                    None,
                )),
            };
            self.settle(handle, result);
        }
    }

    /// Makes the key of a task that is not stored available again.
    fn release_key(&mut self, key: &str) {
        if let Some(Submitted::Open(duplicates)) = self.keys.remove(key) {
            self.settle_duplicates(duplicates, DuplicateOutcome::Lost);
        }
    }

    fn release_keys(&mut self) {
        for (_, entry) in std::mem::take(&mut self.unflushed) {
            if entry.already_stored {
                self.settle_key(&entry.key, Submitted::Stored);
            } else {
                self.release_key(&entry.key);
            }
        }
    }

    /// Ends the wait for the result of the task with this key, which is not released.
    /// Returns whether somebody still waited.
    fn settle_key(&mut self, key: &str, result: Submitted) -> bool {
        let outcome = match result {
            Submitted::Stored => DuplicateOutcome::Stored,
            Submitted::InDoubt => DuplicateOutcome::InDoubt,
            Submitted::Open(_) => unreachable!("cannot settle a key as Open"),
        };
        let Some(submitted @ Submitted::Open(_)) = self.keys.get_mut(key) else {
            return false;
        };
        if let Submitted::Open(duplicates) = std::mem::replace(submitted, result) {
            self.settle_duplicates(duplicates, outcome);
        }
        true
    }

    fn keep_keys(&mut self) {
        for (_, entry) in std::mem::take(&mut self.unflushed) {
            self.settle_key(&entry.key, Submitted::Stored);
        }
    }

    fn mark_all_in_doubt(&mut self) {
        let keys: Vec<String> = match self.all_in_doubt_up_to {
            Some(after) => self
                .unflushed
                .range((Bound::Excluded(after), Bound::Unbounded))
                .filter(|(_, entry)| !entry.already_stored)
                .map(|(_, entry)| entry.key.clone())
                .collect(),
            None => self
                .unflushed
                .values()
                .filter(|entry| !entry.already_stored)
                .map(|entry| entry.key.clone())
                .collect(),
        };
        for key in keys {
            self.settle_key(&key, Submitted::InDoubt);
        }
        self.all_in_doubt_up_to = self.unflushed.keys().next_back().copied();
    }

    /// The sink did not accept a task of the owner.
    fn refused(&mut self, refused_id: Option<NonZeroU64>, earlier: Earlier) {
        match earlier {
            Earlier::Unaffected(id) if id.is_some() && id == refused_id => {}
            Earlier::Report(mut report) if !(report.from_tls && self.has_indirect) => {
                let relevant = report
                    .lost
                    .iter()
                    .chain(&report.kept)
                    .chain(&report.doubt)
                    .any(|id| self.sent.contains_key(id));
                if !relevant && !report.doubt_others {
                    self.mark_all_in_doubt();
                    return;
                }
                let mut first_lost_seq: Option<u64> = None;
                for id in &report.lost {
                    if let Some(info) = self.sent.remove(id) {
                        first_lost_seq =
                            Some(first_lost_seq.map_or(info.seq, |first| first.min(info.seq)));
                        if let Some(entry) = self.unflushed.remove(&info.seq) {
                            if entry.already_stored {
                                self.settle_key(&entry.key, Submitted::Stored);
                            } else {
                                self.release_key(&entry.key);
                            }
                        }
                    }
                }
                let kept: BTreeSet<NonZeroU64> = report.kept.iter().copied().collect();
                let mut to_doubt = Vec::new();
                for id in &report.doubt {
                    if !kept.contains(id) {
                        if let Some(info) = self.sent.get(id) {
                            if let Some(entry) = self.unflushed.get(&info.seq) {
                                if !entry.already_stored {
                                    to_doubt.push(entry.key.clone());
                                }
                            }
                        }
                    }
                }
                if report.doubt_others || self.has_untracked {
                    let start = match self.all_in_doubt_up_to {
                        Some(after) => self
                            .unflushed
                            .range((Bound::Excluded(after), Bound::Unbounded)),
                        None => self.unflushed.range(..),
                    };
                    let mut saw_kept = false;
                    let mut new_up_to = self.all_in_doubt_up_to;
                    for (&seq, entry) in start {
                        if kept.contains(&entry.id) {
                            saw_kept = true;
                        } else {
                            if !entry.already_stored {
                                to_doubt.push(entry.key.clone());
                            }
                            if !saw_kept {
                                new_up_to = Some(seq);
                            }
                        }
                    }
                    self.all_in_doubt_up_to = new_up_to;
                } else {
                    if self.has_indirect {
                        for (id, info) in &self.sent {
                            if !info.direct && !kept.contains(id) {
                                report.doubt.push(*id);
                            }
                        }
                        for entry in self.unflushed.values() {
                            if !entry.direct && !kept.contains(&entry.id) && !entry.already_stored {
                                to_doubt.push(entry.key.clone());
                            }
                        }
                        note_earlier(Earlier::Report(report));
                    }
                    if let Some(first) = first_lost_seq {
                        for (_, entry) in self.unflushed.range(first..) {
                            if !kept.contains(&entry.id) && !entry.already_stored {
                                to_doubt.push(entry.key.clone());
                            }
                        }
                    }
                }
                for key in to_doubt {
                    self.settle_key(&key, Submitted::InDoubt);
                }
            }
            _ => self.mark_all_in_doubt(),
        }
    }

    /// Returns what it means for the tasks of the owner if it `failed`.
    fn flushed(&mut self, failed: bool) -> Earlier {
        let held_before = !self.used;
        if !failed || !is_for_room() {
            self.used = true;
        }
        self.is_empty = !failed;
        self.has_failed = failed;
        self.is_slow = false;
        if let Some(full) = &mut self.full {
            // Somebody else may have completed the flush for room.
            full.wait();
        }
        let lower = if failed {
            take_earlier()
        } else {
            Earlier::Unknown
        };
        let lower_kept = match &lower {
            Earlier::Report(report) => report.kept_count,
            _ => 0,
        };
        self.owner = match self.owner {
            Owner::Handle(_) | Owner::Dropped if failed => Owner::Leftover,
            Owner::Free if failed && held_before && !is_for_room() => Owner::Leftover,
            Owner::Leftover if failed && lower_kept > 0 => Owner::Leftover,
            _ => Owner::Free,
        };
        self.awaited = false;
        let sent = std::mem::take(&mut self.sent);
        let has_untracked = std::mem::take(&mut self.has_untracked);
        let has_indirect = std::mem::take(&mut self.has_indirect);
        self.all_in_doubt_up_to = None;
        if !failed {
            self.flush_epoch = self.flush_epoch.wrapping_add(1);
            self.keep_keys();
            note_earlier(Earlier::Unknown);
            return Earlier::Unknown;
        }
        let from_tls = sent.values().any(|info| info.from_tls);
        match lower {
            Earlier::Unknown | Earlier::Unaffected(_) => {
                self.release_keys();
                if sent.is_empty() {
                    return Earlier::Report(Report {
                        doubt_others: true,
                        ..Report::default()
                    });
                }
                Earlier::Report(Report {
                    lost: sent.keys().copied().collect(),
                    doubt_others: has_untracked,
                    from_tls,
                    ..Report::default()
                })
            }
            Earlier::Report(report) => {
                if report.from_tls && has_indirect {
                    for (_, entry) in std::mem::take(&mut self.unflushed) {
                        if entry.already_stored {
                            self.settle_key(&entry.key, Submitted::Stored);
                        } else {
                            self.settle_key(&entry.key, Submitted::InDoubt);
                        }
                    }
                    return Earlier::Report(Report {
                        kept_count: lower_kept,
                        doubt_others: true,
                        ..Report::default()
                    });
                }
                let relevant = report
                    .lost
                    .iter()
                    .chain(&report.kept)
                    .chain(&report.doubt)
                    .any(|id| sent.contains_key(id));
                if !relevant {
                    for (_, entry) in std::mem::take(&mut self.unflushed) {
                        if entry.already_stored {
                            self.settle_key(&entry.key, Submitted::Stored);
                        } else {
                            self.settle_key(&entry.key, Submitted::InDoubt);
                        }
                    }
                    return Earlier::Report(Report {
                        doubt: sent.keys().copied().collect(),
                        kept_count: lower_kept,
                        doubt_others: true,
                        from_tls,
                        ..Report::default()
                    });
                }
                let mut lost = Vec::new();
                let mut lost_set = BTreeSet::new();
                let mut first_lost_seq: Option<u64> = None;
                for id in report.lost {
                    if let Some(info) = sent.get(&id) {
                        if lost_set.insert(id) {
                            lost.push(id);
                            first_lost_seq =
                                Some(first_lost_seq.map_or(info.seq, |first| first.min(info.seq)));
                        }
                    }
                }
                let mut kept_set = BTreeSet::new();
                for id in report.kept {
                    if sent.contains_key(&id) && !lost_set.contains(&id) {
                        kept_set.insert(id);
                    }
                }
                // Tasks kept in a lower layer's buffer become leftover whose result is discarded
                // for outer callers, while this layer keeps tracking them until that leftover
                // flushes.
                let mut doubt_set = BTreeSet::new();
                for id in report.doubt.into_iter().chain(kept_set.iter().copied()) {
                    if sent.contains_key(&id) && !lost_set.contains(&id) {
                        doubt_set.insert(id);
                    }
                }
                for (id, info) in &sent {
                    if !lost_set.contains(id)
                        && (report.doubt_others
                            || has_untracked
                            || !info.direct
                            || first_lost_seq.is_some_and(|first| info.seq > first))
                    {
                        doubt_set.insert(*id);
                    }
                }
                let mut remaining = BTreeMap::new();
                for (seq, entry) in std::mem::take(&mut self.unflushed) {
                    if entry.already_stored {
                        self.settle_key(&entry.key, Submitted::Stored);
                    } else if lost_set.contains(&entry.id) {
                        self.release_key(&entry.key);
                    } else if kept_set.contains(&entry.id) {
                        self.settle_key(&entry.key, Submitted::InDoubt);
                        remaining.insert(seq, entry);
                    } else if doubt_set.contains(&entry.id)
                        || report.doubt_others
                        || has_untracked
                        || !entry.direct
                        || first_lost_seq.is_some_and(|first| seq >= first)
                    {
                        self.settle_key(&entry.key, Submitted::InDoubt);
                    } else {
                        self.settle_key(&entry.key, Submitted::Stored);
                    }
                }
                self.unflushed = remaining;
                for id in &kept_set {
                    if let Some(info) = sent.get(id) {
                        if !info.direct {
                            self.has_indirect = true;
                        }
                        self.sent.insert(*id, *info);
                    }
                }
                Earlier::Report(Report {
                    lost,
                    kept: Vec::new(),
                    doubt: doubt_set.into_iter().collect(),
                    kept_count: lower_kept,
                    doubt_others: report.doubt_others || has_untracked,
                    from_tls,
                })
            }
        }
    }
}

/// Whose tasks a shared sink holds. Every method that takes the sink or a result
/// of it expects the caller to have the sink locked.
#[derive(Debug)]
pub(super) struct Turns {
    state: Mutex<State>,
    handles: AtomicUsize,
    pub(super) relay: Arc<WakeRelay>,
    pub(super) wakers: Wakers,
}

impl Default for Turns {
    fn default() -> Self {
        let wakers = Wakers::default();
        Self {
            state: Mutex::default(),
            handles: AtomicUsize::default(),
            relay: Arc::clone(&wakers.relay),
            wakers,
        }
    }
}

impl Turns {
    pub(super) fn handle(&self) -> Handle {
        Handle {
            id: self.handles.fetch_add(1, Ordering::Relaxed),
            due: false,
            failed: None,
            written: false,
            in_line: false,
            waits: false,
            gives_way: false,
            is_side: false,
            is_worker: false,
            sends_batches: false,
            grace: None,
        }
    }

    /// A handle for one of two sides, each of which can be any number of tasks.
    ///
    /// Giving way once is not enough for a side: if one of its tasks does, the next
    /// one takes the sink. It gives way until the other side had its turn, or for a
    /// short time if that one does not come.
    pub(super) fn side(&self) -> Handle {
        Handle {
            is_side: true,
            ..self.handle()
        }
    }

    /// Runs one operation of `handle` on the sink, with a waker that wakes every
    /// handle that waits.
    ///
    /// A finished operation does not stay registered. Its task runs already, and
    /// Tokio would move it behind the task that wakes it, which may never yield.
    pub(super) fn poll<T>(
        &self,
        handle: &mut Handle,
        operation: Operation,
        cx: &Context<'_>,
        poll: impl FnOnce(&mut Handle, &mut Context<'_>) -> Poll<T>,
    ) -> Poll<T> {
        let key = (handle.id, operation);
        // Another task of the same side may wait for the same operation.
        let others = handle.is_side && lock(&self.relay.waiting).sink.contains_key(&key);
        self.relay.register(key, cx);
        let waker = waker_ref(&self.wakers.sink);
        let result = poll(handle, &mut Context::from_waker(&waker));
        if result.is_ready() {
            if others {
                return result;
            }
            let finished = lock(&self.relay.waiting).sink.remove(&key);
            drop(finished);
        } else {
            handle.waits = true;
        }
        result
    }

    /// Returns a result that another handle obtained for this one.
    ///
    /// Repeat this once the sink is locked: another handle may have completed the
    /// flush in between, and its result must not count for later tasks.
    pub(super) fn collect<E: Error + 'static>(&self, handle: &mut Handle) -> Result<(), E> {
        if !handle.due {
            return Ok(());
        }
        lock(&self.state).collect(handle)
    }

    /// Whether `handle` can send into the sink now. While others wait for its
    /// flush, it can only send the task that it was `promised` readiness for.
    pub(super) fn may_send(&self, handle: &Handle, promised: bool) -> bool {
        lock(&self.state).may_send(handle, promised)
    }

    /// Makes the owner complete its flush before it sends more.
    pub(super) fn wait_for_owner(&self) {
        lock(&self.state).awaited = true;
    }

    /// Whether an owner has to get its result before `handle` can send.
    #[cfg(feature = "shared")]
    pub(super) fn is_taken(&self, handle: &Handle) -> bool {
        let state = lock(&self.state);
        matches!(state.owner, Owner::Handle(_)) && !state.may_send(handle, false)
    }

    /// Whether `handle` still has an unrecovered failed flush whose leftover tasks
    /// have not yet been cleared by a subsequent successful flush.
    pub(super) fn has_failed(&self, handle: &Handle) -> bool {
        handle.failed.is_some() && handle.failed == Some(lock(&self.state).flush_epoch)
    }

    /// Completes the flushes that `handle` cannot share a result with, using
    /// `flush` to poll the sink. Returns whether it still has to use the sink itself.
    pub(super) fn poll_turn<E: Error + Send + Sync + 'static>(
        &self,
        handle: &mut Handle,
        purpose: Purpose,
        mut flush: impl FnMut(&mut Context<'_>) -> Poll<Result<(), E>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<bool, E>> {
        let mut prev_kept: Option<usize> = None;
        loop {
            let mut state = lock(&self.state);
            if purpose != Purpose::Close {
                state.collect(handle)?;
            }
            if handle
                .failed
                .is_some_and(|epoch| epoch != state.flush_epoch)
            {
                handle.failed = None;
            }
            // It retries a flush, or has nothing to flush.
            let idle = purpose == Purpose::Flush && !handle.due;
            if idle && std::mem::take(&mut handle.written) {
                return Poll::Ready(Ok(false));
            }
            let is_free = state.owner == Owner::Free;
            if idle && is_free && state.has_room && is_for_room() {
                // While the sink has an owner, those who wait cannot use the room.
                drop(state);
                std::task::ready!(self.poll_leave_room(handle));
                lock(&self.state).has_room = false;
                continue;
            }
            let owner = state.owner;
            match owner {
                // The task that this handle submitted a duplicate of is still on
                // its way to the sink. Its sender wakes this handle.
                Owner::Free if state.following.contains_key(&handle.id) => return Poll::Pending,
                Owner::Free if purpose == Purpose::Send && handle.gives_way => {
                    drop(state);
                    handle.gives_way = false;
                    self.wait(handle);
                    self.release();
                    return Poll::Pending;
                }
                // Whoever waits for room here flushes the sink.
                Owner::Free | Owner::Room
                    if idle
                        && handle.failed.is_none()
                        && state.full.is_some()
                        && !state.has_failed
                        && is_for_room() =>
                {
                    self.relay.leave_line(handle);
                    give_way();
                    return Poll::Ready(Ok(false));
                }
                Owner::Free => return Poll::Ready(Ok(true)),
                Owner::Handle(id) if id == handle.id => {
                    if purpose != Purpose::Send || !state.awaited {
                        return Poll::Ready(Ok(true));
                    }
                }
                // The owner gets its own result. A handle that retries has to go
                // on, because the sink may still hold its tasks as well.
                Owner::Handle(_) | Owner::Leftover if idle && handle.failed.is_none() => {
                    self.relay.leave_line(handle);
                    return Poll::Ready(Ok(false));
                }
                // No handle waits for what the sink holds, and it may never write that.
                Owner::Room if purpose == Purpose::Close => return Poll::Ready(Ok(true)),
                Owner::Handle(_) | Owner::Dropped | Owner::Leftover | Owner::Room => {}
            }
            drop(state);
            note_earlier(Earlier::Unknown);
            let Poll::Ready(result) = flush(cx) else {
                let mut state = lock(&self.state);
                if owner == Owner::Room {
                    // The end of its time also ends this flush for the others.
                    state.may_flush(&self.wakers);
                    if state.owner != owner {
                        continue;
                    }
                }
                drop(state);
                if purpose != Purpose::Assist {
                    lock(&self.state).awaited = true;
                    handle.gives_way = false;
                    self.wait(handle);
                }
                return Poll::Pending;
            };
            match owner {
                Owner::Handle(id) if id == handle.id => self.finish(handle, result)?,
                Owner::Handle(id) => {
                    let mut state = lock(&self.state);
                    let dropped = state.owner != owner;
                    let lost = state.flushed(result.is_err());
                    let epoch = state.flush_epoch;
                    if !dropped {
                        state.settle(
                            id,
                            result.map_err(|error| (error.into(), lost, Some(epoch))),
                        );
                    }
                    self.release();
                }
                Owner::Dropped | Owner::Leftover | Owner::Room | Owner::Free => {
                    let mut state = lock(&self.state);
                    let lost = state.flushed(result.is_err());
                    let still_leftover = state.owner == Owner::Leftover;
                    let epoch = state.flush_epoch;
                    if owner == Owner::Room {
                        state.be_patient();
                    }
                    drop(state);
                    self.release();
                    if owner == Owner::Leftover && idle && handle.failed.is_some() {
                        // It retried what its own failed flush left in the sink.
                        handle.failed = result.is_err().then_some(epoch);
                        if handle.failed.is_some() {
                            note_earlier(lost);
                        }
                        self.relay.leave_line(handle);
                        return Poll::Ready(result.map(|()| false));
                    }
                    if owner == Owner::Leftover && still_leftover {
                        let cur_kept = match &lost {
                            Earlier::Report(report) => report.kept_count,
                            _ => 0,
                        };
                        if prev_kept.is_some_and(|prev| cur_kept >= prev) {
                            self.relay.leave_line(handle);
                            if purpose == Purpose::Assist && !handle.due && handle.failed.is_none()
                            {
                                return Poll::Ready(Ok(false));
                            }
                            note_earlier(lost);
                            return Poll::Ready(result.map(|()| false));
                        }
                        prev_kept = Some(cur_kept);
                    }
                }
            }
        }
    }

    /// Records a synchronous cleanup flush failure for `handle` without
    /// consuming its pending turn, so the next poll or close reports it.
    pub(super) fn defer_flush_error<E>(&self, handle: &mut Handle, error: E)
    where
        E: Into<Box<dyn Error + Send + Sync>>,
    {
        let mut state = lock(&self.state);
        let lost = state.flushed(true);
        let epoch = state.flush_epoch;
        state.settle(handle.id, Err((error.into(), lost, Some(epoch))));
        drop(state);
        self.release();
        self.relay.leave_line(handle);
    }

    /// Puts `handle` in the line for the sink or for room in it.
    pub(super) fn wait(&self, handle: &mut Handle) {
        self.relay.wait_in_line(handle);
        handle.grace = None;
    }

    /// Lets those use the room in the sink first that wait longer than `handle`, unless
    /// they do not come for a while.
    pub(super) fn poll_give_way(&self, handle: &mut Handle) -> Poll<()> {
        if handle.is_worker {
            return self.poll_others(handle, GRACE);
        }
        // A producer may have given up, but the worker comes back.
        let length = self.relay.wait_for_worker();
        let gives_way = self.relay.others_wait_longer(handle);
        std::task::ready!(self.poll_others(handle, length));
        if gives_way {
            self.relay.note_worker(false);
        }
        Poll::Ready(())
    }

    /// The other layer has found room with `handle` and does not use it. Its flush releases
    /// the room, but can also make the sink lose it, so those who wait here go first. This
    /// is short, as the room can be missing elsewhere.
    pub(super) fn poll_leave_room(&self, handle: &mut Handle) -> Poll<()> {
        if handle.grace.is_none() {
            self.relay.leave_line(handle);
        }
        self.poll_others(handle, GRACE)
    }

    fn poll_others(&self, handle: &mut Handle, length: Duration) -> Poll<()> {
        if self.relay.others_wait_longer(handle) {
            self.relay.wait_in_line(handle);
            let grace = handle.grace.get_or_insert_with(|| {
                // The sink may have woken nobody.
                self.release();
                Delay::new(length)
            });
            let relay = waker_ref(&self.relay);
            std::task::ready!(grace.poll_unpin(&mut Context::from_waker(&relay)));
            self.relay.skip_others(handle);
        }
        handle.grace = None;
        Poll::Ready(())
    }

    /// Waits until the sink has room for a task of `handle`, whose turn it is.
    ///
    /// Some sinks have no room before somebody flushes what they hold, such as tasks of
    /// this handle, or those that a failed flush left. So `handle` flushes the sink if it
    /// gets no room by itself for a while. If the sink then fails to write tasks whose
    /// result `handle` does not wait for, `handle` tries again later.
    pub(super) fn poll_room<T, S>(
        &self,
        handle: &mut Handle,
        sink: &mut S,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), S::Error>>
    where
        S: Sink<T, Error: Error + Send + Sync + 'static> + Unpin + ?Sized,
    {
        let mut self_wakes = 0u8;
        loop {
            note_earlier(Earlier::Unknown);
            let (answer, repoll) = if self.relay.others_in_line(handle) {
                let guard = ReadyProbeGuard::new(cx.waker().clone());
                let probe_waker = waker_ref(&guard.0);
                let mut probe_cx = Context::from_waker(&probe_waker);
                let answer = sink.poll_ready_unpin(&mut probe_cx);
                let can_repoll = answer.is_pending() && self_wakes < 4;
                let repoll = guard.finish(can_repoll);
                (answer, repoll)
            } else {
                (sink.poll_ready_unpin(cx), false)
            };
            handle.asked_for_room();
            lock(&self.state).has_room = matches!(answer, Poll::Ready(Ok(())));
            if repoll {
                self_wakes += 1;
                continue;
            }
            if answer.is_ready() {
                if matches!(answer, Poll::Ready(Err(_))) {
                    let earlier = clone_earlier();
                    let mut state = lock(&self.state);
                    match earlier {
                        Earlier::Unknown => state.release_keys(),
                        other => state.refused(None, other),
                    }
                    drop(state);
                    self.release();
                }
                self.answered();
                return answer;
            }
            self.relay.wait_in_line(handle);
            if !lock(&self.state).may_flush(&self.wakers) {
                return Poll::Pending;
            }
            if let Some(full) = &mut lock(&self.state).full {
                full.polls.note_poll(&self.wakers);
            }
            let (flushed, _) = flush_for_room(|| sink.poll_flush_unpin(cx));
            let Poll::Ready(result) = flushed else {
                let mut state = lock(&self.state);
                if state.owner == Owner::Free && !state.is_slow {
                    state.owner = Owner::Room;
                }
                if state.full.as_ref().is_some_and(|full| !full.flushes) {
                    // The sink may have to start again with what it does to get room.
                    continue;
                }
                return Poll::Pending;
            };
            let is_owner = lock(&self.state).is_owner(handle);
            let result = self.finish(handle, result);
            lock(&self.state).be_patient();
            if is_owner && result.is_err() {
                return Poll::Ready(result);
            }
        }
    }

    /// Notes that the sink has said whether it accepts a task. It owes nobody a wake-up
    /// after that, even if the handle that asked does not use it.
    pub(super) fn answered(&self) {
        if lock(&self.state).full.take().is_some() {
            self.release();
        }
    }

    /// Sends a task of `handle`, whose turn it is, with the key reserved for it. If the sink
    /// does not accept it, the error can also be that of earlier tasks.
    pub(super) fn send<E>(
        &self,
        handle: &mut Handle,
        reservation: Option<Reservation<'_>>,
        send_id: Option<NonZeroU64>,
        from_tls: bool,
        send: impl FnOnce() -> Result<(), E>,
    ) -> Result<Sent, E> {
        // Even if the sink refuses this task, it may hold earlier ones.
        {
            let mut state = lock(&self.state);
            state.owner = Owner::Handle(handle.id);
            state.has_room = false;
            state.is_empty = false;
            state.used = true;
        }
        handle.due = true;
        handle.written = false;
        self.relay.leave_line(handle);
        note_earlier(Earlier::Unknown);
        let probe = ProbeGuard::new(send_id);
        let result = send();
        let (direct, already_stored, tainted) = probe_result();
        drop(probe);
        let mut state = lock(&self.state);
        if let Err(err) = result {
            state.refused(send_id, clone_earlier());
            // Others may have got the result of a duplicate.
            self.release();
            drop(state);
            return Err(err);
        }
        let seq = state.next_seq;
        state.next_seq += 1;
        if let Some(id) = send_id {
            state.sent.insert(
                id,
                SentInfo {
                    seq,
                    direct,
                    from_tls,
                },
            );
            if !direct {
                state.has_indirect = true;
            }
            if let Some(key) = reservation.and_then(|mut reserved| reserved.key.take()) {
                if matches!(state.keys.get(&key), Some(Submitted::Open(duplicates)) if !duplicates.is_empty())
                {
                    self.release();
                }
                state.unflushed.insert(
                    seq,
                    UnflushedKey {
                        id,
                        key,
                        direct,
                        already_stored,
                    },
                );
            }
        } else {
            state.has_untracked = true;
            if let Some(key) = reservation.and_then(|mut reserved| reserved.key.take()) {
                if matches!(state.keys.get(&key), Some(Submitted::Open(duplicates)) if !duplicates.is_empty())
                {
                    self.release();
                }
            }
        }
        note_earlier(Earlier::Unknown);
        Ok(Sent {
            tainted,
            already_stored,
        })
    }

    /// Records the result of the flush that `handle` made in its turn, and
    /// returns what that handle has to know about it.
    pub(super) fn finish<E>(&self, handle: &mut Handle, result: Result<(), E>) -> Result<(), E> {
        let mut state = lock(&self.state);
        let owner = state.is_owner(handle);
        let own_failure = handle.failed == Some(state.flush_epoch);
        let held_before = !state.used && !is_for_room();
        let lost = state.flushed(result.is_err());
        let epoch = state.flush_epoch;
        drop(state);
        self.release();
        self.relay.leave_line(handle);
        handle.gives_way = owner && self.relay.others_in_line(handle);
        // Without tasks of its own, the handle can only have retried a flush.
        let concerned = owner || own_failure || held_before;
        handle.due = false;
        handle.failed = (concerned && result.is_err()).then_some(epoch);
        if handle.failed.is_some() {
            note_earlier(lost);
        }
        if concerned { result } else { Ok(()) }
    }

    /// As [`Self::finish`] after closing the sink, whose error every handle
    /// reports, unless it has not reported an earlier one yet.
    pub(super) fn finish_close<E: Error + 'static>(
        &self,
        handle: &mut Handle,
        result: Result<(), E>,
    ) -> Result<(), E> {
        self.collect(handle)?;
        handle.written = false;
        let mut state = lock(&self.state);
        let owner = state.is_owner(handle);
        let lost = state.flushed(result.is_err());
        let epoch = state.flush_epoch;
        drop(state);
        self.release();
        self.relay.leave_line(handle);
        handle.gives_way = owner && self.relay.others_in_line(handle);
        handle.due = false;
        handle.failed = result.is_err().then_some(epoch);
        if handle.failed.is_some() {
            note_earlier(lost);
        }
        result
    }

    /// Wakes a handle that waits, because the sink may have forgotten it when it was
    /// polled for another one. Only once until it waits again, or two handles that
    /// both have nothing to do could wake each other forever.
    pub(super) fn wake(&self, handle: &mut Handle) {
        if std::mem::take(&mut handle.waits) {
            self.release();
        }
    }

    /// Tells the handles that wait for the sink, once it is unlocked.
    pub(super) fn release(&self) {
        self.relay.released.swap(true, Ordering::AcqRel);
    }

    pub(super) fn drop_handle(&self, handle: &Handle) {
        let forgotten = {
            let mut state = lock(&self.state);
            if state.is_owner(handle) {
                state.owner = Owner::Dropped;
            }
            state.following.remove(&handle.id);
            state.settled.remove(&handle.id)
        };
        drop(forgotten);
        self.relay.forget(handle.id);
    }
}

/// Idempotency keys.
impl Turns {
    /// Reserves the key of a task that `handle` is about to send, if it may send.
    /// If a task with this key was submitted before and its result is still open,
    /// `handle` gets that result as well: `not_stored` if the task is or may be lost.
    ///
    /// At most one handle at a time has the `permit`. For `promised`, see
    /// [`Self::may_send`].
    pub(super) fn reserve_key<E: Error + Send + Sync + 'static>(
        &self,
        handle: &mut Handle,
        key: &str,
        send_id: Option<NonZeroU64>,
        permit: bool,
        promised: bool,
        not_stored: impl FnOnce() -> E,
    ) -> Result<Submission<'_>, E> {
        let mut state = lock(&self.state);
        state.collect(handle)?;
        let owner = state.is_owner(handle);
        let may_send = permit && state.may_send(handle, promised);
        let State {
            keys, following, ..
        } = &mut *state;
        Ok(match keys.get_mut(key) {
            None if !may_send => Submission::Refused,
            None => {
                keys.insert(key.to_owned(), Submitted::Open(Vec::new()));
                let key = Some(key.to_owned());
                Submission::New(Reservation { turns: self, key })
            }
            Some(Submitted::InDoubt) => {
                note_earlier(Earlier::Unaffected(send_id));
                return Err(not_stored());
            }
            Some(Submitted::Stored) => {
                note_accepted(send_id, true);
                Submission::Duplicate
            }
            Some(Submitted::Open(duplicates)) => {
                if !owner {
                    duplicates.push((handle.id, send_id, not_stored().into()));
                    *following.entry(handle.id).or_default() += 1;
                    handle.due = true;
                    note_accepted(send_id, false);
                } else {
                    // The owner already holds this key under an earlier send id, so a later
                    // failure report may name that id instead of `send_id`.
                    note_accepted(None, false);
                }
                Submission::Duplicate
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use futures_util::task::noop_waker_ref;

    use super::*;

    fn patience_after(state: &mut State, flushes: usize) -> Vec<u128> {
        assert!(!state.may_flush(&Wakers::default()));
        let mut times = vec![state.full.as_ref().unwrap().patience.as_millis()];
        for _ in 0..flushes {
            state.be_patient();
            times.push(state.full.as_ref().unwrap().patience.as_millis());
        }
        times
    }

    /// Others may still write, or it may need some time to be able to write again.
    #[test]
    fn a_sink_that_cannot_write_gets_more_and_more_time() {
        let times = patience_after(&mut State::default(), 11);
        assert_eq!(times[..5], [100, 200, 400, 800, 1600]);
        assert_eq!(times[10..], [60_000, 60_000]);
    }

    /// The next flush for room begins as the first one, whoever has completed the last one.
    #[test]
    fn nothing_stays_of_a_flush_for_room() {
        for is_slow in [false, true] {
            let mut state = State::default();
            patience_after(&mut state, 3);
            let full = state.full.as_mut().unwrap();
            (full.flushes, full.pause) = (!is_slow, LONGEST_PATIENCE);
            full.polls = PausePolls(Some([4; 2]));
            state.is_slow = is_slow;
            state.flushed(false);
            let full = state.full.as_ref().unwrap();
            assert!(!full.flushes && !state.is_slow);
            assert_eq!((full.pause, full.polls.0), (PATIENCE, None));
        }
    }

    /// It has no room, and its flush does not end. It notes its polls.
    #[derive(Default)]
    struct Stuck {
        polls: String,
        /// Its flush can always go on.
        wakes: bool,
    }

    impl Sink<()> for Stuck {
        type Error = std::fmt::Error;

        fn poll_ready(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.polls.push('r');
            Poll::Pending
        }

        fn start_send(self: Pin<&mut Self>, (): ()) -> Result<(), Self::Error> {
            unreachable!("it has no room")
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.polls.push('f');
            if self.wakes {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }

        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.poll_flush(cx)
        }
    }

    /// A poll of the flush may take back what the sink did to get room, so somebody has to
    /// ask for it again.
    #[test]
    fn a_wake_up_in_a_pause_allows_one_poll_of_the_flush() {
        let (turns, mut sink) = (Turns::default(), Stuck::default());
        let mut handle = turns.handle();
        {
            let mut state = lock(&turns.state);
            patience_after(&mut state, 0);
            let full = state.full.as_mut().unwrap();
            full.timer.reset(LONGEST_PATIENCE);
            full.polls = PausePolls(Some([2, 1]));
        }
        let cx = &mut Context::from_waker(noop_waker_ref());
        let mut poll = || {
            assert!(turns.poll_room(&mut handle, &mut sink, cx).is_pending());
            std::mem::take(&mut sink.polls)
        };
        assert_eq!(poll(), "r");
        let (sink, backend) = (&turns.wakers.sink, &turns.wakers.backend);
        for (waker, calls) in [
            (sink, "rfr"),
            (backend, "rfr"),
            (sink, "rfr"),
            (sink, "r"),
            (backend, "r"),
        ] {
            ArcWake::wake_by_ref(waker);
            assert_eq!(poll(), calls);
            assert_eq!(poll(), "r");
        }
    }

    /// A sink may get room in many steps, and start again with them after each poll of the
    /// flush.
    #[test]
    fn some_of_the_longest_pauses_have_no_polls() {
        let turns = Turns::default();
        let mut sink = Stuck {
            wakes: true,
            ..Stuck::default()
        };
        let mut handle = turns.handle();
        patience_after(&mut lock(&turns.state), 0);
        let waker = waker_ref(&turns.wakers.sink);
        let all = "rfrfrfrfr";
        for (grows, polls) in [
            (true, all),
            (true, all),
            (false, "r"),
            (false, all),
            (false, "r"),
        ] {
            if let Some(full) = &mut lock(&turns.state).full {
                full.polls = full.polls.of_next_pause(grows);
                full.timer.reset(LONGEST_PATIENCE);
            }
            waker.wake_by_ref();
            ArcWake::wake_by_ref(&turns.wakers.backend);
            let cx = &mut Context::from_waker(&waker);
            assert!(turns.poll_room(&mut handle, &mut sink, cx).is_pending());
            assert_eq!(std::mem::take(&mut sink.polls), polls);
            // The rest of the backend counts apart, but has none in the same pauses.
            ArcWake::wake_by_ref(&turns.wakers.backend);
            assert!(turns.poll_room(&mut handle, &mut sink, cx).is_pending());
            let polls = if polls == all { "rfr" } else { "r" };
            assert_eq!(std::mem::take(&mut sink.polls), polls);
        }
    }

    #[test]
    fn a_pause_of_a_long_flush_has_an_end() {
        let wakers = Wakers::default();
        let mut state = State::default();
        patience_after(&mut state, 0);
        let end_time = |state: &mut State| {
            let full = state.full.as_mut().unwrap();
            full.timer.reset(Duration::ZERO);
            // Another thread ends the timer.
            let cx = &mut Context::from_waker(noop_waker_ref());
            while full.timer.poll_unpin(cx).is_pending() {
                std::thread::sleep(Duration::from_millis(1));
            }
            state.may_flush(&wakers);
        };
        for _ in 0..40 {
            end_time(&mut state);
        }
        assert_eq!(state.full.as_ref().unwrap().pause, LONGEST_PATIENCE);
        // From then on, a pause after a poll of the flush has no polls.
        for (waker, polls) in [
            (&wakers.sink, Some([4; 2])),
            (&wakers.backend, None),
            (&wakers.backend, Some([4; 2])),
            (&wakers.sink, None),
        ] {
            let full = state.full.as_mut().unwrap();
            assert_eq!((full.flushes, full.polls.0), (false, polls));
            ArcWake::wake_by_ref(waker);
            full.polls.note_poll(&wakers);
            end_time(&mut state);
            end_time(&mut state);
        }
    }

    /// Another layer around this one flushes a handle without tasks to get room.
    #[test]
    fn a_flush_for_room_of_another_layer_gives_way_to_whoever_waits() {
        let turns = Turns::default();
        // Whether the sink is flushed, or the handle has nothing to do.
        let flushes = |handle: &mut Handle| {
            let flush = |_: &mut Context<'_>| Poll::Ready(Err(std::fmt::Error));
            let cx = &mut Context::from_waker(noop_waker_ref());
            match turns.poll_turn(handle, Purpose::Flush, flush, cx) {
                Poll::Ready(turn) => turn.unwrap(),
                Poll::Pending => panic!("nothing to wait for"),
            }
        };
        let gives_way = |handle: &mut Handle| {
            let (flushes, gave_way) = flush_for_room(|| flushes(handle));
            assert_ne!(flushes, gave_way);
            gave_way
        };
        let (mut idle, mut failed) = (turns.handle(), turns.handle());
        failed.failed = Some(lock(&turns.state).flush_epoch);
        assert!(!gives_way(&mut idle), "nobody waits");

        patience_after(&mut lock(&turns.state), 0);
        assert!(gives_way(&mut idle));
        assert!(!gives_way(&mut failed), "it writes again");
        assert!(flushes(&mut idle), "somebody asked for this flush");
        lock(&turns.state).owner = Owner::Room;
        assert!(gives_way(&mut idle));

        // The sink may be full of tasks that only a flush writes.
        lock(&turns.state).flushed(true);
        assert!(!gives_way(&mut idle));
        lock(&turns.state).flushed(false);
        assert!(gives_way(&mut idle));
    }

    /// Another layer has found room and has no task for it.
    #[test]
    fn a_flush_for_room_leaves_the_room_that_is_there_to_whoever_waits() {
        let turns = Turns::default();
        let flush = |handle: &mut Handle| {
            let flush = |_: &mut Context<'_>| Poll::Ready(Err(std::fmt::Error));
            let cx = &mut Context::from_waker(noop_waker_ref());
            let turn = turns.poll_turn(handle, Purpose::Flush, flush, cx);
            // Whether the sink is flushed.
            turn.map(Result::unwrap)
        };
        let [mut idle, mut waits, mut sends] = [turns.handle(), turns.handle(), turns.handle()];
        lock(&turns.state).has_room = true;
        assert_eq!(flush_for_room(|| flush(&mut idle)).0, Poll::Ready(true));

        turns.wait(&mut waits);
        lock(&turns.state).has_room = true;
        assert!(flush_for_room(|| flush(&mut idle)).0.is_pending());
        assert_eq!(flush(&mut idle), Poll::Ready(true), "somebody asked for it");

        let sent = turns.send(&mut sends, None, None, false, || {
            Ok::<_, std::fmt::Error>(())
        });
        sent.unwrap();
        assert!(!lock(&turns.state).has_room, "somebody has used it");
        assert_eq!(flush_for_room(|| flush(&mut idle)).0, Poll::Ready(false));
        assert!(!turns.relay.others_in_line(&waits), "it waits for nothing");

        lock(&turns.state).has_room = true;
        assert_eq!(
            flush_for_room(|| flush(&mut sends)).0,
            Poll::Ready(true),
            "nobody else can use the room before it has flushed"
        );
        turns
            .finish(&mut sends, Ok::<_, std::fmt::Error>(()))
            .unwrap();

        turns.wait(&mut waits);
        let mut state = lock(&turns.state);
        (state.has_room, state.owner) = (true, Owner::Handle(sends.id));
        drop(state);
        assert_eq!(
            flush_for_room(|| flush(&mut idle)).0,
            Poll::Ready(false),
            "nobody can use the room before that handle has flushed"
        );

        let mut state = lock(&turns.state);
        (state.has_room, state.owner) = (false, Owner::Free);
        drop(state);
        patience_after(&mut lock(&turns.state), 0);
        turns.wait(&mut idle);
        assert_eq!(
            flush_for_room(|| flush(&mut idle)),
            (Poll::Ready(false), true)
        );
        assert!(!turns.relay.others_in_line(&waits), "it waits for nothing");
    }

    #[test]
    fn a_flush_that_another_handle_has_made_is_not_made_again() {
        let turns = Turns::default();
        let cx = &mut Context::from_waker(noop_waker_ref());
        let send = |handle: &mut Handle| {
            let sent = turns.send(handle, None, None, false, || Ok::<_, std::fmt::Error>(()));
            sent.unwrap();
        };
        // Whether the handle still has to use the sink.
        let mut turn = |handle: &mut Handle, purpose| {
            let flush = |_: &mut Context<'_>| Poll::Ready(Ok::<_, std::fmt::Error>(()));
            match turns.poll_turn(handle, purpose, flush, cx) {
                Poll::Ready(turn) => turn.unwrap(),
                Poll::Pending => panic!("nothing to wait for"),
            }
        };
        let (mut a, mut b) = (turns.handle(), turns.handle());
        send(&mut a);
        assert!(turn(&mut b, Purpose::Send), "it writes the task first");
        assert!(!turn(&mut a, Purpose::Flush));
        assert!(
            turn(&mut a, Purpose::Flush),
            "somebody asks for another one"
        );

        // It may get the result before it flushes.
        send(&mut a);
        assert!(turn(&mut b, Purpose::Send));
        assert!(turn(&mut a, Purpose::Send));
        assert!(!turn(&mut a, Purpose::Flush));

        send(&mut a);
        assert!(turn(&mut b, Purpose::Send));
        assert!(turn(&mut a, Purpose::Send));
        send(&mut a);
        assert!(turn(&mut a, Purpose::Flush), "nobody has written that task");
        turns.finish(&mut a, Ok::<_, std::fmt::Error>(())).unwrap();
        assert!(turn(&mut a, Purpose::Flush));
    }

    /// The sink may have handled the error of another one before.
    #[test]
    fn a_flush_for_room_does_not_belong_to_an_earlier_error() {
        note_earlier(Earlier::Unaffected(None));
        assert_eq!(flush_for_room(clone_earlier).0, Earlier::Unknown);
    }

    #[test]
    fn a_flush_for_room_ends_also_with_a_panic() {
        assert!(!is_for_room());
        let (_, gave_way) = flush_for_room(|| {
            assert_eq!(flush_for_room(give_way), ((), true));
            assert_eq!(flush_for_room(|| ()), ((), false));
            assert!(is_for_room());
            give_way();
            assert_eq!(flush_for_room(|| ()), ((), false));
        });
        assert!(gave_way);
        assert!(!is_for_room());
        let panics = std::panic::catch_unwind(|| flush_for_room(|| panic!("on purpose")));
        assert!(panics.is_err() && !is_for_room());
    }

    /// Others look for room again after about a second, also if the sink often had none
    /// after a flush.
    #[test]
    fn nobody_waits_for_long_for_a_flush_for_room() {
        let wakers = Wakers::default();
        let mut state = State::default();
        patience_after(&mut state, 11);
        let full = state.full.as_mut().unwrap();
        full.timer.reset(Duration::ZERO);
        std::thread::sleep(PATIENCE);
        assert!(state.may_flush(&wakers));
        state.owner = Owner::Room;
        assert!(state.may_flush(&wakers));
        std::thread::sleep(LONG_PATIENCE + PATIENCE);
        assert!(!state.may_flush(&wakers));
        assert_eq!(state.owner, Owner::Free);
    }

    /// Some sinks take long to get room, and start again with every flush.
    #[test]
    fn an_empty_sink_gets_more_time() {
        let mut state = State::default();
        assert_eq!(patience_after(&mut state, 0), [100]);
        state.is_empty = true;
        let times = patience_after(&mut state, 8);
        assert_eq!(times[..4], [100, 1000, 2000, 4000]);
        assert_eq!(times[7..], [60_000, 60_000]);

        state.full = None;
        assert_eq!(patience_after(&mut state, 1), [1000, 2000]);
    }
}
