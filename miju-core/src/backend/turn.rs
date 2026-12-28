//! Gives each handle of a shared sink the result of its own tasks.
//!
//! A sink reports one result for everything it accepted since its last flush.
//! It therefore holds the unflushed tasks of one handle at a time. A handle that
//! needs the sink completes the flush of the handle before it and leaves the
//! result for that handle, so one that is idle or cancelled holds up nobody.

use std::{
    collections::HashMap,
    error::Error,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use futures_sink::Sink;
use futures_timer::Delay;
use futures_util::{
    FutureExt, SinkExt,
    task::{ArcWake, WakerRef, waker_ref},
};

use crate::error::BoxDynError;

/// How long a sink without room may take to get some before somebody flushes it. Many
/// sinks are only not ready for a moment, and a flush would cut the batch in two.
const PATIENCE: Duration = Duration::from_millis(100);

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
    // The same for a sink that changed hands, which concerns only its users.
    released: AtomicBool,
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
        if !self.released.swap(false, Ordering::AcqRel) && !all {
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
            let backend: Vec<_> = if all {
                backend.drain().map(|(_, waker)| waker).collect()
            } else {
                Vec::new()
            };
            (sink, backend)
        };
        let sink = sink.into_iter().map(|(_, waker)| waker);
        for waker in sink.chain(backend) {
            waker.wake();
        }
    }

    fn wait_in_line(&self, handle: &mut Handle) {
        handle.gives_way = false;
        if !std::mem::replace(&mut handle.in_line, true) {
            let mut waiting = lock(&self.waiting);
            waiting.last += 1;
            let place = waiting.last;
            waiting.line.insert(handle.id, place);
        }
    }

    fn leave_line(&self, handle: &mut Handle) {
        if std::mem::take(&mut handle.in_line) {
            lock(&self.waiting).line.remove(&handle.id);
        }
    }

    fn others_in_line(&self, handle: &Handle) -> bool {
        let waiting = lock(&self.waiting);
        waiting.line.keys().any(|other| *other != handle.id)
    }

    fn forget(&self, handle: usize) {
        let forgotten: Vec<_> = {
            let mut waiting = lock(&self.waiting);
            let Waiting {
                sink,
                backend,
                line,
                ..
            } = &mut *waiting;
            line.remove(&handle);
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
        arc_self.notified.swap(true, Ordering::AcqRel);
        arc_self.notify();
    }
}

/// A waker for one part of a backend, to know whether that part has woken anybody.
#[derive(Debug)]
pub(super) struct NotingWaker {
    relay: Arc<WakeRelay>,
    was_woken: AtomicBool,
}

impl ArcWake for NotingWaker {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.was_woken.store(true, Ordering::Release);
        ArcWake::wake_by_ref(&arc_self.relay);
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

impl Default for Wakers {
    fn default() -> Self {
        let relay = Arc::default();
        let waker = || {
            Arc::new(NotingWaker {
                relay: Arc::clone(&relay),
                was_woken: AtomicBool::new(false),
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
    /// Its last result was an error, so the sink may still hold its tasks.
    failed: bool,
    /// It waits for its turn.
    in_line: bool,
    /// Others waited while it flushed. It lets them go first, once: they were
    /// woken, but this handle is running and would take the sink before them.
    gives_way: bool,
}

impl Handle {
    #[cfg(feature = "shared")]
    pub(super) fn id(&self) -> usize {
        self.id
    }

    pub(super) fn is_due(&self) -> bool {
        self.due
    }

    pub(super) fn has_failed(&self) -> bool {
        self.failed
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
    /// Exists while the sink has no room.
    full: Option<Full>,
    /// The flush for room that goes on takes long. The sink may have room before it ends.
    is_slow: bool,
    /// Another handle waits for the owner's flush, so the owner sends nothing
    /// more before that flush is complete.
    awaited: bool,
    /// Results that a handle has not collected yet.
    settled: HashMap<usize, Result<(), BoxDynError>>,
    /// How many duplicates a handle still needs the result of. They are resolved
    /// before the handle can send, so it does not own the sink at that time.
    following: HashMap<usize, usize>,
    /// Idempotency keys of submitted tasks. While the result of a task is open,
    /// its key has the handles that submitted a duplicate, each with the error
    /// it gets if the task is not stored.
    keys: HashMap<String, Option<Vec<(usize, BoxDynError)>>>,
    /// The keys of the owner's unflushed tasks.
    unflushed: Vec<String>,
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
        handle.failed = result.is_err();
        result.map_err(|error| {
            let error = error.downcast::<E>();
            *error.expect("the handles of a sink share its error type")
        })
    }

    /// Records the result of a flush that covered everything in the sink. An
    /// error is left for a handle that has not collected its last one.
    fn settle(&mut self, handle: usize, result: Result<(), BoxDynError>) {
        let settled = self.settled.entry(handle).or_insert(Ok(()));
        if settled.is_ok() {
            *settled = result;
        }
    }

    fn settle_duplicates(&mut self, duplicates: Vec<(usize, BoxDynError)>, stored: bool) {
        for (handle, error) in duplicates {
            // The entry of a dropped handle is gone.
            let Some(open) = self.following.get_mut(&handle) else {
                continue;
            };
            *open -= 1;
            if *open == 0 {
                self.following.remove(&handle);
            }
            self.settle(handle, if stored { Ok(()) } else { Err(error) });
        }
    }

    /// Makes the key of a task that is not stored available again.
    fn release_key(&mut self, key: &str) {
        let duplicates = self.keys.remove(key).flatten().unwrap_or_default();
        self.settle_duplicates(duplicates, false);
    }

    fn release_keys(&mut self) {
        for key in std::mem::take(&mut self.unflushed) {
            self.release_key(&key);
        }
    }

    fn keep_keys(&mut self) {
        for key in std::mem::take(&mut self.unflushed) {
            let duplicates = self.keys.get_mut(&key).and_then(Option::take);
            self.settle_duplicates(duplicates.unwrap_or_default(), true);
        }
    }

    fn flushed(&mut self, failed: bool) {
        self.is_empty = !failed;
        self.is_slow = false;
        if let Some(full) = &mut self.full {
            // Somebody else may have completed the flush for room.
            full.wait();
        }
        self.owner = match self.owner {
            Owner::Handle(_) | Owner::Dropped if failed => Owner::Leftover,
            _ => Owner::Free,
        };
        self.awaited = false;
        if failed {
            self.release_keys();
        } else {
            self.keep_keys();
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
            failed: false,
            in_line: false,
            gives_way: false,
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
        self.relay.register(key, cx);
        let waker = waker_ref(&self.wakers.sink);
        let result = poll(handle, &mut Context::from_waker(&waker));
        if result.is_ready() {
            let finished = lock(&self.relay.waiting).sink.remove(&key);
            drop(finished);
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

    /// Whether an owner has to get its result before `handle` can send.
    #[cfg(feature = "shared")]
    pub(super) fn is_taken(&self, handle: &Handle) -> bool {
        let state = lock(&self.state);
        matches!(state.owner, Owner::Handle(_)) && !state.may_send(handle, false)
    }

    /// Completes the flushes that `handle` cannot share a result with. Returns
    /// whether it still has to use the sink itself.
    pub(super) fn poll_turn<T, S>(
        &self,
        handle: &mut Handle,
        purpose: Purpose,
        sink: &mut S,
        cx: &mut Context<'_>,
    ) -> Poll<Result<bool, S::Error>>
    where
        S: Sink<T, Error: Error + Send + Sync + 'static> + Unpin + ?Sized,
    {
        loop {
            let mut state = lock(&self.state);
            if purpose != Purpose::Close {
                state.collect(handle)?;
            }
            // It retries a flush, or has nothing to flush.
            let idle = purpose == Purpose::Flush && !handle.due;
            let owner = state.owner;
            match owner {
                // The task that this handle submitted a duplicate of is still on
                // its way to the sink. Its sender wakes this handle.
                Owner::Free if state.following.contains_key(&handle.id) => return Poll::Pending,
                Owner::Free if purpose == Purpose::Send && handle.gives_way => {
                    self.relay.wait_in_line(handle);
                    self.release();
                    return Poll::Pending;
                }
                Owner::Free => return Poll::Ready(Ok(true)),
                Owner::Handle(id) if id == handle.id => {
                    if purpose != Purpose::Send || !state.awaited {
                        return Poll::Ready(Ok(true));
                    }
                }
                // The owner gets its own result. A handle that retries has to go
                // on, because the sink may still hold its tasks as well.
                Owner::Handle(_) if idle && !handle.failed => return Poll::Ready(Ok(false)),
                // No handle waits for what the sink holds, and it may never write that.
                Owner::Room if purpose == Purpose::Close => return Poll::Ready(Ok(true)),
                Owner::Handle(_) | Owner::Dropped | Owner::Leftover | Owner::Room => {}
            }
            drop(state);
            let Poll::Ready(result) = sink.poll_flush_unpin(cx) else {
                let mut state = lock(&self.state);
                if owner == Owner::Room {
                    // The end of its time also ends this flush for the others.
                    state.may_flush(&self.wakers);
                    if state.owner != owner {
                        continue;
                    }
                }
                state.awaited = true;
                drop(state);
                self.relay.wait_in_line(handle);
                return Poll::Pending;
            };
            match owner {
                Owner::Handle(id) if id == handle.id => self.finish(handle, result)?,
                Owner::Handle(id) => {
                    let mut state = lock(&self.state);
                    let dropped = state.owner != owner;
                    state.flushed(result.is_err());
                    if !dropped {
                        state.settle(id, result.map_err(Into::into));
                    }
                    self.release();
                }
                Owner::Dropped | Owner::Leftover | Owner::Room | Owner::Free => {
                    let mut state = lock(&self.state);
                    state.flushed(result.is_err());
                    if owner == Owner::Room {
                        state.be_patient();
                    }
                    drop(state);
                    self.release();
                    if owner == Owner::Leftover && idle && handle.failed {
                        // It retried what its own failed flush left in the sink.
                        handle.failed = result.is_err();
                        self.relay.leave_line(handle);
                        return Poll::Ready(result.map(|()| false));
                    }
                }
            }
        }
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
        loop {
            if let Poll::Ready(ready) = sink.poll_ready_unpin(cx) {
                self.answered();
                return Poll::Ready(ready);
            }
            if !lock(&self.state).may_flush(&self.wakers) {
                return Poll::Pending;
            }
            if let Some(full) = &mut lock(&self.state).full {
                full.polls.note_poll(&self.wakers);
            }
            let Poll::Ready(result) = sink.poll_flush_unpin(cx) else {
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

    /// Sends a task of `handle`, whose turn it is, with the key reserved for it.
    pub(super) fn send<E>(
        &self,
        handle: &mut Handle,
        reservation: Option<Reservation<'_>>,
        send: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        // Even if the sink refuses this task, it may hold earlier ones.
        {
            let mut state = lock(&self.state);
            state.owner = Owner::Handle(handle.id);
            state.is_empty = false;
        }
        handle.due = true;
        self.relay.leave_line(handle);
        send()?;
        if let Some(key) = reservation.and_then(|mut reserved| reserved.key.take()) {
            let mut state = lock(&self.state);
            if matches!(state.keys.get(&key), Some(Some(duplicates)) if !duplicates.is_empty()) {
                self.release();
            }
            state.unflushed.push(key);
        }
        Ok(())
    }

    /// Records the result of the flush that `handle` made in its turn, and
    /// returns what that handle has to know about it.
    pub(super) fn finish<E>(&self, handle: &mut Handle, result: Result<(), E>) -> Result<(), E> {
        let mut state = lock(&self.state);
        let owner = state.is_owner(handle);
        state.flushed(result.is_err());
        drop(state);
        self.release();
        self.relay.leave_line(handle);
        handle.gives_way = owner && self.relay.others_in_line(handle);
        // Without tasks of its own, the handle can only have retried a flush.
        let concerned = owner || handle.failed;
        handle.due = false;
        handle.failed = concerned && result.is_err();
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
        // Every task is behind it, so the error of closing is its own.
        handle.failed = result.is_err();
        self.finish(handle, result)
    }

    /// Tells the handles that wait for the sink, once it is unlocked.
    fn release(&self) {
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
    /// `handle` gets that result as well: `not_stored` if the task is lost.
    ///
    /// At most one handle at a time has the `permit`. For `promised`, see
    /// [`Self::may_send`].
    pub(super) fn reserve_key<E: Error + Send + Sync + 'static>(
        &self,
        handle: &mut Handle,
        key: &str,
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
                keys.insert(key.to_owned(), Some(Vec::new()));
                let key = Some(key.to_owned());
                Submission::New(Reservation { turns: self, key })
            }
            Some(duplicates) => {
                if let (Some(duplicates), false) = (duplicates, owner) {
                    duplicates.push((handle.id, not_stored().into()));
                    *following.entry(handle.id).or_default() += 1;
                    handle.due = true;
                }
                Submission::Duplicate
            }
        })
    }

    /// Releases the keys of the owner's unflushed tasks after an error that is
    /// not the result of a flush, so that the tasks can be sent again.
    pub(super) fn release_keys(&self) {
        lock(&self.state).release_keys();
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
