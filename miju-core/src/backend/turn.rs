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
};

use futures_sink::Sink;
use futures_util::{
    SinkExt,
    task::{ArcWake, WakerRef, waker_ref},
};

use crate::error::BoxDynError;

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
}

#[derive(Debug, Default)]
struct State {
    owner: Owner,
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

impl State {
    fn is_owner(&self, handle: &Handle) -> bool {
        self.owner == Owner::Handle(handle.id)
    }

    fn may_send(&self, handle: &Handle, promised: bool) -> bool {
        match self.owner {
            Owner::Free => true,
            Owner::Handle(id) => id == handle.id && (promised || !self.awaited),
            Owner::Dropped | Owner::Leftover => false,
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
#[derive(Debug, Default)]
pub(super) struct Turns {
    state: Mutex<State>,
    handles: AtomicUsize,
    pub(super) relay: Arc<WakeRelay>,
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
        let waker = self.relay.register(key, cx);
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
                Owner::Handle(_) | Owner::Dropped | Owner::Leftover => {}
            }
            drop(state);
            let Poll::Ready(result) = sink.poll_flush_unpin(cx) else {
                lock(&self.state).awaited = true;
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
                Owner::Dropped | Owner::Leftover | Owner::Free => {
                    lock(&self.state).flushed(result.is_err());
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

    /// Sends a task of `handle`, whose turn it is, with the key reserved for it.
    pub(super) fn send<E>(
        &self,
        handle: &mut Handle,
        reservation: Option<Reservation<'_>>,
        send: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        // Even if the sink refuses this task, it may hold earlier ones.
        lock(&self.state).owner = Owner::Handle(handle.id);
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
