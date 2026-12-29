//! The order in which asynchronous operations use a shared backend.
//!
//! Such an operation holds the backend while it waits, for example for a database.
//! When it ends, the task that ran it is still running, and its next operation would
//! take the backend again before any task that was woken can run. Operations therefore
//! let those go first that came too late once.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
    task::{Context, Waker},
    time::{Duration, Instant},
};

use futures_timer::Delay;
use futures_util::{
    FutureExt,
    task::{ArcWake, waker},
};

/// Operations let one that came too late go first for as long as it has waited itself, but
/// at least for this time. It was woken and needs only a moment to come, if it comes at
/// all: its task may do something else. Handles, which come often, are late only if they
/// could not use the backend for as long.
pub(super) const PATIENCE: Duration = Duration::from_micros(250);

/// If it was in vain, they do not do so again for this time. This limits what it can cost.
const REST: Duration = Duration::from_millis(5);

/// They do so at most for this time. Some threads need longer than others to come.
const LONG_PATIENCE: Duration = Duration::from_millis(4);

/// If they did so for longer than `PATIENCE`, in vain or not, nobody used the backend
/// meanwhile. Nobody gets more than `PATIENCE` for this many times as long.
const LONG_REST: u32 = 50;

/// After this time, the operation that was woken is not expected any more, and the next
/// ones are woken. A `select!` may no longer poll it, for example.
const ABSENCE: Duration = Duration::from_millis(1);

#[derive(Debug, Default)]
pub(super) struct Line {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The operations that wait to be woken, in the order in which they came.
    waiting: BTreeMap<u64, Waiting>,
    /// Those that were woken, but have not come yet, and since when they wait.
    called: HashMap<u64, Instant>,
    places: u64,
    /// While this is set, a timer runs.
    next: Option<Next>,
    turns: u64,
    timer_runs: bool,
    /// Handles that came too late for a while, and since when they wait.
    late: HashMap<usize, Instant>,
    /// Those that were woken since. They go before the next operation.
    handles: HashMap<usize, Instant>,
    /// Others let them, or a late operation, go first. Their thread may stop for a while,
    /// so this starts only once somebody does.
    gives_way: Option<GivesWay>,
    handles_rest: Option<Instant>,
    operations_rest: Option<Instant>,
    /// Until then, nobody gets more than the shortest time.
    long_rest: Option<Instant>,
}

#[derive(Clone, Copy, Debug)]
struct GivesWay {
    start: Instant,
    time: Duration,
}

#[derive(Debug)]
struct Waiting {
    waker: Waker,
    since: Instant,
    /// It was woken, but another operation had the backend when it came.
    late: bool,
}

/// The operation that was woken to use the backend next.
#[derive(Debug)]
struct Next {
    turn: u64,
    place: u64,
    since: Instant,
    /// Others let it go first.
    late: bool,
    /// How many were woken at once.
    count: usize,
}

fn is_before(end: Option<Instant>, now: Instant) -> bool {
    end.is_some_and(|end| now < end)
}

impl State {
    /// Wakes the first `count` operations.
    fn call(&mut self, count: usize) -> Vec<Waker> {
        let first = self.waiting.first_key_value();
        let first = first.map(|(place, waiting)| (*place, waiting.since, waiting.late));
        let rests = || is_before(self.operations_rest, Instant::now());
        self.turns += 1;
        self.next = first.map(|(place, since, late)| Next {
            turn: self.turns,
            place,
            since,
            late: late && !rests(),
            count,
        });
        let mut wakers = Vec::new();
        for (place, waiting) in std::iter::from_fn(|| self.waiting.pop_first()).take(count) {
            self.called.insert(place, waiting.since);
            wakers.push(waiting.waker);
        }
        self.stop_giving_way();
        wakers
    }

    /// Ends the time for those that go first.
    fn stop_giving_way(&mut self) {
        if let Some(GivesWay { start, time }) = self.gives_way.take() {
            let lasted = start.elapsed().min(time);
            if lasted > PATIENCE {
                self.long_rest = Some(Instant::now() + lasted * LONG_REST);
            }
        }
    }

    /// Removes the operation at `place`. Its waker must not be dropped under the lock.
    fn remove(&mut self, place: u64) -> Option<Waiting> {
        self.called.remove(&place);
        self.waiting.remove(&place)
    }
}

impl Line {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes the state, and starts the timer if it is needed.
    fn change(self: &Arc<Self>, change: impl FnOnce(&mut State) -> Vec<Waker>) -> Vec<Waker> {
        let mut state = self.state();
        let wakers = change(&mut state);
        let turn = state.next.as_ref().map(|next| next.turn);
        let turn = turn.filter(|_| !std::mem::replace(&mut state.timer_runs, true));
        drop(state);
        if let Some(turn) = turn {
            Timer::start(self, turn);
        }
        wakers
    }

    /// The same, but wakes the operations that go next.
    fn change_and_wake(self: &Arc<Self>, change: impl FnOnce(&mut State) -> Vec<Waker>) {
        self.change(change).into_iter().for_each(Waker::wake);
    }

    /// Whether the operation at `place` lets others go first and has to come again.
    pub(super) fn gives_way(&self, place: Option<u64>) -> bool {
        let mut state = self.state();
        let next = state.next.as_ref();
        let is_late = next.is_some_and(|next| next.late && Some(next.place) != place);
        if state.handles.is_empty() && !is_late {
            return false;
        }
        let now = Instant::now();
        let gives_way = state.gives_way.unwrap_or_else(|| {
            let operation = state.next.as_ref().map(|next| next.since);
            let since = state.handles.values().min().copied().or(operation);
            let waited = since.map_or(PATIENCE, |since| now.saturating_duration_since(since));
            let rests = is_before(state.long_rest, now);
            let longest = if rests { PATIENCE } else { LONG_PATIENCE };
            let time = waited.clamp(PATIENCE, longest);
            GivesWay { start: now, time }
        });
        state.gives_way = Some(gives_way);
        if now < gives_way.start + gives_way.time {
            return true;
        }
        state.stop_giving_way();
        let rest = Some(now + REST);
        if state.handles.is_empty() {
            state.operations_rest = rest;
        } else {
            state.handles_rest = rest;
        }
        state.handles.clear();
        if let Some(next) = &mut state.next {
            next.late = false;
        }
        false
    }

    /// Lets the operation at `place` wait, at the end of the line if it has none.
    pub(super) fn wait(&self, place: &mut Option<u64>, waker: &Waker) {
        let waker = waker.clone();
        let mut state = self.state();
        let place = *place.get_or_insert_with(|| {
            state.places += 1;
            state.places
        });
        let waiting = state.waiting.get(&place);
        let before = waiting.map(|waiting| (waiting.since, waiting.late));
        let called = state.called.remove(&place).map(|since| (since, true));
        let (since, late) = called.or(before).unwrap_or_else(|| (Instant::now(), false));
        let waiting = Waiting { waker, since, late };
        let replaced = state.waiting.insert(place, waiting);
        // It came, so nobody has to wait for it.
        state.next.take_if(|next| next.place == place);
        drop(state);
        drop(replaced);
    }

    /// The operation at `place` has the backend. Returns whether others wait to be woken.
    pub(super) fn begin(&self, place: Option<u64>) -> bool {
        let mut state = self.state();
        let waiting = place.and_then(|place| state.remove(place));
        state.next = None;
        state.stop_giving_way();
        let others_wait = !state.waiting.is_empty();
        drop(state);
        drop(waiting);
        others_wait
    }

    /// An operation has released the backend. Returns the waker of the next one, to be
    /// woken after the handles.
    pub(super) fn end(self: &Arc<Self>) -> Vec<Waker> {
        self.change(|state| {
            if !state.late.is_empty() && !is_before(state.handles_rest, Instant::now()) {
                state.handles.extend(state.late.drain());
            }
            state.call(1)
        })
    }

    /// The operation at `place` no longer waits.
    pub(super) fn leave(self: &Arc<Self>, place: u64) {
        let mut waiting = None;
        self.change_and_wake(|state| {
            waiting = state.remove(place);
            match &state.next {
                Some(next) if next.place == place => state.call(1),
                _ => Vec::new(),
            }
        });
    }

    /// Another one has the backend, as it did whenever `handle` came `since` a while ago.
    pub(super) fn came_late(&self, handle: usize, since: Instant) {
        self.state().late.insert(handle, since);
    }

    /// `handle` has the backend, or was dropped.
    pub(super) fn came(&self, handle: usize) {
        let mut state = self.state();
        state.late.remove(&handle);
        state.handles.remove(&handle);
    }
}

/// A poll has released the backend, for which operations wait.
impl ArcWake for Line {
    fn wake_by_ref(line: &Arc<Self>) {
        line.change_and_wake(|state| match state.next {
            Some(_) => Vec::new(),
            None => state.call(1),
        });
    }
}

/// Wakes others if the operation that was woken does not come. No task needs to be polled
/// for that; the thread of the timer does it.
struct Timer {
    line: Weak<Line>,
    turn: u64,
    delay: Mutex<Option<Delay>>,
}

impl Timer {
    fn start(line: &Arc<Line>, turn: u64) {
        let timer = Arc::new(Self {
            line: Arc::downgrade(line),
            turn,
            delay: Mutex::new(None),
        });
        let mut delay = Delay::new(ABSENCE);
        let waker = waker(timer.clone());
        if delay
            .poll_unpin(&mut Context::from_waker(&waker))
            .is_ready()
        {
            timer.end();
        } else {
            // The timer owns itself until it ends.
            *timer.delay.lock().unwrap_or_else(PoisonError::into_inner) = Some(delay);
        }
    }

    fn end(&self) {
        let Some(line) = self.line.upgrade() else {
            return;
        };
        line.change_and_wake(|state| {
            state.timer_runs = false;
            let end = state
                .gives_way
                .map(|gives_way| gives_way.start + gives_way.time);
            match &state.next {
                // Others still let it go first. The timer starts again.
                _ if is_before(end, Instant::now()) => Vec::new(),
                // Twice as many each time, as none of them may come.
                Some(next) if next.turn == self.turn => state.call(next.count.saturating_mul(2)),
                _ => Vec::new(),
            }
        });
    }
}

impl ArcWake for Timer {
    fn wake_by_ref(timer: &Arc<Self>) {
        timer.end();
    }
}
