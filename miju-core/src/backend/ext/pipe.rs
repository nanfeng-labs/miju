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
//! That second does not include the time in which the destination writes tasks that
//! producers sent through the pipe, as it may be unable to hand out any meanwhile. If they
//! send without a pause, the pipe makes them leave the destination alone for about a fifth
//! of the time until it goes on, which then takes about five seconds.
//!
//! [`Pipe::max_waiting`] changes the limit. Raise it in these cases:
//!
//! - The destination often keeps more tasks, and the source should not wait for them.
//! - Tasks arrive faster than a slow database can store 1,024 at a time.
//! - The source loses tasks that nobody takes in time, as a broadcast channel does,
//!   and has no room for those that arrive while 1,024 wait.
//!
//! # Results
//!
//! The pipe sends the tasks of its source into the destination sink, and so do
//! producers that send through the pipe, for example `Shared` handles of it.
//! The sink reports one result for everything since its last flush, so it holds
//! the unflushed tasks of only one of the two at a time. A failed write of piped
//! tasks is an error of the pipe as a backend, which a worker reports. A failed
//! write of pushed tasks is an error of the pipe as a sink, which their producer
//! gets, also if a worker completed that write.
//!
//! Whoever finds no room in the sink flushes it. A producer first waits for about 100
//! milliseconds, as a flush ends its batch and the sink may only need a moment. A
//! producer that asks for readiness can therefore get the error of tasks it sent before.
//! If the sink is full of tasks that it failed to write before, the pipe gets the error
//! of each new try. A producer waits, and tries again after longer and longer times.
//!
//! Whoever needs the sink first completes the flush of the other, so an idle or
//! cancelled producer does not hold up the pipe, nor an idle pipe a producer.
//! If both keep sending, or wait for room in the destination, they take turns. If the
//! worker always needs more than a millisecond to come, for example because its jobs block
//! the thread, producers only wait for it for about a fifth of the time, so the pipe gets
//! fewer turns.
//! `start_send` without readiness can be refused, for example while the sink holds
//! piped tasks.
//!
//! Like any producer, the pipe flushes its own sends: on shutdown it first
//! waits until the destination sink has flushed the tasks the pipe sent into it,
//! then closes the destination backend. A failed flush is the close error.
//! Shutdown closes neither the source nor the destination sink, and leaves the
//! sink alone when the pipe has nothing unflushed in it.
use std::fmt::Debug;
use std::fmt::{self};
use std::{
    panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use crate::backend::turn::{
    Earlier, Handle, IdleEnd, NotifyOnDrop, Operation, PATIENCE, PassOn, PausePolls, Purpose,
    Turns, WRITES_PER_WAIT, current_send_id, flush_for_room, give_way, is_for_room, note_accepted,
    note_accepted_tls, note_earlier,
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
use futures_util::task::{ArcWake, waker_ref};
use futures_util::{FutureExt, TryStreamExt};

/// How many tasks one poll moves before the destination is polled.
const MAX_MOVES_PER_POLL: usize = 64;

/// How many of the moved tasks may wait in memory by default.
const MAX_WAITING: usize = 1024;

/// How long the destination may keep the waiting tasks before the pipe goes on.
const MAX_IDLE: Duration = Duration::from_secs(1);

/// How much of the time from a wake-up to the next poll counts for that if the destination
/// has nothing to hand out then either. A worker without capacity may poll much later.
const MAX_GAP: Duration = Duration::from_millis(10);

/// Producers that write all the time leave the destination alone for one part of
/// [`WRITES_PER_WAIT`] of that time, so that the pipe can find out whether it keeps its
/// tasks. This is the shortest such break, for which a timer is precise enough.
const SHORTEST_BREAK: Duration = Duration::from_millis(1);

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
    source_waker: Option<Arc<SourceWaker>>,
    /// Since when it has left the room to others and not asked the source.
    idle_since: Option<Instant>,
    /// Whose unflushed tasks the destination sink holds.
    turns: Turns,
    /// Sends the tasks of the source.
    piped: Handle,
    /// Everyone who sends through the sink of the pipe.
    pushed: Handle,
    room: Room,
    /// How many tasks of the source the pipe has sent since a flush succeeded, also one
    /// that a producer made.
    unwritten: AtomicUsize,
    flushes: Flushes,
    /// The moved tasks that no worker has taken.
    waiting: Arc<Waiting>,
    max_waiting: usize,
    /// Since somebody took one of the moved tasks.
    idle: Idle,
    writes: Writes,
    /// Keeps closing workers from being starved by another worker sending on the same pipe.
    closing_grace: Option<AssertUnwindSafe<Delay>>,
}

/// The flushes through the pipe. A destination that writes may be unable to hand out a
/// task, also while it writes tasks that somebody sent to it directly.
#[derive(Default)]
struct Flushes {
    /// The last one has not ended.
    is_pending: AtomicBool,
    /// One has ended since the worker asked last.
    has_ended: AtomicBool,
}

impl Flushes {
    fn note<T>(&self, result: &Poll<T>) {
        self.is_pending
            .store(result.is_pending(), Ordering::Relaxed);
        if result.is_ready() {
            self.has_ended.store(true, Ordering::Relaxed);
        }
    }

    /// Producers may flush all the time, so the destination can also hand out tasks
    /// between two flushes.
    fn leave_time(&self) -> bool {
        let has_ended = self.has_ended.swap(false, Ordering::Relaxed);
        has_ended || !self.is_pending.load(Ordering::Relaxed)
    }
}

/// The writes of producers. The destination may be unable to hand out a task meanwhile, and
/// the next one can always begin before the worker comes.
#[derive(Default)]
struct Writes {
    /// When the one that goes on began.
    start: Option<Instant>,
    /// The worker has found nothing in the destination, though it holds as many tasks of the
    /// pipe as may wait.
    needs_break: bool,
    /// How long the writes took since the last break.
    time: Duration,
    /// The same when producers last waited for a break, also if the worker did not come.
    waited_at: Duration,
    /// Until it ends, producers do not begin another one.
    current_break: Option<Break>,
}

/// It begins when the worker looks what the destination has.
struct Break {
    has_begun: bool,
    /// Until then, how long producers wait for that.
    end: AssertUnwindSafe<Delay>,
}

impl Writes {
    /// Notes that a producer sends a task.
    fn begin(&mut self, idle: &mut Idle) {
        if self.start.is_none() {
            self.start = Some(Instant::now());
            idle.stop();
        }
    }

    /// Notes that the destination has no unwritten task of a producer.
    fn end(&mut self, idle: &mut Idle, turns: &Turns) {
        let Some(start) = self.start.take() else {
            return;
        };
        let end = Instant::now();
        idle.ended = Some(end);
        turns.relay.note_write(end - start);
        if self.needs_break {
            self.time += end - start;
            if (self.time - self.waited_at) / WRITES_PER_WAIT >= SHORTEST_BREAK {
                self.waited_at = self.time;
                let wait = turns.relay.wait_for_worker();
                self.current_break = Some(Break {
                    has_begun: false,
                    end: AssertUnwindSafe(Delay::new(wait)),
                });
            }
        }
        if idle.timer.is_some() {
            // The worker looks what the destination has now.
            turns.relay.wake_all();
        }
    }

    /// Asks for a break after the write, or after the next one if none goes on.
    fn need_break(&mut self, turns: &Turns) {
        self.needs_break = true;
        if self.start.is_some_and(|start| start.elapsed() >= PATIENCE) {
            // More and more tasks may join the write, so that it never ends.
            turns.wait_for_owner();
        }
    }

    /// Notes that the worker looks what the destination has, and that no producer writes.
    fn begin_break(&mut self, idle: &Idle, turns: &Turns) {
        if let Some(current) = self.current_break.as_mut().filter(|new| !new.has_begun) {
            current.has_begun = true;
            turns.relay.note_worker(true);
            let length = (self.time / WRITES_PER_WAIT).min(idle.left());
            current.end.reset(length.max(SHORTEST_BREAK));
            self.time = Duration::ZERO;
            self.waited_at = Duration::ZERO;
        }
    }

    /// Ready once a producer may begin the next write.
    fn poll(&mut self, turns: &Turns, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(current) = &mut self.current_break {
            ready!(current.end.poll_unpin(cx));
            if !current.has_begun {
                turns.relay.note_worker(false);
            }
            self.current_break = None;
        }
        Poll::Ready(())
    }
}

/// Measures how long the destination has had nothing to hand out.
#[derive(Default)]
struct Idle {
    /// Without `now`.
    total: Duration,
    now: Option<IdleTime>,
    /// When `now` or a write ended, until the next poll has asked the destination.
    ended: Option<Instant>,
    /// That of `now`, once it has ended. Nobody else may wake the worker.
    timer: Option<AssertUnwindSafe<Delay>>,
}

struct IdleTime {
    start: Instant,
    end: Arc<IdleEnd>,
    timer: AssertUnwindSafe<Delay>,
}

impl Idle {
    fn stop(&mut self) {
        let Some(IdleTime { start, end, timer }) = self.now.take() else {
            return;
        };
        // It can have woken the worker before it said that it has nothing.
        let end = end
            .at
            .get()
            .copied()
            .unwrap_or_else(Instant::now)
            .max(start);
        self.total += end - start;
        self.ended = Some(end);
        self.timer = Some(timer);
    }

    fn left(&self) -> Duration {
        MAX_IDLE.saturating_sub(self.total)
    }

    /// Goes on until `end`. Ready once the destination has been idle for [`MAX_IDLE`].
    fn poll(&mut self, end: Arc<IdleEnd>, cx: &mut Context<'_>) -> Poll<()> {
        let start = Instant::now();
        if let Some(ended) = self.ended.take() {
            self.total += MAX_GAP.min(start - ended);
        }
        self.timer = None;
        let left = self.left();
        if left.is_zero() {
            return Poll::Ready(());
        }
        let now = self.now.insert(IdleTime {
            start,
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
        let turns = Turns::default();
        Self {
            from,
            into,
            source_done: false,
            source_waker: None,
            idle_since: None,
            piped: turns.side().of_worker(),
            pushed: turns.side().sending_batches(),
            turns,
            room: Room::default(),
            unwritten: AtomicUsize::new(0),
            flushes: Flushes::default(),
            waiting: Arc::default(),
            max_waiting: MAX_WAITING,
            idle: Idle::default(),
            writes: Writes::default(),
            closing_grace: None,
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

/// Passes the wake-ups of the source on to a worker.
#[derive(Debug)]
struct SourceWaker {
    worker: Waker,
    /// The source has not said that it has none, or has woken the worker since.
    may_have_task: AtomicBool,
}

impl SourceWaker {
    /// Returns the one for the worker that polls the pipe now. Another worker has to ask the
    /// source itself.
    fn of(last: &mut Option<Arc<Self>>, cx: &Context<'_>) -> Arc<Self> {
        match last {
            Some(waker) if waker.worker.will_wake(cx.waker()) => waker.clone(),
            _ => last
                .insert(Arc::new(Self {
                    worker: cx.waker().clone(),
                    may_have_task: AtomicBool::new(true),
                }))
                .clone(),
        }
    }
}

impl ArcWake for SourceWaker {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.may_have_task.store(true, Ordering::Release);
        arc_self.worker.wake_by_ref();
    }
}

fn inner(error: impl Into<BoxDynError>) -> PipeError {
    PipeError::Inner(error.into())
}

/// How long whoever needs room in the destination waits at first before it flushes again
/// without having been woken. Each time is twice the last one, as a flush can make the
/// destination start again with what it does to get room.
const RETRY: Duration = Duration::from_millis(1);

/// The longest such time.
const LONGEST_RETRY: Duration = Duration::from_secs(60);

/// How long a worker waits at most for a flush after the destination has woken it. Only a
/// flush makes room in some destinations, and nothing tells the wake-up for it from others.
///
/// It is also how long the pipe leaves the room to others before it asks a source without
/// tasks again, which may not wake it.
const LONGEST_WAIT_OF_WORKER: Duration = Duration::from_secs(1);

/// How long everybody waits for the end of a flush for room before they look for room again.
/// Some flushes end only once a worker has taken every task.
const FLUSH_TIME: Duration = Duration::from_secs(1);

/// What the pipe knows about the room in its destination sink.
///
/// Sometimes only a flush makes room. It can also make the sink forget who waits, so
/// everyone who waits asks again after it. If each of them flushed again, they would
/// never rest. The next flush therefore waits until the sink has woken somebody.
///
/// Some sinks, such as `Shared`, wake whoever waits with every flush, so a wake-up during
/// one does not count. It can still be the one that matters, or that one can go to
/// another user of the destination. [`Retry`] is for those.
#[derive(Debug, Default)]
struct Room {
    /// There was none when somebody last asked.
    full: bool,
    /// There was some when somebody last asked, and no task has been sent since.
    has_room: bool,
    /// A flush has succeeded since then. After it, the sink got no task and has woken
    /// nobody.
    flushed: bool,
    /// The last flush was only for room, and another layer may have given way to its own
    /// users. The sink may still hold tasks from before the pipe.
    gave_way: bool,
    /// Exists while somebody needs room.
    retry: Option<Retry>,
    /// The same for a producer.
    patience: Option<Patience>,
    /// Exists while a flush for room goes on.
    flushing: Option<Flushing>,
    /// The pipe has been polled for tasks, not only used to send some.
    has_worker: bool,
}

/// The time until the next flush of a sink without room.
///
/// A wake-up shortens it, at first to nothing. Each time that brings no room, the next one
/// shortens it less. Otherwise several pipes into one full `Shared` would keep waking each
/// other, and a sink that wakes whoever asks with every step it takes to get room would
/// never take the last one, if a flush makes it start again.
#[derive(Debug)]
struct Retry {
    timer: Delay,
    ends: Instant,
    /// The time without a wake-up, see [`RETRY`].
    length: Duration,
    /// The time after a wake-up.
    woken: Duration,
    is_shortened: bool,
}

/// The time that a producer gives the sink to get room without a flush, see [`PATIENCE`].
/// Each flush of the producer that fails doubles it.
#[derive(Debug)]
struct Patience {
    timer: Delay,
    length: Duration,
}

/// When to go on with a flush for room.
///
/// It may need many polls, but some sinks start again with what they do to get room with
/// each of them. So there is a time with polls, and a pause with only a few, which grows.
#[derive(Debug)]
struct Flushing {
    /// The end of the current time.
    timer: Delay,
    is_polled: bool,
    /// Whoever began the flush has no task in the sink. Until the first time ends, nobody
    /// sends one, whose sender would get the result of that flush.
    is_awaited: bool,
    /// The last pause.
    pause: Duration,
    /// The polls that this pause still allows.
    polls: PausePolls,
}

impl Flushing {
    fn new(is_awaited: bool) -> Self {
        Self {
            timer: Delay::new(FLUSH_TIME),
            is_polled: true,
            is_awaited,
            pause: PATIENCE,
            polls: PausePolls::default(),
        }
    }

    fn may_be_polled(&self, turns: &Turns) -> bool {
        self.is_polled || self.polls.is_due(&turns.wakers)
    }

    /// Its end wakes everybody as the sink does.
    fn poll_timer(&mut self, cx: &mut Context<'_>) {
        while self.timer.poll_unpin(cx).is_ready() {
            self.is_awaited = false;
            self.is_polled = !self.is_polled;
            if self.is_polled {
                self.timer.reset(FLUSH_TIME.max(self.pause * 4));
            } else {
                self.polls = self.polls.of_next_pause(self.pause < LONGEST_RETRY);
                self.pause = LONGEST_RETRY.min(self.pause * 2);
                self.timer.reset(self.pause);
            }
        }
    }
}

impl Retry {
    fn start(&mut self, time: Duration) {
        self.timer.reset(time);
        self.ends = Instant::now() + time;
    }

    /// Ends it after `time` at the latest.
    fn shorten(&mut self, time: Duration) {
        if Instant::now() + time < self.ends {
            self.start(time);
            self.is_shortened = true;
        }
    }
}

// The timer is only accessed through `&mut self`.
impl UnwindSafe for Room {}
impl RefUnwindSafe for Room {}

impl Room {
    /// Asks `sink` whether it accepts a task of `user`, and flushes it if it does not.
    fn poll<T>(
        &mut self,
        turns: &Turns,
        user: &mut Handle,
        sink: &mut T,
        cx: &mut Context<'_>,
        ready: impl Fn(&mut T, &mut Context<'_>) -> Poll<Result<(), PipeError>>,
        flush: impl Fn(&mut T, &mut Context<'_>) -> Poll<Result<(), PipeError>>,
    ) -> Poll<Result<(), PipeError>> {
        let relay = waker_ref(&turns.relay);
        let timer_cx = &mut Context::from_waker(&relay);
        if let Some(flushing) = &mut self.flushing {
            flushing.poll_timer(timer_cx);
            if flushing.is_awaited {
                ready!(self.make_room(turns, user, sink, cx, &flush))?;
            }
        }
        let was_full = self.full;
        let mut answer = ready(sink, cx);
        user.asked_for_room();
        self.note_answer(&answer);
        if matches!(answer, Poll::Ready(Ok(()))) && !user.is_due() {
            // Whoever waits longer may not have been polled yet.
            let gave_way = user.leaves_room();
            ready!(turns.poll_give_way(user));
            if gave_way && self.flushing.is_none() {
                // Not every sink keeps a promise from an earlier poll.
                ready!(self.make_room(turns, user, sink, cx, &flush))?;
                answer = ready(sink, cx);
                self.note_answer(&answer);
            }
        }
        if answer.is_ready() {
            return answer;
        }
        turns.wait(user);
        // If the sink has woken us already, it may only need another poll, and a flush
        // could take back what it has prepared.
        if !was_full && turns.relay.has_event() {
            return Poll::Pending;
        }
        if (self.flushing.as_ref()).is_some_and(|flushing| !flushing.may_be_polled(turns)) {
            return Poll::Pending;
        }
        ready!(self.poll_retry(user, timer_cx));
        let is_pause = (self.flushing.as_ref()).is_some_and(|flushing| !flushing.is_polled);
        if self.make_room(turns, user, sink, cx, &flush)?.is_pending() && is_pause {
            // The sink may have to start again with what it does to get room.
            return self.poll(turns, user, sink, cx, ready, flush);
        }
        Poll::Pending
    }

    /// Whether a worker without tasks in the sink leaves it alone, as whoever waits for room
    /// does in a pause.
    fn is_in_pause(&mut self, turns: &Turns) -> bool {
        let Some(flushing) = self.flushing.as_mut().filter(|_| self.full) else {
            return false;
        };
        let relay = waker_ref(&turns.relay);
        flushing.poll_timer(&mut Context::from_waker(&relay));
        if !flushing.may_be_polled(turns) {
            return true;
        }
        flushing.polls.note_poll(&turns.wakers);
        false
    }

    /// Flushes `sink` for `user`, which needs room, and returns what `user` has to know.
    fn make_room<T>(
        &mut self,
        turns: &Turns,
        user: &mut Handle,
        sink: &mut T,
        cx: &mut Context<'_>,
        flush: impl Fn(&mut T, &mut Context<'_>) -> Poll<Result<(), PipeError>>,
    ) -> Poll<Result<(), PipeError>> {
        if let Some(flushing) = &mut self.flushing {
            flushing.polls.note_poll(&turns.wakers);
        }
        let (flushed, gave_way) = flush_for_room(|| flush(sink, cx));
        let Poll::Ready(result) = flushed else {
            let start = || Flushing::new(!user.is_due());
            let flushing = self.flushing.get_or_insert_with(start);
            let relay = waker_ref(&turns.relay);
            flushing.poll_timer(&mut Context::from_waker(&relay));
            return Poll::Pending;
        };
        self.gave_way = gave_way;
        let keep_backoff = result.is_err() && !user.is_due() && user.sends_batches();
        self.note_flush(turns, result.is_ok(), keep_backoff);
        Poll::Ready(
            if user.is_due() || turns.has_failed(user) && result.is_ok() {
                turns.finish(user, result)
            } else if result.is_err() && user.sends_batches() {
                // The sink has kept tasks whose sender knows the error. It may get room later.
                self.be_patient();
                Ok(())
            } else {
                // The pipe cannot go on without room, so it gets each error.
                if result.is_err() {
                    turns.relay.leave_line(user);
                }
                result
            },
        )
    }

    /// Notes whether the sink has room.
    fn note_answer(&mut self, answer: &Poll<Result<(), PipeError>>) {
        let was_full = std::mem::replace(&mut self.full, answer.is_pending());
        self.has_room = matches!(answer, Poll::Ready(Ok(())));
        self.flushed &= self.full;
        if !self.full {
            self.retry = None;
            self.patience = None;
            if let Some(flushing) = self.flushing.as_mut().filter(|_| was_full) {
                flushing.pause = PATIENCE;
                flushing.is_polled = true;
                flushing.timer.reset(FLUSH_TIME);
            }
        }
    }

    fn retry(&mut self) -> &mut Retry {
        self.retry.get_or_insert_with(|| Retry {
            timer: Delay::new(RETRY),
            ends: Instant::now() + RETRY,
            length: RETRY,
            woken: RETRY / 8,
            is_shortened: false,
        })
    }

    /// Waits for the next flush, which a wake-up does not bring forward.
    fn poll_timer(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // Its end wakes everybody as the sink does.
        self.retry().timer.poll_unpin(cx)
    }

    /// Waits until a flush of a sink without room can make sense for `user`.
    fn poll_retry(&mut self, user: &Handle, cx: &mut Context<'_>) -> Poll<()> {
        if user.sends_batches() {
            let patience = self.patience.get_or_insert_with(|| Patience {
                timer: Delay::new(PATIENCE),
                length: PATIENCE,
            });
            ready!(patience.timer.poll_unpin(cx));
        }
        if !self.flushed {
            let retry = self.retry();
            retry.shorten(retry.woken);
            if retry.woken < RETRY {
                return Poll::Ready(());
            }
        }
        self.poll_timer(cx)
    }

    fn be_patient(&mut self) {
        if let Some(patience) = &mut self.patience {
            patience.length = LONGEST_RETRY.min(patience.length * 2);
            patience.timer.reset(patience.length);
        }
    }

    /// Notes that a worker polls the pipe, which does not wait for long after a wake-up.
    fn note_worker(&mut self) {
        if !self.has_worker {
            self.has_worker = true;
            // The producers may have waited for long before.
            self.flushed = false;
            self.retry = None;
        }
        if let Some(retry) = self.retry.as_mut().filter(|_| !self.flushed) {
            retry.shorten(LONGEST_WAIT_OF_WORKER);
        }
    }

    /// Notes a flush. If the sink had no room, everyone who waits asks again after it.
    fn note_flush(&mut self, turns: &Turns, succeeded: bool, keep_backoff: bool) {
        self.flushing = None;
        if !self.full {
            return;
        }
        if !succeeded && !keep_backoff {
            // Whoever asks again after the error wants to try again.
            self.retry = None;
        } else if let Some(retry) = &mut self.retry {
            if std::mem::take(&mut retry.is_shortened) {
                // Faster, as the sink may have worked for long before it woke us.
                retry.woken = LONGEST_RETRY.min(retry.woken * 4);
            } else {
                retry.length = LONGEST_RETRY.min(retry.length * 2);
            }
            // Whoever waits asks again now, which starts it.
            retry.start(retry.length);
        }
        turns.relay.take_event();
        self.flushed = succeeded;
        turns.release();
    }

    /// Ends a flush that `user` made in its turn. `other` is the other user.
    fn finish(
        &mut self,
        turns: &Turns,
        user: &mut Handle,
        other: &mut Handle,
        result: Result<(), PipeError>,
    ) -> Result<(), PipeError> {
        let swallowed_err = result.is_err()
            && !user.is_due()
            && !turns.has_failed(user)
            && (other.is_due() || turns.has_failed(other));
        self.note_flush(turns, result.is_ok(), swallowed_err);
        let result = if user.is_due()
            || turns.has_failed(user)
            || (result.is_ok() && !other.is_due() && turns.has_failed(other))
        {
            turns.finish(user, result)
        } else if other.is_due() || turns.has_failed(other) {
            // The sink may have kept tasks of the other user, which got their error.
            Ok(())
        } else {
            // It can only concern what the destination held before.
            result
        };
        turns.relay.leave_line(user);
        turns.wake(other);
        result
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
        // The clone has sent nothing yet.
        Self {
            source_done: self.source_done,
            max_waiting: self.max_waiting,
            ..Self::new(self.from.clone(), self.into.clone())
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
            // The source may keep only the last waker.
            let waker = SourceWaker::of(&mut self.source_waker, cx);
            let from_waker = waker_ref(&waker);
            let from_cx = &mut Context::from_waker(&from_waker);
            if let Poll::Ready(Err(e)) = S::poll_ready(&mut self.from, from_cx, wkr) {
                trace!(error = ?e, "poll_ready: source returned error");
                return Poll::Ready(Err(PipeError::Inner(e.into())));
            }
        }

        trace!("poll_ready: polling destination");

        let relay = &self.turns.relay;
        let _notify = NotifyOnDrop::new(relay);
        relay.register((self.piped.id(), Operation::BackendReady), cx);
        let waker = waker_ref(&self.turns.wakers.backend);
        let into_cx = &mut Context::from_waker(&waker);
        if let Poll::Ready(Err(e)) = Backend::poll_ready(&mut self.into, into_cx, wkr) {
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
        let Self {
            from,
            into,
            source_done,
            source_waker,
            idle_since,
            turns,
            piped,
            pushed,
            room,
            unwritten,
            flushes,
            waiting,
            max_waiting,
            idle,
            writes,
            closing_grace,
        } = self;
        let _notify = NotifyOnDrop::new(&turns.relay);
        if turns.relay.take_event() {
            room.flushed = false;
        }
        room.note_worker();
        if waiting.place_was_left() {
            *idle = Idle::default();
        }
        idle.stop();

        // The destination may keep only one waker, so this one reaches everybody.
        let operation = Operation::BackendNext;
        turns.relay.register((piped.id(), operation), cx);
        let waker = waker_ref(&turns.wakers.backend);
        let into_cx = &mut Context::from_waker(&waker);
        let turn_cx = &Context::from_waker(cx.waker());
        // Too many moved tasks wait.
        let mut full = false;
        let moved = turns.poll(piped, Operation::SinkReady, turn_cx, |piped, into_cx| {
            let ready = |into: &mut TSink, cx: &mut Context<'_>| {
                TaskSink::poll_ready(Pin::new(into), cx).map_err(inner)
            };
            let flush = |into: &mut TSink, cx: &mut Context<'_>| {
                let result = TSink::poll_flush(Pin::new(into), cx).map_err(inner);
                flushes.note(&result);
                if matches!(result, Poll::Ready(Ok(()))) {
                    unwritten.store(0, Ordering::Relaxed);
                }
                result
            };
            // Without a task to send, the pipe leaves room to those who wait for it. It
            // may be polled first when there is some, and could only give it back.
            let source_waker = SourceWaker::of(source_waker, cx);
            let pushed_failed = turns.has_failed(pushed);
            let has_none = !source_waker.may_have_task.load(Ordering::Acquire)
                && (pushed_failed
                    || idle_since.is_none_or(|since| since.elapsed() < LONGEST_WAIT_OF_WORKER));
            let backend_woken = turns.wakers.take_backend_woken();
            // The source may have a task, but the pipe takes none for now.
            let is_unwritten = || unwritten.load(Ordering::Relaxed) >= *max_waiting;
            let mut is_at_limit = || {
                full = waiting.poll_below(*max_waiting, cx).is_pending();
                full || is_unwritten()
            };
            let at_limit = !*source_done && is_at_limit();
            let yields_to_others = has_none && (turns.relay.others_in_line(piped) || pushed_failed);
            let yields_to_backend =
                has_none && backend_woken && !*source_done && !at_limit && !yields_to_others;
            let mut closing_active = turns.relay.is_sink_closing(piped);
            if let Some(timer) = closing_grace.as_mut() {
                let relay = waker_ref(&turns.relay);
                let timer_cx = &mut Context::from_waker(&relay);
                if timer.poll_unpin(timer_cx).is_ready() {
                    if piped.is_due() {
                        timer.reset(PATIENCE);
                        let _ = timer.poll_unpin(timer_cx);
                        closing_active = true;
                    } else {
                        *closing_grace = None;
                    }
                } else {
                    closing_active = true;
                }
            }
            let yields_to_close = closing_active
                || ((has_none || *source_done || at_limit) && turns.relay.is_sink_closing(pushed));
            let sends_none = *source_done
                || at_limit
                || yields_to_others
                || yields_to_backend
                || yields_to_close;
            if sends_none {
                turns.relay.leave_line(piped);
                idle_since.get_or_insert_with(Instant::now);
            }
            let purpose = if sends_none {
                Purpose::Assist
            } else {
                Purpose::Send
            };
            let turn_flush = |cx: &mut Context<'_>| {
                let result = flush(into, cx);
                if result.is_ready() {
                    room.flushing = None;
                }
                result
            };
            let has_turn = ready!(turns.poll_turn(piped, purpose, turn_flush, into_cx))?;
            if !has_turn && sends_none {
                return Poll::Ready(Ok(()));
            }
            if (yields_to_backend || yields_to_close)
                && !piped.is_due()
                && !turns.has_failed(piped)
                && !room.full
                && !room.has_room
            {
                return Poll::Ready(Ok(()));
            }

            let from_waker = waker_ref(&source_waker);
            let mut moves = 0;
            while !sends_none && !*source_done {
                if is_at_limit() {
                    trace!("poll_next: too many moved tasks wait or are not written");
                    break;
                }
                if moves == MAX_MOVES_PER_POLL {
                    // Neither side registered a waker for the tasks still to move.
                    cx.waker().wake_by_ref();
                    break;
                }
                match room.poll(turns, piped, into, into_cx, ready, flush) {
                    Poll::Ready(Ok(())) => {
                        trace!("poll_next: destination ready");
                    }
                    Poll::Ready(Err(e)) => {
                        trace!(error = ?e, "poll_next: destination poll_ready failed");
                        return Poll::Ready(Err(e));
                    }
                    Poll::Pending => {
                        trace!("poll_next: destination has no room");
                        if has_none {
                            turns.relay.leave_line(piped);
                        }
                        return Poll::Pending;
                    }
                }

                *idle_since = None;
                // A wake-up from now on counts.
                source_waker.may_have_task.store(false, Ordering::Release);
                let cx = &mut Context::from_waker(&from_waker);
                let next = match from.poll_ready(cx, worker) {
                    Poll::Ready(Ok(())) => from.poll_next(cx, worker).map_err(|e| {
                        trace!(error = ?e, "poll_next: source returned error");
                        e
                    }),
                    Poll::Ready(Err(e)) => {
                        trace!(error = ?e, "poll_next: source poll_ready failed");
                        Poll::Ready(Some(Err(e)))
                    }
                    Poll::Pending => Poll::Pending,
                };
                if next.is_ready() {
                    source_waker.may_have_task.store(true, Ordering::Release);
                }
                match next {
                    Poll::Ready(Some(Ok(mut task))) => {
                        trace!("poll_next: received task from source");

                        task.wait_in(waiting);
                        let send_id = task.send_id();
                        let send = || TaskSink::start_send(Pin::new(&mut *into), task);
                        if let Err(e) = turns.send(piped, None, send_id, false, send) {
                            trace!(error = ?e, "poll_next: destination start_send failed");
                            return Poll::Ready(Err(inner(e)));
                        }

                        room.has_room = false;
                        unwritten.fetch_add(1, Ordering::Relaxed);
                        moves += 1;
                        trace!("poll_next: task sent to destination");
                    }
                    Poll::Ready(Some(Err(e))) => {
                        if room.has_room {
                            if piped.is_due() {
                                note_earlier(Earlier::Unknown);
                                if let Poll::Ready(flush_res) = flush(into, into_cx) {
                                    room.has_room = false;
                                    match flush_res {
                                        Ok(()) => {
                                            let _ = room.finish(turns, piped, pushed, Ok(()));
                                        }
                                        Err(flush_err) => {
                                            room.flushing = None;
                                            room.note_flush(turns, false, false);
                                            turns.defer_flush_error(piped, flush_err);
                                            turns.wake(pushed);
                                        }
                                    }
                                }
                            } else if flush_for_room(|| flush(into, into_cx)).0.is_ready() {
                                room.has_room = false;
                            }
                        }
                        return Poll::Ready(Err(inner(e)));
                    }
                    Poll::Ready(None) => {
                        trace!("poll_next: source closed");
                        *source_done = true;
                    }
                    Poll::Pending => break,
                }
            }

            if room.full {
                // Only producers need room, and make it themselves when they are woken.
                let relay = waker_ref(&turns.relay);
                ready!(room.poll_timer(&mut Context::from_waker(&relay)));
            }
            // Then the pipe may have stopped for this flush only.
            let waits_for_flush = is_unwritten();
            if !piped.is_due() && room.is_in_pause(turns) {
                return Poll::Pending;
            }
            // Without tasks in the sink, the pipe asks for nothing.
            let (flushed, gave_way) = flush_for_room(|| flush(into, into_cx));
            let result = ready!(flushed);
            room.has_room = false;
            room.gave_way = gave_way;
            if result.is_ok() && (*source_done || at_limit || yields_to_others) {
                if !at_limit {
                    // Whoever still waits asks again now. At the limit, the pipe may have
                    // tasks again after this flush, and lets the others go first.
                    turns.relay.skip_others(piped);
                }
                if !*source_done && !full {
                    // If nobody does, the pipe asks the source itself, which may not have
                    // woken it for a task.
                    cx.waker().wake_by_ref();
                }
            }
            let result = room.finish(turns, piped, pushed, result);
            if result.is_ok() && waits_for_flush {
                cx.waker().wake_by_ref();
            }
            Poll::Ready(result)
        });
        match moved {
            Poll::Ready(Err(e)) => {
                trace!(error = ?e, "poll_next: moving tasks failed");
                turns.wake(pushed);
                return Poll::Ready(Some(Err(e)));
            }
            Poll::Ready(Ok(())) => {
                trace!("poll_next: destination flushed");
            }
            // A task would keep the worker from coming back for the room it has found.
            Poll::Pending if piped.leaves_room() => return Poll::Pending,
            Poll::Pending => {}
        }

        // The tasks of the pipe are written and it can send, so nobody else has tasks to
        // write.
        // Whoever was woken for a task until now would find none either if there is none.
        turns.relay.ask_backend();
        let is_written = full && unwritten.load(Ordering::Relaxed) == 0;
        let producer_writes = !turns.may_send(piped, false);
        if !producer_writes {
            writes.end(idle, turns);
        }
        if !flushes.leave_time() || !is_written || producer_writes {
            let next = poll_destination(into, into_cx, worker);
            turns.relay.note_answer(next.is_ready());
            idle.ended = None;
            if !is_written {
                writes.needs_break = false;
            } else if producer_writes && next.is_pending() {
                writes.need_break(turns);
            }
            return next;
        }
        let end = Arc::<IdleEnd>::default();
        turns.relay.note_next_wake_up(end.clone());
        let next = poll_destination(into, into_cx, worker);
        turns.relay.note_answer(next.is_ready());
        // The destination has written all tasks but hands none out. It may be busy for a
        // moment, or it keeps them until it gets more.
        if next.is_ready() {
            idle.ended = None;
            return next;
        }
        writes.begin_break(idle, turns);
        if idle.poll(end, cx).is_ready() {
            trace!("poll_next: the destination keeps the tasks, going on without them");
            *waiting = Arc::new(waiting.restarted());
            *idle = Idle::default();
            cx.waker().wake_by_ref();
        } else {
            writes.need_break(turns);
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
        let Self {
            into,
            turns,
            piped,
            pushed,
            room,
            closing_grace,
            ..
        } = self;
        let _notify = NotifyOnDrop::new(&turns.relay);
        let waker = turns
            .relay
            .register((piped.id(), Operation::BackendClose), cx);
        let flushed = turns.poll(piped, Operation::SinkClose, cx, |piped, cx| {
            // A producer may have completed the flush for the pipe.
            turns.collect::<PipeError>(piped)?;
            if !piped.is_due() && !turns.has_failed(piped) {
                if room.has_room && !pushed.is_due() {
                    let (flushed, gave_way) =
                        flush_for_room(|| TSink::poll_flush(Pin::new(&mut *into), cx));
                    let result = ready!(flushed);
                    room.has_room = false;
                    room.gave_way = gave_way;
                    return Poll::Ready(room.finish(turns, piped, pushed, result.map_err(inner)));
                }
                return Poll::Ready(Ok(()));
            }
            turns.wait_for_owner();
            trace!("poll_close: flushing tasks sent to destination");
            note_earlier(Earlier::Unknown);
            let result = ready!(TSink::poll_flush(Pin::new(&mut *into), cx));
            room.has_room = false;
            Poll::Ready(turns.finish(piped, result.map_err(inner)))
        });
        let Poll::Ready(flush_result) = flushed else {
            let timer = closing_grace.get_or_insert_with(|| AssertUnwindSafe(Delay::new(PATIENCE)));
            timer.reset(PATIENCE);
            let relay = waker_ref(&turns.relay);
            let _ = timer.poll_unpin(&mut Context::from_waker(&relay));
            return Poll::Pending;
        };
        if closing_grace.take().is_some() {
            turns.relay.wake_all();
        }
        if let Err(e) = flush_result {
            trace!(error = ?e, "poll_close: destination flush failed");
            return Poll::Ready(Err(e));
        }

        trace!("poll_close: closing destination");

        let cx = &mut Context::from_waker(&waker);
        into.poll_close(cx, worker).map_err(|e| {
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

impl<Dst, S> Pipe<Dst, S> {
    fn poll_sink<T>(
        &mut self,
        operation: Operation,
        cx: &Context<'_>,
    ) -> Poll<Result<(), PipeError>>
    where
        Dst: Sink<T, Error: Into<BoxDynError>> + Unpin,
    {
        let Self {
            into,
            turns,
            piped,
            pushed,
            room,
            unwritten,
            flushes,
            idle,
            writes,
            ..
        } = self;
        let purpose = match operation {
            Operation::SinkFlush => Purpose::Flush,
            Operation::SinkClose => Purpose::Close,
            _ => Purpose::Send,
        };
        let _notify = NotifyOnDrop::new(&turns.relay);
        if turns.relay.take_event() {
            room.flushed = false;
        }
        let mut meaning = PassOn::default();
        let mut in_break = false;
        let producer_cx = &mut Context::from_waker(cx.waker());
        let result = turns.poll(pushed, operation, cx, |pushed, cx| {
            let ready =
                |into: &mut Dst, cx: &mut Context<'_>| into.poll_ready_unpin(cx).map_err(inner);
            let flush = |into: &mut Dst, cx: &mut Context<'_>| {
                let result = into.poll_flush_unpin(cx).map_err(inner);
                flushes.note(&result);
                if matches!(result, Poll::Ready(Ok(()))) {
                    unwritten.store(0, Ordering::Relaxed);
                }
                result
            };
            let turn_flush = |cx: &mut Context<'_>| {
                let result = flush(into, cx);
                if result.is_ready() {
                    room.flushing = None;
                }
                result
            };
            if !ready!(turns.poll_turn(pushed, purpose, turn_flush, cx))? {
                return Poll::Ready(Ok(()));
            }
            Poll::Ready(match operation {
                Operation::SinkFlush => {
                    if is_for_room() && !pushed.is_due() && !turns.has_failed(pushed) {
                        if room.full {
                            // Whoever waits for room here flushes the sink.
                            give_way();
                            return Poll::Ready(Ok(()));
                        }
                        if room.has_room {
                            ready!(turns.poll_leave_room(pushed));
                            room.has_room = false;
                        }
                    }
                    if room.flushed && !room.gave_way && !turns.has_failed(pushed) {
                        // The sink holds nothing since the last flush.
                        return Poll::Ready(Ok(()));
                    }
                    note_earlier(Earlier::Unknown);
                    let result = ready!(flush(into, cx));
                    room.gave_way = is_for_room();
                    room.finish(turns, pushed, piped, result)
                }
                Operation::SinkClose => {
                    note_earlier(Earlier::Unknown);
                    let result = ready!(into.poll_close_unpin(cx));
                    turns.finish_close(pushed, result.map_err(inner))
                }
                _ => {
                    if !pushed.is_due() && writes.poll(turns, producer_cx).is_pending() {
                        in_break = true;
                        return Poll::Pending;
                    }
                    let was_full = room.full;
                    let answer = room.poll(turns, pushed, into, cx, ready, flush);
                    if answer.is_ready() && was_full {
                        // The worker may wait for the same answer. If it waits for the end of
                        // a flush instead, waking it each time would never let it rest.
                        turns.wake(piped);
                    }
                    ready!(answer)
                }
            })
        });
        if in_break {
            // Only the timer matters to it, not what the worker and the destination do.
            turns.relay.stop_waiting(pushed, operation);
        }
        if turns.may_send(piped, false) {
            writes.end(idle, turns);
        }
        if matches!(result, Poll::Ready(Err(_))) {
            if operation == Operation::SinkReady {
                meaning.note_poll();
            } else {
                meaning.note();
            }
        }
        result
    }
}

impl<Dst, S, T, Err> Sink<T> for Pipe<Dst, S>
where
    Dst: Sink<T, Error = Err> + Unpin,
    S: Unpin,
    Err: Into<BoxDynError> + Send + Sync,
{
    type Error = PipeError;
    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        let (mut meaning, item) = (PassOn::default(), item);
        let Self {
            into,
            turns,
            pushed,
            room,
            idle,
            writes,
            ..
        } = self.get_mut();
        turns
            .collect::<PipeError>(pushed)
            .inspect_err(|_| meaning.note())?;
        // Readiness can be gone if the pipe was polled as a backend since.
        if !turns.may_send(pushed, true) {
            meaning.0 = Earlier::Unaffected(current_send_id());
            return Err(inner("The pipe is busy; task was not sent"));
        }
        // The task may need a flush, also if the sink was not ready any more.
        room.flushed = false;
        room.has_room = false;
        writes.begin(idle);
        let send_id = current_send_id();
        let result = turns
            .send(pushed, None, send_id, true, || into.start_send_unpin(item))
            .map_err(inner);
        match result {
            Ok(sent) => {
                if sent.tainted {
                    note_accepted(None, sent.already_stored);
                } else {
                    note_accepted_tls(sent.already_stored);
                }
                Ok(())
            }
            Err(err) => {
                meaning.note();
                Err(err)
            }
        }
    }
    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_sink(Operation::SinkReady, cx)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_sink(Operation::SinkFlush, cx)
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_sink(Operation::SinkClose, cx)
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
            memory::{MemorySink, MemoryStorage, MemoryStorageError},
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
            ready!(self.poll_ready(cx, worker))?;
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

    fn worker_polls(turns: &Turns) {
        let cx = Context::from_waker(noop_waker_ref());
        turns.relay.register((0, Operation::BackendNext), &cx);
    }

    /// What became of a worker beside producers that write all the time.
    #[derive(Debug, Default)]
    struct Beside {
        /// How often the worker got its turn.
        turns: u32,
        writes: u32,
        /// How long the producers waited for it.
        waited: Duration,
        longest: Duration,
    }

    /// The worker comes so `late`, either after each wake-up, for example because its jobs
    /// block the thread, or after its last poll, as it then left with a job of that length.
    fn write_beside_a_worker(
        turns: &Turns,
        write: Duration,
        late: Duration,
        has_jobs: bool,
        time: Duration,
    ) -> Beside {
        let mut piped = turns.side().of_worker();
        let pushed = turns.side();
        let mut beside = Beside::default();
        let (mut now, mut next_poll) = (Duration::ZERO, Duration::ZERO);
        while now < time {
            now += write;
            turns.relay.note_write(write);
            beside.writes += 1;
            while next_poll <= now {
                // The destination writes.
                worker_polls(turns);
                turns.wait(&mut piped);
                next_poll = if has_jobs { next_poll } else { now } + late;
                if !has_jobs {
                    break;
                }
            }
            let mut wait = turns.relay.wait_for_worker();
            if !turns.relay.others_wait_longer(&pushed) {
                continue;
            }
            if next_poll <= now + wait {
                wait = next_poll.saturating_sub(now);
                worker_polls(turns);
                turns.relay.leave_line(&mut piped);
                next_poll = now + wait + late;
                beside.turns += 1;
            } else {
                turns.relay.note_worker(false);
                turns.relay.skip_others(&pushed);
            }
            now += wait;
            beside.waited += wait;
            beside.longest = beside.longest.max(wait);
        }
        beside
    }

    #[test]
    fn a_worker_gets_its_turn_however_late_it_comes() {
        let write = Duration::from_millis(5);
        // So many turns at least in so many minutes.
        for (late, minutes, least) in [
            (100, 1, 5_000),
            (2_000, 1, 1_500),
            (5_000, 1, 1_000),
            (50_000, 1, 80),
            (400_300, 5, 50),
            (2_001_000, 10, 30),
            (5_003_000, 10, 15),
            (60_003_000, 120, 8),
        ] {
            for has_jobs in [false, true] {
                let late = Duration::from_micros(late);
                let time = Duration::from_secs(60) * minutes;
                let beside = write_beside_a_worker(&Turns::default(), write, late, has_jobs, time);
                let case = format!("{late:?} late, has jobs: {has_jobs}, {beside:?}");
                assert!(beside.turns >= least, "{case}");
                // About 1 ms after each write, and one part of five of the time.
                let most = Duration::from_millis(1) * beside.writes + time / 4;
                assert!(beside.waited <= most, "{case}");
                assert!(beside.longest < Duration::from_millis(2_500), "{case}");
            }
        }
    }

    /// Each write takes longer than the worker needs after a wake-up.
    #[test]
    fn a_late_worker_gets_its_turn_beside_long_writes() {
        let [write, late] = [3_000, 1_100].map(Duration::from_millis);
        let hour = Duration::from_secs(3600);
        let beside = write_beside_a_worker(&Turns::default(), write, late, false, hour);
        assert!(beside.turns >= 20, "{beside:?}");
        assert!(beside.longest < Duration::from_millis(1_500), "{beside:?}");
    }

    #[test]
    fn a_worker_that_was_very_late_once_gets_its_turns_again() {
        let turns = Turns::default();
        let minute = Duration::from_secs(60);
        let run = |late, time| {
            let [write, late] = [5, late].map(Duration::from_millis);
            write_beside_a_worker(&turns, write, late, false, time)
        };
        run(1_000, minute * 10);
        run(5, minute * 2);
        let beside = run(5, minute);
        assert!(beside.turns > 1_000, "{beside:?}");
    }

    /// Producers have waited in vain, and would now wait for more than a second.
    fn turns_with_a_busy_worker() -> Turns {
        let turns = Turns::default();
        for _ in 0..10 {
            worker_polls(&turns);
            turns.relay.note_write(MAX_IDLE * 60);
            turns.relay.wait_for_worker();
            turns.relay.note_worker(false);
        }
        worker_polls(&turns);
        turns.relay.note_write(MAX_IDLE * 60);
        assert!(turns.relay.wait_for_worker() > MAX_IDLE);
        turns
    }

    /// Its jobs take long, so it seldom comes.
    #[test]
    fn producers_do_not_wait_for_much_longer_than_a_second() {
        let turns = turns_with_a_busy_worker();
        assert!(turns.relay.wait_for_worker() < MAX_IDLE * 2);
        worker_polls(&turns);
        turns.relay.note_worker(true);
        for _ in 0..5 {
            worker_polls(&turns);
            turns.relay.note_write(MAX_IDLE * 60);
            turns.relay.wait_for_worker();
            turns.relay.note_worker(false);
        }
        worker_polls(&turns);
        turns.relay.note_write(MAX_IDLE * 60);
        assert!(turns.relay.wait_for_worker() < MAX_IDLE * 3 / 2);
    }

    #[test]
    fn producers_hardly_wait_for_a_worker_that_is_gone() {
        let turns = turns_with_a_busy_worker();
        let mut waited = Duration::ZERO;
        for _ in 0..12 {
            turns.relay.note_write(MAX_IDLE * 60);
            waited += turns.relay.wait_for_worker();
            turns.relay.note_worker(false);
        }
        assert!(waited < MAX_IDLE * 4, "{waited:?}");
        turns.relay.note_write(MAX_IDLE * 60);
        assert!(turns.relay.wait_for_worker() < Duration::from_millis(5));
    }

    #[test]
    fn producers_wait_for_less_time_after_the_worker_used_their_break() {
        let turns = turns_with_a_busy_worker();
        let (mut idle, mut writes) = (Idle::default(), Writes::default());
        for _ in 0..10 {
            writes.needs_break = true;
            writes.start = Instant::now().checked_sub(MAX_IDLE);
            writes.end(&mut idle, &turns);
            writes.begin_break(&idle, &turns);
        }
        turns.relay.note_write(MAX_IDLE * 60);
        assert!(turns.relay.wait_for_worker() < MAX_IDLE);
    }

    #[test]
    fn producers_wait_for_less_time_after_the_worker_got_its_turn() {
        let turns = turns_with_a_busy_worker();
        let mut piped = turns.side().of_worker();
        for _ in 0..10 {
            turns.wait(&mut piped);
            turns.relay.leave_line(&mut piped);
            turns.relay.note_write(MAX_IDLE * 60);
        }
        assert!(turns.relay.wait_for_worker() < MAX_IDLE);
    }

    /// The worker was late, but came before they waited for it again.
    #[test]
    fn producers_forget_with_a_turn_of_the_worker_that_it_was_late() {
        let turns = turns_with_a_busy_worker();
        let mut piped = turns.side().of_worker();
        for _ in 0..10 {
            turns.wait(&mut piped);
            turns.relay.leave_line(&mut piped);
            turns.relay.note_write(MAX_IDLE * 60);
        }
        let length = turns.relay.wait_for_worker();
        turns.relay.note_worker(false);
        worker_polls(&turns);
        turns.wait(&mut piped);
        turns.relay.leave_line(&mut piped);
        turns.relay.note_write(MAX_IDLE * 60);
        assert!(turns.relay.wait_for_worker() < length);
    }

    /// They wait for long for one part of the time only, also if the worker does not come.
    #[test]
    fn producers_write_again_after_a_long_wait() {
        let turns = Turns::default();
        let (mut piped, mut pushed) = (turns.side().of_worker(), turns.side());
        let short = turns.relay.wait_for_worker();
        turns.relay.note_write(MAX_IDLE);
        turns.wait(&mut piped);
        assert!(turns.relay.wait_for_worker() > short);
        while turns.poll_give_way(&mut pushed).is_pending() {
            std::thread::sleep(Duration::from_micros(100));
        }
        assert_eq!(turns.relay.wait_for_worker(), short);
    }

    /// Producers go first when it is late, and then wait for it again.
    #[test]
    fn a_worker_keeps_its_place_in_the_line() {
        let turns = Turns::default();
        let (mut piped, mut pushed) = (turns.side().of_worker(), turns.side());
        let waits_longer = |pushed: &Handle| {
            // Long enough for a long wait.
            turns.relay.note_write(MAX_IDLE);
            turns.relay.wait_for_worker();
            turns.relay.others_wait_longer(pushed)
        };
        turns.wait(&mut piped);
        turns.relay.skip_others(&pushed);
        assert!(!turns.relay.others_in_line(&pushed));
        assert!(waits_longer(&pushed));
        // It has its turn, and does not wait any more.
        turns.relay.skip_others(&pushed);
        turns.relay.leave_line(&mut piped);
        assert!(!waits_longer(&pushed));
        // It comes back by itself, behind a producer that has gone first and waits again. It
        // gets its place back for the next long wait.
        turns.wait(&mut piped);
        turns.wait(&mut pushed);
        turns.relay.skip_others(&pushed);
        turns.wait(&mut piped);
        assert!(!turns.relay.others_wait_longer(&pushed));
        assert!(waits_longer(&pushed));
        turns.relay.skip_others(&pushed);
        turns.drop_handle(&piped);
        turns.relay.note_write(MAX_IDLE);
        turns.relay.wait_for_worker();
        assert!(!turns.relay.others_in_line(&pushed));
    }

    /// The worker does not come, so that they wait for longer the next time.
    #[test]
    fn producers_wait_for_the_worker_before_a_break() {
        let turns = Turns::default();
        let (mut idle, mut writes) = (Idle::default(), Writes::default());
        let cx = &mut Context::from_waker(noop_waker_ref());
        let start = Instant::now();
        for _ in 0..4 {
            worker_polls(&turns);
            writes.needs_break = true;
            writes.start = Instant::now().checked_sub(MAX_IDLE);
            writes.end(&mut idle, &turns);
            while writes.poll(&turns, cx).is_pending() {
                std::thread::sleep(Duration::from_micros(100));
            }
        }
        // 2 ms, 4 ms, 8 ms and 16 ms.
        assert!(start.elapsed() >= Duration::from_millis(25));
        assert!(start.elapsed() < MAX_IDLE);
    }

    /// A flush that never ends does not make whoever needs room later wait for long.
    #[test]
    fn room_ends_a_long_pause_of_a_flush() {
        let mut room = Room {
            full: true,
            flushing: Some(Flushing::new(true)),
            ..Room::default()
        };
        let cx = &mut Context::from_waker(noop_waker_ref());
        let flushing = room.flushing.as_mut().unwrap();
        let end_time = |flushing: &mut Flushing, cx: &mut Context<'_>| {
            flushing.timer.reset(Duration::ZERO);
            while flushing.timer.poll_unpin(cx).is_pending() {
                std::thread::sleep(Duration::from_micros(100));
            }
            let was_polled = flushing.is_polled;
            flushing.poll_timer(cx);
            assert_ne!(flushing.is_polled, was_polled);
        };
        for _ in 0..21 {
            end_time(flushing, cx);
        }
        assert_eq!(
            (flushing.pause, flushing.is_awaited),
            (LONGEST_RETRY, false)
        );
        // From then on, a pause after a poll of the flush has no polls, whoever wakes.
        let turns = Turns::default();
        let (sink, backend) = (&turns.wakers.sink, &turns.wakers.backend);
        for (waker, may_be_polled) in [
            (sink, true),
            (backend, false),
            (backend, true),
            (sink, false),
        ] {
            assert!(!flushing.is_polled);
            ArcWake::wake_by_ref(waker);
            assert_eq!(flushing.may_be_polled(&turns), may_be_polled);
            flushing.polls.note_poll(&turns.wakers);
            end_time(flushing, cx);
            end_time(flushing, cx);
        }
        room.note_answer(&Poll::Pending);
        assert_eq!(room.flushing.as_ref().unwrap().pause, LONGEST_RETRY);
        room.note_answer(&Poll::Ready(Ok(())));
        let flushing = room.flushing.unwrap();
        assert_eq!((flushing.pause, flushing.is_polled), (PATIENCE, true));
    }

    /// A poll of the flush may take back what the sink did to get room, so somebody has to
    /// ask for it again.
    #[test]
    fn a_pause_of_a_flush_allows_a_few_polls_and_ends_with_a_request() {
        let turns = Turns::default();
        let mut piped = turns.side().of_worker();
        let waker = Arc::clone(&turns.wakers.sink);
        let sink_waker = waker_ref(&waker);
        let cx = &mut Context::from_waker(&sink_waker);
        let mut room = Room {
            full: true,
            flushing: Some(Flushing {
                timer: Delay::new(MAX_IDLE * 60),
                is_polled: false,
                polls: PausePolls::default().of_next_pause(true),
                ..Flushing::new(false)
            }),
            ..Room::default()
        };
        let calls = Mutex::new(String::new());
        let mut poll = |room: &mut Room, cx: &mut Context<'_>| {
            let ready = |(): &mut (), _: &mut Context<'_>| {
                calls.lock().unwrap().push('r');
                Poll::Pending
            };
            // It can always go on.
            let flush = |(): &mut (), cx: &mut Context<'_>| {
                calls.lock().unwrap().push('f');
                cx.waker().wake_by_ref();
                Poll::Pending
            };
            assert!(
                room.poll(&turns, &mut piped, &mut (), cx, ready, flush)
                    .is_pending()
            );
            std::mem::take(&mut *calls.lock().unwrap())
        };
        assert_eq!(poll(&mut room, cx), "r");
        ArcWake::wake_by_ref(&waker);
        assert_eq!(poll(&mut room, cx), "rfrfrfrfr");
        assert_eq!(poll(&mut room, cx), "r");
        // Wake-ups by the rest of the destination count apart.
        for _ in 0..4 {
            ArcWake::wake_by_ref(&turns.wakers.backend);
            assert_eq!(poll(&mut room, cx), "rfr");
        }
        ArcWake::wake_by_ref(&turns.wakers.backend);
        assert_eq!(poll(&mut room, cx), "r");
        // Once the pauses do not grow any more, every other one has none if necessary, for
        // both kinds of wake-ups.
        let all = "rfrfrfrfr";
        for (grows, calls) in [(true, all), (false, "r"), (false, all), (false, "r")] {
            let flushing = room.flushing.as_mut().unwrap();
            flushing.polls = flushing.polls.of_next_pause(grows);
            ArcWake::wake_by_ref(&turns.wakers.backend);
            assert_eq!(poll(&mut room, cx), calls);
            ArcWake::wake_by_ref(&turns.wakers.backend);
            assert_eq!(poll(&mut room, cx), if calls == all { "rfr" } else { "r" });
        }
    }

    /// It does not cut the pauses short in which the sink gets room.
    #[test]
    fn a_worker_without_tasks_makes_the_pauses_of_a_flush_for_room() {
        let turns = Turns::default();
        let mut room = Room {
            full: true,
            ..Room::default()
        };
        assert!(!room.is_in_pause(&turns), "nobody flushes for room");
        room.flushing = Some(Flushing::new(false));
        assert!(!room.is_in_pause(&turns), "the flush goes on");

        let end_time = |room: &mut Room| {
            let timer = &mut room.flushing.as_mut().unwrap().timer;
            timer.reset(Duration::ZERO);
            let cx = &mut Context::from_waker(noop_waker_ref());
            while timer.poll_unpin(cx).is_pending() {
                std::thread::sleep(Duration::from_micros(100));
            }
        };
        end_time(&mut room);
        assert!(room.is_in_pause(&turns));
        // The flush may have an end.
        for _ in 0..4 {
            ArcWake::wake_by_ref(&turns.wakers.sink);
            assert!(!room.is_in_pause(&turns));
            assert!(room.is_in_pause(&turns), "one wake-up allows one poll");
        }
        ArcWake::wake_by_ref(&turns.wakers.sink);
        assert!(room.is_in_pause(&turns));
        end_time(&mut room);
        assert!(!room.is_in_pause(&turns), "the pause has an end");

        end_time(&mut room);
        assert!(room.is_in_pause(&turns));
        room.full = false;
        assert!(!room.is_in_pause(&turns), "nobody needs room");
    }

    #[derive(Default)]
    struct ByHand {
        has_room: bool,
        fails: bool,
        /// It is another layer whose users wait for room.
        gives_way: bool,
        /// Its flush does not end.
        is_slow: bool,
        flushes: usize,
    }

    impl Sink<()> for ByHand {
        type Error = std::fmt::Error;

        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            if self.has_room {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }

        fn start_send(self: Pin<&mut Self>, (): ()) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            if self.gives_way && is_for_room() {
                give_way();
                return Poll::Ready(Ok(()));
            }
            self.flushes += 1;
            if self.is_slow {
                return Poll::Pending;
            }
            Poll::Ready(if self.fails {
                Err(std::fmt::Error)
            } else {
                Ok(())
            })
        }

        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.poll_flush(cx)
        }
    }

    /// Another layer around the pipe flushes it to get room.
    #[test]
    fn a_flush_for_room_of_another_layer_leaves_the_sink_to_the_pipe() {
        let cx = &mut Context::from_waker(noop_waker_ref());
        let mut pipe = Pipe::new(stream::pending::<()>(), ByHand::default());
        let gives_way = |pipe: &mut Pipe<ByHand, _>, cx: &mut Context<'_>| {
            let before = pipe.into.flushes;
            let (flushed, gave_way) = flush_for_room(|| pipe.poll_flush_unpin(cx));
            assert!(flushed.is_ready());
            assert_eq!(pipe.into.flushes == before, gave_way);
            gave_way
        };
        assert!(!gives_way(&mut pipe, cx), "nobody needs room");
        assert!(pipe.poll_ready_unpin(cx).is_pending());
        assert!(gives_way(&mut pipe, cx));

        pipe.into.has_room = true;
        assert!(pipe.poll_ready_unpin(cx).is_ready());
        assert!(!gives_way(&mut pipe, cx), "it takes back the room");
        pipe.start_send_unpin(()).unwrap();
        assert!(!gives_way(&mut pipe, cx), "there is a task to write");
        pipe.turns.wait(&mut pipe.piped);
        assert!(!gives_way(&mut pipe, cx), "the room is used");
        pipe.turns.relay.leave_line(&mut pipe.piped);

        assert!(pipe.poll_ready_unpin(cx).is_ready());
        pipe.start_send_unpin(()).unwrap();
        pipe.into.has_room = false;
        assert!(pipe.poll_ready_unpin(cx).is_pending());
        pipe.into.fails = true;
        assert!(!gives_way(&mut pipe, cx), "there is a task to write");
        assert!(
            !gives_way(&mut pipe, cx),
            "the task has to be written again"
        );
    }

    /// The flush of another layer that does not use the room it has found takes it back.
    #[test]
    fn a_flush_for_room_leaves_the_room_to_the_worker_for_a_moment() {
        let cx = &mut Context::from_waker(noop_waker_ref());
        let into = ByHand {
            is_slow: true,
            ..ByHand::default()
        };
        let mut pipe = Pipe::new(stream::pending::<()>(), into);
        pipe.turns = turns_with_a_busy_worker();
        pipe.piped = pipe.turns.side().of_worker();
        pipe.pushed = pipe.turns.side().sending_batches();
        let mut flush = |pipe: &mut Pipe<ByHand, _>| {
            assert!(flush_for_room(|| pipe.poll_flush_unpin(cx)).0.is_pending());
            pipe.into.flushes
        };
        pipe.turns.wait(&mut pipe.piped);
        pipe.room.has_room = true;
        assert_eq!(flush(&mut pipe), 0, "the worker can use the room");
        let start = Instant::now();
        while flush(&mut pipe) == 0 {
            std::thread::sleep(Duration::from_micros(100));
        }
        assert!(start.elapsed() < MAX_IDLE, "others may need it");
        assert!(pipe.turns.relay.wait_for_worker() > MAX_IDLE);
        pipe.turns.wait(&mut pipe.piped);
        assert_eq!(flush(&mut pipe), 2, "the flush goes on");
    }

    /// The sink holds nothing after a flush, but it can after such an answer.
    #[test]
    fn an_answer_of_a_layer_that_gives_way_is_no_flush() {
        let cx = &mut Context::from_waker(noop_waker_ref());
        let into = ByHand {
            gives_way: true,
            ..ByHand::default()
        };
        let mut pipe = Pipe::new(stream::pending::<()>(), into);
        while !pipe.room.gave_way {
            assert!(pipe.poll_ready_unpin(cx).is_pending());
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pipe.into.flushes, 0);
        // The next flush for room is one, but does not end.
        (pipe.into.gives_way, pipe.into.is_slow) = (false, true);
        while pipe.into.flushes == 0 {
            assert!(pipe.poll_ready_unpin(cx).is_pending());
            std::thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..3 {
            assert!(pipe.poll_flush_unpin(cx).is_pending());
        }
        pipe.into.is_slow = false;
        assert!(pipe.poll_flush_unpin(cx).is_ready());
        let before = pipe.into.flushes;
        for _ in 0..3 {
            assert!(pipe.poll_flush_unpin(cx).is_ready());
            assert_eq!(pipe.into.flushes, before);
        }
    }

    /// Unlike the worker, a producer may never come back.
    #[test]
    fn the_pipe_hardly_waits_for_a_producer() {
        let turns = turns_with_a_busy_worker();
        let (mut piped, mut pushed) = (turns.side().of_worker(), turns.side());
        turns.wait(&mut pushed);
        let start = Instant::now();
        while turns.poll_give_way(&mut piped).is_pending() {
            std::thread::sleep(Duration::from_micros(100));
        }
        assert!(start.elapsed() < MAX_IDLE);
    }

    /// It is a quarter of the time of the writes, but these can take much longer than the
    /// time that is still missing.
    #[test]
    fn a_break_is_not_longer_than_necessary() {
        let turns = Turns::default();
        let second = 1_000_000;
        for (left, write, length) in [
            (second, second, second / 4),
            (second / 5, second * 10, second / 5),
            (2, second * 10, 1_000),
        ] {
            let mut idle = Idle {
                total: MAX_IDLE - Duration::from_micros(left),
                ..Idle::default()
            };
            let mut writes = Writes {
                start: Instant::now().checked_sub(Duration::from_micros(write)),
                needs_break: true,
                ..Writes::default()
            };
            writes.end(&mut idle, &turns);
            writes.begin_break(&idle, &turns);
            let cx = &mut Context::from_waker(noop_waker_ref());
            let start = Instant::now();
            while writes.poll(&turns, cx).is_pending() {
                std::thread::sleep(Duration::from_micros(100));
            }
            let time = start.elapsed();
            let length = Duration::from_micros(length);
            assert!(time > length * 3 / 4, "{time:?}, {length:?}");
            assert!(time < length + MAX_IDLE / 5, "{time:?}, {length:?}");
        }
    }

    /// The destination can close from now on, but the worker that polls the pipe only looks
    /// for a task.
    #[test]
    fn a_worker_that_finds_nothing_leaves_one_that_closes_its_wake_up() {
        let (tx, rx) = oneshot::channel();
        let destination = ReadinessGate {
            inner: VecDequeBackend::new(),
            gate: Some(rx),
            next_calls: 0,
        };
        let mut tx = Some(tx);
        let source = stream::poll_fn(move |_| {
            tx.take().expect("polled once").send(true).unwrap();
            Poll::Pending::<Option<Result<u32, io::Error>>>
        });
        let mut pipe = source.pipe_to(destination);
        let worker = WorkerContext::new("pipe-readiness");
        let wakes = [0, 1].map(|_| Arc::new(CountWake(AtomicUsize::new(0))));
        let [waits, polls] = wakes.clone().map(std::task::Waker::from);
        let cx = &mut Context::from_waker(&waits);
        assert!(Backend::poll_close(&mut pipe, cx, &worker).is_pending());
        assert!(
            pipe.poll_next(&mut Context::from_waker(&polls), &worker)
                .is_pending()
        );
        assert!(pipe.into.gate.is_none());
        assert_eq!(wakes.map(|wakes| wakes.0.load(Ordering::SeqCst)), [1, 0]);
    }

    #[test]
    fn asking_for_readiness_or_closing_leaves_others_their_wake_up() {
        for closes in [false, true] {
            let (tx, rx) = oneshot::channel();
            let destination = ReadinessGate {
                inner: VecDequeBackend::<u32>::new(),
                gate: Some(rx),
                next_calls: 0,
            };
            let mut pipe = stream::pending::<io::Result<u32>>().pipe_to(destination);
            let worker = WorkerContext::new("pipe-readiness");
            let wakes = [(), ()].map(|()| Arc::new(CountWake(AtomicUsize::new(0))));
            let [first, last] = wakes.each_ref().map(|wake| wake.clone().into());
            let next = pipe.poll_next(&mut Context::from_waker(&first), &worker);
            assert!(next.is_pending());
            // The gate remembers only this one.
            let cx = &mut Context::from_waker(&last);
            let _ = if closes {
                Backend::poll_close(&mut pipe, cx, &worker)
            } else {
                Backend::poll_ready(&mut pipe, cx, &worker)
            };
            tx.send(true).unwrap();
            assert!(wakes.iter().all(|wake| wake.0.load(Ordering::SeqCst) > 0));
        }
    }

    #[test]
    fn a_worker_waits_only_briefly_for_a_flush_after_a_wake_up() {
        struct Full;

        impl<T> Sink<T> for Full {
            type Error = MemoryStorageError;

            fn poll_ready(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }

            fn start_send(self: Pin<&mut Self>, _: T) -> Result<(), Self::Error> {
                unreachable!("it has no room")
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn poll_close(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }
        }

        let sink: Box<dyn Sink<Task<u32>, Error = MemoryStorageError> + Send + Sync + Unpin> =
            Box::new(Full);
        let sink = MemorySink::new(Arc::new(futures_util::lock::Mutex::new(sink)));
        let into = MemoryStorage::new_with(sink, stream::pending().boxed());
        let mut pipe = stream::pending::<Result<u32, io::Error>>().pipe_to(into);
        let mut cx = Context::from_waker(noop_waker_ref());
        let worker = WorkerContext::new("worker");
        fn wait_long(pipe: &mut Pipe<MemoryStorage<u32>, impl Sized>) -> Duration {
            for is_shortened in [false, true].repeat(20) {
                pipe.room.retry().is_shortened = is_shortened;
                pipe.room.note_flush(&pipe.turns, true, false);
            }
            pipe.room.retry().ends - Instant::now()
        }
        let short = Duration::from_secs(1);
        let long = Duration::from_secs(50);

        // Without a worker.
        assert!(Sink::<Task<u32>>::poll_ready(Pin::new(&mut pipe), &mut cx).is_pending());
        assert!(wait_long(&mut pipe) > long);
        pipe.room.flushed = false;
        assert!(Sink::<Task<u32>>::poll_ready(Pin::new(&mut pipe), &mut cx).is_pending());
        assert!(pipe.room.retry().ends - Instant::now() > long);
        // The first worker starts afresh.
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert!(pipe.room.retry().ends - Instant::now() < short / 10);
        // Later it waits as long, unless the destination wakes it.
        assert!(wait_long(&mut pipe) > long);
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert!(pipe.room.retry().ends - Instant::now() > long);
        pipe.room.flushed = false;
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert!(pipe.room.retry().ends - Instant::now() <= short);
    }

    #[test]
    fn a_pipe_that_asked_its_source_can_leave_the_room_to_others_again() {
        let source = stream::pending::<Result<u32, io::Error>>();
        let mut pipe = source.pipe_to(MemoryStorage::<u32>::new());
        pipe.idle_since = Some(Instant::now());
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(
            pipe.poll_next(&mut cx, &WorkerContext::new("worker"))
                .is_pending()
        );
        assert_eq!(pipe.idle_since, None);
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
