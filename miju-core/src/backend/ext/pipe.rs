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
//! tasks. The pipe does not limit how many tasks wait in the destination; that is
//! up to the destination's own capacity.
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
//! Whoever finds no room in the sink flushes it, and gets the error if that fails.
//! A producer that asks for readiness can therefore get the error of tasks it sent
//! before. A sink that keeps tasks after it failed to write them can report them
//! again then, to whoever asks, as it does not tell whose tasks they are.
//!
//! Whoever needs the sink first completes the flush of the other, so an idle or
//! cancelled producer does not hold up the pipe, nor an idle pipe a producer.
//! If both keep sending, or wait for room in the destination, they take turns.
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
    panic::{RefUnwindSafe, UnwindSafe},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use crate::backend::turn::{Handle, NotifyOnDrop, Operation, Purpose, Turns};
use crate::backend::*;
use crate::error::BoxDynError;
use crate::task::Task;
use crate::worker::context::WorkerContext;
use futures_core::stream::BoxStream;
use futures_core::{Stream, ready};
use futures_sink::Sink;
use futures_timer::Delay;
use futures_util::FutureExt;
use futures_util::SinkExt;
use futures_util::TryStreamExt;
use futures_util::task::{ArcWake, waker_ref};

/// How many tasks one poll moves before the destination is polled.
const MAX_MOVES_PER_POLL: usize = 64;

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
            piped: turns.side(),
            pushed: turns.side(),
            turns,
            room: Room::default(),
        }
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
    /// A flush has succeeded since then. After it, the sink got no task and has woken
    /// nobody.
    flushed: bool,
    /// Exists while somebody needs room.
    retry: Option<Retry>,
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
        let was_full = self.full;
        let mut answer = ready(sink, cx);
        self.note_answer(&answer);
        if matches!(answer, Poll::Ready(Ok(()))) && !user.is_due() {
            // Whoever waits longer may not have been polled yet.
            let gave_way = user.leaves_room();
            ready!(turns.poll_give_way(user, cx));
            if gave_way {
                // Not every sink keeps a promise from an earlier poll.
                ready!(flush(sink, cx))?;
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
        ready!(self.poll_retry(cx));
        let result = ready!(flush(sink, cx));
        self.note_flush(turns, result.is_ok());
        // Without room `user` cannot go on, so it gets the error even if it concerns
        // tasks that the sink has kept, whose sender knows it already.
        if user.is_due() || user.has_failed() {
            turns.finish(user, result)?;
        } else if result.is_err() {
            turns.relay.leave_line(user);
            result?;
        }
        Poll::Pending
    }

    /// Notes whether the sink has room.
    fn note_answer(&mut self, answer: &Poll<Result<(), PipeError>>) {
        self.full = answer.is_pending();
        self.flushed &= self.full;
        if !self.full {
            self.retry = None;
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

    /// Waits until a flush of a sink without room can make sense.
    fn poll_retry(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if !self.flushed {
            let retry = self.retry();
            retry.shorten(retry.woken);
            if retry.woken < RETRY {
                return Poll::Ready(());
            }
        }
        self.poll_timer(cx)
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

    /// Notes a flush of a sink without room, after which everyone who waits asks again.
    fn note_flush(&mut self, turns: &Turns, succeeded: bool) {
        if !succeeded {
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
        if self.full {
            self.note_flush(turns, result.is_ok());
        }
        let result = if user.is_due() || user.has_failed() {
            turns.finish(user, result)
        } else if other.is_due() || other.has_failed() {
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
            ..Self::new(self.from.clone(), self.into.clone())
        }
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
        let waker = relay.register((self.piped.id(), Operation::BackendReady), cx);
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
        } = self;
        let _notify = NotifyOnDrop::new(&turns.relay);
        if turns.relay.take_event() {
            room.flushed = false;
        }
        room.note_worker();
        // The destination may keep only one waker, so this one reaches everybody.
        let waker = turns
            .relay
            .register((piped.id(), Operation::BackendNext), cx);
        let into_cx = &mut Context::from_waker(&waker);
        let turn_cx = &Context::from_waker(cx.waker());
        let moved = turns.poll(piped, Operation::SinkReady, turn_cx, |piped, into_cx| {
            let ready = |into: &mut TSink, cx: &mut Context<'_>| {
                TaskSink::poll_ready(Pin::new(into), cx).map_err(inner)
            };
            let flush = |into: &mut TSink, cx: &mut Context<'_>| {
                TSink::poll_flush(Pin::new(into), cx).map_err(inner)
            };
            // Without a task to send, the pipe leaves room to those who wait for it. It
            // may be polled first when there is some, and could only give it back.
            let source_waker = SourceWaker::of(source_waker, cx);
            let has_none = !source_waker.may_have_task.load(Ordering::Acquire)
                && idle_since.is_none_or(|since| since.elapsed() < LONGEST_WAIT_OF_WORKER);
            let idle = *source_done || has_none && turns.relay.others_in_line(piped);
            if idle {
                turns.relay.leave_line(piped);
                idle_since.get_or_insert_with(Instant::now);
            }
            let purpose = if idle { Purpose::Assist } else { Purpose::Send };
            ready!(turns.poll_turn(piped, purpose, |cx| flush(into, cx), into_cx))?;

            let from_waker = waker_ref(&source_waker);
            let mut moves = 0;
            while !idle && !*source_done {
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
                    Poll::Ready(Some(Ok(task))) => {
                        trace!("poll_next: received task from source");

                        let send = || TaskSink::start_send(Pin::new(&mut *into), task);
                        if let Err(e) = turns.send(piped, None, send) {
                            trace!(error = ?e, "poll_next: destination start_send failed");
                            return Poll::Ready(Err(inner(e)));
                        }

                        moves += 1;
                        trace!("poll_next: task sent to destination");
                    }
                    Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(inner(e))),
                    Poll::Ready(None) => {
                        trace!("poll_next: source closed");
                        *source_done = true;
                    }
                    Poll::Pending => break,
                }
            }

            if room.full {
                // Only producers need room, and make it themselves when they are woken.
                ready!(room.poll_timer(into_cx));
            }
            let result = ready!(flush(into, into_cx));
            if idle {
                // Whoever still waits asks again now.
                turns.relay.skip_others(piped);
                if !*source_done {
                    // If nobody does, the pipe asks the source itself, which may not have
                    // woken it for a task.
                    cx.waker().wake_by_ref();
                }
            }
            let result = room.finish(turns, piped, pushed, result);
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

        if let Err(e) = ready!(into.poll_ready(into_cx, worker)) {
            trace!(error = ?e, "poll_next: destination backend poll_ready failed");
            return Poll::Ready(Some(Err(PipeError::Inner(e.into()))));
        }

        into.poll_next(into_cx, worker).map_err(|e| {
            trace!(error = ?e, "poll_next: destination backend returned error");
            PipeError::Inner(e.into())
        })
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
            into, turns, piped, ..
        } = self;
        let _notify = NotifyOnDrop::new(&turns.relay);
        let waker = turns
            .relay
            .register((piped.id(), Operation::BackendClose), cx);
        let flushed = turns.poll(piped, Operation::SinkClose, cx, |piped, cx| {
            // A producer may have completed the flush for the pipe.
            turns.collect::<PipeError>(piped)?;
            if !piped.is_due() {
                return Poll::Ready(Ok(()));
            }
            trace!("poll_close: flushing tasks sent to destination");
            let result = ready!(TSink::poll_flush(Pin::new(&mut *into), cx));
            Poll::Ready(turns.finish(piped, result.map_err(inner)))
        });
        if let Err(e) = ready!(flushed) {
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
        turns.poll(pushed, operation, cx, |pushed, cx| {
            let ready =
                |into: &mut Dst, cx: &mut Context<'_>| into.poll_ready_unpin(cx).map_err(inner);
            let flush =
                |into: &mut Dst, cx: &mut Context<'_>| into.poll_flush_unpin(cx).map_err(inner);
            if !ready!(turns.poll_turn(pushed, purpose, |cx| flush(into, cx), cx))? {
                return Poll::Ready(Ok(()));
            }
            Poll::Ready(match operation {
                Operation::SinkFlush => {
                    if room.flushed && !pushed.has_failed() {
                        // The sink holds nothing since the last flush.
                        return Poll::Ready(Ok(()));
                    }
                    let result = ready!(flush(into, cx));
                    room.finish(turns, pushed, piped, result)
                }
                Operation::SinkClose => {
                    let result = ready!(into.poll_close_unpin(cx));
                    turns.finish_close(pushed, result.map_err(inner))
                }
                _ => {
                    let answer = room.poll(turns, pushed, into, cx, ready, flush);
                    if answer.is_ready() {
                        turns.wake(piped);
                    }
                    ready!(answer)
                }
            })
        })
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
        let Self {
            into,
            turns,
            pushed,
            room,
            ..
        } = self.get_mut();
        turns.collect::<PipeError>(pushed)?;
        // Readiness can be gone if the pipe was polled as a backend since.
        if !turns.may_send(pushed, true) {
            return Err(inner("The pipe is busy; task was not sent"));
        }
        // The task may need a flush, also if the sink was not ready any more.
        room.flushed = false;
        turns
            .send(pushed, None, || into.start_send_unpin(item))
            .map_err(inner)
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
                pipe.room.note_flush(&pipe.turns, true);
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
