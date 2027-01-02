//! # In-memory backend based on channels
//!
//! An in-memory backend suitable for testing, prototyping, or lightweight task processing scenarios where persistence is not required.
//!
//! ## Features
//! - Generic in-memory queue for any task type.
//! - Implements [`Backend`] for integration with workers.
//! - Sink support: Ability to push new tasks.
//!
//! A detailed feature list can be found in the [capabilities](crate::backend::memory::MemoryStorage#capabilities) section.
//!
//! ## Example
//!
//! ```rust
//! # use miju_core::backend::memory::MemoryStorage;
//! # use miju_core::worker::context::WorkerContext;
//! # use miju_core::worker::builder::WorkerBuilder;
//! # use miju_core::backend::TaskSink;
//!
//! async fn handler(_: u32, worker: WorkerContext) {
//!     worker.stop().unwrap();
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let mut store = MemoryStorage::new();
//!     store.push(42).await.unwrap();
//!
//!     let worker = WorkerBuilder::new("int-worker")
//!         .backend(store)
//!         .build(handler);
//!
//!     worker.run().await.unwrap();
//! }
//! ```
//!
//! ## Note
//! This backend is not persistent and is intended for use cases where durability is not required.
//! For production workloads, consider using a persistent backend such as PostgreSQL or Redis.
//!
//! ## See Also
//! - [`Backend`]
//! - [`WorkerContext`]
use crate::backend::finalize::Ephemeral;
use crate::backend::turn::{
    Earlier, Handle, NotifyOnDrop, Operation, PassOn, Purpose, Submission, Turns, note_accepted,
    note_earlier,
};
use crate::backend::{Backend, BackendConfig, TryNewBackend};
use crate::error::BoxDynError;
use crate::{
    task::{
        Task,
        task_id::{RandomId, TaskId},
    },
    worker::context::WorkerContext,
};
use futures_channel::mpsc::{SendError, UnboundedSender, unbounded};
use futures_core::ready;
use futures_sink::Sink;
use futures_timer::Delay;
use futures_util::lock::{Mutex, OwnedMutexGuard};
use futures_util::{FutureExt, SinkExt, Stream, StreamExt};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tower_layer::Identity;

/// A boxed in-memory task receiver stream
pub type BoxedReceiver<Args> = Pin<Box<dyn Stream<Item = Task<Args>> + Send>>;

/// In-memory queue that is based on channels
///
///
/// ## Example
/// ```rust
/// # use miju_core::backend::memory::MemoryStorage;
/// # fn setup() -> MemoryStorage<u32> {
/// let mut backend = MemoryStorage::new();
/// # backend
/// # }
/// ```
///
#[doc = features_table! {
    setup = r#"
        # {
        #   use miju_core::backend::memory::MemoryStorage;
        #   MemoryStorage::new()
        # };
    "#,
    Backend => supported("Basic Backend functionality", true),
    TaskSink => supported("Ability to push new tasks", true),
    Serialization => not_supported("Serialization support for arguments"),

    PipeExt => not_implemented("Allow other backends to pipe to this backend"),
    BackendFactory => not_supported("Share the same storage across multiple workers"),

    Update => not_supported("Allow updating a task"),
    FetchById => not_supported("Allow fetching a task by its ID"),
    Reschedule => not_supported("Reschedule a task"),

    ResumeById => not_supported("Resume a task by its ID"),
    ResumeAbandoned => not_supported("Resume abandoned tasks"),
    Vacuum => not_supported("Vacuum the task storage"),

    Workflow => not_implemented("Flexible enough to support workflows"),
    WaitForCompletion => not_implemented("Wait for tasks to complete without blocking"), // Requires Clone

    RegisterWorker => not_supported("Allow registering a worker with the backend"),
    ListWorkers => not_supported("List all workers registered with the backend"),
    ListTasks => not_supported("List all tasks in the backend"),
}]
pub struct MemoryStorage<Args> {
    pub(super) sender: MemorySink<Args>,
    pub(super) receiver: std::sync::Mutex<BoxedReceiver<Args>>,
}

impl<Args: Send + 'static> Default for MemoryStorage<Args> {
    fn default() -> Self {
        Self::new()
    }
}

/// Error type for MemoryStorage operations
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MemoryStorageError {
    /// Error occurred while sending a task to the in-memory channel
    #[error("Failed to send task: {0}")]
    SendError(#[from] SendError),
    /// Error occurred while flushing the in-memory channel
    #[error("Failed to add task to storage: {0}")]
    Other(BoxDynError),
}

impl<Args: Send + 'static> MemoryStorage<Args> {
    /// Create a new in-memory storage
    #[must_use]
    pub fn new() -> Self {
        let (sender, receiver) = unbounded();
        let sender = Box::new(ChannelSink(sender))
            as Box<dyn Sink<Task<Args>, Error = MemoryStorageError> + Send + Sync + Unpin>;
        Self {
            sender: MemorySink::new(Arc::new(Mutex::new(sender))),
            receiver: receiver.boxed().into(),
        }
    }
    /// Create a storage given a sender and receiver
    #[must_use]
    pub fn new_with(sender: MemorySink<Args>, receiver: BoxedReceiver<Args>) -> Self {
        Self {
            sender,
            receiver: receiver.into(),
        }
    }
}

impl<Args> Sink<Task<Args>> for MemoryStorage<Args> {
    type Error = MemoryStorageError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.as_mut().sender.poll_ready_unpin(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: Task<Args>) -> Result<(), Self::Error> {
        self.as_mut().sender.start_send_unpin(item)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.as_mut().sender.poll_flush_unpin(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.as_mut().sender.poll_close_unpin(cx)
    }
}

/// Converts every channel error. `SinkMapErr` consumes its mapper on the first
/// error and panics on the next, e.g. on a second send after the channel closes.
struct ChannelSink<Args>(UnboundedSender<Task<Args>>);

impl<Args> Sink<Task<Args>> for ChannelSink<Args> {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().0.poll_ready_unpin(cx).map_err(Into::into)
    }

    fn start_send(self: Pin<&mut Self>, item: Task<Args>) -> Result<(), Self::Error> {
        self.get_mut().0.start_send_unpin(item).map_err(Into::into)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().0.poll_flush_unpin(cx).map_err(Into::into)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().0.poll_close_unpin(cx).map_err(Into::into)
    }
}

type ArcMemorySink<Args> = Arc<
    Mutex<Box<dyn Sink<Task<Args>, Error = MemoryStorageError> + Send + Sync + Unpin + 'static>>,
>;

type PollHolder = (
    std::sync::Mutex<Option<std::thread::ThreadId>>,
    std::sync::Condvar,
);

/// Clears the active `poll_sink` holder after the underlying `inner` lock is dropped.
/// Declare it before the `inner` lock guard so `inner` unlocks before waiters wake.
struct PollHolderGuard<'a> {
    holder: &'a PollHolder,
    tid: Option<std::thread::ThreadId>,
}

impl Drop for PollHolderGuard<'_> {
    fn drop(&mut self) {
        if let Some(tid) = self.tid {
            let mut guard = self
                .holder
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *guard == Some(tid) {
                *guard = None;
            }
            self.holder.1.notify_all();
        }
    }
}

/// Memory sink for sending tasks to the in-memory backend
///
/// Each handle gets the result of its own tasks. The underlying sink reports one
/// result for everything since its last flush, so it holds the unflushed tasks of
/// one handle at a time: a handle that needs the sink first completes the flush
/// of the handle before it, which finds its result the next time it is used.
/// Flushing a handle does not write what another handle fed. The tasks of a
/// dropped handle are written by the next handle that uses the sink.
///
/// If the underlying sink does not get ready for 100 ms, waiting for send readiness
/// flushes it, and can return the error of tasks that this handle has sent before. If that
/// flush takes longer than a second, others send tasks before it ends, and get its error as
/// well. If it does not help, it tries again after longer and longer times, up to a minute.
///
/// Successful readiness reserves the next send for this handle. Other clones
/// wait for send readiness until it sends, flushes, closes, or drops. Flushing
/// or closing the sink does not wait for another handle's unused permit.
/// The underlying sink mutex is not held between calls. Direct access to the
/// sink passed to [`Self::new`] must coordinate readiness with these handles,
/// and takes part in their results.
///
/// A task that polls one handle ready must send through, flush, close, or drop
/// that same handle before it awaits a send on another clone. Otherwise the
/// second send waits for the first handle's permit, which that task can no
/// longer release. [`SinkExt::send`], [`SinkExt::feed`], and
/// [`SinkExt::send_all`] reserve and use readiness on one handle, so they
/// release it before returning. A task that feeds two clones must also not need
/// to run itself for the underlying sink to complete a flush.
///
/// Lock contention during `start_send` returns [`MemoryStorageError::Other`]
/// without submitting the task, and so does `start_send` without readiness while
/// another handle has unflushed tasks. Idempotency keys recorded by a handle stay
/// provisional until its next successful flush: an error from the
/// underlying sink before then releases them, so the tasks can be retried with
/// the same keys. If the underlying sink stored a task despite the error, or
/// stores it later, such a retry relies on that sink to deduplicate it. A handle
/// that submits a duplicate of another handle's unflushed task gets the result of
/// that task.
///
/// An error of the underlying sink during `start_send` can be about the new task alone, or
/// about those before it. The sinks of this crate tell which, including through nested
/// [`Shared`](crate::backend::ext::shared::Shared), [`Pipe`](crate::backend::ext::pipe::Pipe),
/// and [`MemorySink`] layers, so keys of lost tasks are released and keys still held in a
/// lower buffer are kept in doubt rather than released while a flush can still write them.
/// With any other sink, or when a layer clones or drops tasks or leaves them in a lower buffer
/// after a failure, nobody knows whether those unflushed tasks are stored in the end.
/// Sending a task with one of their keys then returns an error, because it could be stored
/// twice, until a flush of these tasks fails. If they are flushed without an error, use
/// another key to send such a task again. To avoid this, a sink should report errors of
/// earlier tasks, and as far as possible all others, when it is polled.
pub struct MemorySink<Args> {
    pub(super) inner: ArcMemorySink<Args>,
    turns: Arc<Turns>,
    handle: Handle,
    lock_retry: Option<Delay>,
    readiness: Arc<Mutex<()>>,
    ready: Option<OwnedMutexGuard<()>>,
    poll_holder: Arc<PollHolder>,
}

fn sink_is_busy() -> MemoryStorageError {
    MemoryStorageError::Other("Memory sink is busy; task was not sent".into())
}

fn duplicate_not_stored() -> MemoryStorageError {
    MemoryStorageError::Other(
        "It is not certain that the task submitted earlier with the same idempotency key was stored"
            .into(),
    )
}

impl<Args> MemorySink<Args> {
    /// Build a new memory sink given a sink
    pub fn new(sink: ArcMemorySink<Args>) -> Self {
        let turns = Arc::new(Turns::default());
        Self {
            inner: sink,
            handle: turns.handle(),
            turns,
            lock_retry: None,
            readiness: Default::default(),
            ready: None,
            poll_holder: Arc::new((std::sync::Mutex::new(None), std::sync::Condvar::new())),
        }
    }

    fn poll_retry(lock_retry: &mut Option<Delay>, cx: &mut Context<'_>) {
        // A retained mutex waiter can strand other owners when a sink operation is cancelled.
        let retry = lock_retry.get_or_insert_with(|| Delay::new(Duration::from_millis(1)));
        if retry.poll_unpin(cx).is_ready() {
            retry.reset(Duration::from_millis(1));
            if retry.poll_unpin(cx).is_ready() {
                cx.waker().wake_by_ref();
            }
        }
    }

    fn poll_sink(
        &mut self,
        operation: Operation,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), MemoryStorageError>> {
        let mut meaning = PassOn::default();
        let closes = operation == Operation::SinkClose;
        // Closing goes on after an earlier error and reports it at the end.
        if !closes {
            let collected = self.turns.collect::<MemoryStorageError>(&mut self.handle);
            collected.inspect_err(|_| meaning.note())?;
        }
        // Keeps a send that was promised readiness from finding the sink locked.
        let permit = if closes {
            None
        } else {
            self.readiness.try_lock_owned()
        };
        if permit.is_none() && !closes {
            let flushes = operation == Operation::SinkFlush;
            if flushes && !self.handle.is_due() && !self.turns.has_failed(&self.handle) {
                return Poll::Ready(Ok(()));
            }
            // The holder of the permit may be idle, and it does not flush what
            // this handle left in the sink or submitted a duplicate of. A flush
            // therefore goes on without the permit.
            if !flushes {
                Self::poll_retry(&mut self.lock_retry, cx);
                return Poll::Pending;
            }
        }

        let _notify = NotifyOnDrop::new(&self.turns.relay);
        let mut poll_holder = PollHolderGuard {
            holder: &self.poll_holder,
            tid: None,
        };
        let mut sink = {
            let mut holder = self
                .poll_holder
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(sink) = self.inner.try_lock() else {
                drop(holder);
                Self::poll_retry(&mut self.lock_retry, cx);
                return Poll::Pending;
            };
            let tid = std::thread::current().id();
            *holder = Some(tid);
            poll_holder.tid = Some(tid);
            sink
        };
        self.lock_retry = None;
        let purpose = match operation {
            Operation::SinkFlush => Purpose::Flush,
            Operation::SinkClose => Purpose::Close,
            _ => Purpose::Send,
        };
        let turns = &self.turns;
        let result = turns.poll(&mut self.handle, operation, cx, |handle, cx| {
            if !ready!(turns.poll_turn(handle, purpose, |cx| sink.poll_flush_unpin(cx), cx))? {
                return Poll::Ready(Ok(()));
            }
            Poll::Ready(match operation {
                Operation::SinkFlush => {
                    note_earlier(Earlier::Unknown);
                    let result = ready!(sink.poll_flush_unpin(cx));
                    turns.finish(handle, result)
                }
                Operation::SinkClose => {
                    note_earlier(Earlier::Unknown);
                    let result = ready!(sink.poll_close_unpin(cx));
                    turns.finish_close(handle, result)
                }
                _ => {
                    let result = ready!(turns.poll_room(handle, &mut **sink, cx));
                    if result.is_ok() {
                        self.ready = permit;
                    }
                    result
                }
            })
        });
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

impl<Args> Drop for MemorySink<Args> {
    fn drop(&mut self) {
        self.turns.drop_handle(&self.handle);
    }
}

impl<Args> std::fmt::Debug for MemorySink<Args> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemorySink")
            .field("inner", &"<Sink>")
            .finish()
    }
}

impl<Args> Clone for MemorySink<Args> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            handle: self.turns.handle(),
            turns: Arc::clone(&self.turns),
            lock_retry: None,
            readiness: Arc::clone(&self.readiness),
            ready: None,
            poll_holder: Arc::clone(&self.poll_holder),
        }
    }
}

impl<Args> Sink<Task<Args>> for MemorySink<Args> {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        if this.ready.is_some() {
            return Poll::Ready(Ok(()));
        }
        this.poll_sink(Operation::SinkReady, cx)
    }

    fn start_send(self: Pin<&mut Self>, item: Task<Args>) -> Result<(), Self::Error> {
        let (mut meaning, mut item) = (PassOn::default(), item);
        let this = self.get_mut();
        let promised = this.ready.is_some();
        let permit = this
            .ready
            .take()
            .or_else(|| this.readiness.try_lock_owned());
        let (turns, handle) = (&this.turns, &mut this.handle);
        let incoming_id = item.send_id();
        let mut reservation = None;
        if let Some(key) = item.idempotency_key() {
            let permit = permit.is_some();
            let submission = turns.reserve_key(
                handle,
                key,
                incoming_id,
                permit,
                promised,
                duplicate_not_stored,
            );
            match submission.inspect_err(|_| meaning.note())? {
                Submission::New(reserved) => reservation = Some(reserved),
                Submission::Duplicate => return Ok(()),
                Submission::Refused => {
                    meaning.0 = Earlier::Unaffected(incoming_id);
                    return Err(sink_is_busy());
                }
            }
        }

        if item.task_id().is_none() {
            let task = item
                .into_builder()
                .task_id(TaskId::from_string(RandomId::default()));
            item = task.build();
        }
        let send_id = item.ensure_send_id();

        let _notify = NotifyOnDrop::new(&turns.relay);
        let sink = permit.as_ref().and_then(|_| {
            let current = std::thread::current().id();
            loop {
                if let Some(sink) = this.inner.try_lock() {
                    return Some(sink);
                }
                let holder = this
                    .poll_holder
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(sink) = this.inner.try_lock() {
                    return Some(sink);
                }
                match *holder {
                    Some(tid) if tid != current => {
                        drop(
                            this.poll_holder
                                .1
                                .wait(holder)
                                .unwrap_or_else(std::sync::PoisonError::into_inner),
                        );
                    }
                    _ => return None,
                }
            }
        });
        if let Some(mut sink) = sink {
            let collected = turns.collect::<MemoryStorageError>(handle);
            collected.inspect_err(|_| meaning.note())?;
            // Without readiness, or after a close, it can be another handle's turn.
            if turns.may_send(handle, promised) {
                let result = turns.send(handle, reservation, Some(send_id), false, || {
                    sink.start_send_unpin(item)
                });
                match result {
                    Ok(sent) => {
                        let id = (!sent.tainted).then_some(send_id);
                        note_accepted(id, sent.already_stored);
                        return Ok(());
                    }
                    Err(err) => {
                        meaning.note();
                        return Err(err);
                    }
                }
            }
        }
        meaning.0 = Earlier::Unaffected(Some(send_id));
        Err(sink_is_busy())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        drop(this.ready.take());
        this.poll_sink(Operation::SinkFlush, cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        drop(this.ready.take());
        this.poll_sink(Operation::SinkClose, cx)
    }
}

impl<Args> std::fmt::Debug for MemoryStorage<Args> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryStorage")
            .field("sender", &self.sender)
            .field("receiver", &"<Stream>")
            .finish()
    }
}

impl<Args> Stream for MemoryStorage<Args> {
    type Item = Task<Args>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.lock().unwrap().poll_next_unpin(cx)
    }
}

// MemoryStorage as a Backend
impl<Args> Backend for MemoryStorage<Args> {
    type Task = Task<Args>;

    type Error = MemoryStorageError;

    fn poll_ready(
        &mut self,
        _: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        // Only producers use the sender. A worker that polled it could take the
        // result of a write.
        Poll::Ready(Ok(()))
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        self.receiver
            .lock()
            .unwrap()
            .poll_next_unpin(cx)
            .map(|item| item.map(Ok))
    }

    fn poll_close(
        &mut self,
        _: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        // Every `MemorySink` clone shares this sender, so closing it would end the
        // queue for producers and for workers that share this storage. Each
        // producer flushes its own tasks.
        Poll::Ready(Ok(()))
    }
}

impl<Args> BackendConfig for MemoryStorage<Args> {
    type Id = RandomId;

    type Args = Args;

    type Kind = Ephemeral;

    type Config = ();

    type Layer = Identity;

    fn config(&self) -> &Self::Config {
        &()
    }

    fn middleware(&mut self, _: &mut WorkerContext) -> Self::Layer {
        Identity::new()
    }
}

impl<T: Send + 'static> TryNewBackend for MemoryStorage<T> {
    type Backend = Self;
    fn try_new(_: Self::Config) -> Result<Self::Backend, Self::Error> {
        Ok(Self::new())
    }
}
