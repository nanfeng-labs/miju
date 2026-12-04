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
use futures_util::lock::{Mutex, MutexGuard, OwnedMutexGuard};
use futures_util::{FutureExt, SinkExt, Stream, StreamExt};
use std::collections::HashSet;
use std::{
    pin::Pin,
    sync::{Arc, Mutex as SyncMutex},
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
            sender: MemorySink {
                inner: Arc::new(futures_util::lock::Mutex::new(sender)),
                idempotency_keys: Default::default(),
                unflushed_keys: Vec::new(),
                lock_retry: None,
                turn: Default::default(),
                permit: None,
                ready: false,
                sent: false,
            },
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

type ArcIdempotencySet = Arc<SyncMutex<HashSet<String>>>;

/// The right to use the underlying sink, held by one handle at a time.
#[derive(Default)]
struct Turn {
    /// Keys of tasks that a dropped handle sent and never flushed. `Some` until
    /// the next holder flushes those tasks and discards the result.
    abandoned: Option<Vec<String>>,
}

/// Memory sink for sending tasks to the in-memory backend
///
/// Clones share one underlying sink, which reports a single result for
/// everything it accepted since its last flush. To keep those results apart,
/// one handle at a time holds the turn to use it. Successful readiness takes
/// the turn for the next send. A handle that sends keeps the turn until its own
/// flush or close completes, successfully or not, so each handle's flush or
/// close reports the outcome of its own tasks only. A handle that has sent
/// nothing returns from flush at once without touching the underlying sink.
/// Close waits for the turn, because closing the underlying sink also flushes
/// it. Dropping a handle before its tasks are flushed passes the turn on; the
/// next holder flushes those tasks first and discards their result.
///
/// Other clones wait for send readiness and close while one handle holds the
/// turn. A task that polls one handle ready or sends through it must flush,
/// close, or drop that same handle before it awaits readiness or close on
/// another clone; otherwise it waits for a turn it can no longer release.
/// [`SinkExt::send`] and [`SinkExt::send_all`] flush before returning, so they
/// release the turn; [`SinkExt::feed`] keeps it until the next flush.
/// The underlying sink mutex is not held between calls. Direct access to the
/// sink passed to [`Self::new`] must coordinate with these handles.
///
/// `start_send` without prior readiness takes the turn only if it is free;
/// otherwise, and on lock contention, it returns [`MemoryStorageError::Other`]
/// without submitting the task. Idempotency keys recorded by a handle stay
/// provisional until its next successful flush: contention or an error from the
/// underlying sink before then releases them, so the tasks can be retried with
/// the same keys. If the underlying sink stored a task before reporting the
/// error, such a retry relies on that sink to deduplicate it.
pub struct MemorySink<Args> {
    pub(super) inner: ArcMemorySink<Args>,
    pub(super) idempotency_keys: ArcIdempotencySet,
    unflushed_keys: Vec<String>,
    lock_retry: Option<Delay>,
    turn: Arc<Mutex<Turn>>,
    permit: Option<OwnedMutexGuard<Turn>>,
    /// The underlying sink is ready for this handle's next send.
    ready: bool,
    /// This handle sent tasks that no completed flush or close has covered yet.
    /// It holds `permit` while this is set.
    sent: bool,
}

impl<Args> MemorySink<Args> {
    /// Build a new memory sink given a sink
    pub fn new(sink: ArcMemorySink<Args>) -> Self {
        Self {
            inner: sink,
            idempotency_keys: Arc::new(SyncMutex::new(HashSet::new())),
            unflushed_keys: Vec::new(),
            lock_retry: None,
            turn: Default::default(),
            permit: None,
            ready: false,
            sent: false,
        }
    }

    // A deferring sink may only write accepted tasks during readiness or flush,
    // so those can fail after the keys were recorded. Releasing the keys keeps a
    // retry from being dropped as a duplicate of a task that was never stored.
    fn release_unflushed_keys(&mut self) {
        if self.unflushed_keys.is_empty() {
            return;
        }
        let mut keys = self.idempotency_keys.lock().unwrap();
        for key in self.unflushed_keys.drain(..) {
            keys.remove(&key);
        }
    }

    fn settle_unflushed_keys(
        &mut self,
        result: &Poll<Result<(), MemoryStorageError>>,
        flush: bool,
    ) {
        match result {
            Poll::Ready(Err(_)) => self.release_unflushed_keys(),
            Poll::Ready(Ok(())) if flush => self.unflushed_keys.clear(),
            Poll::Ready(Ok(())) | Poll::Pending => {}
        }
    }

    fn poll_lock(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<
        MutexGuard<'_, Box<dyn Sink<Task<Args>, Error = MemoryStorageError> + Send + Sync + Unpin>>,
    > {
        if let Some(lock) = self.inner.try_lock() {
            self.lock_retry = None;
            return Poll::Ready(lock);
        }

        Self::poll_retry(&mut self.lock_retry, cx);
        Poll::Pending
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

    fn poll_inner_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), MemoryStorageError>> {
        let result = {
            let mut lock = ready!(self.poll_lock(cx));
            Pin::new(&mut *lock).poll_ready_unpin(cx)
        };
        self.settle_unflushed_keys(&result, false);
        result
    }

    fn poll_take_turn(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.permit.is_none() {
            let Some(permit) = self.turn.try_lock_owned() else {
                Self::poll_retry(&mut self.lock_retry, cx);
                return Poll::Pending;
            };
            self.permit = Some(permit);
        }
        Poll::Ready(())
    }

    /// Flushes tasks a dropped handle left in the underlying sink. Nobody can
    /// receive their result, so it only decides whether their keys stay recorded.
    fn poll_abandoned(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self
            .permit
            .as_ref()
            .is_none_or(|permit| permit.abandoned.is_none())
        {
            return Poll::Ready(());
        }
        let result = {
            let mut lock = ready!(self.poll_lock(cx));
            ready!(Pin::new(&mut *lock).poll_flush_unpin(cx))
        };
        let keys = self
            .permit
            .as_mut()
            .and_then(|permit| permit.abandoned.take())
            .unwrap_or_default();
        if result.is_err() {
            let mut recorded = self.idempotency_keys.lock().unwrap();
            for key in keys {
                recorded.remove(&key);
            }
        }
        Poll::Ready(())
    }

    /// Ends this handle's flush or close: the turn passes on with nothing of its own left.
    fn finish(&mut self, result: &Poll<Result<(), MemoryStorageError>>) {
        if result.is_ready() {
            self.settle_unflushed_keys(result, true);
            self.sent = false;
            self.permit = None;
        }
    }
}

impl<Args> Drop for MemorySink<Args> {
    fn drop(&mut self) {
        if !self.sent {
            return;
        }
        if let Some(permit) = self.permit.as_mut() {
            permit
                .abandoned
                .get_or_insert_with(Vec::new)
                .append(&mut self.unflushed_keys);
        }
    }
}

impl<Args> std::fmt::Debug for MemorySink<Args> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemorySink")
            .field("inner", &"<Sink>")
            .field("idempotency_keys", &"<IdempotencySet>")
            .finish()
    }
}

impl<Args> Clone for MemorySink<Args> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            idempotency_keys: Arc::clone(&self.idempotency_keys),
            unflushed_keys: Vec::new(),
            lock_retry: None,
            turn: Arc::clone(&self.turn),
            permit: None,
            ready: false,
            sent: false,
        }
    }
}

impl<Args> Sink<Task<Args>> for MemorySink<Args> {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        if this.ready {
            return Poll::Ready(Ok(()));
        }
        ready!(this.poll_take_turn(cx));
        let result = match this.poll_abandoned(cx) {
            Poll::Ready(()) => this.poll_inner_ready(cx),
            Poll::Pending => Poll::Pending,
        };
        if matches!(result, Poll::Ready(Ok(()))) {
            this.ready = true;
        } else if !this.sent {
            // Another handle may finish an abandoned flush; nothing of ours is pending.
            this.permit = None;
        }
        result
    }

    fn start_send(self: Pin<&mut Self>, mut item: Task<Args>) -> Result<(), Self::Error> {
        let this = self.get_mut();
        this.ready = false;
        // A handle that has sent keeps its turn. Otherwise this call holds the
        // turn locally, so an unused one is released on every return, even unwinding.
        let permit = if this.sent {
            None
        } else {
            this.permit.take().or_else(|| {
                this.turn
                    .try_lock_owned()
                    .filter(|turn| turn.abandoned.is_none())
            })
        };
        let has_turn = this.sent || permit.is_some();
        let recorded = if let Some(key) = item.idempotency_key() {
            let mut keys = this.idempotency_keys.lock().unwrap();

            if keys.contains(key) {
                return Ok(());
            }

            keys.insert(key.to_owned());
            this.unflushed_keys.push(key.to_owned());
            true
        } else {
            false
        };

        if item.task_id().is_none() {
            let task = item
                .into_builder()
                .task_id(TaskId::from_string(RandomId::default()));
            item = task.build();
        }

        let result = match has_turn.then(|| this.inner.try_lock()).flatten() {
            Some(mut sink) => Pin::new(&mut *sink).start_send_unpin(item),
            None => Err(MemoryStorageError::Other(
                "Memory sink is busy; task was not sent".into(),
            )),
        };
        if result.is_ok() && !this.sent {
            this.sent = true;
            this.permit = permit;
        }
        // Only this task missed the sink; earlier accepted tasks keep their keys.
        if result.is_err() && recorded {
            if let Some(key) = this.unflushed_keys.pop() {
                this.idempotency_keys.lock().unwrap().remove(&key);
            }
        }
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        this.ready = false;
        if !this.sent {
            // Whatever the underlying sink holds belongs to another handle.
            this.permit = None;
            return Poll::Ready(Ok(()));
        }
        let result = {
            let mut lock = ready!(this.poll_lock(cx));
            Pin::new(&mut *lock).poll_flush_unpin(cx)
        };
        this.finish(&result);
        result
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        this.ready = false;
        // Closing flushes the underlying sink, so it needs the turn.
        ready!(this.poll_take_turn(cx));
        ready!(this.poll_abandoned(cx));
        let result = {
            let mut lock = ready!(this.poll_lock(cx));
            Pin::new(&mut *lock).poll_close_unpin(cx)
        };
        this.finish(&result);
        result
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
        // Producers use the sender, and only they may poll it while their
        // tasks are pending; the worker never needs it.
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
        // Every `MemorySink` clone shares this sender. Closing it would end the
        // queue for producers and for workers that share this storage, and
        // flushing it would take the result of a producer's pending tasks. Each
        // producer flushes its own tasks, so shutdown leaves the sender alone.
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
