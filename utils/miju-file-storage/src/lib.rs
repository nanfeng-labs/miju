#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]
use futures_core::{Stream, stream::BoxStream};
use futures_util::{
    StreamExt,
    future::{Ready, ready},
    task::AtomicWaker,
};
use miju_codec::json::JsonCodec;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Debug,
    fs::{File, OpenOptions},
    io::{self, BufRead, Read, Seek, SeekFrom, Write},
    marker::PhantomData,
    num::ParseIntError,
    path::{Path, PathBuf},
    pin::Pin,
    str::FromStr,
    sync::{Arc, Mutex, RwLock, Weak},
    task::{Context, Poll},
    time::Duration,
};
use tempfile::{NamedTempFile, TempPath};

pub use crate::error::FileStorageError;

pub use self::util::RawTask;
use miju_core::{
    backend::{
        Backend, BackendConfig, TaskResult, TryNewBackend, WaitForCompletion, WireFormatBackend,
        finalize::Durable,
    },
    error::BoxDynError,
    features_table,
    task::{
        ExecutionContext, Task,
        builder::TaskBuilder,
        metadata::MetadataStore,
        status::Status,
        task_id::{RandomId, TaskId},
    },
    worker::{
        context::WorkerContext,
        ext::ack::{Acknowledge, AcknowledgeLayer},
    },
};
use std::io::BufReader;

use fd_lock::RwLock as FileLock;

mod adapter;
mod error;
mod shared;
mod sink;
mod util;

pub use self::shared::SharedJsonStore;
pub use adapter::Adapter;

/// Handles the sync policy for when to flush pending changes to disk.
///
/// Each handle applies its policy to the changes it stages itself. A worker's
/// acknowledgements write each result when they store it, whatever the policy.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum SyncPolicy {
    /// Flush to disk after every change.
    Instant,
    /// Accumulate changes; caller drives each handle's `tick()` on a timer.
    Periodic(Duration),
    /// Never flush automatically; caller drives each handle's `flush()`.
    Manual,
}

#[derive(Debug)]
enum PendingChange {
    /// Append a new entry (already serialized, includes `\n`).
    Append {
        bytes: Vec<u8>,
        /// Retry a partial write at the same offset instead of appending twice.
        offset: Option<u64>,
    },
    /// Rewrite the line_id` with new content.
    RewriteLine {
        line_id: usize,
        /// The fully serialized replacement line, including `\n`.
        new_bytes: Vec<u8>,
    },
}

/// A change waiting to be written, and the handles whose flush reports it.
#[derive(Debug)]
struct Staged {
    /// The [`Owner`] id of the handle that staged it, or `None` once that
    /// handle is dropped.
    owner: Option<usize>,
    /// Handles that submitted a task with the same idempotency key while this
    /// append was staged. Their submission was not staged again, so their flush
    /// writes and reports this append instead.
    duplicates: Vec<usize>,
    /// The idempotency key of an appended task.
    idempotency_key: Option<String>,
    change: PendingChange,
}

/// Identifies one storage handle's staged changes. Dropping it leaves them to
/// the next flush on any handle.
#[derive(Debug)]
struct Owner {
    id: usize,
    pending: Arc<RwLock<Vec<Staged>>>,
}

impl Owner {
    fn new(pending: Arc<RwLock<Vec<Staged>>>) -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        Self {
            id: NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            pending,
        }
    }

    fn owns(&self, staged: &Staged) -> bool {
        staged.owner == Some(self.id) || staged.duplicates.contains(&self.id)
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        let mut pending = self
            .pending
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for staged in pending.iter_mut() {
            if staged.owner == Some(self.id) {
                staged.owner = None;
            }
            staged.duplicates.retain(|id| *id != self.id);
        }
    }
}

/// A backend that persists to a file using json encoding
///
/// *Warning*: This backend is not optimized for high-throughput scenarios and is best suited for development, testing, or low-volume workloads.
///
/// # Example
///
/// Creates a temporary JSON storage backend
/// ```rust
/// # use miju_file_storage::JsonStorage;;
/// # pub fn setup_json_storage() -> JsonStorage<u32> {
/// let mut backend: JsonStorage<u32> = JsonStorage::new_temp().unwrap();
/// # backend
/// # }
/// ```
#[doc = features_table! {
    setup = r#"
        # {
        #   use miju_file_storage::JsonStorage;;
        #   let mut backend: JsonStorage<u32> = JsonStorage::new_temp().unwrap();
        #   backend
        # };
    "#,
    Backend => supported("Basic Backend functionality", true),
    TaskSink => supported("Ability to push new tasks", true),
    Serialization => limited("Serialization support for arguments. Only accepts `json`", false),
    WebUI => not_implemented("Expose a web interface for monitoring tasks"),
    FetchById => not_implemented("Allow fetching a task by its ID"),
    RegisterWorker => not_supported("Allow registering a worker with the backend"),
    "[`PipeExt`](miju_core::backend::ext::pipe::PipeExt)" => supported("Allow other backends to pipe to this backend", false),
    BackendFactory => supported("Share the same storage across multiple workers via [`SharedJsonStore`]", false),
    WaitForCompletion => supported("Wait for tasks to complete without blocking", true),
    ResumeById => not_implemented("Resume a task by its ID"),
    ResumeAbandoned => not_implemented("Resume abandoned tasks"),
    ListWorkers => not_supported("List all workers registered with the backend"),
    ListTasks => not_implemented("List all tasks in the backend"),
}]
#[derive(Debug)]
pub struct FileStorage<Args, A: Adapter> {
    adapter: A,
    lock: Arc<RwLock<FileLock<File>>>,
    path: PathBuf,
    temp_path: Option<Arc<TempPath>>,
    /// In-memory view of all entries; index == job_id.
    entries: Arc<RwLock<Vec<RawTask>>>,
    /// Staged mutations not yet flushed to disk, in the order they were staged.
    pending: Arc<RwLock<Vec<Staged>>>,
    /// Marks the staged changes that this handle's flush writes and reports.
    owner: Owner,
    waiters: Arc<Mutex<Vec<Weak<AtomicWaker>>>>,
    reader_waker: Arc<AtomicWaker>,
    /// Next job_id to yield from the `Stream` impl.
    read_cursor: usize,
    sync_policy: SyncPolicy,
    last_flush: std::time::Instant,
    codec: JsonCodec<Value>,
    _args: PhantomData<Args>,
}

impl<Args, A> Clone for FileStorage<Args, A>
where
    A: Adapter + Clone,
{
    fn clone(&self) -> Self {
        Self {
            adapter: self.adapter.clone(),
            lock: Arc::clone(&self.lock),
            path: self.path.clone(),
            temp_path: self.temp_path.clone(),
            entries: Arc::clone(&self.entries),
            pending: Arc::clone(&self.pending),
            owner: Owner::new(Arc::clone(&self.pending)),
            waiters: Arc::clone(&self.waiters),
            reader_waker: Arc::new(AtomicWaker::new()),
            read_cursor: self.read_cursor,
            sync_policy: self.sync_policy.clone(),
            last_flush: self.last_flush,
            codec: self.codec.clone(),
            _args: PhantomData,
        }
    }
}

/// A JSON adapter for serializing and deserializing tasks.
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonAdapter;

/// A `FileStorage` using `JsonAdapter` for line encoding.
pub type JsonStorage<Args> = FileStorage<Args, JsonAdapter>;

impl Adapter for JsonAdapter {
    type Line = serde_json::Value;

    type Error = serde_json::Error;

    fn serialize(&self, line: &Self::Line) -> Result<Vec<u8>, Self::Error> {
        let mut bytes = serde_json::to_vec(line)?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    fn deserialize(&self, raw: &[u8]) -> Result<Self::Line, Self::Error> {
        serde_json::from_slice(raw.trim_ascii())
    }

    fn to_entry(&self, line: Self::Line) -> Result<RawTask, Self::Error> {
        serde_json::from_value(line)
    }

    fn from_entry(entry: &RawTask) -> Result<Self::Line, Self::Error> {
        serde_json::to_value(entry)
    }
}

impl<A: Adapter, Args> FileStorage<Args, A> {
    /// Creates a new `FileStorage` instance using the specified file path.
    ///
    /// Existing records and results are loaded without truncating the file.
    /// Invalid records return an error and leave the file unchanged.
    pub fn new(path: impl AsRef<Path>) -> Result<Self, FileStorageError<A>>
    where
        A: Default,
    {
        let path = path.as_ref().to_path_buf();

        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(FileStorageError::Io)?;

        Self::from_file(file, path)
    }

    fn from_file(file: File, path: PathBuf) -> Result<Self, FileStorageError<A>>
    where
        A: Default,
    {
        let adapter = A::default();
        let lock = Arc::new(RwLock::new(FileLock::new(file)));

        let entries = {
            let guard = lock.read().map_err(|e| {
                FileStorageError::Io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    e.to_string(),
                ))
            })?;
            let guard = guard
                .try_read()
                .map_err(|_| FileStorageError::WouldBlockLock)?;
            Self::load_entries(&adapter, &guard)?
        };

        let pending = Arc::default();
        Ok(Self {
            adapter,
            lock,
            path,
            temp_path: None,
            entries: Arc::new(RwLock::new(entries)),
            owner: Owner::new(Arc::clone(&pending)),
            pending,
            waiters: Default::default(),
            reader_waker: Arc::new(AtomicWaker::new()),
            read_cursor: 0,
            sync_policy: SyncPolicy::Instant,
            last_flush: std::time::Instant::now(),
            codec: JsonCodec::default(),
            _args: PhantomData,
        })
    }

    /// Creates a new temporary `FileStorage` instance.
    ///
    /// The original temporary file's permissions are retained. The file is
    /// removed when the storage and all of its clones are dropped.
    pub fn new_temp() -> Result<Self, FileStorageError<A>>
    where
        A: Default,
    {
        let (file, path) = NamedTempFile::new()?.into_parts();
        let mut storage = Self::from_file(file, path.to_path_buf())?;
        storage.temp_path = Some(Arc::new(path));
        Ok(storage)
    }

    /// Attach a result to the entry identified by `line_id`.
    pub fn set_result(
        &mut self,
        line_id: usize,
        result: serde_json::Value,
    ) -> Result<(), FileStorageError<A>> {
        self.set_result_inner(line_id, result, None, false)
    }

    /// Without `wait_for_clones`, a clone holding the entry or pending-change
    /// lock returns `WouldBlockLock` before anything is staged.
    fn set_result_inner(
        &mut self,
        line_id: usize,
        result: serde_json::Value,
        attempt: Option<usize>,
        wait_for_clones: bool,
    ) -> Result<(), FileStorageError<A>> {
        {
            let mut entries = if wait_for_clones {
                self.entries
                    .write()
                    .map_err(|_| FileStorageError::WouldBlockLock)?
            } else {
                self.entries
                    .try_write()
                    .map_err(|_| FileStorageError::WouldBlockLock)?
            };
            let entry = entries
                .get_mut(line_id)
                .ok_or(FileStorageError::JobNotFound { line_id })?;

            let mut pending = if wait_for_clones {
                self.pending
                    .write()
                    .map_err(|_| FileStorageError::WouldBlockLock)?
            } else {
                self.pending
                    .try_write()
                    .map_err(|_| FileStorageError::WouldBlockLock)?
            };
            let mut updated = entry.clone();
            updated.null_result = result.is_null();
            updated.result = Some(result);
            updated.attempt = attempt.unwrap_or(updated.attempt);

            // Serialize the updated entry through the adapter's native Line type.
            let line = A::from_entry(&updated).map_err(FileStorageError::AdapterError)?;
            let new_bytes = self
                .adapter
                .serialize(&line)
                .map_err(FileStorageError::AdapterError)?;

            *entry = updated;
            pending.push(Staged {
                owner: Some(self.owner.id),
                duplicates: Vec::new(),
                idempotency_key: None,
                change: PendingChange::RewriteLine { line_id, new_bytes },
            });
        }

        if matches!(self.sync_policy, SyncPolicy::Instant) {
            self.flush()?;
        }
        Ok(())
    }

    /// Write this handle's staged changes under an exclusive file lock and
    /// report their outcome.
    ///
    /// Each handle, clones included, stages its own changes, and only its own
    /// flush reports them. Writing this handle's changes can also write changes
    /// that other handles staged: appends reach the file in the order they were
    /// staged, and a result rewrite replaces the file with the whole in-memory
    /// snapshot. Those changes then count as written for their handles too.
    /// Every flush also writes changes left by dropped handles, after this
    /// handle's own, and discards their outcome. A flush with nothing of its
    /// own staged returns `Ok`.
    ///
    /// A task sent with the idempotency key of a task that is still staged is
    /// not staged again. The staged task then counts as this handle's own too,
    /// so this handle's flush writes it and reports its outcome.
    ///
    /// Waits while writers and flushes of this storage or its clones hold its
    /// entry and pending-change locks, rather than failing. On failure, the
    /// changes stay staged for another call. A partial append is overwritten at
    /// its original offset when retried. This does not sync the file or
    /// containing directory to durable media.
    pub fn flush(&mut self) -> Result<(), FileStorageError<A>> {
        // A push stages its task before flushing. Failing here on a clone's
        // short-lived lock would report an error for a staged task, and a retry
        // of that push would store it twice.
        let raw_tasks = self
            .entries
            .read()
            .map_err(|_| FileStorageError::WouldBlockLock)?;
        let mut pending = self
            .pending
            .write()
            .map_err(|_| FileStorageError::WouldBlockLock)?;
        let own = pending.iter().any(|staged| self.owner.owns(staged));
        let result = if own {
            self.write_staged(&raw_tasks, &mut pending, |staged| self.owner.owns(staged))
        } else {
            Ok(())
        };
        if result.is_ok() {
            // Nobody can receive the outcome for a dropped handle's changes.
            let _ = self.write_staged(&raw_tasks, &mut pending, |staged| staged.owner.is_none());
            if own {
                self.last_flush = std::time::Instant::now();
            }
        }
        result
    }

    /// Writes the staged changes that `selected` picks, with everything the
    /// file must hold before them, and removes what was written from `pending`.
    /// On failure, every change stays staged.
    fn write_staged(
        &self,
        raw_tasks: &Vec<RawTask>,
        pending: &mut Vec<Staged>,
        selected: impl Fn(&Staged) -> bool,
    ) -> Result<(), FileStorageError<A>> {
        let Some(last) = pending.iter().rposition(&selected) else {
            return Ok(());
        };
        let rewrite = pending.iter().any(|staged| {
            selected(staged) && matches!(staged.change, PendingChange::RewriteLine { .. })
        });

        let mut outer_guard = self.lock.write().map_err(|e| {
            FileStorageError::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                e.to_string(),
            ))
        })?;
        let mut guard = outer_guard
            .try_write()
            .map_err(|_| FileStorageError::WouldBlockLock)?;

        // Rewrites require a full-file atomic swap; appends do not.
        if rewrite {
            // The snapshot holds every staged change, so it writes them all.
            // Keep the batch until replacement succeeds; new mutations cannot
            // race the entries snapshot while these guards are held.
            let mut rewrites = HashMap::new();
            for staged in pending.iter() {
                if let PendingChange::RewriteLine { line_id, new_bytes } = &staged.change {
                    rewrites.insert(*line_id, new_bytes);
                }
            }

            // Secure creation in the same directory keeps replacement atomic.
            let parent = self.path.parent().filter(|p| !p.as_os_str().is_empty());
            let mut tmp = NamedTempFile::new_in(parent.unwrap_or_else(|| Path::new(".")))?;

            if let Some(headers) = self.adapter.header(raw_tasks) {
                tmp.write_all(&headers)?;
            }
            for (job_id, entry) in raw_tasks.iter().enumerate() {
                if let Some(bytes) = rewrites.get(&job_id) {
                    tmp.write_all(bytes)?;
                } else {
                    let line = A::from_entry(entry).map_err(FileStorageError::AdapterError)?;
                    let bytes = self
                        .adapter
                        .serialize(&line)
                        .map_err(FileStorageError::AdapterError)?;
                    tmp.write_all(&bytes)?;
                }
            }
            tmp.flush()?;
            tmp.as_file()
                .set_permissions(guard.metadata()?.permissions())?;

            let new_file = tmp
                .persist(&self.path)
                .map_err(|e| FileStorageError::Io(e.error))?;
            drop(guard);
            *outer_guard = FileLock::new(new_file);
            pending.clear();
        } else {
            // Appends only — fast path: seek to end and write. Appends keep the
            // order they were staged in, so earlier ones are written first.
            for staged in &mut pending[..=last] {
                if let PendingChange::Append { bytes, offset } = &mut staged.change {
                    let position = if let Some(position) = *offset {
                        position
                    } else {
                        let position = guard.seek(SeekFrom::End(0))?;
                        if position > 0 {
                            let mut last = [0];
                            guard.seek(SeekFrom::End(-1))?;
                            guard.read_exact(&mut last)?;
                            // Loading also accepts a final line without a terminator.
                            if last[0] != b'\n' {
                                bytes.insert(0, b'\n');
                            }
                        }
                        *offset = Some(position);
                        position
                    };
                    guard.seek(SeekFrom::Start(position))?;
                    if let Err(err) = guard.write_all(bytes) {
                        // Roll back partial trailing bytes so reopening stays valid.
                        let _ = guard.set_len(position);
                        return Err(FileStorageError::Io(err));
                    }
                }
            }
            guard.flush().map_err(FileStorageError::Io)?;
            // Other handles' rewrites among these were not written.
            let mut index = 0;
            pending.retain(|staged| {
                index += 1;
                index > last + 1 || matches!(staged.change, PendingChange::RewriteLine { .. })
            });
        }
        Ok(())
    }

    /// Drive periodic syncing. Call this from your timer loop.
    pub fn tick(&mut self) -> Result<(), FileStorageError<A>> {
        if let SyncPolicy::Periodic(interval) = self.sync_policy.clone() {
            if self.last_flush.elapsed() >= interval {
                self.flush()?;
            }
        }
        Ok(())
    }

    /// Read every non-blank line from `file` and decode via the adapter.
    fn load_entries(adapter: &A, file: &File) -> Result<Vec<RawTask>, FileStorageError<A>> {
        let mut reader = BufReader::new(file);
        reader
            .seek(SeekFrom::Start(0))
            .map_err(FileStorageError::Io)?;

        let mut entries = Vec::new();
        let mut raw: Vec<u8> = Vec::new();

        loop {
            raw.clear();
            let n = reader
                .read_until(b'\n', &mut raw)
                .map_err(FileStorageError::Io)?;
            if n == 0 {
                break;
            }
            let trimmed = raw.trim_ascii();
            if trimmed.is_empty() {
                continue;
            }

            if adapter.is_header(trimmed) {
                continue;
            }
            let line = adapter
                .deserialize(trimmed)
                .map_err(FileStorageError::AdapterError)?;
            let mut entry = adapter
                .to_entry(line)
                .map_err(FileStorageError::AdapterError)?;
            if entry.typed_task_id {
                let text = entry.task_id.to_string();
                let parsed =
                    TaskId::from_str(&text).map_err(|e| FileStorageError::Parse(e.to_string()))?;
                if matches!(parsed, TaskId::Int(_) | TaskId::String(_)) {
                    return Err(FileStorageError::Parse(format!(
                        "unsupported typed task ID: {text}"
                    )));
                }
                entry.task_id = parsed;
            }
            if entry.null_result && entry.result.is_none() {
                entry.result = Some(Value::Null);
            }
            entries.push(entry);
        }
        Ok(entries)
    }
}

impl<A: Adapter + Unpin, Args: Unpin> FileStorage<Args, A> {
    fn poll_next_inner(
        &mut self,
        cx: &Context<'_>,
        wait_for_writer: bool,
    ) -> Poll<Option<Result<(usize, RawTask), FileStorageError<A>>>> {
        let this = self;
        let raw_tasks = if wait_for_writer {
            this.entries
                .read()
                .map_err(|_| FileStorageError::WouldBlockLock)?
        } else {
            this.entries
                .try_read()
                .map_err(|_| FileStorageError::WouldBlockLock)?
        };
        if this.read_cursor < raw_tasks.len() {
            let line_id = this.read_cursor;
            let job = raw_tasks[line_id].clone();
            this.read_cursor += 1;
            Poll::Ready(Some(Ok((line_id, job))))
        } else {
            // Register while holding entries so an append cannot miss this reader.
            let mut waiters = this
                .waiters
                .lock()
                .map_err(|_| FileStorageError::WouldBlockLock)?;
            this.reader_waker.register(cx.waker());
            waiters.retain(|waiter| waiter.strong_count() > 0);
            let waiter = Arc::downgrade(&this.reader_waker);
            if !waiters.iter().any(|existing| existing.ptr_eq(&waiter)) {
                waiters.push(waiter);
            }
            Poll::Pending
        }
    }
}

impl<A: Adapter + Unpin, Args: Unpin> Stream for FileStorage<Args, A> {
    type Item = Result<(usize, RawTask), FileStorageError<A>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_next_inner(cx, false)
    }
}

#[derive(Clone)]
struct FileLineId(usize);

impl<Args, A> Backend for FileStorage<Args, A>
where
    Args: 'static + Send + Serialize + for<'de> Deserialize<'de> + Unpin,
    A: Adapter + Unpin,
    A::Error: std::error::Error + Send + Sync + 'static,
{
    type Task = Task<Value>;
    type Error = FileStorageError<A>;

    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        match self.lock.try_read() {
            Ok(_) => Poll::Ready(Ok(())),
            Err(std::sync::TryLockError::WouldBlock) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                Poll::Ready(Err(FileStorageError::PoisonedLock))
            }
        }
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        loop {
            // The worker cannot retry a failed read, so wait for a clone's
            // write instead of returning `WouldBlockLock`.
            let (line_id, mut job) = match self.poll_next_inner(cx, true) {
                Poll::Ready(Some(Ok(entry))) => entry,
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            };
            // A stored result, successful or not, means the task already finished,
            // for example before the file was reopened.
            if job.result.is_some() {
                continue;
            }
            let has_line_id = job.ctx.contains_key("line_id");
            if !has_line_id {
                job.ctx.insert("line_id", line_id.to_string()).unwrap();
            }
            let mut builder = TaskBuilder::new(job.args)
                .with_metadata(job.ctx)
                .task_id(job.task_id);
            if let Some(key) = job.idempotency_key {
                builder = builder.idempotency_key(key);
            }
            return Poll::Ready(Some(Ok(if has_line_id {
                // Keep the application field separate from the acknowledgement address.
                builder.data(FileLineId(line_id)).build()
            } else {
                builder.build()
            })));
        }
    }

    fn poll_close(
        &mut self,
        _: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        // Staged changes belong to the handles that staged them, and each of
        // those flushes its own. The worker's results were written by its
        // acknowledgements, so shutdown leaves the file alone.
        Poll::Ready(Ok(()))
    }
}

impl<Args, A> BackendConfig for FileStorage<Args, A>
where
    Args: 'static + Send + Serialize + for<'de> Deserialize<'de> + Unpin,
    A: Adapter + Unpin + Clone,
    A::Error: std::error::Error + Send + Sync + 'static,
{
    type Args = Args;
    type Id = RandomId;
    type Kind = Durable;
    type Config = PathBuf;
    type Layer = AcknowledgeLayer<Self>;
    fn middleware(&mut self, _: &mut WorkerContext) -> Self::Layer {
        // The acknowledgements are the only handle with the worker's results,
        // so they write each result when it is stored, whatever the policy.
        let mut acknowledgements = self.clone();
        acknowledgements.sync_policy = SyncPolicy::Instant;
        AcknowledgeLayer::new(acknowledgements)
    }

    fn config(&self) -> &Self::Config {
        &self.path
    }
}

impl<Args, A> WireFormatBackend for FileStorage<Args, A>
where
    Args: 'static + Send + Serialize + for<'de> Deserialize<'de> + Unpin,
    A: Adapter + Unpin,
    A::Error: std::error::Error + Send + Sync + 'static,
{
    type Codec = JsonCodec<Value>;
    type Compact = Value;
    fn codec(&self) -> &Self::Codec {
        &self.codec
    }
}

/// A CSV adapter for serializing and deserializing tasks.
///
/// New files store results and task IDs in versioned columns, so result types
/// and ID variants survive reopening. Existing files keep the representation
/// their header selects, with its known limits; they are not upgraded.
#[derive(Debug, Clone, Default)]
pub struct CsvAdapter {
    /// Column names, in BTreeMap (alphabetical) order.
    /// Populated on first serialize (write path) or first deserialize (read path).
    header: Arc<Mutex<Option<Vec<String>>>>,
}

/// A `FileStorage` using `CsvAdapter` for line encoding.
pub type CsvStorage<Args> = FileStorage<Args, CsvAdapter>;

#[derive(Serialize, Deserialize)]
enum CsvTaskId {
    Int(u64),
    String(String),
    Typed(String),
    /// Wraps an encoded task ID with its idempotency key so CSV column counts
    /// stay fixed whether or not a task carries a key.
    Keyed {
        id: Box<Self>,
        idempotency_key: String,
    },
}

impl CsvAdapter {
    fn encode_cell<T: Serialize + ?Sized>(value: &T) -> io::Result<String> {
        Ok(serde_json::to_vec(value)?
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect())
    }

    fn decode_cell<T: DeserializeOwned>(encoded: &str, message: &str) -> io::Result<T> {
        if !encoded.is_ascii() || encoded.len() % 2 != 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, message));
        }
        let bytes = (0..encoded.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&encoded[i..i + 2], 16))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Zero elements mark a pending task, so a stored JSON null stays distinct.
    /// Versions without the second element reject such a cell when they open the
    /// file, where a separate column would make them write misaligned rows.
    fn encode_result(result: Option<&Value>, attempt: usize) -> io::Result<String> {
        match result {
            Some(result) if attempt > 0 => Self::encode_cell(&(result, attempt)),
            _ => Self::encode_cell(result.as_slice()),
        }
    }

    fn decode_result(encoded: &str) -> io::Result<(Option<Value>, usize)> {
        const INVALID: &str = "invalid CSV result";
        let mut values = Self::decode_cell::<Vec<Value>>(encoded, INVALID)?.into_iter();
        let result = values.next();
        let attempt = values.next().map_or(Ok(0), serde_json::from_value)?;
        if values.next().is_some() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, INVALID));
        }
        Ok((result, attempt))
    }

    fn encode_id(id: &TaskId, idempotency_key: Option<&str>) -> io::Result<String> {
        let base = match id {
            TaskId::Int(value) => CsvTaskId::Int(*value),
            TaskId::String(value) => CsvTaskId::String(value.clone()),
            _ => CsvTaskId::Typed(id.to_string()),
        };
        let stored = match idempotency_key {
            Some(key) => CsvTaskId::Keyed {
                id: Box::new(base),
                idempotency_key: key.to_owned(),
            },
            None => base,
        };
        Self::encode_cell(&stored)
    }

    fn decode_id(encoded: &str) -> io::Result<(TaskId, Option<String>)> {
        fn decode_base(
            stored: CsvTaskId,
            allow_keyed: bool,
        ) -> io::Result<(TaskId, Option<String>)> {
            match stored {
                CsvTaskId::Int(value) => Ok((TaskId::from_int(value), None)),
                CsvTaskId::String(value) => Ok((TaskId::from_string(value), None)),
                CsvTaskId::Typed(value) => {
                    let id = value
                        .parse()
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    if matches!(id, TaskId::Int(_) | TaskId::String(_)) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unsupported typed CSV task ID",
                        ));
                    }
                    Ok((id, None))
                }
                CsvTaskId::Keyed {
                    id,
                    idempotency_key,
                } => {
                    if !allow_keyed {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "nested keyed CSV task ID is not allowed",
                        ));
                    }
                    let (task_id, _) = decode_base(*id, false)?;
                    Ok((task_id, Some(idempotency_key)))
                }
            }
        }
        let stored = Self::decode_cell::<CsvTaskId>(encoded, "invalid CSV task ID")
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        decode_base(stored, true)
    }

    fn versioned_id<'a>(columns: impl Iterator<Item = &'a str>) -> io::Result<bool> {
        let mut legacy = false;
        let mut versioned = false;
        for column in columns {
            legacy |= column == "task_id";
            if column.starts_with("task_id_v") {
                if column != "task_id_v1" || versioned {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unsupported CSV task ID encoding",
                    ));
                }
                versioned = true;
            }
        }
        if legacy && versioned {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "mixed CSV task ID encodings",
            ));
        }
        Ok(versioned)
    }

    fn line_for_header(
        line: &BTreeMap<String, String>,
        columns: &[String],
    ) -> io::Result<BTreeMap<String, String>> {
        let mut line = line.clone();
        let versioned = Self::versioned_id(columns.iter().map(String::as_str))?;
        let has_key_column = columns.iter().any(|c| c == "idempotency_key");
        if !versioned {
            if let Some(encoded) = line.remove("task_id_v1") {
                let (id, key) = Self::decode_id(&encoded)?;
                line.insert("task_id".to_owned(), id.to_string());
                if has_key_column {
                    line.insert("idempotency_key".to_owned(), key.unwrap_or_default());
                }
            }
        } else if has_key_column {
            if let Some(encoded) = line.remove("task_id_v1") {
                let (id, key) = Self::decode_id(&encoded)?;
                line.insert("task_id_v1".to_owned(), Self::encode_id(&id, None)?);
                line.insert("idempotency_key".to_owned(), key.unwrap_or_default());
            }
        }
        if Self::versioned_id(line.keys().map(String::as_str))? != versioned {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "CSV task ID encoding does not match header",
            ));
        }
        if !columns.iter().any(|column| column == "result_v1") {
            if let Some(encoded) = line.remove("result_v1") {
                let (result, _) = Self::decode_result(&encoded)?;
                let result = result.unwrap_or(Value::Null);
                line.extend(util::from_value(Some("result"), &result));
            }
        }
        Ok(line)
    }
}

impl Adapter for CsvAdapter {
    type Line = BTreeMap<String, String>;

    type Error = io::Error;

    fn serialize(&self, line: &Self::Line) -> Result<Vec<u8>, Self::Error> {
        let mut out = Vec::new();

        let mut header = self
            .header
            .lock()
            .map_err(|_| io::Error::other("header mutex poisoned"))?;

        // Keep each loaded file's ID and result representations independently.
        let compatible;
        let line = if let Some(columns) = header.as_ref() {
            compatible = Self::line_for_header(line, columns)?;
            &compatible
        } else {
            line
        };
        Self::versioned_id(line.keys().map(String::as_str))?;

        let mut values = Vec::new();
        if let Some(columns) = header.as_ref() {
            if line.len() != columns.len()
                || !columns.iter().all(|column| line.contains_key(column))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "CSV row columns do not match header",
                ));
            }
            for column in columns {
                values.push(line[column].as_str());
            }
        } else {
            let cols: Vec<String> = line.keys().cloned().collect();
            out.extend_from_slice(format!("{}\n", cols.join(",")).as_bytes());
            for column in &cols {
                values.push(line[column].as_str());
            }
            *header = Some(cols);
        }

        let row = values.join(",");

        out.extend_from_slice(format!("{row}\n").as_bytes());

        Ok(out)
    }

    fn deserialize(&self, raw: &[u8]) -> Result<Self::Line, Self::Error> {
        let row = std::str::from_utf8(raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
            .trim_end_matches('\n');

        let header = self
            .header
            .lock()
            .map_err(|_| io::Error::other("header mutex poisoned"))?;

        let cols = header.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "CsvAdapter: deserialize called before header was parsed",
            )
        })?;

        Self::versioned_id(cols.iter().map(String::as_str))?;
        let parts: Vec<&str> = row.split(',').collect();
        if parts.len() != cols.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "CSV row column count does not match header",
            ));
        }
        let map = parts
            .into_iter()
            .zip(cols.iter())
            .map(|(value, key)| (key.clone(), value.to_owned()))
            .collect::<BTreeMap<_, _>>();

        Ok(map)
    }

    fn to_entry(&self, line: Self::Line) -> Result<RawTask, Self::Error> {
        let args = util::to_value(Some("args"), &line);

        let (result, attempt) = if let Some(encoded) = line.get("result_v1") {
            Self::decode_result(encoded)?
        } else {
            let header = self
                .header
                .lock()
                .map_err(|_| io::Error::other("header mutex poisoned"))?;
            if header
                .as_ref()
                .is_some_and(|cols| cols.iter().any(|col| col == "result_v1"))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing CSV result",
                ));
            }
            let result = line
                .contains_key("result")
                .then(|| util::to_value(Some("result"), &line));
            (result, 0)
        };

        let mut idempotency_key = line.get("idempotency_key").cloned();

        let versioned_id = Self::versioned_id(line.keys().map(String::as_str))?;
        let header = self
            .header
            .lock()
            .map_err(|_| io::Error::other("header mutex poisoned"))?;
        if let Some(columns) = header.as_ref() {
            if Self::versioned_id(columns.iter().map(String::as_str))? != versioned_id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing or mismatched CSV task ID encoding",
                ));
            }
        }
        drop(header);
        let task_id = if versioned_id {
            let (id, encoded_key) = Self::decode_id(line.get("task_id_v1").ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "missing CSV task ID")
            })?)?;
            if idempotency_key.is_none() {
                idempotency_key = encoded_key;
            }
            id
        } else {
            line.get("task_id")
                .and_then(|s| FromStr::from_str(s).ok())
                .unwrap_or(TaskId::from_string(RandomId::default()))
        };

        let ctx = line
            .iter()
            .filter_map(|(k, v)| k.strip_prefix("ctx.").map(|k| (k.to_owned(), v.clone())))
            .collect::<HashMap<String, String>>();

        let ctx = MetadataStore::from_map(ctx);
        let typed_task_id = !matches!(task_id, TaskId::Int(_) | TaskId::String(_));

        Ok(RawTask {
            task_id,
            args,
            ctx,
            null_result: result.as_ref().is_some_and(Value::is_null),
            result,
            idempotency_key,
            attempt,
            typed_task_id,
        })
    }

    fn from_entry(entry: &RawTask) -> Result<Self::Line, Self::Error> {
        let mut line = BTreeMap::new();

        line.insert(
            "task_id_v1".to_owned(),
            Self::encode_id(&entry.task_id, entry.idempotency_key.as_deref())?,
        );

        let args = util::from_value(Some("args"), &entry.args);

        line.extend(args);

        let result = Self::encode_result(entry.result.as_ref(), entry.attempt)?;
        line.insert("result_v1".to_owned(), result);

        for (k, value) in entry.ctx.iter() {
            line.insert(format!("ctx.{k}"), value.clone());
        }

        Ok(line)
    }

    fn is_header(&self, raw: &[u8]) -> bool {
        let Ok(mut header) = self.header.lock() else {
            return false;
        };

        if header.is_none() {
            if let Ok(row) = std::str::from_utf8(raw) {
                let cols: Vec<String> = row
                    .trim_end_matches('\n')
                    .split(',')
                    .map(|s| s.to_owned())
                    .collect();

                let supported = Self::versioned_id(cols.iter().map(String::as_str)).is_ok();
                *header = Some(cols);
                // Route invalid headers through deserialize so empty files also fail.
                return supported;
            }

            return false;
        }

        false
    }

    fn header(&self, entries: &Vec<RawTask>) -> Option<Vec<u8>> {
        let first = entries.first()?;

        let mut line = Self::from_entry(first).ok()?;
        if let Some(columns) = self.header.lock().ok()?.as_ref() {
            line = Self::line_for_header(&line, columns).ok()?;
        }

        let cols: Vec<String> = line.keys().cloned().collect();
        Some(format!("{}\n", cols.join(",")).as_bytes().to_vec())
    }
}

impl<Args, Res, A> Acknowledge<Res> for FileStorage<Args, A>
where
    Args: Send + 'static + Debug,
    Res: Serialize,
    A: Adapter + Clone,
{
    type Error = FileStorageError<A>;

    type Future = Ready<Result<(), Self::Error>>;

    fn ack(&mut self, res: &Result<Res, BoxDynError>, ctx: &ExecutionContext) -> Self::Future {
        let res = |this: &mut Self| {
            let val = serde_json::to_value(res.as_ref().map_err(|e| e.to_string()))?;
            let line_id = if let Some(line_id) = ctx.data().get::<FileLineId>() {
                line_id.0
            } else {
                ctx.metadata()
                    .get("line_id")
                    .ok_or_else(|| FileStorageError::Parse("missing line_id metadata".to_owned()))?
                    .parse()
                    .map_err(|e: ParseIntError| FileStorageError::Parse(e.to_string()))?
            };
            // A failed acknowledgement is not retried, so wait for clones
            // instead of losing the result.
            this.set_result_inner(line_id, val, Some(ctx.attempt()), true)?;
            Ok(())
        };

        ready(res(self))
    }
}

impl<Args, A, O> WaitForCompletion<O> for FileStorage<Args, A>
where
    O: Send + DeserializeOwned + 'static + Unpin + Serialize,
    A: Adapter + Unpin + Sync + Clone,
    A::Error: std::error::Error + Send + Sync + 'static,
    Args: Serialize + DeserializeOwned + 'static + Send + Sync + Unpin,
{
    type ResultStream = BoxStream<'static, Result<TaskResult<O>, FileStorageError<A>>>;
    fn wait_for(&mut self, task_ids: impl IntoIterator<Item = TaskId>) -> Self::ResultStream {
        let task_ids: HashSet<_> = task_ids.into_iter().collect();
        struct PollState<Res, T, A: Adapter> {
            vault: FileStorage<T, A>,
            pending_tasks: HashSet<TaskId>,
            poll_interval: Duration,
            _phantom: std::marker::PhantomData<Res>,
        }
        let state = PollState {
            vault: self.clone(),
            pending_tasks: task_ids,
            poll_interval: Duration::from_millis(100),
            _phantom: std::marker::PhantomData,
        };
        futures_util::stream::unfold(state, |mut state: PollState<Value, Args, A>| {
            async move {
                if state.pending_tasks.is_empty() {
                    return None;
                }

                loop {
                    // Check for completed tasks
                    let vault = &state.vault;

                    let completed_task = {
                        match vault.entries.try_read() {
                            Err(std::sync::TryLockError::WouldBlock) => None,
                            Err(std::sync::TryLockError::Poisoned(_)) => {
                                Some(Err(FileStorageError::PoisonedLock))
                            }
                            Ok(vault) => vault.iter().find_map(|value| {
                                let task_id = value.task_id.clone();
                                if state.pending_tasks.contains(&task_id) {
                                    Some(Ok((task_id, value.result.clone()?, value.attempt)))
                                } else {
                                    None
                                }
                            }),
                        }
                    };

                    if let Some(completed_task) = completed_task {
                        let (task_id, result, attempt) = match completed_task {
                            Ok(task) => task,
                            Err(error) => {
                                state.pending_tasks.clear();
                                return Some((Err(error), state));
                            }
                        };
                        state.pending_tasks.remove(&task_id);
                        let result: Result<O, String> = match serde_json::from_value(result) {
                            Ok(result) => result,
                            Err(error) => {
                                return Some((Err(FileStorageError::Json(error)), state));
                            }
                        };
                        return Some((
                            Ok(TaskResult {
                                task_id,
                                status: if result.is_ok() {
                                    Status::Done
                                } else {
                                    Status::Failed
                                },
                                result,
                                attempt,
                            }),
                            state,
                        ));
                    }

                    // No completed tasks, wait and try again
                    miju_core::timer::sleep(state.poll_interval).await;
                }
            }
        })
        .boxed()
    }

    async fn check_status(
        &mut self,
        task_ids: impl IntoIterator<Item = TaskId> + Send,
    ) -> Result<Vec<TaskResult<O>>, Self::Error> {
        let task_ids: HashSet<_> = task_ids.into_iter().collect();
        let entries = match self.entries.try_read() {
            Ok(entries) => entries,
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(FileStorageError::WouldBlockLock);
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Err(FileStorageError::PoisonedLock);
            }
        };
        let mut results = Vec::new();
        for task_id in task_ids {
            let matching = entries
                .iter()
                .filter(|s| s.task_id == task_id)
                .collect::<Vec<_>>();
            let selected = matching
                .iter()
                .copied()
                .find(|s| s.result.is_some())
                .or_else(|| matching.first().copied());
            if let Some(value) = selected {
                let attempt = value.attempt;
                if value.result.is_none() {
                    results.push(TaskResult {
                        task_id: task_id.clone(),
                        status: Status::Pending,
                        result: Err("Task not completed yet".to_owned()),
                        attempt,
                    });
                    continue;
                }
                let result = match serde_json::from_value::<Result<O, String>>(
                    value.result.clone().unwrap(),
                ) {
                    Ok(result) => TaskResult {
                        task_id: task_id.clone(),
                        status: if result.is_ok() {
                            Status::Done
                        } else {
                            Status::Failed
                        },
                        result,
                        attempt,
                    },
                    Err(e) => TaskResult {
                        task_id: task_id.clone(),
                        status: Status::Failed,
                        result: Err(format!("Deserialization error: {e}")),
                        attempt,
                    },
                };
                results.push(result);
            }
        }
        Ok(results)
    }
}

impl<Args: Send + 'static, A> TryNewBackend for FileStorage<Args, A>
where
    A: Adapter + Default + Unpin + Sync + Clone,
    A::Error: std::error::Error + Send + Sync + 'static,
    Args: Serialize + DeserializeOwned + 'static + Send + Sync + Unpin,
{
    type Backend = Self;
    fn try_new(config: Self::Config) -> Result<Self::Backend, Self::Error> {
        Self::new(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use miju_core::{
        backend::TaskSink,
        error::BoxDynError,
        worker::{
            builder::WorkerBuilder, context::WorkerContext, ext::event_listener::EventListenerExt,
        },
    };

    #[tokio::test]
    async fn json_push_preserves_id_metadata_and_disk_record() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        let id = TaskId::from_string(RandomId::default());
        let task = TaskBuilder::new(42_u32)
            .task_id(id.clone())
            .idempotency_key("report-42")
            .build();
        store.push_task(task).await.unwrap();

        let record: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(record["args"], 42);
        assert_eq!(record["task_id"], serde_json::to_value(&id).unwrap());
        assert_eq!(record["idempotency_key"], "report-42");
        let (line_id, entry) = store.next().await.unwrap().unwrap();
        assert_eq!(line_id, 0);
        assert_eq!(entry.task_id, id);
        assert_eq!(entry.args, 42);
    }

    #[test]
    fn flush_waits_for_a_clone_holding_the_entry_or_pending_lock() {
        use futures_util::SinkExt;
        use std::sync::mpsc;

        for hold_pending in [false, true] {
            let mut store = JsonStorage::<u32>::new_temp().unwrap();
            store
                .start_send_unpin(TaskBuilder::new(Value::from(1)).build())
                .unwrap();
            let (entries, pending) = (Arc::clone(&store.entries), Arc::clone(&store.pending));
            let (held, release) = (mpsc::channel(), mpsc::channel::<()>());
            let holder = std::thread::spawn(move || {
                // Stand in for a clone that is staging or flushing its own task.
                let _entries = (!hold_pending).then(|| entries.write().unwrap());
                let _pending = hold_pending.then(|| pending.write().unwrap());
                held.0.send(()).unwrap();
                release.1.recv().unwrap();
            });
            held.1.recv().unwrap();
            let releaser = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                release.0.send(()).unwrap();
            });

            // A failure here would report an error for the already staged task.
            store.flush().unwrap();
            holder.join().unwrap();
            releaser.join().unwrap();
            assert!(store.pending.read().unwrap().is_empty());
            assert_eq!(store.entries.read().unwrap().len(), 1);
            let lines = std::fs::read_to_string(&store.path).unwrap();
            assert_eq!(lines.lines().count(), 1);
        }
    }

    #[test]
    fn public_stream_keeps_contention_errors_and_cursor() {
        let mut store = JsonStorage::<u32>::new_temp().unwrap();
        let entries = Arc::clone(&store.entries);
        let guard = entries.write().unwrap();
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(matches!(
            store.poll_next_unpin(&mut cx),
            Poll::Ready(Some(Err(FileStorageError::WouldBlockLock)))
        ));
        assert_eq!(store.read_cursor, 0);
        drop(guard);
        assert!(store.poll_next_unpin(&mut cx).is_pending());
    }

    #[test]
    fn both_read_modes_preserve_poison_errors() {
        let mut store = JsonStorage::<u32>::new_temp().unwrap();
        let entries = Arc::clone(&store.entries);
        assert!(
            std::thread::spawn(move || {
                let _guard = entries.write().unwrap();
                panic!("poison entries for the read error check");
            })
            .join()
            .is_err()
        );
        let cx = Context::from_waker(futures_util::task::noop_waker_ref());
        for wait_for_writer in [false, true] {
            assert!(matches!(
                store.poll_next_inner(&cx, wait_for_writer),
                Poll::Ready(Some(Err(FileStorageError::WouldBlockLock)))
            ));
            assert_eq!(store.read_cursor, 0);
        }
    }

    #[test]
    fn public_result_writes_keep_contention_errors() {
        use futures_util::SinkExt;

        let mut store = JsonStorage::<u32>::new_temp().unwrap();
        store
            .start_send_unpin(TaskBuilder::new(Value::from(1)).build())
            .unwrap();
        let entries = Arc::clone(&store.entries);
        let reader = entries.read().unwrap();
        assert!(matches!(
            store.set_result(0, serde_json::json!({"Ok": 2})),
            Err(FileStorageError::WouldBlockLock)
        ));
        drop(reader);
        assert!(store.entries.read().unwrap()[0].result.is_none());
    }

    #[test]
    fn both_result_write_modes_preserve_poison_errors() {
        use futures_util::SinkExt;

        let mut store = JsonStorage::<u32>::new_temp().unwrap();
        store
            .start_send_unpin(TaskBuilder::new(Value::from(1)).build())
            .unwrap();
        let entries = Arc::clone(&store.entries);
        assert!(
            std::thread::spawn(move || {
                let _guard = entries.write().unwrap();
                panic!("poison entries for the result write check");
            })
            .join()
            .is_err()
        );
        for wait_for_clones in [false, true] {
            assert!(matches!(
                store.set_result_inner(0, serde_json::json!({"Ok": 2}), None, wait_for_clones),
                Err(FileStorageError::WouldBlockLock)
            ));
        }
    }

    #[tokio::test]
    async fn reopening_preserves_tasks_and_results() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        let id = TaskId::from_string(RandomId::default());
        store
            .push_task(
                TaskBuilder::new(7_u32)
                    .task_id(id.clone())
                    .idempotency_key("restored")
                    .build(),
            )
            .await
            .unwrap();
        store.set_result(0, serde_json::json!({"Ok": 14})).unwrap();
        drop(store);

        let mut reopened = JsonStorage::<u32>::try_new(path).unwrap();
        let results =
            <JsonStorage<u32> as WaitForCompletion<u32>>::check_status(&mut reopened, [id.clone()])
                .await
                .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].result, Ok(14));
        let (_, task) = reopened.next().await.unwrap().unwrap();
        assert_eq!(task.task_id, id);
        assert_eq!(task.args, 7);
        reopened
            .push_task(TaskBuilder::new(99_u32).idempotency_key("restored").build())
            .await
            .unwrap();
        reopened.push(8).await.unwrap();
        assert_eq!(reopened.next().await.unwrap().unwrap().1.args, 8);
    }

    #[test]
    fn invalid_existing_records_are_not_modified() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let invalid = b"not a JSON record\n";
        std::fs::write(&path, invalid).unwrap();
        assert!(matches!(
            JsonStorage::<u32>::new(&path),
            Err(FileStorageError::AdapterError(_))
        ));
        assert_eq!(std::fs::read(path).unwrap(), invalid);
    }

    #[tokio::test]
    async fn csv_reopens_and_rewrites_a_stable_schema() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.csv");
        let mut store = CsvStorage::<u32>::new(&path).unwrap();
        store.push(7).await.unwrap();
        store.set_result(0, serde_json::json!(14)).unwrap();
        drop(store);

        let mut reopened = CsvStorage::<u32>::new(&path).unwrap();
        let (_, entry) = reopened.next().await.unwrap().unwrap();
        assert_eq!(entry.args, 7);
        assert_eq!(entry.result, Some(serde_json::json!(14)));
        reopened.push(8).await.unwrap();
        reopened.set_result(1, serde_json::json!(16)).unwrap();
        drop(reopened);

        let mut reopened = CsvStorage::<u32>::new(&path).unwrap();
        assert_eq!(reopened.next().await.unwrap().unwrap().1.args, 7);
        let (_, entry) = reopened.next().await.unwrap().unwrap();
        assert_eq!(entry.args, 8);
        assert_eq!(entry.result, Some(serde_json::json!(16)));
        assert_eq!(std::fs::read_to_string(path).unwrap().lines().count(), 3);
    }

    #[tokio::test]
    async fn reopening_an_unterminated_record_allows_appending() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        store.push(7).await.unwrap();
        drop(store);
        let mut bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.pop(), Some(b'\n'));
        std::fs::write(&path, &bytes).unwrap();

        let mut reopened = JsonStorage::<u32>::new(&path).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        reopened.push(8).await.unwrap();
        drop(reopened);
        let mut reopened = JsonStorage::<u32>::new(&path).unwrap();
        assert_eq!(reopened.next().await.unwrap().unwrap().1.args, 7);
        assert_eq!(reopened.next().await.unwrap().unwrap().1.args, 8);
    }

    #[tokio::test]
    async fn temporary_storage_is_private_and_lives_until_last_clone() {
        let store = JsonStorage::<u32>::new_temp().unwrap();
        let path = store.config().clone();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o077,
                0
            );
        }
        let mut clone = store.clone();
        drop(store);
        assert!(path.exists());
        clone.push(42).await.unwrap();
        assert_eq!(clone.next().await.unwrap().unwrap().1.args, 42);
        clone.set_result(0, serde_json::json!({"Ok": 84})).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o077,
                0
            );
        }
        drop(clone);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn clones_append_to_the_rewritten_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        store.push(1).await.unwrap();
        let mut clone = store.clone();
        store.set_result(0, serde_json::json!({"Ok": 2})).unwrap();
        clone.push(3).await.unwrap();
        let records: Vec<Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["result"], serde_json::json!({"Ok": 2}));
        assert_eq!(records[1]["args"], 3);
        clone.set_result(1, serde_json::json!({"Ok": 4})).unwrap();
        store.push(5).await.unwrap();
        assert_eq!(std::fs::read_to_string(path).unwrap().lines().count(), 3);
    }

    #[tokio::test]
    async fn failed_rewrite_can_be_retried_without_losing_changes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let backup = directory.path().join("saved.json");
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        store.push(1).await.unwrap();
        let original = std::fs::read(&path).unwrap();
        std::fs::rename(&path, &backup).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(store.set_result(0, serde_json::json!({"Ok": 2})).is_err());
        assert!(store.flush().is_err());
        assert_eq!(std::fs::read(&backup).unwrap(), original);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);

        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&backup, &path).unwrap();
        store.push(3).await.unwrap();
        store.flush().unwrap();
        store.flush().unwrap();
        let records: Vec<Value> = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["result"], serde_json::json!({"Ok": 2}));
        assert_eq!(records[1]["args"], 3);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn rewrite_preserves_permissions_and_ignores_preexisting_temporary_paths() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let unrelated = directory.path().join("unrelated.txt");
        std::fs::write(&unrelated, b"preserve me").unwrap();
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        store.push(1).await.unwrap();
        symlink(&unrelated, path.with_extension("tmp")).unwrap();
        store.set_result(0, serde_json::json!({"Ok": 2})).unwrap();
        assert_eq!(std::fs::read(unrelated).unwrap(), b"preserve me");
        assert!(
            !std::fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }

    #[tokio::test]
    async fn concurrent_duplicate_keys_are_not_staged_twice() {
        use futures_util::SinkExt;
        use std::sync::Barrier;

        static SERIALIZING: Barrier = Barrier::new(2);
        static RELEASE: Barrier = Barrier::new(2);

        #[derive(Debug, Clone, Default)]
        struct PausingAdapter;

        impl Adapter for PausingAdapter {
            type Line = Value;
            type Error = serde_json::Error;

            fn serialize(&self, line: &Value) -> Result<Vec<u8>, Self::Error> {
                if line["args"] == 1 {
                    SERIALIZING.wait();
                    RELEASE.wait();
                }
                JsonAdapter.serialize(line)
            }

            fn deserialize(&self, raw: &[u8]) -> Result<Value, Self::Error> {
                JsonAdapter.deserialize(raw)
            }

            fn to_entry(&self, line: Value) -> Result<RawTask, Self::Error> {
                JsonAdapter.to_entry(line)
            }

            fn from_entry(entry: &RawTask) -> Result<Value, Self::Error> {
                JsonAdapter::from_entry(entry)
            }
        }

        let mut store = FileStorage::<u32, PausingAdapter>::new_temp().unwrap();
        let mut first = store.clone();
        let sender = std::thread::spawn(move || {
            first.start_send_unpin(
                TaskBuilder::new(serde_json::json!(1))
                    .idempotency_key("same")
                    .build(),
            )
        });
        SERIALIZING.wait();
        let second = TaskBuilder::new(serde_json::json!(2))
            .idempotency_key("same")
            .build();
        let competing = store.start_send_unpin(second.clone());
        RELEASE.wait();
        sender.join().unwrap().unwrap();
        if let Err(error) = competing {
            assert!(matches!(error, FileStorageError::WouldBlockLock));
            store.start_send_unpin(second).unwrap();
        }
        store.flush().unwrap();
        assert_eq!(
            std::fs::read_to_string(store.config())
                .unwrap()
                .lines()
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn failed_result_encoding_does_not_change_the_stored_entry() {
        #[derive(Debug, Clone, Default)]
        struct RejectResults;

        impl Adapter for RejectResults {
            type Line = Value;
            type Error = serde_json::Error;

            fn serialize(&self, line: &Value) -> Result<Vec<u8>, Self::Error> {
                if !line["result"].is_null() {
                    return Err(serde_json::Error::io(io::Error::other("result rejected")));
                }
                JsonAdapter.serialize(line)
            }

            fn deserialize(&self, raw: &[u8]) -> Result<Value, Self::Error> {
                JsonAdapter.deserialize(raw)
            }

            fn to_entry(&self, line: Value) -> Result<RawTask, Self::Error> {
                JsonAdapter.to_entry(line)
            }

            fn from_entry(entry: &RawTask) -> Result<Value, Self::Error> {
                JsonAdapter::from_entry(entry)
            }
        }

        let mut store = FileStorage::<u32, RejectResults>::new_temp().unwrap();
        store.push(7).await.unwrap();
        assert!(store.set_result(0, serde_json::json!({"Ok": 14})).is_err());
        store.flush().unwrap();
        assert_eq!(store.next().await.unwrap().unwrap().1.result, None);
    }

    #[tokio::test]
    async fn append_wakes_all_waiting_clones() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Wake, Waker};

        #[derive(Default)]
        struct WakeCount(AtomicUsize);
        impl Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let mut writer = JsonStorage::<u32>::new_temp().unwrap();
        let mut first = writer.clone();
        let mut second = writer.clone();
        let mut dropped = writer.clone();
        let old_count = Arc::new(WakeCount::default());
        let old_waker = Waker::from(old_count.clone());
        assert!(
            first
                .poll_next_unpin(&mut Context::from_waker(&old_waker))
                .is_pending()
        );
        let first_count = Arc::new(WakeCount::default());
        let first_waker = Waker::from(first_count.clone());
        let second_count = Arc::new(WakeCount::default());
        let second_waker = Waker::from(second_count.clone());
        for _ in 0..3 {
            assert!(
                first
                    .poll_next_unpin(&mut Context::from_waker(&first_waker))
                    .is_pending()
            );
            assert!(
                second
                    .poll_next_unpin(&mut Context::from_waker(&second_waker))
                    .is_pending()
            );
        }
        let dropped_count = Arc::new(WakeCount::default());
        let dropped_waker = Waker::from(dropped_count.clone());
        assert!(
            dropped
                .poll_next_unpin(&mut Context::from_waker(&dropped_waker))
                .is_pending()
        );
        drop(dropped);
        drop(dropped_waker);
        assert_eq!(Arc::strong_count(&dropped_count), 1);

        writer.push(7).await.unwrap();
        assert_eq!(old_count.0.load(Ordering::SeqCst), 0);
        assert_eq!(first_count.0.load(Ordering::SeqCst), 1);
        assert_eq!(second_count.0.load(Ordering::SeqCst), 1);
        assert_eq!(first.next().await.unwrap().unwrap().1.args, 7);
        assert_eq!(second.next().await.unwrap().unwrap().1.args, 7);

        assert!(
            first
                .poll_next_unpin(&mut Context::from_waker(&first_waker))
                .is_pending()
        );
        writer.push(8).await.unwrap();
        assert_eq!(first_count.0.load(Ordering::SeqCst), 2);
        assert_eq!(second_count.0.load(Ordering::SeqCst), 1);
        assert_eq!(first.next().await.unwrap().unwrap().1.args, 8);
    }

    #[tokio::test]
    async fn duplicate_idempotency_key_does_not_append() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        for value in [1_u32, 2] {
            store
                .push_task(TaskBuilder::new(value).idempotency_key("same").build())
                .await
                .unwrap();
        }
        assert_eq!(store.entries.read().unwrap().len(), 1);
        assert_eq!(std::fs::read_to_string(path).unwrap().lines().count(), 1);
    }

    #[tokio::test]
    async fn completion_result_is_rewritten_and_reported() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.json");
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        let id = TaskId::from_string(RandomId::default());
        store
            .push_task(TaskBuilder::new(7_u32).task_id(id.clone()).build())
            .await
            .unwrap();
        let pending =
            <JsonStorage<u32> as WaitForCompletion<u32>>::check_status(&mut store, [id.clone()])
                .await
                .unwrap();
        assert_eq!(pending[0].status, Status::Pending);
        store.set_result(0, serde_json::json!({"Ok": 14})).unwrap();
        let result = <JsonStorage<u32> as WaitForCompletion<u32>>::wait_for(&mut store, [id])
            .next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.status, Status::Done);
        assert_eq!(result.result, Ok(14));
        let disk: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(disk["result"], serde_json::json!({"Ok": 14}));
    }

    #[test]
    fn missing_result_target_returns_typed_error() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = JsonStorage::<u32>::new(directory.path().join("tasks.json")).unwrap();
        assert!(matches!(
            store.set_result(10, Value::Null),
            Err(FileStorageError::JobNotFound { line_id: 10 })
        ));
    }

    #[tokio::test]
    async fn completion_status_matches_the_stored_result() {
        for (expected, status) in [
            (Ok(14_u32), Status::Done),
            (Err("handler failed".to_owned()), Status::Failed),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("tasks.json");
            let mut store = JsonStorage::<u32>::new(&path).unwrap();
            let id = TaskId::from_string(RandomId::default());
            store
                .push_task(TaskBuilder::new(7_u32).task_id(id.clone()).build())
                .await
                .unwrap();
            store
                .set_result(0, serde_json::to_value(&expected).unwrap())
                .unwrap();

            for mut observer in [store.clone(), JsonStorage::<u32>::new(&path).unwrap()] {
                let snapshot = <JsonStorage<u32> as WaitForCompletion<u32>>::check_status(
                    &mut observer,
                    [id.clone()],
                )
                .await
                .unwrap();
                let mut results = <JsonStorage<u32> as WaitForCompletion<u32>>::wait_for(
                    &mut observer,
                    [id.clone()],
                );
                let result = results.next().await.unwrap().unwrap();
                assert_eq!(snapshot.len(), 1);
                assert_eq!(snapshot[0].status, status);
                assert_eq!(result.status, status);
                assert_eq!(snapshot[0].task_id, id);
                assert_eq!(result.task_id, id);
                assert_eq!(snapshot[0].result, expected);
                assert_eq!(result.result, expected);
                assert!(results.next().await.is_none());
            }
        }
    }

    #[test]
    fn json_adapter_loads_records_and_reports_invalid_input() {
        let entry = RawTask {
            task_id: TaskId::from_string(RandomId::default()),
            typed_task_id: false,
            args: serde_json::json!({"text": "comma, newline\n"}),
            ctx: MetadataStore::default(),
            result: None,
            null_result: false,
            idempotency_key: None,
            attempt: 0,
        };
        let mut file = NamedTempFile::new().unwrap();
        let adapter = JsonAdapter;
        file.write_all(b"\n").unwrap();
        file.write_all(
            &adapter
                .serialize(&JsonAdapter::from_entry(&entry).unwrap())
                .unwrap(),
        )
        .unwrap();
        let loaded = JsonStorage::<Value>::load_entries(&adapter, file.as_file()).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].args, entry.args);
        assert_eq!(loaded[0].task_id, entry.task_id);
        assert!(adapter.deserialize(b"invalid JSON").is_err());
    }

    const ITEMS: u32 = 100;

    #[tokio::test]
    async fn worker_results_are_written_under_every_sync_policy() {
        async fn task(value: u32, worker: WorkerContext) -> u32 {
            worker.stop().unwrap();
            value + 1
        }

        for policy in [
            SyncPolicy::Instant,
            SyncPolicy::Periodic(Duration::from_secs(3600)),
            SyncPolicy::Manual,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("tasks.json");
            let mut store = JsonStorage::<u32>::new(&path).unwrap();
            store.sync_policy = policy.clone();
            store.push(1).await.unwrap();
            store.flush().unwrap();

            let worker = WorkerBuilder::new("policy-worker")
                .backend(store.clone())
                .build(task);
            worker.run().await.unwrap();

            let records: Vec<Value> = std::fs::read_to_string(&path)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(records.len(), 1, "{policy:?}");
            assert_eq!(
                records[0]["result"],
                serde_json::json!({"Ok": 2}),
                "{policy:?}"
            );
        }
    }

    #[tokio::test]
    async fn json_worker() {
        let mut json_store = JsonStorage::new_temp().unwrap();
        for i in 0..ITEMS {
            json_store.push(i).await.unwrap();
        }

        async fn task(task: u32, worker: WorkerContext) -> Result<(), BoxDynError> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if task == ITEMS - 1 {
                worker.stop().unwrap();
                Err("Worker stopped!")?;
            }
            Ok(())
        }

        let worker = WorkerBuilder::new("rango-tango-json")
            .backend(json_store)
            .on_event(|worker, ev| {
                println!("On Event = {ev:?} from = {}", worker.name());
            })
            .build(task);
        worker.run().await.unwrap();
    }

    #[tokio::test]
    async fn csv_worker() {
        #[derive(Debug, Serialize, Deserialize, Default)]
        struct Email {
            to: String,
            subject: String,
            index: u32,
        }

        let mut csv_store = CsvStorage::new_temp().unwrap();
        for i in 0..ITEMS {
            csv_store
                .push(Email {
                    subject: "Test".to_owned(),
                    to: "test".to_owned(),
                    index: i,
                })
                .await
                .unwrap();
        }

        async fn task(task: Email, worker: WorkerContext) -> Result<(), BoxDynError> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if task.index == ITEMS - 1 {
                worker.stop().unwrap();
                Err("Worker stopped!")?;
            }
            Ok(())
        }

        let worker = WorkerBuilder::new("rango-tango-csv")
            .backend(csv_store)
            .on_event(|worker, ev| {
                println!("On Event = {ev:?} from = {}", worker.name());
            })
            .build(task);
        worker.run().await.unwrap();
    }
}
