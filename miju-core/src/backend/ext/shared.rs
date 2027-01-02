use std::cell::Cell;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use crate::backend::ext::line::{Line, PATIENCE};
use crate::backend::turn::{
    Earlier, Handle, Operation, PassOn, Purpose, Report, Turns, clone_earlier, note_accepted,
    note_earlier,
};
use crate::backend::*;
use crate::task::Task;
use crate::worker::context::WorkerContext;
use dashmap::DashMap;
use futures_core::ready;
use futures_sink::Sink;
use futures_util::lock::{Mutex, MutexGuard};
use futures_util::task::{waker, waker_ref};
use futures_util::{SinkExt, StreamExt};
use tokio::runtime::{self, RuntimeFlavor};

/// How many tasks a handle keeps while the sink holds another handle's tasks.
const BATCH_LIMIT: usize = 1024;

/// Stands for all asynchronous operations that wait, beside the keys of handles.
const LINE: (usize, Operation) = (usize::MAX, Operation::BackendReady);

/// How often a thread unlocks shared backends before it frees the task it woke last.
const UNLOCKS: usize = 1024;

thread_local! {
    static UNLOCKED: Cell<usize> = const { Cell::new(0) };
    /// Has a second owner while an empty task waits for an idle thread.
    static EMPTY_TASK: Arc<()> = Arc::new(());
}

/// Every 1,024th time, lets other threads run the task that this thread woke last.
///
/// Tokio keeps that task in a slot of this thread, where no other thread can take it, and
/// runs it when the current task returns `Pending`. A task that always finds the backend
/// ready never does. Spawning another task moves the one in the slot to this thread's
/// queue, from which idle threads take tasks.
///
/// This spawns two. The second always finds one in the slot, and only a task that goes to
/// the queue wakes an idle thread. Without that, nobody might wait for timers and sockets
/// any more, because this thread did so before.
///
/// It cannot free tasks that yielded on this thread, because Tokio keeps those in a list
/// that it looks at only between two tasks.
fn free_woken_task() {
    let unlocked = UNLOCKED.try_with(|unlocked| {
        unlocked.set((unlocked.get() + 1) % UNLOCKS);
        unlocked.get()
    });
    if unlocked != Ok(0) {
        return;
    }
    let Ok(runtime) = runtime::Handle::try_current() else {
        return;
    };
    if runtime.runtime_flavor() != RuntimeFlavor::MultiThread {
        return;
    }
    let _ = EMPTY_TASK.try_with(|waiting| {
        // Otherwise no thread has been idle since the last time.
        if Arc::strong_count(waiting) == 1 {
            let waiting = waiting.clone();
            runtime.spawn(async move { drop(waiting) });
            runtime.spawn(async {});
        }
    });
}

#[derive(Debug)]
struct Inner<B> {
    backend: Mutex<B>,
    wakers: DashMap<(usize, Operation), Waker>,
    // Asynchronous operations that wait for the lock.
    line: Arc<Line>,
    turns: Turns,
    // One handle has seen the end of the input. Accessed under the backend lock.
    ended: AtomicBool,
}

impl<B> Inner<B> {
    /// Wakes those that wait for the lock, after an asynchronous `operation` or a poll.
    fn wake_all(&self, operation: bool) {
        let keys: Vec<_> = self.wakers.iter().map(|entry| *entry.key()).collect();
        // Consume the batch before callbacks can reenter and notify again.
        let wakers: Vec<_> = keys
            .into_iter()
            .filter_map(|key| self.wakers.remove(&key).map(|(_, waker)| waker))
            .collect();
        let next = operation.then(|| self.line.end());
        for waker in wakers.into_iter().chain(next.into_iter().flatten()) {
            waker.wake();
        }
    }

    /// Wakes the line after the next unlock.
    fn register_line(&self) {
        self.wakers.insert(LINE, waker(self.line.clone()));
    }

    /// Locks the backend for an asynchronous operation.
    fn lock(&self) -> Lock<'_, B> {
        Lock {
            inner: self,
            place: None,
        }
    }
}

/// Waits for the lock, and lets those go first that came too late for it before.
struct Lock<'a, B> {
    inner: &'a Inner<B>,
    /// Its place in the line, once it has to wait.
    place: Option<u64>,
}

impl<'a, B> Future for Lock<'a, B> {
    type Output = MutexGuard<'a, B>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let line = &this.inner.line;
        if line.gives_way(this.place) {
            // It must not sleep: the runtime could be idle, and a paused clock go on.
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        // An unlock may happen before the operation is in the line; check again.
        for waits in [false, true] {
            if waits {
                line.wait(&mut this.place, cx.waker());
                this.inner.register_line();
            }
            if let Some(guard) = this.inner.backend.try_lock() {
                if line.begin(this.place.take()) {
                    this.inner.register_line();
                }
                return Poll::Ready(guard);
            }
        }
        Poll::Pending
    }
}

impl<B> Drop for Lock<'_, B> {
    fn drop(&mut self) {
        if let Some(place) = self.place {
            self.inner.line.leave(place);
        }
    }
}

// Declare before the backend guard, initialize only after acquiring the lock. Nothing
// else wakes those that wait for the lock.
struct NotifyOnUnlock<'a, B> {
    inner: &'a Inner<B>,
    /// Whether an asynchronous operation held the lock, perhaps while it waited.
    operation: bool,
}

impl<'a, B> NotifyOnUnlock<'a, B> {
    fn new(inner: &'a Inner<B>) -> Self {
        inner.turns.relay.active.fetch_add(1, Ordering::AcqRel);
        Self {
            inner,
            operation: false,
        }
    }

    // Management operations poll the backend with their caller's waker, which a
    // backend that keeps one waker stores in place of the relay's. Registered
    // handles poll again once the operation ends, restoring the relay.
    fn management(inner: &'a Inner<B>) -> Self {
        let mut notify = Self::new(inner);
        notify.operation = true;
        inner.turns.relay.notified.swap(true, Ordering::AcqRel);
        notify
    }
}

impl<B> Drop for NotifyOnUnlock<'_, B> {
    fn drop(&mut self) {
        let relay = &self.inner.turns.relay;
        relay.active.fetch_sub(1, Ordering::AcqRel);
        self.inner.wake_all(self.operation);
        relay.notify();
        free_woken_task();
    }
}

/// Cloneable handles that share one backend behind an asynchronous mutex.
///
/// Each handle owns its codec clone and pending-send buffer. Sink `poll_flush`
/// and `poll_close` drain that buffer before delegating to the underlying
/// backend. `start_send` uses the buffer when another handle holds the backend,
/// has unflushed tasks in it, or has taken the capacity reported by `poll_ready`,
/// so a send that follows readiness is not rejected for lack of capacity.
///
/// # Results
///
/// Each handle gets the result of its own tasks. The backend reports one result
/// for everything since its last flush, so it holds the unflushed tasks of one
/// handle at a time, and handles write one after the other. A handle that needs
/// the backend first completes the flush of the handle before it, which finds its
/// result the next time it is used. An idle, cancelled, or dropped handle
/// therefore delays nobody.
///
/// Some backends have no room for another task until somebody flushes them. If a
/// backend does not get ready for 100 ms, a handle that waits for it therefore flushes
/// it. Its tasks may then be written in several parts, and `poll_ready` can return their
/// error. If that flush takes longer than a second, others send tasks before it ends, and
/// get its error as well. If the backend is full of tasks that a failed flush left there, the handle
/// waits until the backend can write them. It tries again after longer and longer times,
/// up to a minute, so it may notice that late.
///
/// While the backend holds another handle's tasks, `poll_ready` reports readiness
/// for up to 1,024 tasks, which stay in this handle until it flushes. With many
/// producers, one flush for several tasks, as in [`SinkExt::send_all`], is faster
/// than one flush for each.
///
/// Tasks that were only fed may not be visible to a worker yet, and are lost if
/// the handle is dropped. One task that feeds two handles must flush the second
/// before it waits for those tasks. If the backend completes a flush only once a
/// worker takes tasks, as a full bounded channel does, the worker must not run in
/// that same task.
///
/// # Polling
///
/// Because other handles still use that backend, `poll_close`
/// flushes it instead of closing it, and may wait for backpressure like `poll_flush`.
/// When the backend ends its input, every handle reports the end without polling
/// the backend for tasks again.
/// Each polling operation keeps its own waker, so backend and sink waits on the
/// same handle can progress independently. Re-polling one operation replaces only
/// its waker. Backend notifications wake registered handles through one shared relay;
/// releasing the mutex only wakes handles waiting to acquire that mutex.
/// Asynchronous operations such as [`FetchById::fetch_by_id`] also wake the
/// registered handles when they end, because the backend may have kept the
/// caller's waker instead of the relay's.
///
/// Each of these operations holds the backend until it ends, and the others follow in the
/// order in which they came. A task that runs one after another may take the backend
/// again before the next one, or a handle that was woken, can run. If an operation came
/// too late once, or a handle for a quarter of a millisecond, others let it go first the
/// next time, for about as long as it has waited, but at most for four milliseconds. An
/// operation can therefore be pending although nobody uses the backend. If the one that
/// goes first does not come, for example because a `select!` no longer polls it, others
/// wait less for it, or not at all, for some time. One whose thread always takes longer to
/// poll it again can still wait long.
///
/// A task that never waits, such as a worker with many tasks to handle, can keep others
/// that use the backend from running. On a multi-thread Tokio runtime, each time a thread
/// has used shared backends 1,024 times, an idle thread can therefore take the task that
/// this thread woke last. The others still have to wait until the busy task waits
///
/// - if no thread is idle, or the runtime or a [`LocalSet`](tokio::task::LocalSet) has
///   only one;
/// - if they yielded, by [`yield_now`](tokio::task::yield_now) or because Tokio made them,
///   for example after 128 messages from a channel that was never empty, and their thread
///   then runs the busy task.
///
/// Neither happens if every such task has a multi-thread runtime of its own. It needs a
/// second thread if a worker spawns its jobs there.
///
/// If the backend works for about 20 microseconds or more inside each poll, it is hardly
/// ever unused, and the others can wait for seconds or as long as the busy task does not
/// wait. Do such work outside of the poll, for example in
/// [`spawn_blocking`](tokio::task::spawn_blocking).
///
/// Calling [`BackendConfig::config`] panics. Middleware construction waits for
/// the backend lock. On a single-threaded runtime, that wait cannot finish while
/// another task is suspended in one of this type's asynchronous operations, such
/// as [`Update::update`], which hold the lock across awaits.
#[derive(Debug)]
pub struct Shared<B: WireFormatBackend> {
    inner: Arc<Inner<B>>,
    handle: Handle,
    codec: B::Codec,
    sink: VecDeque<Task<B::Compact>>,
    // Since when others have had the lock whenever this handle came for it.
    waits: Option<Instant>,
}

impl<B> Clone for Shared<B>
where
    B::Codec: Clone,
    B: WireFormatBackend,
{
    fn clone(&self) -> Self {
        let inner = self.inner.clone();
        Self {
            handle: inner.turns.handle(),
            inner,
            codec: self.codec.clone(),
            sink: Default::default(),
            waits: None,
        }
    }
}

impl<B: WireFormatBackend> Shared<B>
where
    B::Codec: Clone,
{
    /// Build a new Sharable backend
    pub fn new(backend: B) -> Self {
        let codec = backend.codec().clone();
        let turns = Turns::default();
        Self {
            handle: turns.handle(),
            inner: Inner {
                backend: Mutex::new(backend),
                wakers: Default::default(),
                line: Default::default(),
                turns,
                ended: AtomicBool::new(false),
            }
            .into(),
            codec,
            sink: VecDeque::new(),
            waits: None,
        }
    }
}

// Workers build middleware synchronously when they start, while another handle
// may hold the backend lock inside a poll. Park until it is released.
fn lock_blocking<B>(inner: &Inner<B>) -> MutexGuard<'_, B> {
    if let Some(guard) = inner.backend.try_lock() {
        return guard;
    }
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut lock = inner.lock();
    loop {
        if let Poll::Ready(guard) = Pin::new(&mut lock).poll(&mut cx) {
            return guard;
        }
        std::thread::park();
    }
}

impl<B: WireFormatBackend> Shared<B> {
    fn poll_sink<Err>(&mut self, operation: Operation, cx: &Context<'_>) -> Poll<Result<(), Err>>
    where
        B: Backend<Error = Err> + Sink<Task<B::Compact>, Error = Err> + Unpin,
        Err: std::error::Error + Send + Sync + 'static,
    {
        let mut meaning = PassOn::default();
        let turns = &self.inner.turns;
        let collected = turns.collect(&mut self.handle);
        collected.inspect_err(|_| meaning.note_with(&self.sink, false))?;
        let key = (self.handle.id(), operation);
        let _notify;
        let mut guard = ready!(Self::poll_lock(&self.inner, &mut self.waits, key, cx));
        _notify = NotifyOnUnlock::new(&self.inner);
        let sends = operation == Operation::SinkReady || !self.sink.is_empty();
        let purpose = if sends { Purpose::Send } else { Purpose::Flush };
        let result = turns.poll(&mut self.handle, operation, cx, |handle, cx| {
            if !ready!(turns.poll_turn(handle, purpose, |cx| guard.poll_flush_unpin(cx), cx))? {
                return Poll::Ready(Ok(()));
            }
            while !self.sink.is_empty() {
                ready!(turns.poll_room(handle, &mut *guard, cx))?;
                let task = self.sink.pop_front().unwrap();
                let send_id = task.send_id();
                turns
                    .send(handle, None, send_id, false, || {
                        guard.start_send_unpin(task)
                    })
                    // Whoever gets this error has sent that task before.
                    .inspect_err(|_| {
                        let mut earlier = clone_earlier();
                        match &mut earlier {
                            Earlier::Report(report) => {
                                if let Some(id) = send_id {
                                    report.doubt.push(id);
                                }
                                report.doubt_others = true;
                            }
                            Earlier::Unknown | Earlier::Unaffected(_) => {
                                earlier = Earlier::Report(Report {
                                    doubt: send_id.into_iter().collect(),
                                    doubt_others: true,
                                    ..Report::default()
                                });
                            }
                        }
                        note_earlier(earlier);
                    })?;
            }
            if operation == Operation::SinkReady {
                return turns.poll_room(handle, &mut *guard, cx);
            }
            note_earlier(Earlier::Unknown);
            let result = ready!(guard.poll_flush_unpin(cx));
            Poll::Ready(turns.finish(handle, result))
        });
        // Another layer may poll this one when it is sent a task.
        if matches!(result, Poll::Ready(Err(_))) {
            meaning.note_with(&self.sink, true);
        }
        result
    }

    fn register_waker(inner: &Inner<B>, key: (usize, Operation), cx: &Context<'_>) {
        let res = &inner.wakers;
        res.insert(key, cx.waker().clone());
    }

    fn poll_lock<'a>(
        inner: &'a Inner<B>,
        waits: &mut Option<Instant>,
        key: (usize, Operation),
        cx: &Context<'_>,
    ) -> Poll<MutexGuard<'a, B>> {
        let mut guard = inner.backend.try_lock();
        if guard.is_none() {
            Self::register_waker(inner, key, cx);
            // An unlock may have happened before registration; check again.
            guard = inner.backend.try_lock();
        }
        let Some(guard) = guard else {
            // Mostly it gets the lock soon, and nobody has to let it go first.
            let since = *waits.get_or_insert_with(Instant::now);
            if since.elapsed() >= PATIENCE {
                inner.line.came_late(key.0, since);
            }
            return Poll::Pending;
        };
        inner.wakers.remove(&key);
        if waits.take().is_some() {
            inner.line.came(key.0);
        }
        Poll::Ready(guard)
    }
}

impl<B> Backend for Shared<B>
where
    B: Backend + WireFormatBackend,
{
    type Task = B::Task;
    type Error = B::Error;

    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        let key = (self.handle.id(), Operation::BackendReady);
        let _notify;
        let mut guard = ready!(Self::poll_lock(&self.inner, &mut self.waits, key, cx));
        _notify = NotifyOnUnlock::new(&self.inner);
        self.inner.turns.relay.register(key, cx);
        let waker = waker_ref(&self.inner.turns.wakers.backend);
        guard.poll_ready(&mut Context::from_waker(&waker), worker)
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        let key = (self.handle.id(), Operation::BackendNext);
        let _notify;
        let mut guard = ready!(Self::poll_lock(&self.inner, &mut self.waits, key, cx));
        _notify = NotifyOnUnlock::new(&self.inner);
        if self.inner.ended.load(Ordering::Acquire) {
            return Poll::Ready(None);
        }
        self.inner.turns.relay.register(key, cx);
        let waker = waker_ref(&self.inner.turns.wakers.backend);
        let next = guard.poll_next(&mut Context::from_waker(&waker), worker);
        if matches!(next, Poll::Ready(None)) {
            // An ended backend must not be polled again and wakes nobody, so
            // handles still waiting for a task learn about the end here.
            self.inner.ended.store(true, Ordering::Release);
            self.inner.turns.relay.notified.swap(true, Ordering::AcqRel);
        }
        next
    }

    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        let key = (self.handle.id(), Operation::BackendClose);
        let _notify;
        let mut guard = ready!(Self::poll_lock(&self.inner, &mut self.waits, key, cx));
        _notify = NotifyOnUnlock::new(&self.inner);
        self.inner.turns.relay.register(key, cx);
        let waker = waker_ref(&self.inner.turns.wakers.backend);
        guard.poll_close(&mut Context::from_waker(&waker), worker)
    }
}

impl<B: WireFormatBackend> WireFormatBackend for Shared<B> {
    type Codec = B::Codec;

    type Compact = B::Compact;

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }
}

impl<B, Err> Sink<Task<B::Compact>> for Shared<B>
where
    B: Backend<Error = Err> + Sink<Task<B::Compact>, Error = Err> + Unpin,
    Err: std::error::Error + Send + Sync + 'static,
    B: WireFormatBackend,
    B::Codec: Unpin,
    B::Compact: Unpin,
{
    type Error = Err;
    fn start_send(self: Pin<&mut Self>, item: Task<B::Compact>) -> Result<(), Self::Error> {
        let (mut meaning, item) = (PassOn::default(), item);
        let this = self.get_mut();
        let turns = &this.inner.turns;
        let collected = turns.collect(&mut this.handle);
        collected.inspect_err(|_| meaning.note_with(&this.sink, false))?;
        let send_id = item.send_id();

        // A task must not overtake those in the buffer.
        if this.sink.is_empty() {
            let _notify;
            if let Some(mut guard) = this.inner.backend.try_lock() {
                _notify = NotifyOnUnlock::new(&this.inner);
                let collected = turns.collect(&mut this.handle);
                collected.inspect_err(|_| meaning.note_with(&this.sink, false))?;
                if turns.may_send(&this.handle, false) {
                    // Another handle may have used the capacity this handle was told about.
                    let waker = waker_ref(&turns.wakers.sink);
                    let mut cx = Context::from_waker(&waker);
                    note_earlier(Earlier::Unknown);
                    if let Poll::Ready(ready) = guard.poll_ready_unpin(&mut cx) {
                        if ready.is_err() {
                            meaning.note_with(&this.sink, true);
                        }
                        turns.answered();
                        ready?;
                        let result = turns.send(&mut this.handle, None, send_id, false, || {
                            guard.start_send_unpin(item)
                        });
                        match result {
                            Ok(sent) => {
                                let id = (!sent.tainted).then_some(send_id).flatten();
                                note_accepted(id, sent.already_stored);
                                return Ok(());
                            }
                            Err(err) => {
                                meaning.note_with(&this.sink, false);
                                return Err(err);
                            }
                        }
                    }
                }
            }
        }
        this.sink.push_back(item);
        note_accepted(send_id, false);
        Ok(())
    }
    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        let mut meaning = PassOn::default();
        let collected = this.inner.turns.collect(&mut this.handle);
        collected.inspect_err(|_| meaning.note_with(&this.sink, false))?;
        // Taking turns now would make every handle flush after a task or two. Keep
        // this handle's tasks together instead, and write them all in its turn.
        if this.sink.len() < BATCH_LIMIT && this.inner.turns.is_taken(&this.handle) {
            return Poll::Ready(Ok(()));
        }
        drop(meaning);
        this.poll_sink(Operation::SinkReady, cx)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_sink(Operation::SinkFlush, cx)
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // Closing the shared backend would end it for every other handle.
        self.get_mut().poll_sink(Operation::SinkClose, cx)
    }
}

// delegate_deref!(Shared<B>, inner);

impl<B> BackendConfig for Shared<B>
where
    B: BackendConfig + WireFormatBackend,
{
    type Id = B::Id;
    type Args = B::Args;
    type Kind = B::Kind;
    type Config = B::Config;
    type Layer = B::Layer;
    fn config(&self) -> &Self::Config {
        unreachable!("Dont call config on shared")
    }
    fn middleware(&mut self, worker: &mut WorkerContext) -> Self::Layer {
        let _notify;
        let mut backend = lock_blocking(&self.inner);
        _notify = NotifyOnUnlock::new(&self.inner);
        backend.middleware(worker)
    }
}

impl<B> FetchById for Shared<B>
where
    B: FetchById,
    B::Task: Send,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Send,
    B::Compact: Send,
{
    async fn fetch_by_id(
        &mut self,
        task_id: &crate::task::task_id::TaskId,
    ) -> Result<Option<B::Task>, Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.fetch_by_id(task_id).await
    }
}
impl<B> Update for Shared<B>
where
    B: Update + Send,
    B::Task: Send,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Send,
    B::Compact: Send,
{
    async fn update(&mut self, task: Self::Task) -> Result<(), Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.update(task).await
    }
}
impl<B> Reschedule for Shared<B>
where
    B: Reschedule,
    B::Task: Send,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Send,
    B::Compact: Send,
{
    async fn reschedule(
        &mut self,
        task: Self::Task,
        wait: std::time::Duration,
    ) -> Result<(), Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.reschedule(task, wait).await
    }
}
impl<B> Vacuum for Shared<B>
where
    B: Vacuum,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Send,
    B::Compact: Send,
{
    async fn vacuum(&mut self) -> Result<usize, Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.vacuum().await
    }
    async fn vacuum_before(&mut self, duration: Duration) -> Result<usize, Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.vacuum_before(duration).await
    }
}
impl<B> ResumeById for Shared<B>
where
    B: ResumeById,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Send,
    B::Compact: Send,
{
    async fn resume_by_id(&mut self, id: TaskId) -> Result<bool, Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.resume_by_id(id).await
    }
}
impl<B> ResumeAbandoned for Shared<B>
where
    B: ResumeAbandoned,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Send,
    B::Compact: Send,
{
    async fn resume_abandoned(&mut self) -> Result<usize, Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.resume_abandoned().await
    }
}
impl<B> RegisterWorker for Shared<B>
where
    B: RegisterWorker,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Send,
    B::Compact: Send,
{
    async fn register_worker(&mut self, worker_id: String) -> Result<(), Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.register_worker(worker_id).await
    }
}
impl<Output, B> WaitForCompletion<Output> for Shared<B>
where
    B: WaitForCompletion<Output> + Sync + 'static,
    Output: Send + 'static,
    B: Backend + WireFormatBackend + Send,
    B::Codec: Sync,
    B::Codec: Send,
    B::Compact: Send + Sync,
{
    type ResultStream =
        futures_core::stream::BoxStream<'static, Result<TaskResult<Output>, Self::Error>>;
    fn wait_for(&mut self, task_ids: impl IntoIterator<Item = TaskId>) -> Self::ResultStream {
        let inner = self.inner.clone();
        let task_ids: Vec<_> = task_ids.into_iter().collect();
        futures_util::stream::once(async move {
            let _notify;
            let mut backend = inner.lock().await;
            _notify = NotifyOnUnlock::new(&inner);
            backend.wait_for(task_ids)
        })
        .flatten()
        .boxed()
    }
    async fn check_status(
        &mut self,
        task_ids: impl IntoIterator<Item = TaskId> + Send,
    ) -> Result<Vec<TaskResult<Output>>, Self::Error> {
        let _notify;
        let mut backend = self.inner.lock().await;
        _notify = NotifyOnUnlock::management(&self.inner);
        backend.check_status(task_ids).await
    }
}

impl<B: WireFormatBackend> Drop for Shared<B> {
    fn drop(&mut self) {
        self.inner.turns.drop_handle(&self.handle);
        let wakers = Operation::ALL.map(|operation| {
            let key = (self.handle.id(), operation);
            self.inner.wakers.remove(&key).map(|(_, waker)| waker)
        });
        for waker in wakers.into_iter().flatten() {
            waker.wake();
        }
        if self.waits.is_some() {
            self.inner.line.came(self.handle.id());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::turn::{NotifyOnDrop, WakeRelay};
    use crate::backend::{
        codec::Codec,
        custom::{BackendBuilder, CustomBackend},
        dequeue::{VecDequeBackend, VecDequeError},
        ext::{BackendExt, with_codec::WithCodec},
    };
    use futures_channel::{mpsc, oneshot};
    use futures_util::stream::{self, Empty};
    use futures_util::task::{ArcWake, noop_waker_ref};
    use std::convert::Infallible;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;
    use std::time::Instant;

    #[derive(Clone)]
    struct IdentityCodec;
    impl Codec<u32> for IdentityCodec {
        type Compact = u32;
        type Error = Infallible;
        fn encode(&self, value: &u32) -> Result<u32, Infallible> {
            Ok(*value)
        }
        fn decode(&self, value: &u32) -> Result<u32, Infallible> {
            Ok(*value)
        }
    }

    #[test]
    fn contended_send_buffer_is_drained_by_readiness() {
        let mut shared = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            shared.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        let inner = shared.inner.clone();
        let guard = inner.backend.try_lock().unwrap();
        shared.start_send_unpin(Task::new(7)).unwrap();
        assert_eq!(shared.sink.len(), 1);
        drop(guard);
        assert!(matches!(
            shared.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert!(shared.sink.is_empty());
        let Poll::Ready(Some(Ok(task))) =
            shared.poll_next(&mut cx, &WorkerContext::new("shared-buffer"))
        else {
            panic!("missing buffered task")
        };
        assert_eq!(task.args, 7);
    }

    fn assert_contended_send_is_completed(close: bool) {
        let mut receiver = VecDequeBackend::<u32>::new();
        let mut shared = receiver.clone().with_codec(IdentityCodec).shared();
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            shared.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        let inner = shared.inner.clone();
        let guard = inner.backend.try_lock().unwrap();
        shared.start_send_unpin(Task::new(7)).unwrap();
        drop(guard);
        let completion = poll_completion(&mut shared, &mut cx, close);
        assert!(matches!(completion, Poll::Ready(Ok(()))));
        drop(shared);
        let worker = WorkerContext::new("shared-completion");
        let Poll::Ready(Some(Ok(task))) = receiver.poll_next(&mut cx, &worker) else {
            panic!("successfully completed send lost its buffered task")
        };
        assert_eq!(task.args, 7);
        assert!(receiver.poll_next(&mut cx, &worker).is_pending());
        assert!(matches!(
            receiver.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        receiver.start_send_unpin(Task::new(8)).unwrap();
        let Poll::Ready(Some(Ok(task))) = receiver.poll_next(&mut cx, &worker) else {
            panic!("the live receiver must accept a later task")
        };
        assert_eq!(task.args, 8);
    }

    #[test]
    fn contended_send_is_delivered_before_flush_completes() {
        assert_contended_send_is_completed(false);
    }

    #[test]
    fn contended_send_is_delivered_before_close_completes() {
        assert_contended_send_is_completed(true);
    }

    type ChannelBackend = WithCodec<
        CustomBackend<
            u32,
            Option<mpsc::Sender<Task<u32>>>,
            Empty<Result<Option<Task<u32>>, mpsc::SendError>>,
            mpsc::Sender<Task<u32>>,
        >,
        IdentityCodec,
    >;

    fn channel_backend() -> (Shared<ChannelBackend>, mpsc::Receiver<Task<u32>>) {
        let (sender, receiver) = mpsc::channel(0);
        let backend = BackendBuilder::new()
            .database(Some(sender))
            .fetcher(|_, _, _| stream::empty())
            .sink(|sender, _| sender.take().unwrap())
            .build()
            .unwrap()
            .with_codec(IdentityCodec)
            .shared();
        (backend, receiver)
    }

    fn poll_completion<S: Sink<Task<u32>> + Unpin>(
        sink: &mut S,
        cx: &mut Context<'_>,
        close: bool,
    ) -> Poll<Result<(), S::Error>> {
        if close {
            sink.poll_close_unpin(cx)
        } else {
            sink.poll_flush_unpin(cx)
        }
    }

    #[test]
    fn buffered_completion_respects_backpressure_and_preserves_order() {
        for close in [false, true] {
            let (mut shared, mut receiver) = channel_backend();
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(matches!(
                shared.poll_ready_unpin(&mut cx),
                Poll::Ready(Ok(()))
            ));
            let inner = shared.inner.clone();
            let mut guard = inner.backend.try_lock().unwrap();
            // Another sender fills the channel after this handle becomes ready.
            assert!(matches!(
                guard.poll_ready_unpin(&mut cx),
                Poll::Ready(Ok(()))
            ));
            guard.start_send_unpin(Task::new(1)).unwrap();
            shared.start_send_unpin(Task::new(7)).unwrap();
            drop(guard);

            assert!(poll_completion(&mut shared, &mut cx, close).is_pending());
            let Poll::Ready(Some(first)) = receiver.poll_next_unpin(&mut cx) else {
                panic!("missing first task")
            };
            assert_eq!(first.args, 1);

            // Closing a handle flushes the shared backend, so it waits like flushing.
            assert!(poll_completion(&mut shared, &mut cx, close).is_pending());
            let Poll::Ready(Some(second)) = receiver.poll_next_unpin(&mut cx) else {
                panic!("missing buffered task")
            };
            assert_eq!(second.args, 7);
            assert!(matches!(
                poll_completion(&mut shared, &mut cx, close),
                Poll::Ready(Ok(()))
            ));
            drop(shared);
            drop(inner);
            assert!(matches!(
                receiver.poll_next_unpin(&mut cx),
                Poll::Ready(None)
            ));
        }
    }

    #[test]
    fn buffered_completion_propagates_readiness_errors() {
        for close in [false, true] {
            let (mut shared, receiver) = channel_backend();
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(matches!(
                shared.poll_ready_unpin(&mut cx),
                Poll::Ready(Ok(()))
            ));
            let inner = shared.inner.clone();
            let guard = inner.backend.try_lock().unwrap();
            shared.start_send_unpin(Task::new(7)).unwrap();
            drop(guard);
            drop(receiver);
            assert!(matches!(
                poll_completion(&mut shared, &mut cx, close),
                Poll::Ready(Err(_))
            ));
        }
    }

    #[test]
    fn closing_one_handle_keeps_the_backend_open_for_other_handles() {
        let (mut closing, mut receiver) = channel_backend();
        let mut other = closing.clone();
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            closing.poll_close_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(
            other.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
        other.start_send_unpin(Task::new(9)).unwrap();
        let Poll::Ready(Some(task)) = receiver.poll_next_unpin(&mut cx) else {
            panic!("another handle's close ended the shared backend")
        };
        assert_eq!(task.args, 9);
    }

    #[test]
    fn middleware_waits_for_a_handle_holding_the_backend_lock() {
        let mut shared = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let inner = shared.inner.clone();
        let (held, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        // Stand in for another worker polling the backend while this one starts.
        let holder = std::thread::spawn(move || {
            let _notify;
            let _guard = inner.backend.try_lock().unwrap();
            _notify = NotifyOnUnlock::new(&inner);
            held.0.send(()).unwrap();
            release.1.recv().unwrap();
        });
        held.1.recv().unwrap();
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            release.0.send(()).unwrap();
        });

        let started = std::time::Instant::now();
        let _layer = shared.middleware(&mut WorkerContext::new("starting"));
        assert!(started.elapsed() >= std::time::Duration::from_millis(50));
        holder.join().unwrap();
        releaser.join().unwrap();
    }

    #[test]
    fn empty_completion_does_not_require_send_readiness() {
        for close in [false, true] {
            let (mut shared, receiver) = channel_backend();
            drop(receiver);
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(matches!(
                poll_completion(&mut shared, &mut cx, close),
                Poll::Ready(Ok(()))
            ));
        }
    }

    #[test]
    fn first_clone_has_an_independent_wait_registration() {
        let shared = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let clone = shared.clone();
        assert_ne!(shared.handle.id(), clone.handle.id());
        let cx = Context::from_waker(noop_waker_ref());
        Shared::register_waker(
            &shared.inner,
            (shared.handle.id(), Operation::SinkReady),
            &cx,
        );
        Shared::register_waker(&clone.inner, (clone.handle.id(), Operation::SinkReady), &cx);
        assert_eq!(shared.inner.wakers.len(), 2);
        drop(clone);
        assert!(
            shared
                .inner
                .wakers
                .contains_key(&(shared.handle.id(), Operation::SinkReady))
        );
    }

    #[test]
    fn backend_notification_wakes_live_handle_after_last_poller_drops() {
        let mut producer = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let mut first = producer.clone();
        let mut last = producer.clone();
        let (first_count, first_waker) = counter();
        let (last_count, last_waker) = counter();
        let worker = WorkerContext::new("shared-idle");
        assert!(
            Backend::poll_ready(&mut first, &mut Context::from_waker(&first_waker), &worker)
                .is_pending()
        );
        assert!(
            Backend::poll_ready(&mut last, &mut Context::from_waker(&last_waker), &worker)
                .is_pending()
        );
        assert_eq!(first_count.0.load(Ordering::SeqCst), 0);
        drop(last);
        last_count.0.store(0, Ordering::SeqCst);

        let mut quiet = Context::from_waker(noop_waker_ref());
        assert!(producer.poll_ready_unpin(&mut quiet).is_ready());
        producer.start_send_unpin(Task::new(7)).unwrap();
        assert!(producer.poll_flush_unpin(&mut quiet).is_ready());
        assert!(first_count.0.load(Ordering::SeqCst) > 0);
        assert_eq!(last_count.0.load(Ordering::SeqCst), 0);
        assert!(matches!(
            Backend::poll_ready(&mut first, &mut quiet, &worker),
            Poll::Ready(Ok(()))
        ));
        let Poll::Ready(Some(Ok(task))) = first.poll_next(&mut quiet, &worker) else {
            panic!("missing task after backend notification");
        };
        assert_eq!(task.args, 7);
    }

    #[test]
    fn backend_notifications_wake_all_handles_without_waking_on_plain_unlock() {
        let mut producer = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let mut first = producer.clone();
        let mut second = producer.clone();
        let (a, aw) = counter();
        let (b, bw) = counter();
        let worker = WorkerContext::new("shared-notification");
        assert!(
            Backend::poll_ready(&mut first, &mut Context::from_waker(&aw), &worker).is_pending()
        );
        assert!(
            Backend::poll_ready(&mut second, &mut Context::from_waker(&bw), &worker).is_pending()
        );
        let mut quiet = Context::from_waker(noop_waker_ref());
        assert!(producer.poll_flush_unpin(&mut quiet).is_ready());
        assert_eq!(a.0.load(Ordering::SeqCst), 0);
        assert_eq!(b.0.load(Ordering::SeqCst), 0);
        assert!(producer.poll_ready_unpin(&mut quiet).is_ready());
        producer.start_send_unpin(Task::new(7)).unwrap();
        assert_eq!(a.0.load(Ordering::SeqCst), 1);
        assert_eq!(b.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn dropping_backend_waiter_releases_its_waker_and_relay_has_no_backend_cycle() {
        let producer = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let mut waiter = producer.clone();
        let inner = Arc::downgrade(&producer.inner);
        let relay = Arc::downgrade(&producer.inner.turns.relay);
        let (count, waker) = counter();
        let weak = Arc::downgrade(&count);
        assert!(
            Backend::poll_ready(
                &mut waiter,
                &mut Context::from_waker(&waker),
                &WorkerContext::new("dropped-waiter")
            )
            .is_pending()
        );
        drop(waiter);
        drop(waker);
        drop(count);
        assert!(weak.upgrade().is_none());
        drop(producer);
        assert!(inner.upgrade().is_none());
        assert!(relay.upgrade().is_none());
    }

    #[test]
    fn backend_notification_can_reenter_a_producer_after_unlock() {
        struct ProduceOnWake {
            producer: std::sync::Mutex<Shared<WithCodec<VecDequeBackend<u32>, IdentityCodec>>>,
            calls: AtomicUsize,
        }
        impl std::task::Wake for ProduceOnWake {
            fn wake(self: Arc<Self>) {
                let mut producer = self.producer.lock().unwrap();
                let mut cx = Context::from_waker(noop_waker_ref());
                assert!(matches!(
                    producer.poll_ready_unpin(&mut cx),
                    Poll::Ready(Ok(()))
                ));
                producer.start_send_unpin(Task::new(9)).unwrap();
                assert!(producer.poll_flush_unpin(&mut cx).is_ready());
                self.calls.fetch_add(1, Ordering::SeqCst);
            }
        }
        let mut producer = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let mut receiver = producer.clone();
        let wake = Arc::new(ProduceOnWake {
            producer: std::sync::Mutex::new(producer.clone()),
            calls: AtomicUsize::new(0),
        });
        let waker = Waker::from(wake.clone());
        let worker = WorkerContext::new("reentrant-producer");
        assert!(
            Backend::poll_ready(&mut receiver, &mut Context::from_waker(&waker), &worker)
                .is_pending()
        );
        let mut quiet = Context::from_waker(noop_waker_ref());
        assert!(producer.poll_ready_unpin(&mut quiet).is_ready());
        producer.start_send_unpin(Task::new(7)).unwrap();
        assert_eq!(wake.calls.load(Ordering::SeqCst), 1);
        for expected in [7, 9] {
            assert!(Backend::poll_ready(&mut receiver, &mut quiet, &worker).is_ready());
            let Poll::Ready(Some(Ok(task))) = receiver.poll_next(&mut quiet, &worker) else {
                panic!("missing reentrant producer task");
            };
            assert_eq!(task.args, expected);
        }
    }

    // Races the relay's two sides without the lock-waiter wakeups between them, which
    // hide the reordering most of the time. A correct relay passes whatever the timing.
    #[test]
    fn notification_racing_with_the_last_unlock_is_not_lost() {
        const RACES: usize = 512;
        const ROUNDS: usize = 2_000;
        let relays: Vec<_> = (0..RACES).map(|_| Arc::<WakeRelay>::default()).collect();
        let mut lost = 0;
        let arrived = AtomicUsize::new(0);
        let meet = |meeting: usize| {
            arrived.fetch_add(1, Ordering::AcqRel);
            let mut spins = 0;
            while arrived.load(Ordering::Acquire) < 2 * meeting {
                spins += 1;
                if spins % 10_000 == 0 {
                    std::thread::yield_now();
                }
                std::hint::spin_loop();
            }
        };
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for round in 0..ROUNDS {
                    meet(2 * round + 1);
                    // The sides drift past each other at a different point each round.
                    (0..round * 7 % 97).for_each(|_| std::hint::spin_loop());
                    for relay in &relays {
                        relay.active.fetch_sub(1, Ordering::AcqRel);
                        relay.notify();
                    }
                    meet(2 * round + 2);
                }
            });
            for round in 0..ROUNDS {
                for relay in &relays {
                    relay.active.fetch_add(1, Ordering::AcqRel);
                }
                meet(2 * round + 1);
                (0..round * 3 % 89).for_each(|_| std::hint::spin_loop());
                for relay in &relays {
                    ArcWake::wake_by_ref(relay);
                }
                meet(2 * round + 2);
                // Whichever side came last has delivered the notification.
                lost += relays
                    .iter()
                    .filter(|relay| relay.notified.swap(false, Ordering::AcqRel))
                    .count();
            }
        });
        assert_eq!(lost, 0);
    }

    // As above for a handle that polls the sink: a notification that began before the
    // poll can also consume the wake-up that arrives during it.
    #[test]
    fn wake_up_during_a_sink_poll_is_not_lost() {
        const RACES: usize = 200_000;
        #[derive(Default)]
        struct Woken(AtomicBool);
        impl Wake for Woken {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Release);
            }
        }
        let turns = Turns::default();
        let mut handle = turns.handle();
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        // The race that has started, and how many of them the other side has finished.
        let (started, finished) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let stop = AtomicBool::new(false);
        // Few races fit into this time if there are fewer cores than threads.
        let end = Instant::now() + Duration::from_secs(2);
        let wait = |counter: &AtomicUsize, count: usize| {
            let mut spins = 0;
            while counter.load(Ordering::Acquire) < count && !stop.load(Ordering::Acquire) {
                spins += 1;
                if spins % 10_000 == 0 {
                    std::thread::yield_now();
                }
                std::hint::spin_loop();
            }
        };
        let mut lost = 0;
        std::thread::scope(|scope| {
            // Slows the relay's own accesses down, which widens the gaps between them.
            for _ in 0..2 {
                scope.spawn(|| {
                    while !stop.load(Ordering::Relaxed) {
                        turns.relay.active.fetch_add(0, Ordering::Relaxed);
                    }
                });
            }
            scope.spawn(|| {
                for race in 1..=RACES {
                    wait(&started, race);
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    (0..race % 17).for_each(|_| std::hint::spin_loop());
                    ArcWake::wake_by_ref(&turns.relay);
                    finished.store(race, Ordering::Release);
                }
            });
            for race in 1..=RACES {
                if Instant::now() > end {
                    break;
                }
                woken.0.store(false, Ordering::Release);
                started.store(race, Ordering::Release);
                (0..race % 13).for_each(|_| std::hint::spin_loop());
                {
                    let _notify = NotifyOnDrop::new(&turns.relay);
                    let cx = Context::from_waker(&waker);
                    let poll = turns.poll(&mut handle, Operation::SinkFlush, &cx, |_, cx| {
                        cx.waker().wake_by_ref();
                        (0..50).for_each(|_| std::hint::spin_loop());
                        Poll::<()>::Pending
                    });
                    lost += usize::from(poll.is_ready());
                }
                wait(&finished, race);
                // Both sides are done, so nothing else wakes this handle.
                lost += usize::from(!woken.0.load(Ordering::Acquire));
            }
            stop.store(true, Ordering::Release);
        });
        assert_eq!(lost, 0);
    }

    #[test]
    fn configuration_panics() {
        let shared = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        assert!(catch_unwind(AssertUnwindSafe(|| shared.config())).is_err());
    }

    // The queue is real. The one-shot stands in for a database lookup awaiting I/O.
    struct LookupBackend {
        queue: VecDequeBackend<u32>,
        lookup_complete: Option<oneshot::Receiver<()>>,
        on_wait_for: Option<Box<dyn FnMut() + Send + Sync>>,
        // Lookups wait on the queue's only waker, like a backend with one connection.
        lookup_takes_queue_waker: bool,
    }
    impl WireFormatBackend for LookupBackend {
        type Codec = IdentityCodec;
        type Compact = u32;
        fn codec(&self) -> &IdentityCodec {
            &IdentityCodec
        }
    }
    impl Backend for LookupBackend {
        type Task = Task<u32>;
        type Error = VecDequeError;
        fn poll_ready(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            Backend::poll_ready(&mut self.queue, cx, worker)
        }
        fn poll_next(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
            match Backend::poll_ready(&mut self.queue, cx, worker) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
                Poll::Ready(Ok(())) => self.queue.poll_next(cx, worker),
            }
        }
        fn poll_close(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            Backend::poll_close(&mut self.queue, cx, worker)
        }
    }
    impl Sink<Task<u32>> for LookupBackend {
        type Error = VecDequeError;
        fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.get_mut().queue.poll_ready_unpin(cx)
        }
        fn start_send(self: Pin<&mut Self>, item: Task<u32>) -> Result<(), Self::Error> {
            self.get_mut().queue.start_send_unpin(item)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.get_mut().queue.poll_flush_unpin(cx)
        }
        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.get_mut().queue.poll_close_unpin(cx)
        }
    }
    impl FetchById for LookupBackend {
        async fn fetch_by_id(&mut self, _: &TaskId) -> Result<Option<Task<u32>>, Self::Error> {
            self.gate().await?;
            Ok(None)
        }
    }

    impl LookupBackend {
        async fn gate(&mut self) -> Result<(), VecDequeError> {
            if self.lookup_takes_queue_waker {
                let worker = WorkerContext::new("lookup");
                std::future::poll_fn(|cx| {
                    let _ = Backend::poll_ready(&mut self.queue, cx, &worker);
                    Poll::Ready(())
                })
                .await;
            }
            self.lookup_complete
                .take()
                .unwrap()
                .await
                .map_err(|e| VecDequeError::PollError(Arc::new(e.into())))
        }
    }
    impl Update for LookupBackend {
        async fn update(&mut self, _: Task<u32>) -> Result<(), VecDequeError> {
            self.gate().await
        }
    }
    impl Reschedule for LookupBackend {
        async fn reschedule(
            &mut self,
            _: Task<u32>,
            _: std::time::Duration,
        ) -> Result<(), VecDequeError> {
            self.gate().await
        }
    }
    impl Vacuum for LookupBackend {
        async fn vacuum(&mut self) -> Result<usize, VecDequeError> {
            self.gate().await?;
            Ok(0)
        }
        async fn vacuum_before(&mut self, _: std::time::Duration) -> Result<usize, VecDequeError> {
            self.gate().await?;
            Ok(0)
        }
    }
    impl ResumeById for LookupBackend {
        async fn resume_by_id(&mut self, _: TaskId) -> Result<bool, VecDequeError> {
            self.gate().await?;
            Ok(false)
        }
    }
    impl ResumeAbandoned for LookupBackend {
        async fn resume_abandoned(&mut self) -> Result<usize, VecDequeError> {
            self.gate().await?;
            Ok(0)
        }
    }
    impl RegisterWorker for LookupBackend {
        async fn register_worker(&mut self, _: String) -> Result<(), VecDequeError> {
            self.gate().await
        }
    }
    impl WaitForCompletion<u32> for LookupBackend {
        type ResultStream = futures_util::stream::Empty<Result<TaskResult<u32>, VecDequeError>>;
        fn wait_for(&mut self, _: impl IntoIterator<Item = TaskId>) -> Self::ResultStream {
            if let Some(mut callback) = self.on_wait_for.take() {
                callback();
            }
            futures_util::stream::empty()
        }
        async fn check_status(
            &mut self,
            _: impl IntoIterator<Item = TaskId> + Send,
        ) -> Result<Vec<TaskResult<u32>>, VecDequeError> {
            self.gate().await?;
            Ok(vec![])
        }
    }
    fn management<'a>(
        s: &'a mut Shared<LookupBackend>,
        id: &'a TaskId,
        op: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), VecDequeError>> + 'a>> {
        Box::pin(async move {
            match op {
                "fetch_by_id" => s.fetch_by_id(id).await.map(|_| ()),
                "update" => s.update(Task::new(1)).await,
                "reschedule" => s.reschedule(Task::new(1), std::time::Duration::ZERO).await,
                "vacuum" => s.vacuum().await.map(|_| ()),
                "vacuum_before" => s.vacuum_before(std::time::Duration::ZERO).await.map(|_| ()),
                "resume_by_id" => s.resume_by_id(id.clone()).await.map(|_| ()),
                "resume_abandoned" => s.resume_abandoned().await.map(|_| ()),
                "register_worker" => s.register_worker("test".into()).await,
                "check_status" => s.check_status([id.clone()]).await.map(|_| ()),
                _ => unreachable!(),
            }
        })
    }
    #[derive(Default)]
    struct Counter(AtomicUsize);
    impl std::task::Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn counter() -> (Arc<Counter>, std::task::Waker) {
        let c = Arc::new(Counter::default());
        (c.clone(), std::task::Waker::from(c))
    }
    fn setup() -> (Shared<LookupBackend>, oneshot::Sender<()>) {
        let (tx, rx) = oneshot::channel();
        (
            Shared::new(LookupBackend {
                queue: VecDequeBackend::new(),
                lookup_complete: Some(rx),
                on_wait_for: None,
                lookup_takes_queue_waker: false,
            }),
            tx,
        )
    }
    fn sink_poll(
        s: &mut Shared<LookupBackend>,
        cx: &mut Context<'_>,
        op: &str,
    ) -> Poll<Result<(), VecDequeError>> {
        match op {
            "ready" => s.poll_ready_unpin(cx),
            "flush" => s.poll_flush_unpin(cx),
            _ => s.poll_close_unpin(cx),
        }
    }

    #[test]
    fn contended_operations_wake_after_management_releases_lock() {
        for outcome in ["success", "error", "cancel"] {
            for op in [
                "ready",
                "flush",
                "close",
                "worker_ready",
                "worker_next",
                "worker_close",
            ] {
                let (mut shared, tx) = setup();
                let mut manager = shared.clone();
                let (count, waker) = counter();
                let mut cx = Context::from_waker(&waker);
                let mut quiet = Context::from_waker(noop_waker_ref());
                let id = TaskId::from(1_u64);
                assert!(shared.poll_ready_unpin(&mut cx).is_ready());
                let mut lookup = Box::pin(manager.fetch_by_id(&id));
                assert!(lookup.as_mut().poll(&mut quiet).is_pending());
                shared.start_send_unpin(Task::new(7)).unwrap();
                let worker = WorkerContext::new("contended");
                let pending = match op {
                    "worker_ready" => {
                        Backend::poll_ready(&mut shared, &mut cx, &worker).is_pending()
                    }
                    "worker_next" => shared.poll_next(&mut cx, &worker).is_pending(),
                    "worker_close" => {
                        Backend::poll_close(&mut shared, &mut cx, &worker).is_pending()
                    }
                    _ => sink_poll(&mut shared, &mut cx, op).is_pending(),
                };
                assert!(pending);
                assert_eq!(count.0.load(Ordering::SeqCst), 0);
                match outcome {
                    "success" => {
                        tx.send(()).unwrap();
                        assert!(matches!(
                            lookup.as_mut().poll(&mut quiet),
                            Poll::Ready(Ok(None))
                        ));
                    }
                    "error" => {
                        drop(tx);
                        assert!(matches!(
                            lookup.as_mut().poll(&mut quiet),
                            Poll::Ready(Err(_))
                        ));
                    }
                    _ => {}
                }
                drop(lookup);
                assert!(count.0.load(Ordering::SeqCst) > 0, "{op}/{outcome}");
                assert!(shared.poll_flush_unpin(&mut cx).is_ready());
                let Poll::Ready(Some(Ok(task))) = shared.poll_next(&mut cx, &worker) else {
                    panic!("missing buffered task")
                };
                assert_eq!(task.args, 7);
            }
        }
    }

    #[test]
    fn every_management_operation_notifies_lock_waiters() {
        for method in [
            "fetch_by_id",
            "update",
            "reschedule",
            "vacuum",
            "vacuum_before",
            "resume_by_id",
            "resume_abandoned",
            "register_worker",
            "check_status",
        ] {
            for outcome in ["success", "error", "cancel"] {
                let (mut shared, tx) = setup();
                let mut manager = shared.clone();
                let id = TaskId::from(1_u64);
                let mut quiet = Context::from_waker(noop_waker_ref());
                let mut operation = management(&mut manager, &id, method);
                assert!(operation.as_mut().poll(&mut quiet).is_pending());
                let (count, waker) = counter();
                let mut cx = Context::from_waker(&waker);
                assert!(
                    shared
                        .poll_next(&mut cx, &WorkerContext::new("management"))
                        .is_pending()
                );
                match outcome {
                    "success" => {
                        tx.send(()).unwrap();
                        assert!(matches!(
                            operation.as_mut().poll(&mut quiet),
                            Poll::Ready(Ok(()))
                        ));
                    }
                    "error" => {
                        drop(tx);
                        assert!(matches!(
                            operation.as_mut().poll(&mut quiet),
                            Poll::Ready(Err(_))
                        ));
                    }
                    _ => {}
                }
                drop(operation);
                assert!(count.0.load(Ordering::SeqCst) > 0, "{method}/{outcome}");
            }
        }
    }

    #[test]
    fn cancelling_a_sink_operation_does_not_block_other_waiters() {
        for op in ["ready", "flush", "close"] {
            let (mut shared, tx) = setup();
            let mut manager = shared.clone();
            let mut active = shared.clone();
            let id = TaskId::from(1_u64);
            let mut quiet = Context::from_waker(noop_waker_ref());
            let mut lookup = Box::pin(manager.fetch_by_id(&id));
            assert!(lookup.as_mut().poll(&mut quiet).is_pending());
            let (cancelled_count, cancelled_waker) = counter();
            let mut cancelled = Box::pin(futures_util::future::poll_fn(|cx| {
                sink_poll(&mut shared, cx, op)
            }));
            assert!(
                cancelled
                    .as_mut()
                    .poll(&mut Context::from_waker(&cancelled_waker))
                    .is_pending()
            );
            drop(cancelled);
            let (count, waker) = counter();
            let mut result = shared.wait_for([id.clone()]);
            assert!(
                result
                    .poll_next_unpin(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            let (active_count, active_waker) = counter();
            assert!(
                active
                    .poll_flush_unpin(&mut Context::from_waker(&active_waker))
                    .is_pending()
            );
            tx.send(()).unwrap();
            assert!(lookup.as_mut().poll(&mut quiet).is_ready());
            drop(lookup);
            assert!(count.0.load(Ordering::SeqCst) > 0);
            assert!(active_count.0.load(Ordering::SeqCst) > 0);
            assert!(
                result
                    .poll_next_unpin(&mut Context::from_waker(&waker))
                    .is_ready()
            );
            assert!(
                active
                    .poll_flush_unpin(&mut Context::from_waker(&active_waker))
                    .is_ready()
            );
            assert!(shared.poll_ready_unpin(&mut quiet).is_ready());
            assert_eq!(Arc::strong_count(&cancelled_count), 2);
        }
    }

    #[test]
    fn cancelled_lock_acquisition_does_not_notify_before_unlock() {
        let (mut shared, tx) = setup();
        let mut holder = shared.clone();
        let mut manager = shared.clone();
        let id = TaskId::from(1_u64);
        let mut quiet = Context::from_waker(noop_waker_ref());
        let mut lookup = Box::pin(holder.fetch_by_id(&id));
        assert!(lookup.as_mut().poll(&mut quiet).is_pending());
        let (count, waker) = counter();
        assert!(
            shared
                .poll_flush_unpin(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let mut pending = Box::pin(manager.fetch_by_id(&id));
        assert!(pending.as_mut().poll(&mut quiet).is_pending());
        drop(pending);
        assert_eq!(count.0.load(Ordering::SeqCst), 0);
        tx.send(()).unwrap();
        assert!(lookup.as_mut().poll(&mut quiet).is_ready());
        drop(lookup);
        assert!(count.0.load(Ordering::SeqCst) > 0);
    }

    #[test]
    fn management_that_takes_the_backend_waker_does_not_strand_idle_handles() {
        let mut stranded = Vec::new();
        for method in [
            "fetch_by_id",
            "update",
            "reschedule",
            "vacuum",
            "vacuum_before",
            "resume_by_id",
            "resume_abandoned",
            "register_worker",
            "check_status",
        ] {
            for outcome in ["success", "cancel"] {
                let (mut consumer, tx) = setup();
                consumer
                    .inner
                    .backend
                    .try_lock()
                    .unwrap()
                    .lookup_takes_queue_waker = true;
                let mut manager = consumer.clone();
                let mut producer = consumer.clone();
                let worker = WorkerContext::new("idle");
                let (count, waker) = counter();
                let mut cx = Context::from_waker(&waker);
                assert!(consumer.poll_next(&mut cx, &worker).is_pending());

                let id = TaskId::from(1_u64);
                let mut quiet = Context::from_waker(noop_waker_ref());
                let mut operation = management(&mut manager, &id, method);
                assert!(operation.as_mut().poll(&mut quiet).is_pending());
                if outcome == "success" {
                    tx.send(()).unwrap();
                    assert!(operation.as_mut().poll(&mut quiet).is_ready());
                }
                drop(operation);
                // A woken worker polls again, which registers it with the backend again.
                if count.0.swap(0, Ordering::SeqCst) > 0 {
                    assert!(consumer.poll_next(&mut cx, &worker).is_pending());
                }

                assert!(producer.poll_ready_unpin(&mut quiet).is_ready());
                producer.start_send_unpin(Task::new(7)).unwrap();
                assert!(producer.poll_flush_unpin(&mut quiet).is_ready());
                if count.0.load(Ordering::SeqCst) == 0 {
                    stranded.push(format!("{method}/{outcome}"));
                }
            }
        }
        assert!(
            stranded.is_empty(),
            "idle handles missed a new task after: {stranded:?}"
        );
    }

    #[test]
    fn consumed_wait_registrations_do_not_keep_idle_workers_running() {
        let (mut first, tx) = setup();
        let _unused = first.clone();
        let mut second = first.clone();
        let mut manager = first.clone();
        let mut trigger = first.clone();
        let id = TaskId::from(1_u64);
        let mut quiet = Context::from_waker(noop_waker_ref());
        let mut lookup = Box::pin(manager.fetch_by_id(&id));
        assert!(lookup.as_mut().poll(&mut quiet).is_pending());
        let (a, aw) = counter();
        let (b, bw) = counter();
        let worker = WorkerContext::new("idle");
        assert!(
            first
                .poll_next(&mut Context::from_waker(&aw), &worker)
                .is_pending()
        );
        assert!(
            second
                .poll_next(&mut Context::from_waker(&bw), &worker)
                .is_pending()
        );
        tx.send(()).unwrap();
        assert!(lookup.as_mut().poll(&mut quiet).is_ready());
        drop(lookup);
        assert!(Backend::poll_close(&mut trigger, &mut quiet, &worker).is_ready());
        assert!(
            first
                .poll_next(&mut Context::from_waker(&aw), &worker)
                .is_pending()
        );
        assert!(
            second
                .poll_next(&mut Context::from_waker(&bw), &worker)
                .is_pending()
        );
        a.0.store(0, Ordering::SeqCst);
        b.0.store(0, Ordering::SeqCst);
        assert!(Backend::poll_close(&mut trigger, &mut quiet, &worker).is_ready());
        assert_eq!(a.0.load(Ordering::SeqCst), 0);
        assert_eq!(b.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn detached_wait_for_notifies_its_parent_handle() {
        let (mut shared, _tx) = setup();
        let inner = shared.inner.clone();
        let mut result = shared.wait_for([TaskId::from(1_u64)]);
        let parent = Arc::new(std::sync::Mutex::new(shared));
        let (count, waker) = counter();
        let callback_parent = parent.clone();
        let callback_waker = waker.clone();
        inner.backend.try_lock().unwrap().on_wait_for = Some(Box::new(move || {
            // Stream construction holds the backend lock while the parent is reused.
            assert!(
                callback_parent
                    .lock()
                    .unwrap()
                    .poll_flush_unpin(&mut Context::from_waker(&callback_waker))
                    .is_pending()
            );
        }));
        assert!(matches!(
            result.poll_next_unpin(&mut Context::from_waker(noop_waker_ref())),
            Poll::Ready(None)
        ));
        assert!(count.0.load(Ordering::SeqCst) > 0);
        assert!(
            parent
                .lock()
                .unwrap()
                .poll_flush_unpin(&mut Context::from_waker(&waker))
                .is_ready()
        );
    }

    struct LockCheckingWake<B> {
        inner: Arc<Inner<B>>,
        count: AtomicUsize,
    }

    impl<B: Send> std::task::Wake for LockCheckingWake<B> {
        fn wake(self: Arc<Self>) {
            assert!(
                self.inner.backend.try_lock().is_some(),
                "notified before unlocking"
            );
            // Reenter the registration table as well as the backend.
            self.inner
                .wakers
                .insert((usize::MAX, Operation::SinkReady), noop_waker_ref().clone());
            self.inner
                .wakers
                .remove(&(usize::MAX, Operation::SinkReady));
            self.count.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn notifications_follow_unlock_on_pending_errors_and_cancellation() {
        for outcome in ["success", "error", "cancel"] {
            let (mut shared, tx) = setup();
            let mut manager = shared.clone();
            let count = Arc::new(LockCheckingWake {
                inner: shared.inner.clone(),
                count: AtomicUsize::new(0),
            });
            let waker = Waker::from(count.clone());
            let id = TaskId::from(1_u64);
            let mut quiet = Context::from_waker(noop_waker_ref());
            let mut lookup = Box::pin(manager.fetch_by_id(&id));
            assert!(lookup.as_mut().poll(&mut quiet).is_pending());
            assert!(
                shared
                    .poll_flush_unpin(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            match outcome {
                "success" => {
                    tx.send(()).unwrap();
                    assert!(lookup.as_mut().poll(&mut quiet).is_ready());
                }
                "error" => {
                    drop(tx);
                    assert!(lookup.as_mut().poll(&mut quiet).is_ready());
                }
                _ => {}
            }
            drop(lookup);
            assert_eq!(count.count.load(Ordering::SeqCst), 1);
        }
        for fail in [false, true] {
            let (mut shared, receiver) = channel_backend();
            let mut waiting = shared.clone();
            let inner = shared.inner.clone();
            let count = Arc::new(LockCheckingWake {
                inner: inner.clone(),
                count: AtomicUsize::new(0),
            });
            let waker = Waker::from(count.clone());
            let mut quiet = Context::from_waker(noop_waker_ref());
            assert!(shared.poll_ready_unpin(&mut quiet).is_ready());
            shared.start_send_unpin(Task::new(1)).unwrap();
            let mut receiver = Some(receiver);
            if fail {
                receiver.take();
            }
            let guard = inner.backend.try_lock().unwrap();
            assert!(
                waiting
                    .poll_flush_unpin(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(guard);
            let result = shared.poll_ready_unpin(&mut quiet);
            if fail {
                assert!(matches!(result, Poll::Ready(Err(_))));
            } else {
                assert!(result.is_pending());
            }
            assert_eq!(count.count.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn waiters_update_clean_up_and_do_not_spin_while_locked() {
        let (mut shared, tx) = setup();
        let mut manager = shared.clone();
        let mut dropped = shared.clone();
        let (old_count, old_waker) = counter();
        let (count, waker) = counter();
        let id = TaskId::from(1_u64);
        let mut quiet = Context::from_waker(noop_waker_ref());
        let mut lookup = Box::pin(manager.fetch_by_id(&id));
        assert!(lookup.as_mut().poll(&mut quiet).is_pending());
        assert!(
            shared
                .poll_ready_unpin(&mut Context::from_waker(&old_waker))
                .is_pending()
        );
        assert!(
            shared
                .poll_ready_unpin(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(
            dropped
                .poll_ready_unpin(&mut Context::from_waker(&old_waker))
                .is_pending()
        );
        drop(dropped);
        old_count.0.store(0, Ordering::SeqCst);
        for _ in 0..3 {
            assert!(
                shared
                    .poll_flush_unpin(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        assert_eq!(count.0.load(Ordering::SeqCst), 0);
        tx.send(()).unwrap();
        assert!(lookup.as_mut().poll(&mut quiet).is_ready());
        drop(lookup);
        assert_eq!(old_count.0.load(Ordering::SeqCst), 0);
        assert!(count.0.load(Ordering::SeqCst) > 0);
        assert!(shared.inner.wakers.is_empty());
        assert_eq!(Arc::strong_count(&count), 2);
    }

    #[test]
    fn registering_against_a_concurrent_unlock_preserves_progress() {
        for _ in 0..200 {
            let (mut shared, tx) = setup();
            let mut manager = shared.clone();
            let id = TaskId::from(1_u64);
            let mut lookup = Box::pin(manager.fetch_by_id(&id));
            assert!(
                lookup
                    .as_mut()
                    .poll(&mut Context::from_waker(noop_waker_ref()))
                    .is_pending()
            );
            let (count, waker) = counter();
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let barrier = &barrier;
                let unlock = scope.spawn(move || {
                    barrier.wait();
                    tx.send(()).unwrap();
                    assert!(
                        lookup
                            .as_mut()
                            .poll(&mut Context::from_waker(noop_waker_ref()))
                            .is_ready()
                    );
                });
                barrier.wait();
                let result = shared.poll_flush_unpin(&mut Context::from_waker(&waker));
                unlock.join().unwrap();
                if result.is_pending() {
                    assert!(count.0.load(Ordering::SeqCst) > 0);
                    assert!(
                        shared
                            .poll_flush_unpin(&mut Context::from_waker(&waker))
                            .is_ready()
                    );
                }
            });
            assert!(shared.inner.wakers.is_empty());
        }
    }

    #[test]
    fn reentrant_notifications_do_not_recurse_through_the_remaining_batch() {
        struct Reenter {
            shared: std::sync::Mutex<Shared<WithCodec<VecDequeBackend<u32>, IdentityCodec>>>,
            depth: Arc<AtomicUsize>,
            maximum: Arc<AtomicUsize>,
        }
        impl std::task::Wake for Reenter {
            fn wake(self: Arc<Self>) {
                let depth = self.depth.fetch_add(1, Ordering::SeqCst) + 1;
                self.maximum.fetch_max(depth, Ordering::SeqCst);
                self.shared
                    .lock()
                    .unwrap()
                    .middleware(&mut WorkerContext::new("reentrant"));
                self.depth.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let mut trigger = VecDequeBackend::<u32>::new()
            .with_codec(IdentityCodec)
            .shared();
        let inner = trigger.inner.clone();
        let depth = Arc::new(AtomicUsize::new(0));
        let maximum = Arc::new(AtomicUsize::new(0));
        let guard = inner.backend.try_lock().unwrap();
        let mut waiters = Vec::new();
        for _ in 0..64 {
            let mut waiter = trigger.clone();
            let waker = Waker::from(Arc::new(Reenter {
                shared: std::sync::Mutex::new(trigger.clone()),
                depth: depth.clone(),
                maximum: maximum.clone(),
            }));
            assert!(
                waiter
                    .poll_flush_unpin(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            waiters.push(waiter);
        }
        drop(guard);
        trigger.middleware(&mut WorkerContext::new("trigger"));
        assert_eq!(maximum.load(Ordering::SeqCst), 1);
        assert!(inner.wakers.is_empty());
    }
}
