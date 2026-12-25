//! Worker context and task tracking.
//!
//! [`WorkerContext`] is responsible for managing
//! the execution lifecycle of a worker, tracking tasks, handling shutdown, and emitting
//! lifecycle events.
//!
//! ## Lifecycle
//! A `WorkerContext` goes through distinct phases of operation:
//!
//! - **Pending**: Created via [`WorkerContext::new`] and must be explicitly started.
//! - **Running**: Activated by calling [`WorkerContext::start`]. The worker becomes ready to accept and track tasks.
//! - **Paused**: Temporarily halted via [`WorkerContext::pause`]. New tasks are blocked from execution.
//! - **Resumed**: Brought back to `Running` using [`WorkerContext::resume`].
//! - **Stopped**: Finalized via [`WorkerContext::stop`]. The worker shuts down gracefully, allowing tracked tasks to complete.
//!
//! The worker runtime awaits shutdown completion internally. `WorkerContext`
//! is a control handle and does not implement `Future`.
//!
//! ## Task Management
//! Asynchronous tasks can be tracked which ensures:
//! - Task count is incremented before execution and decremented on completion
//! - Tracked tasks are drained after shutdown has been requested
//!
//! Use [`task_count`](WorkerContext::task_count) and [`has_pending_tasks`](WorkerContext::has_pending_tasks) to inspect
//! ongoing task state.
//!
//! ## Shutdown Semantics
//! The worker is considered shutting down if:
//! - `stop()` has been called
//! - A shutdown signal (if configured) has been triggered
//!
//! Once shutdown begins, no new tasks should be accepted. Internally, a stored [`Waker`] is
//! used to drive progress toward shutdown completion.
//!
//! ## Event Handling
//! Worker lifecycle events (e.g., `Start`, `Stop`) are emitted automatically
//! and custom ones can be emitted using [`WorkerContext::emit`].
//!
//! ## Request Integration
//! `WorkerContext` implements [`FromRequest`] so it can be extracted automatically in request
//! handlers when using a compatible framework or service layer.
//!
//! ## Types
//! - [`WorkerContext`] — shared state container for a worker
use std::{
    fmt::{self},
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Waker},
    time::{Duration, Instant},
};

use futures_util::task::AtomicWaker;

#[cfg(feature = "task-context")]
use crate::task::{
    context::{TaskContext, TaskStateError},
    task_id::TaskId,
};

use crate::{
    error::{WorkerError, WorkerStateError},
    monitor::shutdown::Shutdown,
    task::from_request::FromRequest,
    task::{ExecutionContext, Task, data::MissingDataError},
    worker::{
        event::{Event, EventListener, RawEventListener},
        lifecycle::TaskLifecycleError,
        state::{InnerWorkerState, WorkerState},
    },
};

/// Utility for managing a worker's context
///
/// A worker context is created for each worker thread and is responsible for managing
/// the worker's state, task tracking, and event handling.
///
///  **Tip**: All fields are wrapped inside [`Arc`] so it should be cheap to clone
#[derive(Clone)]
pub struct WorkerContext {
    pub(crate) name: Arc<RwLock<String>>,
    /// The waker used to wake the worker when tasks complete or shutdown is triggered.
    waker: Arc<Mutex<Option<Waker>>>,
    pub(super) readiness_waiters: Arc<Mutex<Vec<Arc<AtomicWaker>>>>,
    state: Arc<WorkerState>,
    pub(crate) shutdown: Option<Shutdown>,
    event_handler: EventListener,
    /// The running worker's listener, for clones taken before it was added.
    /// The worker's own clones keep it alive, so a listener that captures a
    /// context does not keep itself alive.
    running_listener: Arc<RwLock<Weak<RawEventListener>>>,
    pub(super) is_ready: Arc<AtomicBool>,
    // Persisted's event receiver must run while already-dispatched sends drain.
    pub(crate) backend_maintenance: Arc<AtomicBool>,
    // How often this worker was asked to look for tasks. Clones share the counter, so
    // it also tells the workers of a shared backend apart.
    pub(crate) poll_requests: Arc<AtomicUsize>,
    service: Arc<String>,
    #[cfg(feature = "task-context")]
    tasks: Arc<dashmap::DashMap<TaskId, TaskContext>>,

    #[cfg(not(feature = "task-context"))]
    tasks: Arc<AtomicUsize>,

    /// Cancels this run's tasks, which have no context of their own.
    #[cfg(not(feature = "task-context"))]
    killed: Arc<Mutex<Shutdown>>,

    instant: Instant,
    restarts: Arc<AtomicUsize>,
}

impl fmt::Debug for WorkerContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerContext")
            .field("shutdown", &["Shutdown handle"])
            .field("task_count", &self.task_count())
            .field("state", &self.state.load(Ordering::SeqCst))
            .field("service", &self.service)
            .field("is_ready", &self.is_ready)
            .field("tasks", &"[..]")
            .field("elapsed", &self.instant.elapsed())
            .field("restarts", &self.restarts)
            .finish()
    }
}

impl WorkerContext {
    /// Create a new worker context
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self {
            name: Arc::new(RwLock::new(name.to_owned())),
            service: "Unspecified".to_owned().into(),
            waker: Default::default(),
            readiness_waiters: Default::default(),
            state: Default::default(),
            shutdown: Default::default(),
            event_handler: Arc::new(Box::new(|_, _| {
                // noop
            })),
            running_listener: Arc::new(RwLock::new(Weak::new())),
            is_ready: Default::default(),
            backend_maintenance: Default::default(),
            poll_requests: Default::default(),
            tasks: Default::default(),
            #[cfg(not(feature = "task-context"))]
            killed: Default::default(),
            instant: Instant::now(),
            restarts: Default::default(),
        }
    }

    /// Get a snapshot of the current worker name.
    ///
    /// A monitor's restart factory may change the name. All cloned contexts
    /// observe the new name on their next call; previously returned strings stay
    /// unchanged.
    #[must_use]
    pub fn name(&self) -> String {
        self.name.read().unwrap().clone()
    }

    /// Start running the worker
    pub fn start(&mut self) -> Result<(), WorkerError> {
        if !self
            .state
            .transition(InnerWorkerState::Pending, InnerWorkerState::Running)
        {
            return Err(WorkerError::StateError(WorkerStateError::AlreadyStarted));
        }
        self.is_ready.store(false, Ordering::SeqCst);
        info!("Worker {} started", self.name());
        self.wake();
        Ok(())
    }

    /// Restart running the worker
    pub(crate) fn restart(&self) -> Result<(), WorkerError> {
        self.state
            .store(InnerWorkerState::Pending, Ordering::SeqCst);
        self.is_ready.store(false, Ordering::SeqCst);
        #[cfg(feature = "task-context")]
        self.cleanup()
            .map_err(|e| WorkerError::StateError(WorkerStateError::InvalidState(e.to_string())))?;
        #[cfg(not(feature = "task-context"))]
        {
            *self.killed.lock().unwrap() = Shutdown::new();
        }
        self.restarts.fetch_add(1, Ordering::SeqCst);
        info!("Worker {} restarted", self.name());
        self.wake();
        Ok(())
    }

    /// Pauses a worker, preventing any new jobs from being polled
    pub fn pause(&self) -> Result<(), WorkerError> {
        if !self
            .state
            .transition(InnerWorkerState::Running, InnerWorkerState::Paused)
        {
            return Err(WorkerError::StateError(WorkerStateError::NotRunning));
        }
        info!("Worker {} paused", self.name());
        Ok(())
    }

    /// Resume a worker that is paused
    pub fn resume(&self) -> Result<(), WorkerError> {
        if !self.is_paused() {
            return Err(WorkerError::StateError(WorkerStateError::NotPaused));
        }
        if self.is_shutting_down() {
            return Err(WorkerError::StateError(WorkerStateError::ShuttingDown));
        }
        // A stop that lands after the checks has already left Paused.
        if !self
            .state
            .transition(InnerWorkerState::Paused, InnerWorkerState::Running)
        {
            return Err(WorkerError::StateError(WorkerStateError::NotPaused));
        }
        self.wake();
        info!("Worker {} resumed", self.name());
        Ok(())
    }

    /// Calling this function triggers shutting down the worker while waiting for any tasks to complete
    ///
    /// Repeated calls preserve stopped/terminated state and emit no additional Stop event.
    pub fn stop(&self) -> Result<(), WorkerError> {
        if !self.state.request_stop()? {
            return Ok(());
        }
        self.wake();
        self.emit_ref(&Event::Stop);
        info!("Worker {} stopped", self.name());
        Ok(())
    }

    /// Checks if the worker is ready to consume new tasks
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.is_running() && !self.is_shutting_down() && self.is_ready.load(Ordering::SeqCst)
    }

    /// Get the `type_name` of the service used
    ///
    /// ## Example
    /// ```ignore
    /// async fn send_email(email: Email) {}
    ///
    /// // Might be something like:
    /// TaskFn<send_email, Email, ()>>
    /// ```
    #[must_use]
    pub fn get_service(&self) -> &str {
        self.service.as_ref()
    }

    pub(crate) fn bind_service<T>(&mut self) {
        let service = std::any::type_name::<T>();

        const RULES: &[(&str, &str, &str)] = &[
            (
                "Retry<",
                "Trace<",
                "`retries()` must be before `enable_tracing()`; traces produced will provide invalid attempt information",
            ),
            (
                "Retry<",
                "PrometheusService<",
                "`retries()` must be before `prometheus()`; metrics inside retries will be invalid",
            ),
            (
                "Retry<",
                "Timeout<",
                "`retries()` must be before `timeout()`; timeouts will be applied to the total retry process",
            ),
            (
                "Timeout<",
                "Trace<",
                "`timeout()` should be before `enable_tracing()`; otherwise timeout failures may not be reflected correctly in traces",
            ),
            (
                "Timeout<",
                "PrometheusService<",
                "`timeout()` should be before `prometheus()`; otherwise timeout failures may not be reflected correctly in metrics",
            ),
            (
                "ConcurrencyLimit<",
                "Retry<",
                "`concurrency()` should generally be before `retries()`; otherwise each retry may consume a separate concurrency slot",
            ),
            (
                "ConcurrencyLimit<",
                "Timeout<",
                "`concurrency()` should generally be before `timeout()`; otherwise queued requests may consume timeout duration",
            ),
            (
                "RateLimit<",
                "Retry<",
                "`rate_limit()` should generally be before `retries()`; otherwise retries may consume rate-limit capacity",
            ),
            (
                "LoadShed<",
                "Retry<",
                "`load_shed()` should generally be before `retries()`; otherwise retries may repeatedly encounter load-shed failures",
            ),
            (
                "Retry<",
                "CatchPanicService<",
                "`catch_panic()` should generally be after `retries()` if panics are intended to participate in retry handling",
            ),
        ];

        for &(outer, inner, _message) in RULES {
            if let (Some(a), Some(b)) = (service.find(outer), service.find(inner)) {
                if a > b {
                    warn!("{_message}");
                }
            }
        }

        *Arc::make_mut(&mut self.service) = service.to_owned();
    }

    /// Checks whether the worker is running
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.state.load(Ordering::SeqCst) == InnerWorkerState::Running
    }

    /// Checks whether the worker is pending
    #[must_use]
    pub fn is_pending(&self) -> bool {
        self.state.load(Ordering::SeqCst) == InnerWorkerState::Pending
    }

    /// Checks whether the worker is paused
    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.state.load(Ordering::SeqCst) == InnerWorkerState::Paused
    }

    /// Checks whether the worker has been stopped
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.state.load(Ordering::SeqCst) == InnerWorkerState::Stopped || self.is_terminated()
    }

    /// Checks whether the worker is terminated
    ///
    /// Termination includes fail-fast teardown and does not imply successful
    /// task completion or backend cleanup.
    #[must_use]
    pub fn is_terminated(&self) -> bool {
        self.state.load(Ordering::SeqCst) == InnerWorkerState::Terminated
    }

    pub(super) fn mark_terminated(&self) {
        if !self.is_terminated() {
            self.state
                .store(InnerWorkerState::Terminated, Ordering::SeqCst);
            self.is_ready.store(false, Ordering::SeqCst);
            self.wake();
        }
    }

    /// Checks the current futures in the worker domain
    /// This counts tasks registered by the lifecycle service.
    #[must_use]
    pub fn task_count(&self) -> usize {
        #[cfg(feature = "task-context")]
        {
            self.tasks.len()
        }

        #[cfg(not(feature = "task-context"))]
        self.tasks.load(Ordering::SeqCst)
    }

    /// Checks whether the worker has pending tasks
    #[must_use]
    pub fn has_pending_tasks(&self) -> bool {
        self.task_count() > 0
    }

    /// Is the shutdown token called
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.is_stopped() || self.shutdown.as_ref().is_some_and(|s| s.is_shutting_down())
    }

    /// Get the current worker state
    #[must_use]
    pub fn state(&self) -> &str {
        self.state.as_str()
    }

    /// Emits an event to the worker's event handler
    pub(crate) fn emit_event(&self, event: &Event) {
        self.emit_ref(event);
    }

    /// Emits a [`Event::Custom`] to the worker's event handler
    pub fn emit<T: Send + Sync + 'static>(&self, data: T) {
        self.emit_ref(&Event::custom(data));
    }

    fn emit_ref(&self, event: &Event) {
        let running = self.running_listener.read().unwrap().upgrade();
        let handler = running.as_ref().unwrap_or(&self.event_handler);
        handler(self, event);
    }

    /// Calls a method to signify a heartbeat with the worker
    pub fn heartbeat(&self, cx: &mut Context<'_>) {
        self.register_waker(cx);
        self.emit_ref(&Event::HeartBeat);
        // Mark the worker as ready/alive.
        self.is_ready.store(true, Ordering::SeqCst);
    }

    /// Wraps the event listener with a new function
    pub(crate) fn add_listener<F: Fn(&Self, &Event) + Send + Sync + 'static>(&mut self, f: F) {
        let cur = self.event_handler.clone();
        let new: RawEventListener = Box::new(move |ctx, ev| {
            f(ctx, ev);
            cur(ctx, ev);
        });
        self.event_handler = Arc::new(new);
    }

    /// Delivers events emitted through any clone of this context to this clone's
    /// listener, replacing the listener of an earlier run.
    pub(super) fn publish_listener(&self) {
        *self.running_listener.write().unwrap() = Arc::downgrade(&self.event_handler);
    }

    /// Register the current waker for the worker
    ///
    /// This is used to wake the worker when tasks complete or shutdown is triggered.
    pub(crate) fn register_waker(&self, cx: &Context<'_>) {
        if let Some(shutdown) = &self.shutdown {
            let _ = shutdown.poll_shutdown(cx);
        }
        if let Ok(mut guard) = self.waker.lock() {
            if guard
                .as_ref()
                .is_none_or(|stored| !stored.will_wake(cx.waker()))
            {
                *guard = Some(cx.waker().clone());
            }
        }
    }

    /// Asks for a fetch that starts after this call, even if one is running already.
    pub(crate) fn request_poll(&self) {
        self.poll_requests.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn wake(&self) {
        let waker = self.waker.lock().ok().and_then(|waker| waker.clone());
        if let Some(waker) = waker {
            waker.wake();
        }
        // A queued retry has its own waker; waking only the worker cannot re-poll it.
        let waiters = self.readiness_waiters.lock().unwrap().clone();
        // Consume the batch before callbacks can reenter worker controls.
        let wakers: Vec<_> = waiters.iter().filter_map(|waiter| waiter.take()).collect();
        for waker in wakers {
            waker.wake();
        }
    }

    /// Register the [`ExecutionContext`] to get the [`TaskContext`]
    #[cfg(feature = "task-context")]
    pub(super) fn register_task(
        &self,
        ctx: &Arc<ExecutionContext>,
    ) -> Result<TaskContext, TaskLifecycleError> {
        let id = ctx.task_id().ok_or(TaskLifecycleError::MissingTaskId)?;
        match self.tasks.entry(id.clone()) {
            dashmap::Entry::Occupied(_) => Err(TaskLifecycleError::Duplicate),
            dashmap::Entry::Vacant(entry) => Ok(entry.insert(TaskContext::new(ctx)).clone()),
        }
    }

    #[cfg(not(feature = "task-context"))]
    pub(super) fn register_task(
        &self,
        _: &Arc<ExecutionContext>,
    ) -> Result<(), TaskLifecycleError> {
        self.tasks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// The signal that [`kill`](Self::kill) sends to the current run's tasks.
    #[cfg(not(feature = "task-context"))]
    pub(super) fn kill_signal(&self) -> Shutdown {
        self.killed.lock().unwrap().clone()
    }

    /// Cancel a specific task execution, if it is still tracked by this worker.
    #[cfg(feature = "task-context")]
    pub fn cancel_task(&self, context: &TaskContext) -> Result<(), TaskStateError> {
        if let Some(token) = &self
            .tasks
            .get(&context.id)
            .filter(|token| token.same_execution(context))
        {
            token.cancel()
        } else {
            Err(TaskStateError::TaskNotFound)
        }
    }

    /// Remove the token once the task completes, to avoid unbounded growth.
    #[cfg(feature = "task-context")]
    pub(super) fn remove_task(&self, ctx: &TaskContext) -> Result<(), TaskStateError> {
        self.tasks
            .remove(&ctx.id)
            .ok_or(TaskStateError::TaskNotFound)?;
        Ok(())
    }

    /// Remove the token once the task completes, to avoid unbounded growth.
    #[cfg(not(feature = "task-context"))]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Keep the same borrowed token contract with and without task-context"
    )]
    pub(super) fn remove_task(&self, _: &()) -> Result<(), WorkerError> {
        self.tasks.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }

    /// Extracts the [`TaskContext`] from the [`WorkerContext`]
    #[cfg(feature = "task-context")]
    pub(crate) fn get_task_context(
        &self,
        ctx: &Arc<ExecutionContext>,
    ) -> Result<TaskContext, TaskStateError> {
        let task_id = ctx.task_id().ok_or(TaskStateError::TaskNotFound)?;
        self.find_task(task_id).ok_or(TaskStateError::TaskNotFound)
    }

    #[cfg(feature = "task-context")]
    fn find_task(&self, id: &TaskId) -> Option<TaskContext> {
        self.tasks.get(id).map(|token| token.clone())
    }

    /// Get the task context for a task attached to a worker
    ///
    /// Finds the running task whose ID is written exactly as `task_id`. When a
    /// string ID and another kind of ID share that text, such as the string
    /// `"42"` and the integer 42, the other kind is returned while it is running.
    #[cfg(feature = "task-context")]
    pub fn get_task(&self, task_id: &str) -> Result<TaskContext, TaskStateError> {
        task_id
            .parse::<TaskId>()
            .ok()
            // Parsing accepts other spellings, such as "042" for 42.
            .filter(|id| id.to_string() == task_id)
            .and_then(|id| self.find_task(&id))
            .or_else(|| self.find_task(&TaskId::from_string(task_id)))
            .ok_or(TaskStateError::TaskNotFound)
    }

    /// Remove any completed tasks
    #[cfg(feature = "task-context")]
    pub fn cleanup(&self) -> Result<(), TaskStateError> {
        let tasks = &self.tasks;
        tasks.retain(|_, token| !(token.is_completed() && token.is_empty()));
        Ok(())
    }

    /// Get the context of each running task
    #[cfg(feature = "task-context")]
    pub fn tasks(&self) -> Result<Vec<TaskContext>, TaskStateError> {
        let tasks = &self.tasks;
        Ok(tasks.iter().map(|s| s.value().clone()).collect())
    }

    /// Returns the amount of time elapsed since this worker started.
    #[must_use]
    pub fn elapsed(&self) -> Duration {
        self.instant.elapsed()
    }

    /// Returns the number of times the worker has been restated:
    ///
    /// See also [`Monitor::should_restart`]
    ///
    /// [`Monitor::should_restart`]: crate::monitor::Monitor::should_restart
    #[must_use]
    pub fn restarts(&self) -> usize {
        self.restarts.load(Ordering::SeqCst)
    }

    /// This forces a shutting down worker to exit by cancelling its running tasks.
    /// Tasks that are already cancelled or complete do not prevent cancelling the remaining tasks.
    pub fn kill(&mut self) -> Result<(), WorkerError> {
        if !self.is_shutting_down() {
            return Err(WorkerError::StateError(WorkerStateError::InvalidState(
                "Worker is not shutting down".to_owned(),
            )));
        }
        #[cfg(feature = "task-context")]
        if self.task_count() != 0 {
            for task in self.tasks().map_err(|e| {
                WorkerError::StateError(WorkerStateError::InvalidState(e.to_string()))
            })? {
                match task.cancel() {
                    Ok(()) | Err(TaskStateError::AlreadyExecuted(_)) => {}
                    Err(error) => {
                        return Err(WorkerError::StateError(WorkerStateError::InvalidState(
                            error.to_string(),
                        )));
                    }
                }
            }
        }
        #[cfg(not(feature = "task-context"))]
        self.kill_signal().start_shutdown();
        self.state
            .store(InnerWorkerState::Terminated, Ordering::SeqCst);
        self.wake();
        Ok(())
    }
}

impl From<&str> for WorkerContext {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

impl From<String> for WorkerContext {
    fn from(name: String) -> Self {
        Self::new(&name)
    }
}

impl From<&Self> for WorkerContext {
    fn from(context: &Self) -> Self {
        context.clone()
    }
}

impl<Args: Sync> FromRequest<Task<Args>> for WorkerContext {
    type Error = MissingDataError;
    async fn from_request(task: &Task<Args>) -> Result<Self, Self::Error> {
        task.data().get_checked().cloned()
    }
}

impl Drop for WorkerContext {
    fn drop(&mut self) {
        if Arc::strong_count(&self.state) > 1 {
            // There are still other references to this context, so we shouldn't log a warning.
            return;
        }
        if self.is_running() && self.has_pending_tasks() {
            error!(
                "Worker '{}' is being dropped while running with `{}` tasks. Consider calling stop() before dropping.",
                self.name(),
                self.task_count()
            );
        }
    }
}

#[cfg(test)]
mod tests {

    use futures_util::FutureExt;

    use crate::{
        backend::memory::MemoryStorage, error::BoxDynError, worker::builder::WorkerBuilder,
    };
    use std::time::Duration;

    use super::*;

    #[cfg(feature = "task-context")]
    #[test]
    fn kill_waker_can_reenter_worker_controls_after_termination() {
        use std::{sync::atomic::AtomicBool, task::Wake};

        struct Reenter {
            worker: WorkerContext,
            fired: AtomicBool,
        }

        impl Wake for Reenter {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                if self.worker.is_terminated() && !self.fired.swap(true, Ordering::SeqCst) {
                    assert!(
                        self.worker.waker.try_lock().is_ok(),
                        "worker callback retained the waker mutex"
                    );
                    self.worker.clone().kill().unwrap();
                }
            }
        }

        let mut worker = WorkerContext::new("reentrant-kill");
        worker.start().unwrap();
        let task = crate::task::builder::TaskBuilder::new(7_u32)
            .task_id(crate::task::task_id::TaskId::from_string("tracked"))
            .build();
        let token = worker.register_task(task.ctx()).unwrap();
        let wake = Arc::new(Reenter {
            worker: worker.clone(),
            fired: AtomicBool::new(false),
        });
        let waker = Waker::from(wake.clone());
        worker.register_waker(&Context::from_waker(&waker));
        worker.stop().unwrap();
        worker.kill().unwrap();
        assert!(wake.fired.load(Ordering::SeqCst));
        assert!(token.is_cancelled());
        assert!(worker.is_terminated());
        worker.remove_task(&token).unwrap();
        worker.waker.lock().unwrap().take();
    }

    #[tokio::test]
    async fn test_worker_state_transitions() {
        let backend = MemoryStorage::<u32>::new();

        let ctx = WorkerContext::new("test-worker");

        let worker = WorkerBuilder::new(&ctx)
            .backend(backend)
            .build(|_task: u32| async { Ok::<_, BoxDynError>(()) });

        let worker_handle = tokio::spawn(async move { worker.run().boxed().await });
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Initial state: worker should be running
        assert!(ctx.is_running());
        assert!(!ctx.is_shutting_down());
        assert!(!ctx.is_stopped());

        // Pause the worker
        ctx.pause().unwrap();
        assert!(ctx.is_paused());
        assert!(
            !ctx.is_shutting_down(),
            "Paused worker should NOT be considered shutting down"
        );

        // Resume the worker
        ctx.resume().unwrap();
        assert!(ctx.is_running());
        assert!(!ctx.is_paused());

        // Stop the worker
        ctx.stop().unwrap();
        assert!(ctx.is_stopped());
        assert!(ctx.is_shutting_down());

        // Try to resume a stopped worker (should fail with NotPaused error since state is Stopped)
        assert!(
            matches!(
                ctx.resume(),
                Err(WorkerError::StateError(WorkerStateError::NotPaused))
            ),
            "Resuming a stopped worker should fail with NotPaused error"
        );

        worker_handle.await.unwrap().unwrap();
    }
}
