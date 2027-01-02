//! Task lifecycle tracking.
//!
//! This module provides middleware for tracking the lifecycle of tasks as they
//! are processed by a worker. The [`LifecycleLayer`] registers tasks with the
//! worker, tracks their execution state, records attempts, and removes them
//! from the worker when processing completes.
//!
//! The lifecycle service also handles task cancellation and maps task results
//! to their corresponding [`Status`] values.
use std::{
    future::{Ready, ready},
    pin::Pin,
    sync::{Arc, atomic::Ordering},
    task::{Context, Poll},
};

use futures_util::{
    FutureExt,
    future::{Either, Map},
    task::AtomicWaker,
};
use tower_layer::Layer;
use tower_service::Service;

use crate::{
    error::{AbortError, BoxDynError, DeferredError, WorkerStateError},
    task::{
        Task,
        attempt::Attempt,
        status::{AtomicStatus, Status},
    },
    worker::context::WorkerContext,
};

#[cfg(feature = "task-context")]
use crate::task::context::{TaskContext, TaskStateError, WaitForExecutionFuture};

#[cfg(not(feature = "task-context"))]
use crate::monitor::shutdown::Shutdown;

/// A layer that tracks the lifecycle of tasks processed by a worker.
///
/// The layer registers each task with the [`WorkerContext`] and wraps the
/// resulting task future so that its lifecycle state can be updated as the
/// future progresses.
#[derive(Debug, Clone)]
pub struct LifecycleLayer {
    worker: WorkerContext,
}

impl LifecycleLayer {
    pub(super) fn new(worker: WorkerContext) -> Self {
        Self { worker }
    }
}

impl<S> Layer<S> for LifecycleLayer {
    type Service = LifecycleService<S>;

    fn layer(&self, service: S) -> Self::Service {
        LifecycleService {
            worker: self.worker.clone(),
            service,
            readiness_waker: None,
        }
    }
}

/// A service that tracks the lifecycle of a task.
///
/// `LifecycleService` registers tasks with the worker before processing and
/// wraps the underlying service future in a [`LifecycleFuture`] to track task
/// state and completion. Registration errors are returned without calling the
/// underlying service. A rejected duplicate is not acknowledged or persisted,
/// so the running execution's result is the only one recorded for its ID.
#[derive(Debug)]
pub struct LifecycleService<S> {
    worker: WorkerContext,
    service: S,
    readiness_waker: Option<Arc<AtomicWaker>>,
}

impl<S: Clone> Clone for LifecycleService<S> {
    fn clone(&self) -> Self {
        Self {
            worker: self.worker.clone(),
            service: self.service.clone(),
            readiness_waker: None,
        }
    }
}

impl<S> Drop for LifecycleService<S> {
    fn drop(&mut self) {
        if let Some(waker) = &self.readiness_waker {
            self.worker
                .readiness_waiters
                .lock()
                .unwrap()
                .retain(|registered| !Arc::ptr_eq(registered, waker));
        }
    }
}

impl<S, Args> Service<Task<Args>> for LifecycleService<S>
where
    S: Service<Task<Args>>,
    S::Error: Into<BoxDynError>,
{
    type Response = S::Response;
    type Error = BoxDynError;
    type Future = Either<
        Map<Ready<BoxDynError>, fn(BoxDynError) -> Result<S::Response, BoxDynError>>,
        LifecycleFuture<S::Future>,
    >;

    fn poll_ready(&mut self, cx: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        if let Some(waker) = &self.readiness_waker {
            waker.take();
        }
        let result = self.service.poll_ready(cx).map_err(Into::into);
        if let Poll::Ready(Err(error)) = result {
            self.worker.is_ready.store(false, Ordering::SeqCst);
            return Poll::Ready(Err(error));
        }
        let mut paused = self.worker.is_paused();
        if paused || result.is_pending() {
            let waker = self.readiness_waker.get_or_insert_with(|| {
                let waker = Arc::new(AtomicWaker::new());
                self.worker
                    .readiness_waiters
                    .lock()
                    .unwrap()
                    .push(waker.clone());
                waker
            });
            waker.register(cx.waker());
            // Register before rechecking state so resume/stop cannot be missed.
            paused = self.worker.is_paused();
        }
        if self.worker.is_shutting_down() {
            self.worker.is_ready.store(false, Ordering::SeqCst);
            return Poll::Ready(Err(Box::new(AbortError::new(
                WorkerStateError::ShuttingDown,
            ))));
        }
        if paused || result.is_pending() {
            self.worker.is_ready.store(false, Ordering::SeqCst);
            return Poll::Pending;
        }

        match &result {
            Poll::Ready(Ok(_)) => self.worker.is_ready.store(true, Ordering::SeqCst),
            Poll::Pending | Poll::Ready(Err(_)) => {
                self.worker.is_ready.store(false, Ordering::SeqCst)
            }
        }

        result
    }

    fn call(&mut self, task: Task<Args>) -> Self::Future {
        let attempt = task.raw_attempt().clone();
        let status = task.raw_status().clone();
        #[allow(unused, clippy::let_unit_value)]
        let task_ctx = match self.worker.register_task(task.ctx()) {
            Ok(task_ctx) => task_ctx,
            Err(error) => {
                return Either::Left(
                    ready(error.into())
                        .map(Err as fn(BoxDynError) -> Result<S::Response, BoxDynError>),
                );
            }
        };

        // Cover unwinding before the future takes over registration cleanup.
        let mut registration = TaskRegistrationGuard {
            worker: Some(&self.worker),
            task_ctx: &task_ctx,
        };
        let fut = self.service.call(task);
        let worker = self.worker.clone();
        registration.worker = None;
        drop(registration);

        Either::Right(LifecycleFuture {
            fut,
            worker,
            #[cfg(feature = "task-context")]
            task_execution: task_ctx.executed(),
            #[cfg(feature = "task-context")]
            task_ctx,
            #[cfg(not(feature = "task-context"))]
            task_ctx: (),
            #[cfg(not(feature = "task-context"))]
            killed: self.worker.kill_signal(),
            record_attempt: Some(attempt),
            task_status: status,
            finished: false,
        })
    }
}

struct TaskRegistrationGuard<'a> {
    worker: Option<&'a WorkerContext>,
    #[cfg(feature = "task-context")]
    task_ctx: &'a TaskContext,
    #[cfg(not(feature = "task-context"))]
    task_ctx: &'a (),
}

impl Drop for TaskRegistrationGuard<'_> {
    fn drop(&mut self) {
        if let Some(worker) = self.worker {
            if worker.remove_task(self.task_ctx).is_err() {
                warn!("Dropped a task without removing it from the worker's context");
            }
            if worker.task_count() == 0 {
                worker.wake();
            }
        }
    }
}

/// A future that tracks the lifecycle of a task.
///
/// The future updates the task status when processing begins, handles
/// cancellation, and records the final task status when processing completes.
/// Dropping it before it returns a result marks the execution as killed and,
/// with task contexts enabled, cancels its context to release execution waiters.
#[pin_project::pin_project(PinnedDrop)]
#[derive(Debug)]
pub struct LifecycleFuture<Fut> {
    #[pin]
    fut: Fut,
    #[cfg(feature = "task-context")]
    task_ctx: TaskContext,
    #[cfg(feature = "task-context")]
    task_execution: WaitForExecutionFuture,
    #[cfg(not(feature = "task-context"))]
    task_ctx: (),
    #[cfg(not(feature = "task-context"))]
    killed: Shutdown,
    worker: WorkerContext,
    record_attempt: Option<Attempt>,
    task_status: AtomicStatus,
    finished: bool,
}

/// Errors that can occur during the lifecycle of a task.
///
/// These errors indicate that a task could not transition through its
/// lifecycle as requested.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TaskLifecycleError {
    /// The task does not have an identifier.
    ///
    /// A task identifier is required for lifecycle operations that need to
    /// track or associate the task with its execution state.
    #[error("task doesn't have an id")]
    MissingTaskId,

    /// The task already has a token associated with it.
    ///
    /// A task can only have one lifecycle token. Attempting to assign another
    /// token results in this error.
    #[error("task already has a token")]
    Duplicate,

    #[cfg(feature = "task-context")]
    /// The task exited after it was manually canceled.
    ///
    /// Contains the [`TaskContext`] associated with the task at the time it
    /// exited.
    #[error("task exited after manually being canceled")]
    Exit(TaskContext),

    #[cfg(feature = "task-context")]
    /// The task is in an invalid state for the requested lifecycle operation.
    ///
    /// Contains the underlying [`TaskStateError`] describing the invalid
    /// state transition.
    #[error("task state is invalid: {0}")]
    StateError(#[from] TaskStateError),
}

impl TaskLifecycleError {
    /// Whether `error` rejected a second registration of a running task's ID.
    ///
    /// The rejected copy never ran, so result-recording layers skip it and leave
    /// the running execution's result as the only one recorded for that ID.
    #[must_use]
    pub fn is_duplicate(error: &BoxDynError) -> bool {
        matches!(
            crate::error::find_in_source_chain::<Self>(error.as_ref()),
            Some(Self::Duplicate)
        )
    }
}

impl<Fut, T, E> Future for LifecycleFuture<Fut>
where
    Fut: Future<Output = Result<T, E>>,
    E: Into<BoxDynError>,
{
    type Output = Result<T, BoxDynError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        if let Some(attempt) = this.record_attempt.take() {
            let _current = attempt.increment();
            this.task_status.store(Status::Running);
            trace!("task started with prev attempts: {}", _current);
        }

        #[cfg(feature = "task-context")]
        let _ = this.task_execution.poll_unpin(cx);

        #[cfg(feature = "task-context")]
        if this.task_ctx.is_cancelled() {
            trace!("task.cancelled");
            this.task_status.store(Status::Killed);
            *this.finished = true;
            return Poll::Ready(Err(Box::new(AbortError::new(TaskLifecycleError::Exit(
                this.task_ctx.clone(),
            )))));
        }

        #[cfg(not(feature = "task-context"))]
        if this.killed.is_shutting_down() {
            trace!("task.killed");
            this.task_status.store(Status::Killed);
            *this.finished = true;
            return Poll::Ready(Err(Box::new(AbortError::new(
                WorkerStateError::ShuttingDown,
            ))));
        }

        match this.fut.poll_unpin(cx).map(|res| res.map_err(Into::into)) {
            Poll::Pending => {
                #[cfg(not(feature = "task-context"))]
                if this.killed.poll_shutdown(cx).is_ready() {
                    // Killed since the check above: poll again to report it.
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            }
            Poll::Ready(res) => {
                let new_status = match res {
                    Ok(_) => Status::Done,
                    Err(ref e) => {
                        if crate::error::find_abort_error(e.as_ref()).is_some() {
                            Status::Killed
                        } else if crate::error::find_retry_after(e.as_ref()).is_some()
                            || crate::error::find_in_source_chain::<DeferredError>(e.as_ref())
                                .is_some()
                        {
                            Status::Pending
                        } else {
                            Status::Failed
                        }
                    }
                };

                #[cfg(feature = "task-context")]
                if let Err(e) = this.task_ctx.complete() {
                    this.task_status.store(Status::Killed);
                    *this.finished = true;
                    return Poll::Ready(Err(e.into()));
                }
                this.task_status.store(new_status);
                *this.finished = true;
                Poll::Ready(res)
            }
        }
    }
}

#[pin_project::pinned_drop]
impl<Fut> PinnedDrop for LifecycleFuture<Fut> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        let _registration = TaskRegistrationGuard {
            worker: Some(this.worker),
            task_ctx: this.task_ctx,
        };
        if !*this.finished {
            this.task_status.store(Status::Killed);
            #[cfg(feature = "task-context")]
            let _ = this.task_ctx.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::RetryAfterError;
    #[cfg(feature = "task-context")]
    use crate::task::context::TerminalState;
    use crate::{
        backend::memory::MemoryStorage,
        task::{builder::TaskBuilder, task_fn::task_fn},
        worker::{builder::WorkerBuilder, event::Event},
    };
    use futures_util::StreamExt;
    use std::{
        future::{Future, Ready, pending, ready},
        io,
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{Arc, atomic::AtomicUsize},
        task::{Wake, Waker},
        time::Duration,
    };

    struct CountWake(AtomicUsize);

    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn task() -> Task<u32> {
        TaskBuilder::new(7)
            .task_id("tracked".to_owned().into())
            .build()
    }

    struct ReadinessFailure {
        worker: WorkerContext,
        before_error: fn(&WorkerContext),
        error: Option<io::Error>,
    }

    impl Service<Task<u32>> for ReadinessFailure {
        type Response = ();
        type Error = io::Error;
        type Future = Ready<Result<(), io::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            (self.before_error)(&self.worker);
            Poll::Ready(Err(self.error.take().expect("failed service polled again")))
        }

        fn call(&mut self, _: Task<u32>) -> Self::Future {
            panic!("service with failed readiness must not receive tasks");
        }
    }

    #[tokio::test]
    async fn readiness_errors_survive_pause_and_stop() {
        let cases: [(bool, fn(&WorkerContext)); 3] = [
            (true, |_| {}),
            (false, |worker| worker.pause().unwrap()),
            (false, |worker| worker.stop().unwrap()),
        ];
        for (paused_before, before_error) in cases {
            let ctx = WorkerContext::new("readiness-error");
            let service = ReadinessFailure {
                worker: ctx.clone(),
                before_error,
                error: Some(io::Error::new(io::ErrorKind::PermissionDenied, "readiness")),
            };
            let mut events = WorkerBuilder::new(&ctx)
                .backend(MemoryStorage::new())
                .build(service)
                .stream();
            assert!(matches!(events.next().await, Some(Ok(Event::Start))));
            if paused_before {
                ctx.pause().unwrap();
            }
            let Poll::Ready(Some(Ok(Event::Error(error)))) =
                events.poll_next_unpin(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("worker must report the readiness error");
            };
            let error = error.downcast_ref::<io::Error>().unwrap();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert_eq!(error.to_string(), "readiness");
            assert!(!ctx.is_ready());
            assert_eq!(ctx.task_count(), 0);
            if ctx.is_paused() {
                ctx.resume().unwrap();
            }
            ctx.stop().unwrap();
            assert!(matches!(events.next().await, Some(Ok(Event::Exit))));
            assert!(events.next().await.is_none());
        }
    }

    #[test]
    fn pause_and_resume_preserve_readiness() {
        let mut worker = WorkerContext::new("pause-readiness");
        worker.start().unwrap();
        let mut service = LifecycleLayer::new(worker.clone())
            .layer(task_fn(|_: u32| ready(Ok::<_, BoxDynError>(()))));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(service.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert!(worker.is_ready());
        worker.pause().unwrap();
        assert!(service.poll_ready(&mut cx).is_pending());
        assert!(!worker.is_ready());
        worker.resume().unwrap();
        assert!(matches!(service.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        assert!(worker.is_ready());
    }

    #[test]
    fn cloned_readiness_waiters_wake_independently_and_release_on_drop() {
        let mut worker = WorkerContext::new("cloned-readiness");
        worker.start().unwrap();
        worker.pause().unwrap();
        let parent = Arc::new(CountWake(AtomicUsize::new(0)));
        let parent_waker = Waker::from(parent.clone());
        worker.register_waker(&Context::from_waker(&parent_waker));
        let mut first = LifecycleLayer::new(worker.clone())
            .layer(task_fn(|_: u32| ready(Ok::<_, BoxDynError>(()))));
        let first_wake = Arc::new(CountWake(AtomicUsize::new(0)));
        assert!(
            first
                .poll_ready(&mut Context::from_waker(&first_wake.clone().into()))
                .is_pending()
        );
        // Clone after registration: it must not overwrite the first child's waker.
        let mut second = first.clone();
        let second_wake = Arc::new(CountWake(AtomicUsize::new(0)));
        let second_waker = Waker::from(second_wake.clone());
        assert!(
            second
                .poll_ready(&mut Context::from_waker(&second_waker))
                .is_pending()
        );
        worker.resume().unwrap();
        assert_eq!(first_wake.0.load(Ordering::SeqCst), 1);
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 1);
        assert_eq!(parent.0.load(Ordering::SeqCst), 1);
        worker.pause().unwrap();
        let dropped = Arc::new(CountWake(AtomicUsize::new(0)));
        let dropped_weak = Arc::downgrade(&dropped);
        assert!(
            first
                .poll_ready(&mut Context::from_waker(&dropped.into()))
                .is_pending()
        );
        assert!(
            second
                .poll_ready(&mut Context::from_waker(&second_waker))
                .is_pending()
        );
        drop(first);
        assert!(
            dropped_weak.upgrade().is_none(),
            "dropped service must release its waiter"
        );
        worker.stop().unwrap();
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 2);
        assert!(matches!(
            second.poll_ready(&mut Context::from_waker(&second_waker)),
            Poll::Ready(Err(_))
        ));
    }

    #[test]
    fn readiness_notifications_do_not_recurse_through_remaining_waiters() {
        struct ReenterStop {
            worker: WorkerContext,
            depth: Arc<AtomicUsize>,
            maximum: Arc<AtomicUsize>,
            calls: Arc<AtomicUsize>,
        }
        impl Wake for ReenterStop {
            fn wake(self: Arc<Self>) {
                let depth = self.depth.fetch_add(1, Ordering::SeqCst) + 1;
                self.maximum.fetch_max(depth, Ordering::SeqCst);
                self.calls.fetch_add(1, Ordering::SeqCst);
                assert!(depth <= 64);
                self.worker.stop().unwrap();
                self.depth.fetch_sub(1, Ordering::SeqCst);
            }
        }

        let mut worker = WorkerContext::new("reentrant-readiness");
        worker.start().unwrap();
        worker.register_waker(&Context::from_waker(Waker::noop()));
        worker.pause().unwrap();
        let depth = Arc::new(AtomicUsize::new(0));
        let maximum = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let mut services = Vec::new();
        for _ in 0..64 {
            let mut service = LifecycleLayer::new(worker.clone())
                .layer(task_fn(|_: u32| ready(Ok::<_, BoxDynError>(()))));
            let waker = Waker::from(Arc::new(ReenterStop {
                worker: worker.clone(),
                depth: depth.clone(),
                maximum: maximum.clone(),
                calls: calls.clone(),
            }));
            assert!(
                service
                    .poll_ready(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            services.push(service);
        }
        worker.stop().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 64);
        assert_eq!(maximum.load(Ordering::SeqCst), 1);
        assert_eq!(depth.load(Ordering::SeqCst), 0);
        drop(services);
        assert!(worker.readiness_waiters.lock().unwrap().is_empty());
    }

    #[test]
    fn repolling_readiness_replaces_its_waker() {
        let mut worker = WorkerContext::new("replace-readiness");
        worker.start().unwrap();
        worker.pause().unwrap();
        let mut service = LifecycleLayer::new(worker.clone())
            .layer(task_fn(|_: u32| ready(Ok::<_, BoxDynError>(()))));
        let old = Arc::new(CountWake(AtomicUsize::new(0)));
        let old_weak = Arc::downgrade(&old);
        assert!(
            service
                .poll_ready(&mut Context::from_waker(&old.into()))
                .is_pending()
        );
        let latest = Arc::new(CountWake(AtomicUsize::new(0)));
        let waker = Waker::from(latest.clone());
        for _ in 0..32 {
            assert!(
                service
                    .poll_ready(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        assert!(old_weak.upgrade().is_none());
        worker.stop().unwrap();
        assert_eq!(latest.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn shutdown_finishes_readiness_even_when_inner_service_is_pending() {
        struct NotReady;
        impl Service<Task<u32>> for NotReady {
            type Response = ();
            type Error = BoxDynError;
            type Future = Ready<Result<(), BoxDynError>>;

            fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }

            fn call(&mut self, _: Task<u32>) -> Self::Future {
                panic!("a pending service must not receive a task");
            }
        }

        let mut worker = WorkerContext::new("pending-at-stop");
        worker.start().unwrap();
        let mut service = LifecycleLayer::new(worker.clone()).layer(NotReady);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(service.poll_ready(&mut cx).is_pending());
        worker.stop().unwrap();
        let Poll::Ready(Err(error)) = service.poll_ready(&mut cx) else {
            panic!("stopped readiness must finish even if the inner service is pending");
        };
        assert!(error.is::<AbortError>());
        assert!(!worker.is_ready());
        assert_eq!(worker.task_count(), 0);
    }

    #[test]
    fn synchronous_call_panic_releases_registration_and_wakes_worker() {
        let worker = WorkerContext::new("call-panic");
        let observer = worker.clone();
        let mut service = LifecycleLayer::new(worker.clone()).layer(task_fn(
            move |_: u32| -> Ready<Result<(), BoxDynError>> {
                assert_eq!(observer.task_count(), 1);
                #[cfg(feature = "task-context")]
                assert!(observer.get_task("tracked").is_ok());
                panic!("call failed");
            },
        ));
        let wake = Arc::new(CountWake(AtomicUsize::new(0)));
        let waker = wake.clone().into();
        worker.register_waker(&Context::from_waker(&waker));

        for expected_wakes in 1..=3 {
            let task = task();
            let panic = catch_unwind(AssertUnwindSafe(|| service.call(task.clone()))).unwrap_err();
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"call failed"));
            assert_eq!(worker.task_count(), 0);
            assert_eq!(wake.0.load(Ordering::SeqCst), expected_wakes);
            assert_eq!(task.attempt(), 0);
            assert_eq!(task.status(), Status::Pending);
            #[cfg(feature = "task-context")]
            assert!(worker.get_task("tracked").is_err());
        }
    }

    #[test]
    fn synchronous_call_panic_keeps_other_tasks_registered() {
        let worker = WorkerContext::new("call-panic-with-pending");
        let mut pending_service = LifecycleLayer::new(worker.clone())
            .layer(task_fn(|_: u32| pending::<Result<(), BoxDynError>>()));
        let other = task()
            .into_builder()
            .task_id("other".to_owned().into())
            .build();
        let pending = pending_service.call(other);
        let observer = worker.clone();
        let mut service = LifecycleLayer::new(worker.clone()).layer(task_fn(
            move |_: u32| -> Ready<Result<(), BoxDynError>> {
                assert_eq!(observer.task_count(), 2);
                panic!("call failed");
            },
        ));
        let wake = Arc::new(CountWake(AtomicUsize::new(0)));
        let waker = wake.clone().into();
        worker.register_waker(&Context::from_waker(&waker));

        let panic = catch_unwind(AssertUnwindSafe(|| service.call(task()))).unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"call failed"));
        assert_eq!(worker.task_count(), 1);
        assert_eq!(wake.0.load(Ordering::SeqCst), 0);
        #[cfg(feature = "task-context")]
        assert!(worker.get_task("other").is_ok());
        drop(pending);
        assert_eq!(worker.task_count(), 0);
        assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn registration_first_poll_and_drop_have_distinct_effects() {
        let worker = WorkerContext::new("lifecycle");
        let mut service = LifecycleLayer::new(worker.clone())
            .layer(task_fn(|_: u32| pending::<Result<(), BoxDynError>>()));
        let task = task();
        let mut future = Box::pin(service.call(task.clone()));
        assert_eq!(worker.task_count(), 1);
        assert_eq!(task.attempt(), 0);
        assert_eq!(task.status(), Status::Pending);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(future.as_mut().poll(&mut cx).is_pending());
        assert!(future.as_mut().poll(&mut cx).is_pending());
        assert_eq!(task.attempt(), 1);
        assert_eq!(task.status(), Status::Running);
        #[cfg(feature = "task-context")]
        let context = worker.get_task("tracked").unwrap();
        drop(future);
        assert_eq!(worker.task_count(), 0);
        assert_eq!(task.status(), Status::Killed);
        #[cfg(feature = "task-context")]
        assert!(context.is_cancelled());

        let unpolled = task
            .into_builder()
            .attempt(0)
            .status(Status::Pending)
            .build();
        let future = service.call(unpolled.clone());
        assert_eq!(worker.task_count(), 1);
        assert_eq!(unpolled.status(), Status::Pending);
        #[cfg(feature = "task-context")]
        let context = worker.get_task("tracked").unwrap();
        drop(future);
        assert_eq!(worker.task_count(), 0);
        assert_eq!(unpolled.attempt(), 0);
        assert_eq!(unpolled.status(), Status::Killed);
        #[cfg(feature = "task-context")]
        assert!(context.is_cancelled());
    }

    #[test]
    fn result_classification_updates_status_without_reexecuting() {
        let cases: [(Result<(), BoxDynError>, Status); 5] = [
            (Ok(()), Status::Done),
            (Err(std::io::Error::other("failure").into()), Status::Failed),
            (Err(AbortError::new("abort").into()), Status::Killed),
            (
                Err(RetryAfterError::new("retry", Duration::from_secs(10)).into()),
                Status::Pending,
            ),
            (Err(DeferredError::new("defer").into()), Status::Pending),
        ];
        for (result, expected) in cases {
            let worker = WorkerContext::new("classification");
            let mut result = Some(result);
            let mut service = LifecycleLayer::new(worker.clone())
                .layer(task_fn(move |_: u32| ready(result.take().unwrap())));
            let task = task();
            let mut future = Box::pin(service.call(task.clone()));
            let output = future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            assert!(output.is_ready());
            assert_eq!(task.status(), expected);
            assert_eq!(task.attempt(), 1);
            assert_eq!(worker.task_count(), 1);
            #[cfg(feature = "task-context")]
            let context = worker.get_task("tracked").unwrap();
            drop(future);
            assert_eq!(worker.task_count(), 0);
            assert_eq!(task.status(), expected);
            #[cfg(feature = "task-context")]
            assert!(context.is_completed());
        }
    }

    #[test]
    fn dropping_a_finished_future_preserves_a_later_execution() {
        let first_worker = WorkerContext::new("first-execution");
        let next_worker = WorkerContext::new("next-execution");
        let mut first_service = LifecycleLayer::new(first_worker.clone())
            .layer(task_fn(|_: u32| ready(Ok::<_, BoxDynError>(()))));
        let mut next_service = LifecycleLayer::new(next_worker.clone())
            .layer(task_fn(|_: u32| pending::<Result<(), BoxDynError>>()));
        let task = task();
        let mut first = Box::pin(first_service.call(task.clone()));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(first.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        let mut next = Box::pin(next_service.call(task.clone()));
        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert_eq!(task.status(), Status::Running);
        drop(first);
        assert_eq!(first_worker.task_count(), 0);
        assert_eq!(next_worker.task_count(), 1);
        assert_eq!(task.status(), Status::Running);
        #[cfg(feature = "task-context")]
        assert!(!next_worker.get_task("tracked").unwrap().is_executed());
        drop(next);
        assert_eq!(next_worker.task_count(), 0);
        assert_eq!(task.status(), Status::Killed);
    }

    #[cfg(feature = "task-context")]
    #[test]
    fn cancellation_is_observed_on_poll_and_registration_checks_ids() {
        let worker = WorkerContext::new("cancel");
        let mut service = LifecycleLayer::new(worker.clone())
            .layer(task_fn(|_: u32| pending::<Result<(), BoxDynError>>()));
        let task = task();
        let mut future = Box::pin(service.call(task.clone()));
        assert!(matches!(
            worker.register_task(task.ctx()),
            Err(TaskLifecycleError::Duplicate)
        ));
        assert!(matches!(
            worker.register_task(Task::new(()).ctx()),
            Err(TaskLifecycleError::MissingTaskId)
        ));
        let context = worker.get_task("tracked").unwrap();
        worker.cancel_task(&context).unwrap();
        let Poll::Ready(Err(error)) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("cancelled task must finish on its next poll");
        };
        assert!(error.is::<AbortError>());
        assert_eq!(task.status(), Status::Killed);
        assert_eq!(task.attempt(), 1);
        drop(future);
        assert_eq!(worker.task_count(), 0);
        assert!(worker.get_task("tracked").is_err());
    }

    #[cfg(feature = "task-context")]
    #[test]
    fn stale_context_cannot_cancel_a_new_execution() {
        for complete_first in [false, true] {
            let worker = WorkerContext::new("replayed");
            let mut service = LifecycleLayer::new(worker.clone())
                .layer(task_fn(|_: u32| ready(Ok::<_, BoxDynError>(()))));
            let task = task();
            let first = service.call(task.clone());
            let old = worker.get_task("tracked").unwrap();
            if complete_first {
                first.now_or_never().unwrap().unwrap();
            } else {
                drop(first);
            }
            assert_eq!(worker.task_count(), 0);

            let second = service.call(task.clone());
            let current = worker.get_task("tracked").unwrap();
            assert!(Arc::ptr_eq(
                &old.execution_context().unwrap(),
                &current.execution_context().unwrap()
            ));
            assert_eq!(worker.cancel_task(&old), Err(TaskStateError::TaskNotFound));
            assert!(!current.is_executed());
            assert_eq!(old.is_completed(), complete_first);
            second.now_or_never().unwrap().unwrap();
            assert!(current.is_completed());
            assert_eq!(task.status(), Status::Done);
            assert_eq!(worker.task_count(), 0);
        }
    }

    #[cfg(feature = "task-context")]
    #[test]
    fn cancellation_requires_a_context_from_the_same_worker_execution() {
        let worker = WorkerContext::new("local");
        let other = WorkerContext::new("other");
        let handler = task_fn(|_: u32| ready(Ok::<_, BoxDynError>(())));
        let mut service = LifecycleLayer::new(worker.clone()).layer(handler);
        let mut other_service = LifecycleLayer::new(other.clone()).layer(handler);
        let task = task();
        let local_future = service.call(task.clone());
        let other_future = other_service.call(task);
        let local = worker.get_task("tracked").unwrap();
        let foreign = other.get_task("tracked").unwrap();
        assert_eq!(local, foreign);
        assert_eq!(
            worker.cancel_task(&foreign),
            Err(TaskStateError::TaskNotFound)
        );
        assert!(!local.is_executed());
        assert!(!foreign.is_executed());

        worker.cancel_task(&local).unwrap();
        assert_eq!(
            worker.cancel_task(&local),
            Err(TaskStateError::AlreadyExecuted(TerminalState::Cancelled))
        );
        assert!(
            local_future
                .now_or_never()
                .unwrap()
                .unwrap_err()
                .is::<AbortError>()
        );
        other_future.now_or_never().unwrap().unwrap();
        assert_eq!(worker.task_count(), 0);
        assert_eq!(other.task_count(), 0);
        assert_eq!(
            worker.cancel_task(&local),
            Err(TaskStateError::TaskNotFound)
        );
    }

    #[cfg(feature = "task-context")]
    #[tokio::test]
    async fn registration_errors_preserve_the_original_worker_execution() {
        use crate::{backend::TaskSink, task::task_id::TaskId};
        use std::sync::Mutex;

        for (first_id, duplicate_id) in [
            (TaskId::from_int(42), TaskId::from_int(42)),
            (TaskId::from_string("42"), TaskId::from_string("42")),
        ] {
            let worker = WorkerContext::new("duplicate-registration");
            let first = TaskBuilder::new(1_u32).task_id(first_id).build();
            let duplicate = TaskBuilder::new(2_u32).task_id(duplicate_id).build();
            let mut backend = MemoryStorage::new();
            backend.push_task(first.clone()).await.unwrap();
            backend.push_task(duplicate.clone()).await.unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let handler_calls = calls.clone();
            let first_context = Arc::new(Mutex::new(None));
            let handler_context = first_context.clone();
            let handler_worker = worker.clone();
            let mut events = WorkerBuilder::new(&worker)
                .backend(backend)
                .build(move |_: u32| {
                    handler_calls.fetch_add(1, Ordering::SeqCst);
                    *handler_context.lock().unwrap() = Some(handler_worker.get_task("42").unwrap());
                    pending::<()>()
                })
                .stream();

            assert!(matches!(events.next().await, Some(Ok(Event::Start))));
            let Some(Ok(Event::Error(error))) = events.next().await else {
                panic!("duplicate registration must be reported as a worker error event");
            };
            assert!(matches!(
                error.downcast_ref::<TaskLifecycleError>(),
                Some(TaskLifecycleError::Duplicate)
            ));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(worker.task_count(), 1);
            assert_eq!(first.status(), Status::Running);
            assert_eq!(first.attempt(), 1);
            assert_eq!(duplicate.status(), Status::Pending);
            assert_eq!(duplicate.attempt(), 0);
            let original = worker.get_task("42").unwrap();
            assert!(original.same_execution(first_context.lock().unwrap().as_ref().unwrap()));
            worker.cancel_task(&original).unwrap();
            assert!(original.is_cancelled());
            worker.stop().unwrap();
            while let Some(event) = events.next().await {
                event.unwrap();
            }
            assert_eq!(worker.task_count(), 0);
            assert!(worker.is_terminated());
        }
    }

    #[cfg(feature = "task-context")]
    #[test]
    fn ids_that_share_only_their_text_are_tracked_separately() {
        use crate::task::task_id::TaskId;

        let worker = WorkerContext::new("id-variants");
        let integer = TaskBuilder::new(1_u32)
            .task_id(TaskId::from_int(42))
            .build();
        let string = TaskBuilder::new(2_u32)
            .task_id(TaskId::from_string("42"))
            .build();
        let integer_token = worker.register_task(integer.ctx()).unwrap();
        let string_token = worker.register_task(string.ctx()).unwrap();
        assert_eq!(worker.task_count(), 2);
        for (task, token) in [(&integer, &integer_token), (&string, &string_token)] {
            let found = worker.get_task_context(task.ctx()).unwrap();
            assert!(found.same_execution(token));
        }

        // Text lookup prefers the parsed ID and falls back to the string ID.
        assert!(
            worker
                .get_task("42")
                .unwrap()
                .same_execution(&integer_token)
        );
        // Only the exact text matches: "042" parses as 42 but is not that ID's text.
        assert_eq!(worker.get_task("042"), Err(TaskStateError::TaskNotFound));
        worker.cancel_task(&string_token).unwrap();
        assert!(string_token.is_cancelled());
        assert!(!integer_token.is_cancelled());
        worker.remove_task(&integer_token).unwrap();
        assert!(worker.get_task("42").unwrap().same_execution(&string_token));
        worker.remove_task(&string_token).unwrap();
        assert_eq!(worker.get_task("42"), Err(TaskStateError::TaskNotFound));
        assert_eq!(worker.task_count(), 0);
    }

    #[cfg(feature = "task-context")]
    #[test]
    fn registration_without_task_id_returns_typed_error() {
        let worker = WorkerContext::new("missing-task-id");
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = calls.clone();
        let mut service = LifecycleLayer::new(worker.clone()).layer(task_fn(move |_: u32| {
            handler_calls.fetch_add(1, Ordering::SeqCst);
            ready(Ok::<_, BoxDynError>(()))
        }));
        let task = Task::new(7_u32);
        assert!(matches!(
            service.poll_ready(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
        let future = service.call(task.clone());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let error = future.now_or_never().unwrap().unwrap_err();
        assert!(matches!(
            error.downcast_ref::<TaskLifecycleError>(),
            Some(TaskLifecycleError::MissingTaskId)
        ));
        assert_eq!(worker.task_count(), 0);
        assert_eq!(task.attempt(), 0);
        assert_eq!(task.status(), Status::Pending);
    }

    #[cfg(feature = "task-context")]
    #[test]
    fn concurrent_registration_admits_only_one_owner() {
        use std::sync::Barrier;

        for _ in 0..16 {
            let worker = WorkerContext::new("concurrent-registration");
            let barrier = Arc::new(Barrier::new(2));
            let outcomes = std::thread::scope(|scope| {
                let handles = [task(), task()].map(|task| {
                    let worker = worker.clone();
                    let barrier = barrier.clone();
                    scope.spawn(move || {
                        barrier.wait();
                        let result = worker.register_task(task.ctx());
                        (task, result)
                    })
                });
                handles.map(|handle| handle.join().unwrap())
            });
            assert_eq!(
                outcomes.iter().filter(|(_, result)| result.is_ok()).count(),
                1
            );
            assert_eq!(
                outcomes
                    .iter()
                    .filter(|(_, result)| matches!(result, Err(TaskLifecycleError::Duplicate)))
                    .count(),
                1
            );
            let (task, token) = outcomes
                .iter()
                .find_map(|(task, result)| result.as_ref().ok().map(|token| (task, token)))
                .unwrap();
            let registered = worker.get_task("tracked").unwrap();
            assert!(registered.same_execution(token));
            assert!(Arc::ptr_eq(
                &registered.execution_context().unwrap(),
                task.ctx()
            ));
            assert_eq!(worker.task_count(), 1);
            worker.cancel_task(&registered).unwrap();
            assert!(token.is_cancelled());
            worker.remove_task(&registered).unwrap();
            assert_eq!(worker.task_count(), 0);
        }
    }

    #[test]
    fn registration_admission_preserves_send_future_with_non_send_output() {
        fn assert_send<T: Send>(_: &T) {}
        let mut worker = WorkerContext::new("non-send-output");
        worker.start().unwrap();
        let mut service = LifecycleLayer::new(worker).layer(tower::service_fn(|_: Task<u32>| {
            futures_util::future::lazy(|_| Ok::<_, BoxDynError>(std::rc::Rc::new(())))
        }));
        assert!(matches!(
            service.poll_ready(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
        let future = service.call(task());
        assert_send(&future);
    }

    #[test]
    fn registration_admission_preserves_unpin_future_with_pinned_output() {
        fn assert_unpin<T: Unpin>(_: &T) {}
        let mut worker = WorkerContext::new("pinned-output");
        worker.start().unwrap();
        let mut service = LifecycleLayer::new(worker).layer(tower::service_fn(|_: Task<u32>| {
            futures_util::future::lazy(|_| Ok::<_, BoxDynError>(std::marker::PhantomPinned))
        }));
        assert!(matches!(
            service.poll_ready(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
        let future = service.call(task());
        assert_unpin(&future);
    }

    #[cfg(feature = "task-context")]
    #[tokio::test]
    async fn registration_errors_other_than_duplicates_are_acknowledged() {
        use crate::{task::ExecutionContext, worker::ext::ack::AcknowledgeLayer};

        let acks = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = acks.clone();
        let mut service = AcknowledgeLayer::new(
            move |res: &Result<u32, BoxDynError>, _: &ExecutionContext| {
                record
                    .lock()
                    .unwrap()
                    .push(res.as_ref().map_err(ToString::to_string).copied());
                ready(Ok::<(), std::io::Error>(()))
            },
        )
        .layer(
            LifecycleLayer::new(WorkerContext::new("ack-missing-id"))
                .layer(task_fn(|value: u32| ready(Ok::<_, BoxDynError>(value)))),
        );
        // A task without an ID can never register, so it is recorded as failed
        // instead of being left unacknowledged for redelivery.
        let error = service.call(Task::new(7_u32)).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<TaskLifecycleError>(),
            Some(TaskLifecycleError::MissingTaskId)
        ));
        assert_eq!(
            *acks.lock().unwrap(),
            [Err("task doesn't have an id".to_owned())]
        );
    }
}
