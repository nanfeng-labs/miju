//! Utilities for executing all tasks from a backend to a service.
//!
//! A combinator for calling all requests from a `Backend` to a service, yielding responses
//! as they arrive.
use futures_util::{Stream, ready, stream::FuturesUnordered};
use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::atomic::Ordering,
    task::{Context, Poll},
};
use tower_service::Service;

use crate::{
    backend::Backend,
    contain::Contained,
    error::{BoxDynError, WorkerStateError},
    worker::{
        WorkerContext,
        capacity::{CapacitySlot, SharedCapacity, Slot},
    },
};

/// A stream of responses received from the inner service in received order,
/// driven by a `Backend` directly instead of a plain `Stream`.
#[derive(Debug)]
#[pin_project::pin_project]
pub(super) struct CallAllUnordered<Svc, B>
where
    Svc: Service<B::Task>,
    B: Backend,
{
    #[pin]
    inner: CallAll<Svc, B, FuturesUnordered<WithSlot<Svc::Future>>>,
}

impl<Svc, B> CallAllUnordered<Svc, B>
where
    Svc: Service<B::Task>,
    B: Backend + Unpin,
{
    /// Create new [`CallAllUnordered`] combinator.
    pub(super) fn new(
        service: Svc,
        backend: B,
        worker: WorkerContext,
        capacity: Option<SharedCapacity>,
    ) -> Self {
        Self {
            inner: CallAll::new(service, backend, worker, FuturesUnordered::new(), capacity),
        }
    }
}

impl<Svc, B> Stream for CallAllUnordered<Svc, B>
where
    Svc: Service<B::Task>,
    Svc::Error: Into<BoxDynError>,
    B: Backend + Unpin,
    B::Error: Sync + Send + 'static,
{
    type Item = Result<Option<Svc::Response>, CallAllError<B::Error, BoxDynError>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }
}

/// Error type that combines backend errors and service errors
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CallAllError<PollError, ServiceError> {
    /// Error originating from `Backend::poll_ready` or `Backend::poll`
    #[error("Backend Poll error: {0}")]
    PollError(PollError),
    /// Error originating from the service
    #[error("Service error: {0}")]
    ServiceError(ServiceError),
}

/// Whether a readiness error says the worker is shutting down, as the
/// lifecycle's refusal does when a stop lands during readiness.
fn is_shutdown_refusal(error: &BoxDynError) -> bool {
    let mut error: Option<&(dyn std::error::Error + 'static)> = Some(&**error);
    while let Some(current) = error {
        if matches!(
            current.downcast_ref::<WorkerStateError>(),
            Some(WorkerStateError::ShuttingDown)
        ) {
            return true;
        }
        error = current.source();
    }
    false
}

/// Leaves the capacity wait queue, if the worker shares capacity.
fn stop_waiting(capacity: &mut Option<CapacitySlot>) {
    if let Some(capacity) = capacity.as_mut() {
        capacity.stop_waiting();
    }
}

/// A task's future together with the shared-capacity slot it was started with.
///
/// The slot is returned when the future completes or is dropped, even if its
/// destructor panics.
#[pin_project::pin_project]
pub(crate) struct WithSlot<F> {
    #[pin]
    future: Contained<F>,
    // Declared last, so that it is returned only after the future is gone.
    _slot: Option<Slot>,
}

impl<F: Future> Future for WithSlot<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.project().future.poll(cx)
    }
}

impl<F: Future> Drive<F> for FuturesUnordered<F> {
    fn is_empty(&self) -> bool {
        Self::is_empty(self)
    }

    fn push(&mut self, future: F) {
        Self::push(self, future)
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<F::Output>> {
        Stream::poll_next(Pin::new(self), cx)
    }
}

/// The [`Future`]/[`Stream`] that sequences `backend.poll_ready`,
/// `svc.poll_ready`, a shared-capacity slot, and `backend.poll` on every
/// iteration, guaranteeing the backend never claims a task the worker isn't
/// yet ready to run, and that no slot is held while the backend has no task.
#[pin_project::pin_project]
pub(crate) struct CallAll<Svc, B, Q>
where
    B: Backend,
{
    service: Option<Svc>,
    #[pin]
    backend: B,
    worker: WorkerContext,
    queue: Q,
    eof: bool,
    curr_req: Option<B::Task>,
    capacity: Option<CapacitySlot>,
}

impl<Svc, B, Q> fmt::Debug for CallAll<Svc, B, Q>
where
    Svc: fmt::Debug,
    B: Backend + fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallAll")
            .field("service", &self.service)
            .field("backend", &self.backend)
            .field("eof", &self.eof)
            .finish()
    }
}

pub(crate) trait Drive<F: Future> {
    fn is_empty(&self) -> bool;

    fn push(&mut self, future: F);

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<F::Output>>;
}

impl<Svc, B, Q> CallAll<Svc, B, Q>
where
    Svc: Service<B::Task>,
    B: Backend + Unpin,
    Q: Drive<WithSlot<Svc::Future>>,
{
    pub(crate) fn new(
        service: Svc,
        backend: B,
        worker: WorkerContext,
        queue: Q,
        capacity: Option<SharedCapacity>,
    ) -> Self {
        Self {
            service: Some(service),
            backend,
            worker,
            queue,
            eof: false,
            curr_req: None,
            capacity: capacity.map(CapacitySlot::new),
        }
    }
}

impl<Svc, B, Q> Stream for CallAll<Svc, B, Q>
where
    Svc: Service<B::Task>,
    Svc::Error: Into<BoxDynError>,
    B: Backend + Unpin,
    Q: Drive<WithSlot<Svc::Future>>,
    B::Error: Into<BoxDynError> + Send + 'static,
{
    type Item = Result<Option<Svc::Response>, CallAllError<B::Error, BoxDynError>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        this.worker.register_waker(cx);

        loop {
            // First, see if we have any responses to yield
            if let Poll::Ready(Some(result)) = this.queue.poll(cx) {
                // The semaphore gives a released slot to a queued wait even if
                // nobody polls it, and the caller may not poll again soon. The
                // slot this task just released must go to another worker.
                stop_waiting(this.capacity);
                return Poll::Ready(Some(
                    result
                        .map_err(|error| CallAllError::ServiceError(error.into()))
                        .map(Some),
                ));
            }

            // Shutdown requested, or dispatch ended (backend exhausted or a
            // readiness error): drain in-flight work, then close.
            let shutting_down = *this.eof || this.worker.is_shutting_down();

            if shutting_down {
                trace!("worker shutting down, draining queue");
                if let Some(capacity) = this.capacity.as_mut() {
                    capacity.stop_waiting();
                    capacity.release();
                }
                if !this.queue.is_empty() {
                    // In-flight requests may wait on the backend's event
                    // receiver, however dispatch ended.
                    if this.worker.backend_maintenance.load(Ordering::SeqCst) {
                        if let Poll::Ready(Err(error)) =
                            this.backend.as_mut().get_mut().poll_ready(cx, this.worker)
                        {
                            return Poll::Ready(Some(Err(CallAllError::PollError(error))));
                        }
                        if let Poll::Ready(Some(result)) = this.queue.poll(cx) {
                            return Poll::Ready(Some(
                                result
                                    .map_err(|error| CallAllError::ServiceError(error.into()))
                                    .map(Some),
                            ));
                        }
                    }
                    return Poll::Pending;
                }
                return match this.backend.as_mut().get_mut().poll_close(cx, this.worker) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Err(e)) => Poll::Ready(Some(Err(CallAllError::PollError(e)))),
                    Poll::Ready(Ok(())) => Poll::Ready(None),
                };
            }

            let svc = this
                .service
                .as_mut()
                .expect("Using CallAll after extracting inner Service");

            // 1. backend.poll_ready — must succeed before we even ask svc.
            match this.backend.as_mut().get_mut().poll_ready(cx, this.worker) {
                Poll::Pending => {
                    if let Some(capacity) = this.capacity.as_mut() {
                        capacity.stop_waiting();
                    }
                    return Poll::Pending;
                }
                Poll::Ready(Err(e)) => {
                    *this.eof = true;
                    stop_waiting(this.capacity);
                    return Poll::Ready(Some(Err(CallAllError::PollError(e))));
                }
                Poll::Ready(Ok(())) => {}
            }

            // 2. svc.poll_ready — the worker's own middleware, before any
            // capacity shared with other workers is taken.
            match svc.poll_ready(cx) {
                Poll::Pending => {
                    if let Some(capacity) = this.capacity.as_mut() {
                        capacity.stop_waiting();
                    }
                    return Poll::Pending;
                }
                Poll::Ready(Err(e)) => {
                    stop_waiting(this.capacity);
                    let error = e.into();
                    // A stop that landed after the check above is a shutdown,
                    // not a service error.
                    if this.worker.is_shutting_down() && is_shutdown_refusal(&error) {
                        continue;
                    }
                    *this.eof = true;
                    return Poll::Ready(Some(Err(CallAllError::ServiceError(error))));
                }
                Poll::Ready(Ok(())) => {}
            }

            // 3. A shared-capacity slot, still without holding a task. The
            // middleware reported the worker ready, but it cannot dispatch
            // until it has a slot, so readiness follows the slot.
            if let Some(capacity) = this.capacity.as_mut() {
                let taken = capacity.poll_take(cx);
                this.worker
                    .is_ready
                    .store(taken.is_ready(), Ordering::SeqCst);
                ready!(taken);
            }

            // 4. backend.poll — only now pull a task, having confirmed the
            // backend, the service and the shared capacity are ready.
            if this.curr_req.is_none() {
                let next = this.backend.as_mut().get_mut().poll_next(cx, this.worker);
                if !matches!(next, Poll::Ready(Some(Ok(_)))) {
                    // No task to run: give the slot back to the other workers.
                    if let Some(capacity) = this.capacity.as_mut() {
                        capacity.release();
                    }
                }
                match ready!(next) {
                    Some(Ok(next_req)) => {
                        trace!("backend yielded task");
                        *this.curr_req = Some(next_req);
                    }
                    Some(Err(e)) => {
                        return Poll::Ready(Some(Err(CallAllError::PollError(e))));
                    }
                    None => {
                        *this.eof = true;
                        continue;
                    }
                }
            }

            let slot = this.capacity.as_mut().and_then(CapacitySlot::take);
            // Unwrap: The check above always sets `this.curr_req` if none and continues if no request.
            this.queue.push(WithSlot {
                future: Contained::new(svc.call(this.curr_req.take().unwrap())),
                _slot: slot,
            });
        }
    }
}
