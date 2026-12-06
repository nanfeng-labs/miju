use std::{
    fmt, mem,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    task::{Context, Poll},
};

use futures_util::{
    TryFutureExt,
    future::{Either, MapOk, Ready, ready},
};
use miju_core::task::{
    Task,
    task_fn::{TaskFn, task_fn},
};
use tower::Service;

use super::Decision;

/// Wraps a task function so the worker decides whether to handle each task.
///
/// `predicate` runs on the decoded arguments inside the worker's service call.
/// It should be cheap, non-blocking and pure: it runs on the worker's task, and
/// a retry layer around the worker calls it again. When it returns `false` the
/// handler does not run and the task completes with [`Decision::Skipped`];
/// otherwise the handler's output is returned as [`Decision::Handled`].
/// Middleware added to the worker still sees every task, including skipped
/// ones.
///
/// The predicate sees tasks in the order they reach this service, not the order
/// they were published. The two match only with a FIFO backend and middleware
/// that keeps order: an asynchronous filter, for example, can let a later task
/// through first.
///
/// The handler must be `Clone`; see [`When::new`]. Use [`When::new`] to wrap a
/// Tower service instead of a task function.
#[must_use]
pub fn when<P, F, Args, FnArgs>(predicate: P, handler: F) -> When<P, TaskFn<F, Args, FnArgs>> {
    When::new(predicate, task_fn(handler))
}

/// A service that calls its inner service only when its predicate accepts the
/// task. See [`when`].
#[derive(Clone)]
pub struct When<P, S> {
    predicate: P,
    inner: S,
}

impl<P, S> When<P, S> {
    /// Wraps `service` with `predicate`.
    ///
    /// Readiness is delegated to `service` before every task, so a task the
    /// predicate skips also waits until `service` is ready. On a skip, the
    /// ready service is replaced with a clone of itself, which releases any
    /// capacity it reserved in `poll_ready`, such as a concurrency-limit
    /// permit. This is why the service must be `Clone`, and why its clones must
    /// not share a reservation, as is the case for Tower's own services. If the
    /// predicate panics, the reservation is released the same way and the
    /// panic continues to the caller, for example to a panic-catching layer.
    #[must_use]
    pub fn new(predicate: P, service: S) -> Self {
        Self {
            predicate,
            inner: service,
        }
    }
}

impl<P, S, Args> Service<Task<Args>> for When<P, S>
where
    P: FnMut(&Args) -> bool,
    S: Service<Task<Args>> + Clone,
{
    type Response = Decision<S::Response>;
    type Error = S::Error;
    type Future = Either<
        Ready<Result<Self::Response, Self::Error>>,
        MapOk<S::Future, fn(S::Response) -> Self::Response>,
    >;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, task: Task<Args>) -> Self::Future {
        let accepted = match catch_unwind(AssertUnwindSafe(|| (self.predicate)(&task.args))) {
            Ok(accepted) => accepted,
            Err(panic) => {
                // The inner service will not be called, so release what it
                // reserved before the panic reaches the caller's catcher.
                release(&mut self.inner);
                resume_unwind(panic);
            }
        };
        if accepted {
            Either::Right(
                self.inner
                    .call(task)
                    .map_ok(Decision::Handled as fn(S::Response) -> Self::Response),
            )
        } else {
            release(&mut self.inner);
            Either::Left(ready(Ok(Decision::Skipped)))
        }
    }
}

/// Replaces a ready service with a clone of itself. Dropping the ready one
/// releases what it reserved in `poll_ready`; the clone is polled ready before
/// the next call.
fn release<S: Clone>(service: &mut S) {
    let unready = service.clone();
    drop(mem::replace(service, unready));
}

impl<P, S: fmt::Debug> fmt::Debug for When<P, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("When")
            .field("predicate", &std::any::type_name::<P>())
            .field("inner", &self.inner)
            .finish()
    }
}
