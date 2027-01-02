//! Report task failures and performance transactions through Sentry.
//!
//! Enable `sentry` to use [`SentryLayer`]. This feature enables UUID task-ID
//! conversion and requires Rust 1.89; builds without it retain their existing
//! compiler requirements. The application initializes its Sentry SDK client,
//! transport, sampling, and shutdown handling. The library depends on the core
//! instrumentation API with default features disabled, so enabling this layer
//! alone does not enable a client or send events.
//!
//! # Adding the layer
//!
//! ```rust
//! use miju::{layers::sentry::SentryLayer, prelude::*};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), BoxDynError> {
//! let mut backend = MemoryStorage::new();
//! backend.push(7usize).await?;
//! WorkerBuilder::new("reported-worker")
//!     .backend(backend)
//!     .layer(SentryLayer::new())
//!     .on_event(|worker, event| {
//!         if matches!(event, Event::Success(_)) {
//!             worker.stop().unwrap();
//!         }
//!     })
//!     .build(|value: usize| async move { value * 2 })
//!     .run()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! Direct Tower services must return a Future whose error is [`BoxDynError`].
//! Convert a concrete error in the inner service or use Tower's error mapping.
//! Readiness errors pass through as boxed errors. Errors from the task Future
//! are wrapped in [`SentryTaskError::Inner`]; the response value is unchanged.
//!
//! ```compile_fail
//! use miju::{layers::sentry::SentryLayer, prelude::*};
//! use tower::{ServiceExt, service_fn};
//! let service = SentryLayer::new().layer(service_fn(|_: Task<()>| async {
//!     Err::<(), std::io::Error>(std::io::Error::other("failed"))
//! }));
//! let _future = service.oneshot(Task::new(()));
//! ```
//!
//! # Task details and completion
//!
//! Calling the service requires a task ID and converts it with
//! [`TaskId::to_uuid`](miju_core::task::task_id::TaskId::to_uuid). Integer and
//! string IDs receive deterministic UUIDs; existing UUID IDs are retained.
//! The attempt count is read at call time and reported without narrowing.
//!
//! On the first poll, the layer configures the active hub's scope: it sets the
//! `queue` tag to the Rust argument type, adds a `task` context containing
//! `task_id` and `current_attempt`, and starts a fresh transaction named after
//! the argument type with operation `miju.task`. Subsequent polls and
//! completion run bound to that same hub even if the future migrates across
//! runtime threads. It does not restore distributed trace metadata or inherit
//! the previous span as a parent. Transaction timing starts at the first poll,
//! after the inner service's synchronous call.
//!
//! When capturing a terminal task error, the event's `event_id` is set to the
//! task's deterministic UUID without installing a permanent scope event
//! processor, so other events emitted during the task retain distinct IDs.
//! Rejected duplicate deliveries ([`TaskLifecycleError::Duplicate`]) are passed
//! through without error capture.
//!
//! # Scope isolation and cancellation
//!
//! The layer uses the active hub and does not create a hub per task. Bind a
//! separate hub to each task Future, for example with an outer `NewSentryLayer`
//! from `sentry-tower`, or with [`SentryFutureExt::bind_hub`] and an
//! application-created hub. Merely binding one shared hub to an entire worker
//! does not isolate concurrently running tasks.
//!
//! Dropping an unpolled Future starts no transaction. Dropping a started Future,
//! including during unwinding, finishes its transaction and restores the previous
//! span on the hub used for its first poll. An unset status becomes `Cancelled`;
//! an explicitly set status is preserved. Put timeout or panic-capture middleware
//! inside this layer when their returned errors should complete the transaction.
//! Retry placement similarly controls whether each attempt gets its own transaction.
//!
//! [`TaskLifecycleError::Duplicate`]: miju_core::worker::lifecycle::TaskLifecycleError::Duplicate
//! [`SentryFutureExt::bind_hub`]: sentry_core::SentryFutureExt::bind_hub

use miju_core::error::BoxDynError;
use sentry_core::{SentryFutureExt, protocol};
use std::fmt::{self, Debug};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use tower::Layer;
use tower::Service;

use miju_core::task::Task;

/// Sentry integration Layer.
///
/// The service starts a fresh transaction on the first poll and reports task
/// details through the application's current hub. See the [module documentation](self)
/// for client setup, error conversion, scope isolation, and completion boundaries.
#[derive(Clone, Default, Debug)]
pub struct SentryLayer;

impl SentryLayer {
    /// Creates a layer for task details, errors, and performance transactions.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

/// Task Service for Sentry integration.
///
/// The inner Future must return [`BoxDynError`]. Calling the service without a
/// task ID panics before calling the inner service. Transaction names and queue
/// tags use the Rust task argument type.
#[derive(Clone, Debug)]
pub struct SentryTaskService<S> {
    service: S,
}

impl<S> Layer<S> for SentryLayer {
    type Service = SentryTaskService<S>;

    fn layer(&self, service: S) -> Self::Service {
        Self::Service { service }
    }
}

struct Request {
    id: uuid::Uuid,
    current_attempt: usize,
    queue: String,
}

/// The Future returned from [`SentryTaskService`].
///
/// Starts instrumentation on the first poll and finishes it on completion or
/// cancellation, restoring the previous span on the task hub.
#[pin_project::pin_project]
pub struct SentryHttpFuture<F> {
    on_first_poll: Option<(Request, sentry_core::TransactionContext)>,
    task_id: Option<uuid::Uuid>,
    #[pin]
    future: F,
    // Handler scopes and child spans must be dropped before the transaction.
    transaction: TransactionGuard,
}

struct TransactionGuard(
    Option<(
        sentry_core::TransactionOrSpan,
        Option<sentry_core::TransactionOrSpan>,
        Arc<sentry_core::Hub>,
    )>,
);

/// Error type for Sentry task processing.
///
/// Returned inside [`BoxDynError`] when the inner task Future fails. Readiness
/// errors are boxed directly without this wrapper.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SentryTaskError {
    /// Error occurred in the inner service.
    #[error("Inner service error: {0}")]
    Inner(#[source] BoxDynError),
}

impl<F> fmt::Debug for SentryHttpFuture<F>
where
    F: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SentryHttpFuture")
            .field("on_first_poll", &"<Request, TransactionContext>")
            .field(
                "transaction",
                &self.transaction.0.as_ref().map(|(_, maybe_span, _)| {
                    let has_child = maybe_span.is_some();
                    format!(
                        "<TransactionOrSpan, child: {}>",
                        if has_child { "Some" } else { "None" }
                    )
                }),
            )
            .field("future", &self.future)
            .finish()
    }
}

impl<F, Res, Err> Future for SentryHttpFuture<F>
where
    F: Future<Output = Result<Res, Err>> + 'static,
    Err: Into<BoxDynError> + 'static,
{
    type Output = Result<Res, BoxDynError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if let Some((task_details, trx_ctx)) = this.on_first_poll.take() {
            sentry_core::Hub::with_active(|hub| {
                hub.configure_scope(|scope| {
                    scope.set_tag("queue", task_details.queue.clone());
                    let mut details = std::collections::BTreeMap::new();
                    details.insert(String::from("task_id"), task_details.id.to_string().into());
                    details.insert(
                        String::from("current_attempt"),
                        task_details.current_attempt.into(),
                    );
                    scope.set_context("task", sentry_core::protocol::Context::Other(details));

                    let transaction: sentry_core::TransactionOrSpan =
                        sentry_core::start_transaction(trx_ctx).into();
                    let parent_span = scope.get_span();
                    scope.set_span(Some(transaction.clone()));
                    this.transaction.0 = Some((transaction, parent_span, hub.clone()));
                });
            });
        }
        let poll_res = if let Some((_, _, hub)) = &this.transaction.0 {
            let mut inner = this.future;
            let bound = std::future::poll_fn(|cx| inner.as_mut().poll(cx)).bind_hub(hub.clone());
            let mut bound = pin!(bound);
            bound.as_mut().poll(cx)
        } else {
            this.future.poll(cx)
        };
        match poll_res.map_err(|e| e.into()) {
            Poll::Ready(Ok(val)) => {
                this.transaction.finish(|| protocol::SpanStatus::Ok);
                Poll::Ready(Ok(val))
            }
            Poll::Ready(Err(err)) => {
                if miju_core::worker::lifecycle::TaskLifecycleError::is_duplicate(&err) {
                    this.transaction.finish(|| protocol::SpanStatus::Aborted);
                    return Poll::Ready(Err(err));
                }
                let wrapped = SentryTaskError::Inner(err);
                let tid = *this.task_id;
                this.transaction.finish(|| {
                    let mut event = sentry_core::event_from_error(&wrapped);
                    if let Some(id) = tid {
                        event.event_id = id;
                    }
                    sentry_core::capture_event(event);
                    protocol::SpanStatus::InternalError
                });
                Poll::Ready(Err(wrapped.into()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl TransactionGuard {
    /// Finishes the transaction on the hub of its first poll. The runtime may since
    /// have moved the task to a thread whose current hub belongs to other tasks.
    fn finish(&mut self, unset_status: impl FnOnce() -> protocol::SpanStatus) {
        if let Some((transaction, parent_span, hub)) = self.0.take() {
            let cleanup = async {
                if transaction.get_status().is_none() {
                    transaction.set_status(unset_status());
                }
                transaction.finish();
                hub.configure_scope(|scope| scope.set_span(parent_span));
            };
            // Finishing reads the current scope; bound futures bind only during poll.
            // This cleanup has no await and completes in one poll without a runtime.
            let mut cleanup = pin!(cleanup.bind_hub(hub.clone()));
            let _ = cleanup
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
        }
    }
}

impl Drop for TransactionGuard {
    fn drop(&mut self) {
        self.finish(|| protocol::SpanStatus::Cancelled);
    }
}

impl<Svc, Args, Fut, Res, Err> Service<Task<Args>> for SentryTaskService<Svc>
where
    Svc: Service<Task<Args>, Response = Res, Error = Err, Future = Fut>,
    Fut: Future<Output = Result<Res, BoxDynError>> + 'static,
    Err: Into<BoxDynError> + 'static,
{
    type Response = Svc::Response;
    type Error = BoxDynError;
    type Future = SentryHttpFuture<Svc::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.service.poll_ready(cx).map_err(|e| e.into())
    }

    fn call(&mut self, task: Task<Args>) -> Self::Future {
        let task_type = std::any::type_name::<Args>().to_owned();
        let attempt = task.attempt();
        let task_id = task.task_id().expect("Task ID is missing").to_uuid();
        let trx_ctx =
            sentry_core::TransactionContext::new(std::any::type_name::<Args>(), "miju.task");

        let task_details = Request {
            id: task_id,
            current_attempt: attempt,
            queue: task_type,
        };

        SentryHttpFuture {
            on_first_poll: Some((task_details, trx_ctx)),
            task_id: Some(task_id),
            transaction: TransactionGuard(None),
            future: self.service.call(task),
        }
    }
}
