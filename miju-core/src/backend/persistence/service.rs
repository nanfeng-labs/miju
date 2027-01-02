use std::task::{Context, Poll};

use futures_channel::mpsc::Sender;
use futures_core::future::BoxFuture;
use futures_util::{FutureExt, SinkExt};
use tower_service::Service;

use crate::{
    backend::{TaskResult, codec::Codec, persistence::event::TaskEvent},
    error::BoxDynError,
    task::Task,
    worker::lifecycle::TaskLifecycleError,
};

/// A middleware layer that persists task lifecycle events.
///
/// `TaskPersistLayer` sends task events to a persistence channel and can be
/// configured to persist task results and lock tasks while they are being
/// processed. Sending an event only enqueues it; the persistence driver
/// must subsequently poll to apply it to storage.
///
/// Every task must have an ID, even with both options disabled. The inner
/// service's `call` runs before the lock event is sent. A response encoding
/// failure is recorded in the completion event without changing a successful
/// service result; a channel send failure is returned as a service error.
/// A task rejected because its ID is already running gets no completion event.
/// A task without an ID is rejected with [`TaskLifecycleError::MissingTaskId`]
/// before the inner service is called.
///
/// # Type Parameters
///
/// * `C` - The codec used to encode task data.
/// * `Compact` - The compact representation used for persisted task events.
#[derive(Clone, Debug)]
pub struct TaskPersistLayer<C, Compact> {
    sender: Sender<TaskEvent<Compact>>,
    codec: C,
    persist_results: bool,
    lock_tasks: bool,
    reschedule_retries: bool,
}

impl<Compact, C> TaskPersistLayer<C, Compact> {
    /// Creates a new task persistence layer.
    ///
    /// Task results, task locking, and delayed-retry events are disabled by default.
    #[must_use]
    pub(super) fn new(sender: Sender<TaskEvent<Compact>>, codec: C) -> Self {
        Self {
            sender,
            codec,
            persist_results: false,
            lock_tasks: false,
            reschedule_retries: false,
        }
    }

    /// Configures whether task results should be persisted.
    ///
    /// By default, task results are not persisted.
    #[must_use]
    pub fn persist_results(self, persist_results: bool) -> Self {
        Self {
            sender: self.sender,
            codec: self.codec,
            persist_results,
            lock_tasks: self.lock_tasks,
            reschedule_retries: self.reschedule_retries,
        }
    }

    /// Configures whether tasks should be locked while being processed.
    ///
    /// By default, tasks are not locked.
    #[must_use]
    pub fn lock_tasks(self, lock_tasks: bool) -> Self {
        Self {
            sender: self.sender,
            codec: self.codec,
            persist_results: self.persist_results,
            lock_tasks,
            reschedule_retries: self.reschedule_retries,
        }
    }

    /// Configures whether [`RetryAfterError`](crate::error::RetryAfterError)
    /// outcomes emit [`TaskEvent::Reschedule`] with the requested delay instead
    /// of [`TaskEvent::Complete`].
    ///
    /// Disabled by default so existing providers keep receiving `Complete`.
    #[must_use]
    pub fn reschedule_retries(self, reschedule_retries: bool) -> Self {
        Self {
            sender: self.sender,
            codec: self.codec,
            persist_results: self.persist_results,
            lock_tasks: self.lock_tasks,
            reschedule_retries,
        }
    }
}

impl<S, Compact, C> tower_layer::Layer<S> for TaskPersistLayer<C, Compact>
where
    C: Clone,
{
    type Service = TaskPersistService<S, Compact, C>;

    fn layer(&self, inner: S) -> Self::Service {
        TaskPersistService {
            inner,
            sender: self.sender.clone(),
            codec: self.codec.clone(),
            should_ack: self.persist_results,
            should_lock: self.lock_tasks,
            should_reschedule: self.reschedule_retries,
        }
    }
}

/// A service that forwards requests and emits the configured persistence events.
#[derive(Clone, Debug)]
pub struct TaskPersistService<S, Compact, C> {
    inner: S,
    sender: Sender<TaskEvent<Compact>>,
    codec: C,
    should_ack: bool,
    should_lock: bool,
    should_reschedule: bool,
}

impl<S, Args, C> Service<Task<Args>> for TaskPersistService<S, C::Compact, C>
where
    S: Service<Task<Args>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<BoxDynError>,
    Args: Send + 'static,
    C: Codec<S::Response> + Clone + Send + 'static,
    C::Error: std::error::Error,
    S::Response: Send,
    C::Compact: Send,
{
    type Response = S::Response;
    type Error = BoxDynError;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.sender.poll_ready(cx) {
            Poll::Ready(Ok(_)) => self.inner.poll_ready(cx).map_err(|e| e.into()),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e.into())),
            Poll::Pending => Poll::Pending,
        }
    }

    fn call(&mut self, req: Task<Args>) -> Self::Future {
        let ctx = req.ctx().clone();
        let Some(task_id) = ctx.task_id().cloned() else {
            return async {
                Err::<S::Response, BoxDynError>(TaskLifecycleError::MissingTaskId.into())
            }
            .boxed();
        };
        let mut sender = self.sender.clone();
        let fut = self.inner.call(req);
        let codec = self.codec.clone();
        let should_ack = self.should_ack;
        let should_lock = self.should_lock;
        let should_reschedule = self.should_reschedule;
        async move {
            if should_lock {
                sender
                    .send(TaskEvent::Lock {
                        task_id: task_id.clone(),
                    })
                    .await?;
            }

            let res = crate::contain::Contained::new(fut)
                .await
                .map_err(|e| e.into());
            if should_ack && !matches!(&res, Err(e) if TaskLifecycleError::is_duplicate(e)) {
                let status = ctx.status();
                let retry_delay = should_reschedule
                    .then(|| {
                        res.as_ref()
                            .err()
                            .and_then(|e| crate::error::find_retry_after(e.as_ref()))
                            .map(crate::error::RetryAfterError::get_duration)
                    })
                    .flatten();
                let result = res
                    .as_ref()
                    .map_err(|e| e.to_string())
                    .and_then(|res| codec.encode(res).map_err(|e| e.to_string()));
                crate::contain::drop_contained(codec);
                let attempt = ctx.attempt();
                let task_result = TaskResult {
                    task_id,
                    attempt,
                    result,
                    status,
                };
                let event = match retry_delay {
                    Some(delay) => TaskEvent::Reschedule {
                        result: task_result,
                        delay,
                    },
                    None => TaskEvent::Complete(task_result),
                };
                sender.send(event).await?;
            } else {
                crate::contain::drop_contained(codec);
            }
            res
        }
        .boxed()
    }
}
