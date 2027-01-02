use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use miju_core::{backend::TaskResult, error::BoxDynError, task::Task};
use serde::Serialize;
use tower::{Layer, Service};

use crate::in_memory::result_store::ResultStore;

/// A layer for a service that stores results in memory
#[derive(Debug, Clone)]
pub struct StoreResultsLayer {
    store: Arc<ResultStore>,
}

impl StoreResultsLayer {
    /// Create middleware that writes to the given result store.
    #[must_use]
    pub fn new(store: Arc<ResultStore>) -> Self {
        Self { store }
    }

    /// Clone the shared result store handle.
    #[must_use]
    pub fn store(&self) -> Arc<ResultStore> {
        Arc::clone(&self.store)
    }
}

impl<S> Layer<S> for StoreResultsLayer {
    type Service = StoreResultsService<S>;

    fn layer(&self, service: S) -> Self::Service {
        StoreResultsService {
            service,
            store: Arc::clone(&self.store),
        }
    }
}

/// A service that stores results in memory
#[derive(Debug, Clone)]
pub struct StoreResultsService<S> {
    service: S,
    store: Arc<ResultStore>,
}

/// Drops the wrapped future inside `catch_unwind` so a panicking destructor
/// cannot unwind out of `StoreResultsService`'s future drop (including when
/// dropped unpolled or cancelled mid-flight).
struct DropContainedFuture<F> {
    inner: Option<Pin<Box<F>>>,
}

impl<F> DropContainedFuture<F> {
    fn new(future: F) -> Self {
        Self {
            inner: Some(Box::pin(future)),
        }
    }

    fn as_mut(&mut self) -> Option<Pin<&mut F>> {
        self.inner.as_mut().map(Pin::as_mut)
    }
}

impl<F> Drop for DropContainedFuture<F> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(inner);
            })) {
                if let Err(nested) =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                        drop(payload);
                    }))
                {
                    let _leaked = std::mem::ManuallyDrop::new(nested);
                }
            }
        }
    }
}

impl<S, Args, Res> Service<Task<Args>> for StoreResultsService<S>
where
    S: Service<Task<Args>, Response = Res>,
    S::Future: Send + 'static,
    S::Error: Into<BoxDynError> + Send + Sync + 'static,
    Res: Serialize,
{
    type Response = Res;
    type Error = BoxDynError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.service.poll_ready(cx).map_err(|e| e.into())
    }

    fn call(&mut self, task: Task<Args>) -> Self::Future {
        let Some(task_id) = task.task_id().cloned() else {
            return Box::pin(async {
                Err(miju_core::worker::lifecycle::TaskLifecycleError::MissingTaskId.into())
            });
        };
        let attempt = task.raw_attempt().clone();
        let status = task.raw_status().clone();
        let store = Arc::clone(&self.store);

        let mut inner = DropContainedFuture::new(self.service.call(task));

        Box::pin(async move {
            let outcome = std::future::poll_fn(|cx| {
                inner
                    .as_mut()
                    .expect("inner future polled after completion")
                    .poll(cx)
            })
            .await;
            drop(inner);
            let res: Result<_, BoxDynError> = outcome.map_err(Into::into).and_then(|o| {
                let value = serde_json::to_value(&o)?;
                Ok((o, value))
            });

            match res {
                Ok((o, value)) => {
                    store.insert(
                        task_id.clone(),
                        TaskResult {
                            task_id,
                            attempt: attempt.current(),
                            status: status.load(),
                            result: Ok(value),
                        },
                    );

                    #[cfg(feature = "tracing")]
                    tracing::trace!(
                        results = ?&store.results.len(),
                        wakers = ?&store.wakers.len(),
                        "Stored a new success",
                    );
                    Ok(o)
                }
                Err(error) => {
                    if miju_core::worker::lifecycle::TaskLifecycleError::is_duplicate(&error) {
                        return Err(error);
                    }
                    let current = status.load();
                    let stored_status = match current {
                        miju_core::task::status::Status::Done
                        | miju_core::task::status::Status::Running => {
                            miju_core::task::status::Status::Failed
                        }
                        other => other,
                    };
                    let value = error.to_string();
                    store.insert(
                        task_id.clone(),
                        TaskResult {
                            task_id,
                            attempt: attempt.current(),
                            status: stored_status,
                            result: Err(value),
                        },
                    );
                    #[cfg(feature = "tracing")]
                    tracing::trace!(
                        results = ?&store.results.len(),
                        "Stored a new failure",
                    );
                    Err(error)
                }
            }
        })
    }
}
