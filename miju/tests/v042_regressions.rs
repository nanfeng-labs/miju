//! Regression tests for v0.4.2 middleware fixes.

#![cfg(any(feature = "sentry", feature = "catch-panic", feature = "retry"))]

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};

use miju::prelude::*;
use tower::{Layer, ServiceExt, service_fn};

#[cfg(all(feature = "sentry", feature = "catch-panic", feature = "retry"))]
#[tokio::test]
async fn retry_sentry_catch_panic_aborts_after_single_attempt() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut storage = MemoryStorage::new();
    storage.push(1_u32).await.unwrap();

    let worker = WorkerBuilder::new("abort-stack")
        .backend(storage)
        .retry(RetryPolicy::retries(3))
        .layer(miju::layers::sentry::SentryLayer::new())
        .catch_panic()
        .on_event(|worker, event| {
            if matches!(event, Event::Error(_)) {
                let _ = worker.stop();
            }
        })
        .build(move |_: u32| {
            let seen = seen.clone();
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                Err::<(), BoxDynError>(AbortError::new("stop now").into())
            }
        });
    worker.run().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "sentry")]
#[tokio::test]
async fn sentry_layer_passes_duplicate_error_through_unwrapped() {
    let service = miju::layers::sentry::SentryLayer::new().layer(service_fn(|_: Task<()>| async {
        Err::<(), BoxDynError>(miju_core::worker::lifecycle::TaskLifecycleError::Duplicate.into())
    }));
    let task = TaskBuilder::new(()).task_id(1_u64.into()).build();
    let err = service.oneshot(task).await.unwrap_err();
    assert!(miju_core::worker::lifecycle::TaskLifecycleError::is_duplicate(&err));
}

#[cfg(feature = "catch-panic")]
#[test]
fn catch_panic_contains_destructor_panic_on_unpolled_and_mid_poll_drop() {
    struct PanicDrop;
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            panic!("destructor boom");
        }
    }

    struct PendingWithDrop(#[allow(dead_code)] PanicDrop);
    impl Future for PendingWithDrop {
        type Output = Result<(), std::io::Error>;
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
            Poll::Pending
        }
    }

    for poll_once in [false, true] {
        let mut service = miju::layers::catch_panic::CatchPanicLayer::new()
            .layer(service_fn(|_: Task<()>| PendingWithDrop(PanicDrop)));
        let mut fut = Box::pin(service.call(Task::new(())));
        if poll_once {
            assert!(
                fut.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(fut)));
        assert!(outcome.is_ok(), "destructor panic escaped CatchPanicLayer");
    }
}
