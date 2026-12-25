//! Verify panic conversion and worker recovery through the public layer API.

#![cfg(feature = "catch-panic")]

use std::{
    error::Error,
    future::{Future, Ready},
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::FutureExt;
use miju::{
    layers::catch_panic::{CatchPanicLayer, PanicError},
    prelude::*,
};
use tower::{Layer, Service, ServiceExt, service_fn};

fn assert_aborted_panic(error: &BoxDynError, message: &str) {
    let abort = error.downcast_ref::<AbortError>().unwrap();
    let panic = abort
        .source()
        .unwrap()
        .downcast_ref::<PanicError>()
        .unwrap();
    assert_eq!(panic.0, message);
    assert_eq!(panic.to_string(), format!("PanicError: {message}"));
}

#[tokio::test]
async fn success_and_service_errors_pass_through() {
    let service = service_fn(|task: Task<bool>| async move {
        if task.args {
            Err(io::Error::new(io::ErrorKind::PermissionDenied, "denied"))
        } else {
            Ok(42)
        }
    });
    let mut service = CatchPanicLayer::default().layer(service);

    assert_eq!(
        service
            .ready()
            .await
            .unwrap()
            .call(Task::new(false))
            .await
            .unwrap(),
        42
    );
    let error = service
        .ready()
        .await
        .unwrap()
        .call(Task::new(true))
        .await
        .unwrap_err();
    let original = error.downcast_ref::<io::Error>().unwrap();
    assert_eq!(original.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(original.to_string(), "denied");
}

#[tokio::test]
async fn synchronous_call_panic_becomes_an_abort_error() {
    let service = service_fn(|_: Task<()>| -> Ready<Result<(), io::Error>> {
        panic!("call failed");
    });
    let mut service = CatchPanicLayer::new().layer(service);

    let future = service.call(Task::new(()));
    assert_aborted_panic(&future.await.unwrap_err(), "call failed");
}

#[tokio::test(start_paused = true)]
async fn worker_can_stop_after_synchronous_call_panic() {
    let mut storage = MemoryStorage::new();
    let task = TaskBuilder::new(7u32)
        .task_id("sync-panic".to_owned().into())
        .build();
    storage.push_task(task.clone()).await.unwrap();
    let observed = Arc::new(Mutex::new(None));
    let capture = observed.clone();
    let worker = WorkerBuilder::new("sync-panic")
        .backend(storage)
        .catch_panic()
        .on_event(move |worker, event| {
            if let Event::Error(error) = event {
                assert_aborted_panic(error, "call failed");
                *capture.lock().unwrap() = Some(worker.clone());
                worker.stop().unwrap();
            }
        })
        .build(|_: u32| -> Ready<()> { panic!("call failed") });

    tokio::time::timeout(Duration::from_secs(5), worker.run())
        .await
        .expect("worker must finish after the panic was caught")
        .unwrap();
    assert_eq!(observed.lock().unwrap().as_ref().unwrap().task_count(), 0);
    assert_eq!(task.attempt(), 0);
    assert_eq!(task.status(), Status::Pending);
}

#[tokio::test]
async fn polling_panics_preserve_strings_and_handle_other_payloads() {
    for (payload, message) in [(0, "borrowed"), (1, "owned"), (2, "Unknown panic")] {
        let service = service_fn(|task: Task<usize>| async move {
            tokio::task::yield_now().await;
            match task.args {
                0 => panic!("borrowed"),
                1 => std::panic::panic_any(String::from("owned")),
                2 => std::panic::panic_any(123usize),
                _ => Ok::<(), io::Error>(()),
            }
        });
        let error = CatchPanicLayer::new()
            .layer(service)
            .oneshot(Task::new(payload))
            .await
            .unwrap_err();
        assert_aborted_panic(&error, message);
    }
}

#[tokio::test]
async fn custom_handler_receives_original_payload_without_an_abort_wrapper() {
    for synchronous in [false, true] {
        let service = service_fn(move |_: Task<()>| {
            if synchronous {
                std::panic::panic_any(123usize);
            }
            async move {
                tokio::task::yield_now().await;
                if !synchronous {
                    std::panic::panic_any(123usize);
                }
                Ok::<(), io::Error>(())
            }
        });
        let layer = CatchPanicLayer::with_panic_handler(|payload| {
            assert_eq!(payload.downcast_ref::<usize>(), Some(&123));
            io::Error::other("custom panic error")
        });
        let error = layer
            .layer(service)
            .oneshot(Task::new(()))
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().to_string(),
            "custom panic error"
        );
        assert!(error.downcast_ref::<AbortError>().is_none());
    }
}

#[tokio::test]
async fn worker_reports_panic_and_processes_another_task() {
    let mut storage = MemoryStorage::new();
    storage.push(true).await.unwrap();
    storage.push(false).await.unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let results = observed.clone();
    let worker = WorkerBuilder::new("panic-recovery")
        .backend(storage)
        .catch_panic()
        .on_event(move |worker, event| {
            let outcome = match event {
                Event::Error(error) => {
                    assert_aborted_panic(error, "task failed");
                    "panicked"
                }
                Event::Success(value) => {
                    assert_eq!(value.downcast_ref::<usize>(), Some(&42));
                    "completed"
                }
                _ => return,
            };
            let mut results = results.lock().unwrap();
            results.push(outcome);
            if results.len() == 2 {
                worker.stop().unwrap();
            }
        })
        .build(|fail: bool| async move {
            if fail {
                panic!("task failed");
            }
            42usize
        });

    tokio::time::timeout(Duration::from_secs(5), worker.run())
        .await
        .unwrap()
        .unwrap();
    let results = observed.lock().unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.contains(&"panicked"));
    assert!(results.contains(&"completed"));
}

/// A panic payload whose destructor panics with another one of these.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        std::panic::panic_any(Self);
    }
}

/// Fails the test if `future` lets a panic out. The payload is leaked, because
/// dropping it would panic inside the test harness.
async fn contained<F: Future>(future: F) -> F::Output {
    let caught = std::panic::AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(5), future))
        .catch_unwind()
        .await;
    match caught {
        Ok(finished) => finished.expect("the worker must finish"),
        Err(payload) => {
            let _leaked = std::mem::ManuallyDrop::new(payload);
            panic!("the payload's destructor panic escaped");
        }
    }
}

#[tokio::test]
async fn a_payload_that_panics_on_drop_is_contained() {
    let polled = service_fn(|_: Task<()>| async {
        std::panic::panic_any(PanicsOnDrop);
        #[allow(unreachable_code)]
        Ok::<(), io::Error>(())
    });
    let service = CatchPanicLayer::new().layer(polled);
    let error = contained(service.oneshot(Task::new(()))).await.unwrap_err();
    assert_aborted_panic(&error, "Unknown panic");

    let called = service_fn(|_: Task<()>| -> Ready<Result<(), io::Error>> {
        std::panic::panic_any(PanicsOnDrop)
    });
    let service = CatchPanicLayer::new().layer(called);
    let error = contained(service.oneshot(Task::new(()))).await.unwrap_err();
    assert_aborted_panic(&error, "Unknown panic");
}

#[tokio::test]
async fn a_worker_keeps_running_after_a_payload_that_panics_on_drop() {
    let mut storage = MemoryStorage::new();
    storage.push(1_u32).await.unwrap();
    storage.push(2).await.unwrap();
    async fn task(value: u32, worker: WorkerContext) {
        if value == 1 {
            std::panic::panic_any(PanicsOnDrop);
        }
        worker.stop().unwrap();
    }
    let worker = WorkerBuilder::new("payload-drop")
        .backend(storage)
        .catch_panic()
        .build(task);
    contained(worker.run()).await.unwrap();
}
