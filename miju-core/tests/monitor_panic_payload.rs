//! A worker's panic reaches the monitor as an error, whatever its payload does.

use futures_util::FutureExt;
use miju_core::{
    backend::{TaskSink, memory::MemoryStorage},
    monitor::{Monitor, MonitorError},
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use std::{future::Future, time::Duration};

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

fn drop_panics() {
    std::panic::panic_any(PanicsOnDrop)
}

#[tokio::test]
async fn a_payload_that_panics_on_drop_does_not_escape_the_monitor() {
    let monitor = Monitor::new().register(|restarts| {
        let mut storage = MemoryStorage::new();
        storage
            .push(restarts as u32)
            .now_or_never()
            .unwrap()
            .unwrap();
        WorkerBuilder::new("payload-drop").backend(storage).build(
            |restarts: u32, worker: WorkerContext| async move {
                if restarts == 0 {
                    std::panic::panic_any(PanicsOnDrop);
                }
                worker.stop().unwrap();
            },
        )
    });
    let result = contained(monitor.should_restart(|_, _| true).run()).await;
    assert!(matches!(result, Ok(())), "{result:?}");

    let monitor = Monitor::new().register(|_| {
        let mut storage = MemoryStorage::new();
        storage.push(1_u32).now_or_never().unwrap().unwrap();
        WorkerBuilder::new("payload-drop")
            .backend(storage)
            .build(|_: u32| async { drop_panics() })
    });
    let result = contained(monitor.run()).await;
    assert!(
        matches!(&result, Err(MonitorError::ExitError(errors)) if errors.0.len() == 1),
        "{result:?}"
    );
}
