//! Once shutdown starts, a terminator ends the monitor despite unfinished workers.

use std::{
    future::{Future, pending},
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{StreamExt, stream};
use miju_core::{
    backend::{TaskSink, memory::MemoryStorage},
    monitor::{Monitor, MonitorError},
    worker::builder::WorkerBuilder,
};

fn stuck_monitor(dispatched: Arc<AtomicUsize>) -> Monitor {
    Monitor::new().register(move |_| {
        let mut storage = MemoryStorage::<u32>::new();
        futures_util::FutureExt::now_or_never(storage.push(1))
            .unwrap()
            .unwrap();
        let dispatched = dispatched.clone();
        WorkerBuilder::new("stuck")
            .backend(storage)
            .build(move |_: u32| {
                dispatched.fetch_add(1, Ordering::SeqCst);
                pending::<()>()
            })
    })
}

async fn wait_dispatched(dispatched: &AtomicUsize) {
    for _ in 0..100 {
        if dispatched.load(Ordering::SeqCst) > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the handler never ran");
}

async fn assert_terminated_after_context_shutdown<F>(run: impl FnOnce(Monitor) -> F)
where
    F: Future<Output = Result<(), MonitorError>> + Send + 'static,
{
    let dispatched = Arc::new(AtomicUsize::new(0));
    let terminator_polls = Arc::new(AtomicUsize::new(0));
    let polls = terminator_polls.clone();
    let monitor = stuck_monitor(dispatched.clone()).with_terminator(async move {
        polls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
    });
    let context = monitor.context();
    let run = tokio::spawn(run(monitor));
    wait_dispatched(&dispatched).await;
    assert_eq!(terminator_polls.load(Ordering::SeqCst), 0);

    context.shutdown().unwrap();
    tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .expect("the terminator must end the monitor")
        .unwrap()
        .unwrap();
    assert_eq!(terminator_polls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn terminator_ends_run_after_context_shutdown() {
    assert_terminated_after_context_shutdown(Monitor::run).await;
}

#[tokio::test]
async fn terminator_ends_run_with_signal_after_context_shutdown() {
    assert_terminated_after_context_shutdown(|monitor| {
        monitor.run_with_signal(pending::<io::Result<()>>())
    })
    .await;
}

#[tokio::test]
async fn terminated_run_reports_workers_that_already_failed() {
    let dispatched = Arc::new(AtomicUsize::new(0));
    let monitor = stuck_monitor(dispatched.clone())
        .register(|_| {
            WorkerBuilder::new("failing")
                .backend(stream::iter([Err::<u32, _>(io::Error::other("lost"))]).boxed())
                .build(|_: u32| async {})
        })
        .with_terminator(async {});
    let context = monitor.context();
    let run = tokio::spawn(monitor.run());
    wait_dispatched(&dispatched).await;
    context.shutdown().unwrap();
    let result = tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .expect("the terminator must end the monitor")
        .unwrap();
    assert!(
        matches!(&result, Err(MonitorError::ExitError(error)) if error.0.len() == 1),
        "{result:?}"
    );
}
