//! Every handler added to a monitor sees every worker's events, in order.

use futures_util::FutureExt;
use miju_core::{
    backend::{TaskSink, memory::MemoryStorage},
    monitor::Monitor,
    worker::{builder::WorkerBuilder, context::WorkerContext, event::Event},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, who: &'static str) -> impl Fn(&WorkerContext, &Event) + Send + Sync + use<> {
    let log = log.clone();
    move |_, event| log.lock().unwrap().push(format!("{who}:{event:?}"))
}

#[tokio::test]
async fn adding_a_handler_keeps_the_earlier_ones() {
    let log = Log::default();
    let monitor = Monitor::new()
        .on_event(record(&log, "first"))
        .register(|_| {
            let mut storage = MemoryStorage::new();
            storage.push(1_u32).now_or_never().unwrap().unwrap();
            WorkerBuilder::new("observed").backend(storage).build(
                |_: u32, worker: WorkerContext| async move {
                    worker.stop().unwrap();
                },
            )
        })
        .on_event(record(&log, "second"))
        .on_event(record(&log, "third"));
    tokio::time::timeout(Duration::from_secs(5), monitor.run())
        .await
        .unwrap()
        .unwrap();

    let log = log.lock().unwrap();
    let seen = |who: &str| -> Vec<_> {
        log.iter()
            .filter_map(|entry| entry.strip_prefix(who))
            .collect()
    };
    let first = seen("first:");
    assert!(first.contains(&"Start") && first.contains(&"Stop") && first.contains(&"Exit"));
    assert_eq!(seen("second:"), first);
    assert_eq!(seen("third:"), first);
    assert!(log[0].starts_with("first:") && log[1].starts_with("second:"));
}
