//! A worker's listener sees events emitted through any clone of its context.

use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{FutureExt, StreamExt, stream};
use miju_core::{
    backend::memory::MemoryStorage,
    error::WorkerError,
    monitor::Monitor,
    worker::{
        builder::WorkerBuilder, context::WorkerContext, event::Event,
        ext::event_listener::EventListenerExt,
    },
};

#[derive(Default, Clone)]
struct Seen(Arc<Mutex<Vec<String>>>);

impl Seen {
    fn recorder(&self) -> impl Fn(&WorkerContext, &Event) + Send + Sync + use<> {
        let seen = self.0.clone();
        move |_, event| seen.lock().unwrap().push(format!("{event:?}"))
    }

    fn count(&self, name: &str) -> usize {
        let seen = self.0.lock().unwrap();
        seen.iter().filter(|event| *event == name).count()
    }
}

async fn stop_soon(ctx: WorkerContext) -> Result<(), WorkerError> {
    tokio::time::sleep(Duration::from_millis(10)).await;
    ctx.stop()
}

#[tokio::test]
async fn events_from_the_callers_context_reach_the_listener() {
    let ctx = WorkerContext::new("caller");
    let seen = Seen::default();
    let mut stream = WorkerBuilder::new(&ctx)
        .backend(MemoryStorage::<u32>::new())
        .on_event(seen.recorder())
        .build(|_: u32| async {})
        .stream();
    ctx.emit("nobody runs yet");
    assert!(matches!(stream.next().await, Some(Ok(Event::Start))));
    assert!(stream.next().now_or_never().is_none());
    ctx.emit("custom");
    ctx.stop().unwrap();
    ctx.stop().unwrap();
    while stream.next().await.is_some() {}
    for (event, times) in [("Start", 1), ("Custom(..)", 1), ("Stop", 1), ("Exit", 1)] {
        assert_eq!(seen.count(event), times, "{event}");
    }
    drop(stream);
    ctx.emit("the worker is gone");
    assert_eq!(seen.count("Custom(..)"), 1);
}

#[tokio::test]
async fn stops_requested_by_the_run_helpers_reach_the_listener() {
    let seen = Seen::default();
    let worker = || {
        WorkerBuilder::new("helpers")
            .backend(MemoryStorage::<u32>::new())
            .on_event(seen.recorder())
            .build(|_: u32| async {})
    };
    worker().run_with_ctx(stop_soon).await.unwrap();
    assert_eq!(seen.count("Stop"), 1);
    worker()
        .run_until(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok::<(), WorkerError>(())
        })
        .await
        .unwrap();
    assert_eq!(seen.count("Stop"), 2);
}

#[tokio::test]
async fn a_monitored_worker_and_its_monitor_both_see_a_shutdown() {
    let ctx = WorkerContext::new("monitored");
    let (worker_seen, monitor_seen) = (Seen::default(), Seen::default());
    let (factory_ctx, factory_seen) = (ctx.clone(), worker_seen.clone());
    Monitor::new()
        .register(move |_| {
            WorkerBuilder::new(&factory_ctx)
                .backend(MemoryStorage::<u32>::new())
                .on_event(factory_seen.recorder())
                .build(|_: u32| async {})
        })
        .on_event(monitor_seen.recorder())
        .run_with_signal(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            // The context the application kept reaches both listeners too.
            ctx.emit("from the application");
            Ok(())
        })
        .await
        .unwrap();
    for seen in [worker_seen, monitor_seen] {
        assert_eq!(seen.count("Stop"), 1);
        assert_eq!(seen.count("Custom(..)"), 1);
        assert_eq!(seen.count("Exit"), 1);
    }
}

#[tokio::test]
async fn a_restarted_worker_replaces_the_failed_workers_listener() {
    let runs: Vec<_> = (0..3).map(|_| Seen::default()).collect();
    let factory_runs = runs.clone();
    let monitor = Monitor::new()
        .register(move |restarts| {
            let tasks = if restarts < 2 {
                stream::iter([Err::<u32, _>(io::Error::other("unavailable"))]).boxed()
            } else {
                stream::pending().boxed()
            };
            WorkerBuilder::new("restarted")
                .backend(tasks)
                .on_event(factory_runs[restarts].recorder())
                .build(|_: u32| async {})
        })
        .should_restart(|_, _| true);
    let ctx = monitor.context();
    let run = tokio::spawn(monitor.run());
    while runs[2].count("Start") == 0 {
        tokio::task::yield_now().await;
    }
    ctx.shutdown().unwrap();
    run.await.unwrap().unwrap();
    let stops: Vec<_> = runs.iter().map(|seen| seen.count("Stop")).collect();
    assert_eq!(stops, [0, 0, 1]);
}

#[tokio::test]
async fn a_rejected_worker_does_not_take_over_the_events() {
    let ctx = WorkerContext::new("shared-context");
    let (owner_seen, rejected_seen) = (Seen::default(), Seen::default());
    let worker = |seen: &Seen| {
        WorkerBuilder::new(&ctx)
            .backend(MemoryStorage::<u32>::new())
            .on_event(seen.recorder())
            .build(|_: u32| async {})
            .stream()
    };
    let mut owner = worker(&owner_seen);
    assert!(matches!(owner.next().await, Some(Ok(Event::Start))));
    let mut rejected = worker(&rejected_seen);
    assert!(matches!(rejected.next().await, Some(Err(_))));
    ctx.stop().unwrap();
    assert_eq!(owner_seen.count("Stop"), 1);
    assert_eq!(rejected_seen.count("Stop"), 0);
}

#[tokio::test]
async fn a_listener_that_keeps_the_context_is_released_with_the_worker() {
    let ctx = WorkerContext::new("captured");
    let marker = Arc::new(());
    let (captured, held) = (ctx.clone(), marker.clone());
    let mut stream = WorkerBuilder::new(&ctx)
        .backend(MemoryStorage::<u32>::new())
        .on_event(move |_, event| {
            let _ = &held;
            if matches!(event, Event::Start) {
                captured.stop().unwrap();
            }
        })
        .build(|_: u32| async {})
        .stream();
    while stream.next().await.is_some() {}
    drop(stream);
    assert_eq!(Arc::strong_count(&marker), 1);
}
