//! A persistence provider sees the workers that share one driver as a single worker.

#![cfg(all(feature = "shared", feature = "sleep"))]

use std::{
    collections::{BTreeSet, VecDeque},
    io,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use miju_core::{
    backend::{
        Backend, BackendConfig, WireFormatBackend,
        codec::Codec,
        ext::shared::Shared,
        finalize::Durable,
        persistence::{Persisted, Persistence, TaskEvent, TaskPersistLayer},
    },
    task::{Task, builder::TaskBuilder, data::Data},
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use tower::limit::ConcurrencyLimitLayer;

#[derive(Debug, Default)]
struct Records {
    tasks: VecDeque<Task<u32>>,
    calls: Vec<(&'static str, String)>,
}

#[derive(Clone, Debug, Default)]
struct Provider(Arc<Mutex<Records>>);

impl Provider {
    fn record(&self, op: &'static str, worker: &WorkerContext) {
        self.0.lock().unwrap().calls.push((op, worker.name()));
    }

    fn take_calls(&self) -> Vec<(&'static str, String)> {
        std::mem::take(&mut self.0.lock().unwrap().calls)
    }
}

impl Persistence for Provider {
    type Compact = u32;
    type Response = u32;
    type Error = io::Error;

    async fn register(&mut self, worker: &WorkerContext) -> io::Result<()> {
        self.record("register", worker);
        Ok(())
    }
    async fn heartbeat(&mut self, worker: &WorkerContext) -> io::Result<()> {
        // The name is shared, but the context is that of a worker still running.
        assert!(!worker.is_terminated());
        self.record("heartbeat", worker);
        Ok(())
    }
    async fn fetch_next(&mut self, worker: &WorkerContext) -> io::Result<Vec<Task<u32>>> {
        self.record("fetch", worker);
        Ok(self
            .0
            .lock()
            .unwrap()
            .tasks
            .pop_front()
            .into_iter()
            .collect())
    }
    async fn reenqueue_abandoned(
        &mut self,
        tasks: Vec<Task<u32>>,
        _: &WorkerContext,
    ) -> io::Result<u64> {
        Ok(tasks.len() as u64)
    }
    async fn handle_events(
        &mut self,
        _: Vec<TaskEvent<u32>>,
        worker: &WorkerContext,
    ) -> io::Result<()> {
        self.record("events", worker);
        Ok(())
    }
    async fn push_tasks(&mut self, _: Vec<Task<u32>>) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct NumberCodec;

impl Codec<u32> for NumberCodec {
    type Compact = u32;
    type Error = io::Error;
    fn encode(&self, value: &u32) -> io::Result<u32> {
        Ok(*value)
    }
    fn decode(&self, value: &u32) -> io::Result<u32> {
        Ok(*value)
    }
}

#[derive(Clone)]
struct Adapter(Persisted<Provider>);

impl Backend for Adapter {
    type Task = Task<u32>;
    type Error = io::Error;
    fn poll_ready(&mut self, cx: &mut Context<'_>, worker: &WorkerContext) -> Poll<io::Result<()>> {
        self.0.poll_ready(cx, worker, Duration::from_millis(50))
    }
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<io::Result<Task<u32>>>> {
        self.0.poll_next(cx, worker)
    }
    fn poll_close(&mut self, cx: &mut Context<'_>, worker: &WorkerContext) -> Poll<io::Result<()>> {
        self.0.poll_close(cx, worker)
    }
}

impl WireFormatBackend for Adapter {
    type Codec = NumberCodec;
    type Compact = u32;
    fn codec(&self) -> &NumberCodec {
        &NumberCodec
    }
}

impl BackendConfig for Adapter {
    type Args = u32;
    type Id = String;
    type Kind = Durable;
    type Config = ();
    type Layer = TaskPersistLayer<NumberCodec, u32>;
    fn config(&self) -> &() {
        &()
    }
    fn middleware(&mut self, _: &mut WorkerContext) -> Self::Layer {
        self.0
            .shared_layer(NumberCodec, 2)
            .lock_tasks(true)
            .persist_results(true)
    }
}

type Handled = Arc<Mutex<BTreeSet<String>>>;

async fn handle(value: u32, worker: WorkerContext, handled: Data<Handled>) -> io::Result<u32> {
    handled.lock().unwrap().insert(worker.name());
    tokio::time::sleep(Duration::from_millis(10)).await;
    Ok(value)
}

#[tokio::test]
async fn provider_calls_of_a_shared_driver_use_the_registered_worker() {
    let provider = Provider::default();
    provider
        .0
        .lock()
        .unwrap()
        .tasks
        .extend((1..=20).map(|value: u32| {
            TaskBuilder::new(value)
                .task_id(u64::from(value).into())
                .build()
        }));
    let shared = Shared::new(Adapter(Persisted::new(provider.clone())));
    let handled = Handled::default();
    let contexts = ["first", "second"].map(WorkerContext::new);
    let [first, second] = contexts.each_ref().map(|context| {
        let worker = WorkerBuilder::new(context)
            .backend(shared.clone())
            .data(handled.clone())
            // Leaves tasks for the other worker.
            .layer(ConcurrencyLimitLayer::new(1))
            .build(handle);
        tokio::spawn(worker.run())
    });
    tokio::time::sleep(Duration::from_millis(400)).await;

    let calls = provider.take_calls();
    assert_eq!(calls[0].0, "register");
    let registered = calls[0].1.clone();
    for operation in ["fetch", "events", "heartbeat"] {
        assert!(
            calls.iter().any(|(name, _)| *name == operation),
            "{calls:?}"
        );
    }
    assert!(
        calls.iter().all(|(_, worker)| *worker == registered),
        "every call must use {registered}: {calls:?}"
    );
    assert_eq!(handled.lock().unwrap().len(), 2, "both workers run tasks");

    // The provider keeps seeing the registered worker alive after it exits.
    let [stopped, remaining] = if registered == "first" {
        [(&contexts[0], first), (&contexts[1], second)]
    } else {
        [(&contexts[1], second), (&contexts[0], first)]
    };
    stopped.0.stop().unwrap();
    stopped.1.await.unwrap().unwrap();
    provider.take_calls();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let calls = provider.take_calls();
    assert!(
        calls.contains(&("heartbeat", registered.clone())),
        "{calls:?}"
    );
    assert!(
        calls.iter().all(|(_, worker)| *worker == registered),
        "{calls:?}"
    );
    remaining.0.stop().unwrap();
    remaining.1.await.unwrap().unwrap();
}
