//! A Persisted worker that stops dispatching because of a readiness error, a
//! backend error or a stop racing its readiness check still receives the
//! events of its dispatched tasks, persists them and exits.

#![cfg(feature = "sleep")]

use std::{
    collections::VecDeque,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{Stream, StreamExt};
use miju_core::{
    backend::{
        Backend, BackendConfig, WireFormatBackend,
        codec::Codec,
        finalize::Durable,
        persistence::{Persisted, Persistence, TaskEvent, TaskPersistLayer},
    },
    error::{BoxDynError, WorkerError},
    task::{Task, builder::TaskBuilder, data::Data},
    worker::{
        builder::WorkerBuilder, context::WorkerContext, event::Event,
        ext::event_listener::EventListenerExt,
    },
};
use tokio::{
    sync::{Notify, Semaphore},
    task::JoinHandle,
};
use tower::{Layer, Service};

/// More dispatched completions than the event channel of `batch_size = 1` holds.
const IN_FLIGHT: u32 = 8;

#[derive(Clone, Copy, PartialEq)]
enum Failure {
    None,
    /// Every heartbeat waits for the gate and then fails.
    Heartbeat,
    /// Fetching fails once the queued batches are taken.
    Fetch,
}

#[derive(Default)]
struct Records {
    batches: VecDeque<Vec<Task<u32>>>,
    heartbeats: usize,
    completes: usize,
}

#[derive(Clone)]
struct Provider {
    records: Arc<Mutex<Records>>,
    failure: Failure,
    heartbeat_gate: Arc<Notify>,
}

impl Provider {
    fn new(failure: Failure, values: impl IntoIterator<Item = u32>) -> Self {
        let batch = values
            .into_iter()
            .map(|value| {
                TaskBuilder::new(value)
                    .task_id(u64::from(value).into())
                    .build()
            })
            .collect();
        let records = Records {
            batches: VecDeque::from([batch]),
            ..Records::default()
        };
        Self {
            records: Arc::new(Mutex::new(records)),
            failure,
            heartbeat_gate: Arc::default(),
        }
    }

    fn completes(&self) -> usize {
        self.records.lock().unwrap().completes
    }
}

impl Persistence for Provider {
    type Compact = u32;
    type Response = u32;
    type Error = io::Error;

    async fn register(&mut self, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }

    async fn heartbeat(&mut self, _: &WorkerContext) -> io::Result<()> {
        self.records.lock().unwrap().heartbeats += 1;
        if self.failure == Failure::Heartbeat {
            self.heartbeat_gate.notified().await;
            return Err(io::Error::other("heartbeat failed"));
        }
        Ok(())
    }

    async fn fetch_next(&mut self, _: &WorkerContext) -> io::Result<Vec<Task<u32>>> {
        let batch = self.records.lock().unwrap().batches.pop_front();
        match batch {
            Some(batch) => Ok(batch),
            None if self.failure == Failure::Fetch => Err(io::Error::other("fetch failed")),
            None => Ok(Vec::new()),
        }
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
        events: Vec<TaskEvent<u32>>,
        _: &WorkerContext,
    ) -> io::Result<()> {
        let completes = events
            .iter()
            .filter(|event| matches!(event, TaskEvent::Complete(_)))
            .count();
        self.records.lock().unwrap().completes += completes;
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

struct Adapter {
    driver: Persisted<Provider>,
    heartbeat: Duration,
}

impl Adapter {
    fn new(provider: &Provider, heartbeat: Duration) -> Self {
        Self {
            driver: Persisted::new(provider.clone()),
            heartbeat,
        }
    }
}

impl Backend for Adapter {
    type Task = Task<u32>;
    type Error = io::Error;

    fn poll_ready(&mut self, cx: &mut Context<'_>, worker: &WorkerContext) -> Poll<io::Result<()>> {
        self.driver.poll_ready(cx, worker, self.heartbeat)
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<io::Result<Task<u32>>>> {
        self.driver.poll_next(cx, worker)
    }

    fn poll_close(&mut self, cx: &mut Context<'_>, worker: &WorkerContext) -> Poll<io::Result<()>> {
        self.driver.poll_close(cx, worker)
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
        // An event channel of 4: later completions wait for the driver.
        self.driver.layer(NumberCodec, 1).persist_results(true)
    }
}

/// User middleware whose readiness fails once its flag is set.
#[derive(Clone)]
struct FailReadyLayer(Arc<AtomicBool>);

impl<S> Layer<S> for FailReadyLayer {
    type Service = FailReady<S>;

    fn layer(&self, inner: S) -> FailReady<S> {
        FailReady(inner, self.0.clone())
    }
}

#[derive(Clone)]
struct FailReady<S>(S, Arc<AtomicBool>);

impl<S: Service<Task<u32>, Error = BoxDynError>> Service<Task<u32>> for FailReady<S> {
    type Response = S::Response;
    type Error = BoxDynError;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxDynError>> {
        if self.1.load(Ordering::SeqCst) {
            return Poll::Ready(Err("readiness failed".into()));
        }
        self.0.poll_ready(cx)
    }

    fn call(&mut self, task: Task<u32>) -> S::Future {
        self.0.call(task)
    }
}

#[derive(Clone)]
struct Handlers {
    gate: Arc<Semaphore>,
    started: Arc<AtomicUsize>,
    fail_readiness: Arc<AtomicBool>,
}

impl Handlers {
    fn new() -> Self {
        Self {
            gate: Arc::new(Semaphore::new(0)),
            started: Arc::default(),
            fail_readiness: Arc::default(),
        }
    }

    async fn until_all_started(&self) {
        for _ in 0..400 {
            if self.started.load(Ordering::SeqCst) == IN_FLIGHT as usize {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("tasks were not dispatched");
    }

    fn release(&self) {
        self.gate.add_permits(IN_FLIGHT as usize);
    }
}

/// Task `0` makes the next readiness check fail; the others wait for the gate.
async fn handler(value: u32, handlers: Data<Handlers>) -> io::Result<u32> {
    if value == 0 {
        handlers.fail_readiness.store(true, Ordering::SeqCst);
        return Ok(0);
    }
    handlers.started.fetch_add(1, Ordering::SeqCst);
    handlers.gate.acquire().await.unwrap().forget();
    Ok(value)
}

/// Keeps consuming the stream after errors and records every item.
fn consume(
    stream: impl Stream<Item = Result<Event, WorkerError>> + Send + 'static,
) -> JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let mut stream = std::pin::pin!(stream);
        let mut items = Vec::new();
        while let Some(item) = stream.next().await {
            items.push(match item {
                Ok(Event::Error(error)) => format!("Error({error})"),
                Ok(event) => format!("{event:?}"),
                Err(error) => format!("WorkerError({error})"),
            });
        }
        items
    })
}

async fn finish(consumer: JoinHandle<Vec<String>>, provider: &Provider) -> Vec<String> {
    tokio::time::timeout(Duration::from_secs(5), consumer)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "worker never finished draining; persisted completions: {}",
                provider.completes()
            )
        })
        .unwrap()
}

#[tokio::test]
async fn readiness_error_drains_dispatched_completions_before_exit() {
    let provider = Provider::new(Failure::None, (1..=IN_FLIGHT).chain([0]));
    let handlers = Handlers::new();
    let worker = WorkerBuilder::new("readiness-error-drain")
        .backend(Adapter::new(&provider, Duration::from_secs(3600)))
        .data(handlers.clone())
        .layer(FailReadyLayer(handlers.fail_readiness.clone()))
        .build(handler);
    let run = tokio::spawn(worker.run());
    handlers.until_all_started().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(handlers.fail_readiness.load(Ordering::SeqCst));
    handlers.release();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "worker never finished after a readiness error; persisted completions: {}",
                provider.completes()
            )
        })
        .unwrap()
        .unwrap();
    assert_eq!(provider.completes(), IN_FLIGHT as usize + 1);
}

#[tokio::test]
async fn stop_during_backend_readiness_is_graceful_and_drains() {
    let provider = Provider::new(Failure::None, 1..=IN_FLIGHT);
    let handlers = Handlers::new();
    let ctx = WorkerContext::new("stop-during-readiness");
    let started = handlers.started.clone();
    let worker = WorkerBuilder::new(&ctx)
        .backend(Adapter::new(&provider, Duration::from_millis(20)))
        .data(handlers.clone())
        // `Persisted::poll_ready` emits the heartbeat, after the worker's own
        // shutdown check and before the service's readiness check.
        .on_event(move |worker, event| {
            if matches!(event, Event::HeartBeat)
                && started.load(Ordering::SeqCst) == IN_FLIGHT as usize
                && worker.is_running()
            {
                worker.stop().unwrap();
            }
        })
        .build(handler);
    let consumer = consume(worker.stream());
    handlers.until_all_started().await;
    for _ in 0..400 {
        if ctx.is_shutting_down() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(ctx.is_shutting_down());
    handlers.release();
    let items = finish(consumer, &provider).await;
    assert!(
        !items
            .iter()
            .any(|item| item.starts_with("Error") || item.starts_with("WorkerError")),
        "a graceful stop was reported as an error: {items:?}"
    );
    assert_eq!(items.last().map(String::as_str), Some("Exit"));
    assert_eq!(provider.completes(), IN_FLIGHT as usize);
}

#[tokio::test]
async fn retained_stream_drains_dispatched_completions_after_a_backend_error() {
    for failure in [Failure::Heartbeat, Failure::Fetch] {
        let provider = Provider::new(failure, 1..=IN_FLIGHT);
        let handlers = Handlers::new();
        let heartbeat = match failure {
            Failure::Heartbeat => Duration::from_millis(20),
            _ => Duration::from_secs(3600),
        };
        let worker = WorkerBuilder::new("backend-error-drain")
            .backend(Adapter::new(&provider, heartbeat))
            .data(handlers.clone())
            .build(handler);
        let consumer = consume(worker.stream());
        handlers.until_all_started().await;
        if failure == Failure::Heartbeat {
            // Completions fill the channel while the heartbeat is pending.
            for _ in 0..400 {
                if provider.records.lock().unwrap().heartbeats > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            handlers.release();
            tokio::time::sleep(Duration::from_millis(50)).await;
            provider.heartbeat_gate.notify_one();
        } else {
            tokio::time::sleep(Duration::from_millis(20)).await;
            handlers.release();
        }
        let items = finish(consumer, &provider).await;
        let errors: Vec<_> = items
            .iter()
            .filter(|item| item.starts_with("WorkerError"))
            .collect();
        assert_eq!(errors.len(), 1, "{items:?}");
        assert_eq!(items.last().map(String::as_str), Some("Exit"));
        assert_eq!(provider.completes(), IN_FLIGHT as usize);
    }
}
