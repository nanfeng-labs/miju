//! A rejected second delivery of a running task never ran, so a circuit breaker
//! does not count it as a failure or as a recovery probe.

#![cfg(feature = "task-context")]

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures_channel::mpsc;
use futures_util::{FutureExt, StreamExt};
use miju_core::{
    backend::{Backend, BackendConfig, finalize::Ephemeral},
    task::{Task, builder::TaskBuilder, task_id::RandomId},
    worker::{
        builder::WorkerBuilder,
        context::WorkerContext,
        event::Event,
        ext::circuit_breaker::{CircuitBreaker, config::CircuitBreakerConfig},
    },
};
use tower_layer::Identity;

/// Always ready; yields tasks as they are sent.
struct ChannelBackend(mpsc::UnboundedReceiver<Task<u32>>);

impl Backend for ChannelBackend {
    type Task = Task<u32>;
    type Error = io::Error;
    fn poll_ready(&mut self, _: &mut Context<'_>, _: &WorkerContext) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Option<io::Result<Task<u32>>>> {
        self.0.poll_next_unpin(cx).map(|task| task.map(Ok))
    }
    fn poll_close(&mut self, _: &mut Context<'_>, _: &WorkerContext) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl BackendConfig for ChannelBackend {
    type Args = u32;
    type Id = RandomId;
    type Kind = Ephemeral;
    type Config = ();
    type Layer = Identity;
    fn config(&self) -> &() {
        &()
    }
    fn middleware(&mut self, _: &mut WorkerContext) -> Identity {
        Identity::new()
    }
}

fn task(id: u64, value: u32) -> Task<u32> {
    TaskBuilder::new(value).task_id(id.into()).build()
}

const SLOW: u32 = 0;
const FAILING: u32 = 1;
const HEALTHY: u32 = 2;

/// Runs `tasks` until nothing more can run and returns how many healthy ones did.
async fn healthy_runs(tasks: Vec<Task<u32>>, config: CircuitBreakerConfig) -> usize {
    let (tx, rx) = mpsc::unbounded();
    for task in tasks {
        tx.unbounded_send(task).unwrap();
    }
    let ran = Arc::new(AtomicUsize::new(0));
    let counter = ran.clone();
    let mut stream = WorkerBuilder::new("circuit-duplicates")
        .backend(ChannelBackend(rx))
        .break_circuit_with(config)
        .build(move |value: u32| {
            let counter = counter.clone();
            async move {
                match value {
                    SLOW => std::future::pending().await,
                    FAILING => return Err(io::Error::other("expected failure")),
                    _ => counter.fetch_add(1, Ordering::SeqCst),
                };
                Ok(())
            }
        })
        .stream()
        .boxed();
    assert!(matches!(stream.next().await, Some(Ok(Event::Start))));
    while let Some(event) = stream.next().now_or_never() {
        event.unwrap().unwrap();
    }
    ran.load(Ordering::SeqCst)
}

#[tokio::test]
async fn rejected_duplicates_do_not_open_the_circuit() {
    let config = CircuitBreakerConfig::default()
        .failure_threshold(2)
        .recovery_timeout(Duration::from_secs(60));
    let tasks = vec![
        task(1, SLOW),
        task(1, SLOW),
        task(1, SLOW),
        task(1, SLOW),
        task(2, HEALTHY),
    ];
    assert_eq!(healthy_runs(tasks, config.clone()).await, 1);

    // Failures of tasks that did run still open it.
    let tasks = vec![task(1, FAILING), task(2, FAILING), task(3, HEALTHY)];
    assert_eq!(healthy_runs(tasks, config).await, 0);
}

#[tokio::test]
async fn rejected_duplicates_do_not_use_up_recovery_probes() {
    let (tx, rx) = mpsc::unbounded();
    let ran = Arc::new(AtomicUsize::new(0));
    let counter = ran.clone();
    let mut stream = WorkerBuilder::new("circuit-probes")
        .backend(ChannelBackend(rx))
        .break_circuit_with(
            CircuitBreakerConfig::default()
                .failure_threshold(1)
                .recovery_timeout(Duration::from_millis(300))
                .half_open_max_calls(1),
        )
        .build(move |value: u32| {
            let counter = counter.clone();
            async move {
                match value {
                    SLOW => std::future::pending().await,
                    FAILING => return Err(io::Error::other("expected failure")),
                    _ => counter.fetch_add(1, Ordering::SeqCst),
                };
                Ok(())
            }
        })
        .stream()
        .boxed();
    assert!(matches!(stream.next().await, Some(Ok(Event::Start))));
    tx.unbounded_send(task(1, SLOW)).unwrap();
    tx.unbounded_send(task(2, FAILING)).unwrap();
    assert!(matches!(stream.next().await, Some(Ok(Event::Error(_)))));
    assert!(stream.next().now_or_never().is_none());

    tokio::time::sleep(Duration::from_millis(350)).await;
    for _ in 0..5 {
        tx.unbounded_send(task(1, SLOW)).unwrap();
    }
    tx.unbounded_send(task(3, HEALTHY)).unwrap();
    for _ in 0..5 {
        assert!(matches!(
            stream.next().now_or_never(),
            Some(Some(Ok(Event::Error(_))))
        ));
    }
    assert!(matches!(
        stream.next().now_or_never(),
        Some(Some(Ok(Event::Success(_))))
    ));
    assert_eq!(ran.load(Ordering::SeqCst), 1);
}
