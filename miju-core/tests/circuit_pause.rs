//! A circuit breaker does not hide a pause from an idle worker.

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use futures_channel::mpsc;
use futures_util::{FutureExt, StreamExt};
use miju_core::{
    backend::{Backend, BackendConfig, finalize::Ephemeral},
    task::{Task, builder::TaskBuilder, task_id::RandomId},
    worker::{
        builder::WorkerBuilder, context::WorkerContext, event::Event,
        ext::circuit_breaker::CircuitBreaker,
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

#[tokio::test]
async fn an_idle_worker_with_a_breaker_stays_paused_until_resumed() {
    let (tx, rx) = mpsc::unbounded();
    let ran = Arc::new(AtomicUsize::new(0));
    let counter = ran.clone();
    let ctx = WorkerContext::new("pause");
    let mut stream = WorkerBuilder::new(&ctx)
        .backend(ChannelBackend(rx))
        .break_circuit()
        .build(move |_: u32| {
            counter.fetch_add(1, Ordering::SeqCst);
            async {}
        })
        .stream()
        .boxed();
    assert!(matches!(stream.next().await, Some(Ok(Event::Start))));
    // Idle: the breaker has admitted the next task, and none has arrived.
    assert!(stream.next().now_or_never().is_none());

    ctx.pause().unwrap();
    tx.unbounded_send(task(1, 1)).unwrap();
    for _ in 0..4 {
        assert!(stream.next().now_or_never().is_none());
    }
    assert!(!ctx.is_ready());
    assert_eq!(ran.load(Ordering::SeqCst), 0);

    ctx.resume().unwrap();
    assert!(matches!(
        stream.next().now_or_never(),
        Some(Some(Ok(Event::Success(_))))
    ));
    assert_eq!(ran.load(Ordering::SeqCst), 1);
}
