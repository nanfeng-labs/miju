//! Each `MemorySink` handle reports the outcome of its own tasks, and the
//! worker never takes a producer's write result.
#![cfg(feature = "sleep")]

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use futures_util::{
    FutureExt, Sink, SinkExt, future::poll_fn, lock::Mutex as AsyncMutex, stream,
    task::noop_waker_ref,
};
use miju_core::{
    backend::{
        Backend,
        memory::{MemorySink, MemoryStorage, MemoryStorageError},
        persistence::{Persisted, Persistence, TaskEvent},
    },
    task::{Task, builder::TaskBuilder},
    worker::{builder::WorkerBuilder, context::WorkerContext},
};

const DEADLINE: Duration = Duration::from_secs(5);

/// The outcome of the first write, decided by the test.
#[derive(Default)]
struct Gate {
    result: Option<Result<(), &'static str>>,
    waker: Option<Waker>,
}

type SharedGate = Arc<Mutex<Gate>>;

fn release(gate: &Mutex<Gate>, result: Result<(), &'static str>) {
    let waker = {
        let mut gate = gate.lock().unwrap();
        gate.result = Some(result);
        gate.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

fn poll_gate(gate: &Mutex<Gate>, cx: &Context<'_>) -> Poll<Result<(), MemoryStorageError>> {
    let mut gate = gate.lock().unwrap();
    let Some(result) = gate.result.take() else {
        gate.waker = Some(cx.waker().clone());
        return Poll::Pending;
    };
    Poll::Ready(result.map_err(|error| MemoryStorageError::Other(error.into())))
}

/// Stores pushed tasks; the first `push_tasks` waits for the gate.
#[derive(Clone, Default)]
struct GatedStore {
    stored: Arc<Mutex<Vec<u32>>>,
    first: Arc<Mutex<Option<SharedGate>>>,
}

impl Persistence for GatedStore {
    type Compact = u32;
    type Response = u32;
    type Error = MemoryStorageError;

    async fn register(&mut self, _: &WorkerContext) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn heartbeat(&mut self, _: &WorkerContext) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn fetch_next(&mut self, _: &WorkerContext) -> Result<Vec<Task<u32>>, Self::Error> {
        Ok(Vec::new())
    }

    async fn reenqueue_abandoned(
        &mut self,
        _: Vec<Task<u32>>,
        _: &WorkerContext,
    ) -> Result<u64, Self::Error> {
        Ok(0)
    }

    async fn handle_events(
        &mut self,
        _: Vec<TaskEvent<u32>>,
        _: &WorkerContext,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn push_tasks(
        &mut self,
        tasks: Vec<Task<u32>>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let gate = self.first.lock().unwrap().take();
        let stored = self.stored.clone();
        async move {
            if let Some(gate) = gate {
                poll_fn(|cx| poll_gate(&gate, cx)).await?;
            }
            stored
                .lock()
                .unwrap()
                .extend(tasks.into_iter().map(|task| task.args));
            Ok(())
        }
    }
}

type Boxed = Box<dyn Sink<Task<u32>, Error = MemoryStorageError> + Send + Sync + Unpin>;

fn persisted() -> (MemorySink<u32>, GatedStore, SharedGate) {
    let gate = SharedGate::default();
    let store = GatedStore::default();
    *store.first.lock().unwrap() = Some(gate.clone());
    let sink: Boxed = Box::new(Persisted::new(store.clone()));
    (
        MemorySink::new(Arc::new(AsyncMutex::new(sink))),
        store,
        gate,
    )
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    future.poll_unpin(&mut Context::from_waker(noop_waker_ref()))
}

fn failed(result: &Result<(), MemoryStorageError>) -> bool {
    matches!(result, Err(error) if error.to_string().contains("write failed"))
}

#[tokio::test]
async fn each_clone_gets_the_result_of_its_own_write() {
    let (mut a, store, gate) = persisted();
    let mut b = a.clone();

    let mut send_a = a.send(Task::new(1));
    assert!(poll_once(&mut send_a).is_pending());
    let mut send_b = b.send(Task::new(2));
    let early_b = poll_once(&mut send_b);
    release(&gate, Err("write failed"));

    // Poll `b` before `a`, so `b` is the first to observe the failed write.
    let (result_b, result_a) = tokio::time::timeout(DEADLINE, async {
        match early_b {
            Poll::Ready(result_b) => (result_b, send_a.await),
            Poll::Pending => futures_util::join!(send_b, send_a),
        }
    })
    .await
    .expect("both sends finish");

    assert!(failed(&result_a), "a's task was not stored: {result_a:?}");
    assert!(result_b.is_ok(), "b's task was stored: {result_b:?}");
    assert_eq!(*store.stored.lock().unwrap(), [2]);
}

#[tokio::test]
async fn stopping_worker_leaves_a_producer_write_result_to_the_producer() {
    let (mut producer, store, gate) = persisted();
    let backend = MemoryStorage::new_with(producer.clone(), Box::pin(stream::pending()));

    let mut send = producer.send(Task::new(1));
    assert!(poll_once(&mut send).is_pending());

    let context = WorkerContext::new("stopping-worker");
    let worker = WorkerBuilder::new(&context)
        .backend(backend)
        .build(|_: u32| async {});
    let mut run = Box::pin(worker.run());
    assert!(poll_once(&mut run).is_pending());
    context.stop().unwrap();
    let stopping = poll_once(&mut run);
    release(&gate, Err("write failed"));

    let run = match stopping {
        Poll::Ready(result) => result,
        Poll::Pending => tokio::time::timeout(DEADLINE, run)
            .await
            .expect("worker stops"),
    };
    let sent = tokio::time::timeout(DEADLINE, send)
        .await
        .expect("send finishes");

    assert!(run.is_ok(), "the worker wrote nothing: {run:?}");
    assert!(failed(&sent), "the producer's write failed: {sent:?}");
    assert!(store.stored.lock().unwrap().is_empty());
}

/// Buffers tasks and writes them on flush; readiness first finishes a pending
/// write, the way `futures` buffering sinks do.
struct EagerSink {
    gate: SharedGate,
    buffered: Vec<u32>,
}

impl EagerSink {
    fn poll_write(&mut self, cx: &Context<'_>) -> Poll<Result<(), MemoryStorageError>> {
        if self.buffered.is_empty() {
            return Poll::Ready(Ok(()));
        }
        let result = std::task::ready!(poll_gate(&self.gate, cx));
        self.buffered.clear();
        Poll::Ready(result)
    }
}

impl Sink<Task<u32>> for EagerSink {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_write(cx)
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        self.get_mut().buffered.push(task.args);
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_write(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_write(cx)
    }
}

#[tokio::test]
async fn worker_readiness_leaves_a_producer_write_result_to_the_producer() {
    let gate = SharedGate::default();
    let sink: Boxed = Box::new(EagerSink {
        gate: gate.clone(),
        buffered: Vec::new(),
    });
    let mut producer = MemorySink::new(Arc::new(AsyncMutex::new(sink)));
    let mut backend = MemoryStorage::new_with(producer.clone(), Box::pin(stream::pending()));
    let worker = WorkerContext::new("ready-worker");
    let mut cx = Context::from_waker(noop_waker_ref());

    let mut send = producer.send(Task::new(1));
    assert!(poll_once(&mut send).is_pending());
    assert!(matches!(
        Backend::poll_ready(&mut backend, &mut cx, &worker),
        Poll::Ready(Ok(()))
    ));
    release(&gate, Err("write failed"));
    assert!(matches!(
        Backend::poll_ready(&mut backend, &mut cx, &worker),
        Poll::Ready(Ok(()))
    ));

    let sent = tokio::time::timeout(DEADLINE, send)
        .await
        .expect("send finishes");
    assert!(failed(&sent), "the producer's write failed: {sent:?}");
}

#[tokio::test]
async fn a_dropped_sender_leaves_its_write_result_to_nobody() {
    let (mut a, store, gate) = persisted();
    let mut b = a.clone();

    let mut send_a = a.send(TaskBuilder::new(1).idempotency_key("one").build());
    assert!(poll_once(&mut send_a).is_pending());
    drop(send_a);
    drop(a);
    let mut send_b = b.send(Task::new(2));
    assert!(poll_once(&mut send_b).is_pending());
    release(&gate, Err("write failed"));

    let sent = tokio::time::timeout(DEADLINE, send_b)
        .await
        .expect("send finishes");
    assert!(sent.is_ok(), "b's task was stored: {sent:?}");

    // The abandoned task was never stored, so its key is free for a retry.
    let retried = tokio::time::timeout(
        DEADLINE,
        b.send(TaskBuilder::new(3).idempotency_key("one").build()),
    )
    .await
    .expect("retry finishes");
    assert!(retried.is_ok(), "{retried:?}");
    assert_eq!(*store.stored.lock().unwrap(), [2, 3]);
}
