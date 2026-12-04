//! Every handle of a shared backend reports the outcome of its own writes.

use std::{
    future::Future,
    sync::{Arc, Mutex},
    task::{Poll, Waker},
    time::Duration,
};

use futures_util::{FutureExt, SinkExt, future::poll_fn, stream, task::noop_waker_ref};
use miju_core::{
    backend::{
        memory::{MemorySink, MemoryStorageError},
        persistence::{Persisted, Persistence, TaskEvent},
    },
    task::Task,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use miju_workflow::in_memory::InMemoryWorkflow;

#[derive(Default)]
struct Gate {
    result: Option<Result<(), &'static str>>,
    waker: Option<Waker>,
}

/// Stores pushed tasks; the first `push_tasks` waits for [`GatedStore::release`].
#[derive(Clone, Default)]
struct GatedStore {
    stored: Arc<Mutex<Vec<Vec<u8>>>>,
    first: Arc<Mutex<Option<Arc<Mutex<Gate>>>>>,
}

impl GatedStore {
    fn gated() -> (Self, Arc<Mutex<Gate>>) {
        let gate = Arc::new(Mutex::new(Gate::default()));
        let store = Self::default();
        *store.first.lock().unwrap() = Some(gate.clone());
        (store, gate)
    }

    fn stored(&self) -> Vec<Vec<u8>> {
        self.stored.lock().unwrap().clone()
    }
}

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

impl Persistence for GatedStore {
    type Compact = Vec<u8>;
    type Response = Vec<u8>;
    type Error = MemoryStorageError;

    async fn register(&mut self, _: &WorkerContext) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn heartbeat(&mut self, _: &WorkerContext) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn fetch_next(&mut self, _: &WorkerContext) -> Result<Vec<Task<Vec<u8>>>, Self::Error> {
        Ok(Vec::new())
    }

    async fn reenqueue_abandoned(
        &mut self,
        _: Vec<Task<Vec<u8>>>,
        _: &WorkerContext,
    ) -> Result<u64, Self::Error> {
        Ok(0)
    }

    async fn handle_events(
        &mut self,
        _: Vec<TaskEvent<Vec<u8>>>,
        _: &WorkerContext,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn push_tasks(
        &mut self,
        tasks: Vec<Task<Vec<u8>>>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let gate = self.first.lock().unwrap().take();
        let stored = self.stored.clone();
        async move {
            if let Some(gate) = gate {
                poll_fn(|cx| {
                    let mut gate = gate.lock().unwrap();
                    let Some(result) = gate.result.take() else {
                        gate.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    };
                    Poll::Ready(result)
                })
                .await
                .map_err(|error| MemoryStorageError::Other(error.into()))?;
            }
            stored
                .lock()
                .unwrap()
                .extend(tasks.into_iter().map(|task| task.args));
            Ok(())
        }
    }
}

type Backend = miju_core::backend::ext::shared::Shared<InMemoryWorkflow<u32>>;

fn backend(store: GatedStore) -> Backend {
    let sink: Box<
        dyn futures_util::Sink<Task<Vec<u8>>, Error = MemoryStorageError> + Send + Sync + Unpin,
    > = Box::new(Persisted::new(store));
    InMemoryWorkflow::new_with(
        MemorySink::new(Arc::new(futures_util::lock::Mutex::new(sink))),
        Box::pin(stream::pending()),
    )
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    future.poll_unpin(&mut std::task::Context::from_waker(noop_waker_ref()))
}

const DEADLINE: Duration = Duration::from_secs(5);

#[tokio::test]
async fn each_producer_gets_the_result_of_its_own_write() {
    let (store, gate) = GatedStore::gated();
    let shared = backend(store.clone());
    let (mut a, mut b) = (shared.clone(), shared.clone());

    let mut send_a = a.send(Task::new(b"1".to_vec()));
    assert!(poll_once(&mut send_a).is_pending());
    let mut send_b = b.send(Task::new(b"2".to_vec()));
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

    assert!(
        matches!(&result_a, Err(error) if error.to_string().contains("write failed")),
        "a's task failed to store: {result_a:?}"
    );
    assert!(result_b.is_ok(), "b's task was stored: {result_b:?}");
    assert_eq!(store.stored(), [b"2".to_vec()]);
}

#[tokio::test]
async fn stopping_worker_leaves_a_producer_write_result_to_the_producer() {
    let (store, gate) = GatedStore::gated();
    let shared = backend(store.clone());
    let mut producer = shared.clone();

    let mut send = producer.send(Task::new(b"1".to_vec()));
    assert!(poll_once(&mut send).is_pending());

    let context = WorkerContext::new("stopping-worker");
    let worker = WorkerBuilder::new(&context)
        .backend(shared)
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
    assert!(
        matches!(&sent, Err(error) if error.to_string().contains("write failed")),
        "the producer's write failed: {sent:?}"
    );
    assert!(store.stored().is_empty());
}

#[tokio::test]
async fn a_dropped_handle_leaves_its_write_result_to_nobody() {
    let (store, gate) = GatedStore::gated();
    let shared = backend(store.clone());
    let (mut a, mut b) = (shared.clone(), shared.clone());

    let mut send_a = a.send(Task::new(b"1".to_vec()));
    assert!(poll_once(&mut send_a).is_pending());
    drop(send_a);
    drop(a);
    let mut send_b = b.send(Task::new(b"2".to_vec()));
    assert!(poll_once(&mut send_b).is_pending());
    release(&gate, Err("write failed"));

    let sent = tokio::time::timeout(DEADLINE, send_b)
        .await
        .expect("send finishes");
    assert!(sent.is_ok(), "b's task was stored: {sent:?}");
    assert_eq!(store.stored(), [b"2".to_vec()]);
}
