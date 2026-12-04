//! A worker that stops leaves a `CustomBackend`'s sink to the producers that
//! send through it.

#![cfg(feature = "shared")]

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use futures_util::{FutureExt, Sink, SinkExt, stream, task::noop_waker_ref};
use miju_core::{
    backend::{
        codec::Codec,
        custom::{BackendBuilder, CustomBackend, CustomBackendError},
        ext::{BackendExt, shared::Shared, with_codec::WithCodec},
    },
    error::BoxDynError,
    task::Task,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};

const DEADLINE: Duration = Duration::from_secs(5);

/// The outcome of a pending write, decided by the test.
#[derive(Default)]
struct Gate {
    result: Option<Result<(), &'static str>>,
    waker: Option<Waker>,
}

/// The database: stored tasks, and a gate the next write waits for.
#[derive(Clone, Default)]
struct Store {
    stored: Arc<Mutex<Vec<u32>>>,
    gate: Arc<Mutex<Option<Gate>>>,
}

impl Store {
    fn hold_next_write(&self) {
        *self.gate.lock().unwrap() = Some(Gate::default());
    }

    fn release(&self, result: Result<(), &'static str>) {
        let waker = self.gate.lock().unwrap().as_mut().and_then(|gate| {
            gate.result = Some(result);
            gate.waker.take()
        });
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn stored(&self) -> Vec<u32> {
        self.stored.lock().unwrap().clone()
    }
}

/// Buffers tasks and writes them in one batch on flush or close, like a
/// database sink: one result covers everything sent since the last write.
struct BatchSink {
    store: Store,
    buffered: Vec<u32>,
    closed: bool,
}

impl BatchSink {
    fn poll_write(&mut self, cx: &Context<'_>) -> Poll<Result<(), BoxDynError>> {
        if self.buffered.is_empty() {
            return Poll::Ready(Ok(()));
        }
        let mut gate = self.store.gate.lock().unwrap();
        if let Some(held) = gate.as_mut() {
            let Some(result) = held.result.take() else {
                held.waker = Some(cx.waker().clone());
                return Poll::Pending;
            };
            *gate = None;
            if let Err(error) = result {
                self.buffered.clear();
                return Poll::Ready(Err(error.into()));
            }
        }
        drop(gate);
        self.store.stored.lock().unwrap().append(&mut self.buffered);
        Poll::Ready(Ok(()))
    }
}

impl Sink<Task<u32>> for BatchSink {
    type Error = BoxDynError;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.closed {
            return Poll::Ready(Err("sink closed".into()));
        }
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        if self.closed {
            return Err("sink closed".into());
        }
        self.get_mut().buffered.push(task.args);
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().poll_write(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        let result = std::task::ready!(this.poll_write(cx));
        this.closed = true;
        Poll::Ready(result)
    }
}

#[derive(Clone)]
struct Number;

impl Codec<u32> for Number {
    type Compact = u32;
    type Error = Infallible;

    fn encode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }

    fn decode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
}

type Fetch = stream::Pending<Result<Option<Task<u32>>, BoxDynError>>;

type SharedBackend = Shared<WithCodec<CustomBackend<u32, Store, Fetch, BatchSink>, Number>>;

fn shared_backend(store: &Store) -> SharedBackend {
    BackendBuilder::new()
        .database(store.clone())
        .fetcher(|_, _, _| stream::pending())
        .sink(|store, _| BatchSink {
            store: store.clone(),
            buffered: Vec::new(),
            closed: false,
        })
        .build()
        .unwrap()
        .with_codec(Number)
        .shared()
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    future.poll_unpin(&mut Context::from_waker(noop_waker_ref()))
}

fn failed(result: &Result<(), CustomBackendError>) -> bool {
    matches!(result, Err(error) if error.to_string().contains("write failed"))
}

#[tokio::test]
async fn stopping_worker_leaves_a_producer_write_result_to_the_producer() {
    let store = Store::default();
    store.hold_next_write();
    let backend = shared_backend(&store);
    let mut producer = backend.clone();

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
    store.release(Err("write failed"));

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
    assert!(store.stored().is_empty());
}

#[tokio::test]
async fn stopping_worker_keeps_the_sink_open_for_producers() {
    let store = Store::default();
    let backend = shared_backend(&store);
    let mut producer = backend.clone();

    let context = WorkerContext::new("stopped-worker");
    let worker = WorkerBuilder::new(&context)
        .backend(backend)
        .build(|_: u32| async {});
    let mut run = Box::pin(worker.run());
    assert!(poll_once(&mut run).is_pending());
    context.stop().unwrap();
    let run = tokio::time::timeout(DEADLINE, run)
        .await
        .expect("worker stops");
    assert!(run.is_ok(), "{run:?}");

    let sent = tokio::time::timeout(DEADLINE, producer.send(Task::new(2)))
        .await
        .expect("send finishes");
    assert!(sent.is_ok(), "the producer's sink is still open: {sent:?}");
    assert_eq!(store.stored(), [2]);
}
