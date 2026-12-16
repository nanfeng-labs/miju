//! A stopping pipe worker flushes the tasks the pipe sent into its destination,
//! and only those.

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use futures_util::{FutureExt, Sink, stream, task::noop_waker_ref};
use miju_core::{
    backend::{
        custom::{BackendBuilder, CustomBackend},
        ext::pipe::PipeExt,
    },
    error::{BoxDynError, WorkerError},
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

    fn write_is_waiting(&self) -> bool {
        self.gate
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|gate| gate.waker.is_some())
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
        Poll::Ready(Ok(()))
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

type Fetch = stream::Pending<Result<Option<Task<u32>>, BoxDynError>>;

fn destination(store: &Store) -> CustomBackend<u32, Store, Fetch, BatchSink> {
    BackendBuilder::new()
        .database(store.clone())
        .fetcher(|_, _, _| stream::pending())
        .sink(|store, _| BatchSink {
            store: store.clone(),
            buffered: Vec::new(),
        })
        .build()
        .unwrap()
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    future.poll_unpin(&mut Context::from_waker(noop_waker_ref()))
}

/// Pipes task 1 into a destination whose write is held, stops the worker while
/// that write is in flight, then lets the write finish with `outcome`.
async fn stop_during_piped_write(
    outcome: Result<(), &'static str>,
) -> (Result<(), WorkerError>, Vec<u32>) {
    let store = Store::default();
    store.hold_next_write();
    let source = stream::iter([Ok::<_, io::Error>(1u32)]);
    let context = WorkerContext::new("pipe-stopping");
    let worker = WorkerBuilder::new(&context)
        .backend(source.pipe_to(destination(&store)))
        .build(|_: u32| async {});
    let mut run = Box::pin(worker.run());
    assert!(poll_once(&mut run).is_pending());
    assert!(store.write_is_waiting(), "the pipe sent task 1");

    context.stop().unwrap();
    let stopping = poll_once(&mut run);
    store.release(outcome);
    let run = match stopping {
        Poll::Ready(result) => result,
        Poll::Pending => tokio::time::timeout(DEADLINE, run)
            .await
            .expect("worker stops"),
    };
    (run, store.stored())
}

#[tokio::test]
async fn stopping_a_pipe_worker_writes_the_task_it_piped() {
    let (run, stored) = stop_during_piped_write(Ok(())).await;
    assert_eq!(stored, [1], "task 1 left the source");
    assert!(run.is_ok(), "{run:?}");
}

#[tokio::test]
async fn stopping_a_pipe_worker_reports_a_failed_write_of_the_task_it_piped() {
    let (run, stored) = stop_during_piped_write(Err("write failed")).await;
    assert!(stored.is_empty());
    assert!(
        matches!(&run, Err(WorkerError::BackendError(error)) if error.to_string().contains("write failed")),
        "{run:?}"
    );
}

#[cfg(feature = "shared")]
#[tokio::test]
async fn stopping_a_pipe_worker_leaves_another_producer_write_result_to_that_producer() {
    use std::convert::Infallible;

    use futures_util::SinkExt;
    use miju_core::backend::{codec::Codec, ext::BackendExt};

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

    let store = Store::default();
    store.hold_next_write();
    let shared = destination(&store).with_codec(Number).shared();
    let mut producer = shared.clone();
    let mut send = producer.send(Task::new(1));
    assert!(poll_once(&mut send).is_pending());

    // The pipe shares the producer's sink but sends nothing of its own.
    let source = stream::empty::<Result<u32, io::Error>>();
    let context = WorkerContext::new("pipe-beside-producer");
    let worker = WorkerBuilder::new(&context)
        .backend(source.pipe_to(shared))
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

    assert!(run.is_ok(), "the pipe wrote nothing: {run:?}");
    assert!(
        matches!(&sent, Err(error) if error.to_string().contains("write failed")),
        "the producer's write failed: {sent:?}"
    );
    assert!(store.stored().is_empty());
}
