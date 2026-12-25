//! A source that is always ready does not keep a pipe from handing out tasks.

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use futures_util::stream;
use miju_core::{
    backend::{Backend, dequeue::VecDequeBackend, ext::pipe::PipeExt, memory::MemoryStorage},
    task::Task,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};

struct CountWakes(AtomicUsize);

impl Wake for CountWakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Counts up without an end and records how many tasks were taken. It panics when
/// a pipe keeps taking tasks, which would otherwise use up the memory.
fn endless(taken: &Arc<AtomicU32>) -> impl stream::Stream<Item = io::Result<u32>> + Unpin + use<> {
    let taken = taken.clone();
    stream::poll_fn(move |_| {
        let next = taken.fetch_add(1, Ordering::SeqCst);
        assert!(next < 100_000, "the pipe does not stop taking tasks");
        Poll::Ready(Some(Ok(next)))
    })
}

#[test]
fn one_poll_moves_a_limited_number_of_tasks() {
    let taken = Arc::new(AtomicU32::new(0));
    let mut pipe = endless(&taken).pipe_to(VecDequeBackend::new());
    let worker = WorkerContext::new("pipe");
    let mut cx = Context::from_waker(Waker::noop());
    for expected in 0..100 {
        let before = taken.load(Ordering::SeqCst);
        let next: Poll<Option<Result<Task<u32>, _>>> = pipe.poll_next(&mut cx, &worker);
        assert!(matches!(next, Poll::Ready(Some(Ok(task))) if task.args == expected));
        assert!(taken.load(Ordering::SeqCst) - before <= 64);
    }
}

/// Accepts every task and never yields one.
struct Sinkhole(VecDequeBackend<u32>);

mod sinkhole {
    use super::*;
    use futures_util::{Sink, SinkExt};
    use miju_core::backend::BackendConfig;
    use std::pin::Pin;

    impl Backend for Sinkhole {
        type Task = <VecDequeBackend<u32> as Backend>::Task;
        type Error = <VecDequeBackend<u32> as Backend>::Error;
        fn poll_ready(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            self.0.poll_ready(cx, worker)
        }
        fn poll_next(
            &mut self,
            _: &mut Context<'_>,
            _: &WorkerContext,
        ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
            Poll::Pending
        }
        fn poll_close(
            &mut self,
            cx: &mut Context<'_>,
            worker: &WorkerContext,
        ) -> Poll<Result<(), Self::Error>> {
            self.0.poll_close(cx, worker)
        }
    }

    impl BackendConfig for Sinkhole {
        type Args = u32;
        type Id = <VecDequeBackend<u32> as BackendConfig>::Id;
        type Kind = <VecDequeBackend<u32> as BackendConfig>::Kind;
        type Config = <VecDequeBackend<u32> as BackendConfig>::Config;
        type Layer = <VecDequeBackend<u32> as BackendConfig>::Layer;
        fn config(&self) -> &Self::Config {
            self.0.config()
        }
        fn middleware(&mut self, worker: &mut WorkerContext) -> Self::Layer {
            self.0.middleware(worker)
        }
    }

    impl Sink<Task<u32>> for Sinkhole {
        type Error = <VecDequeBackend<u32> as Backend>::Error;
        fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.get_mut().0.poll_ready_unpin(cx)
        }
        fn start_send(self: Pin<&mut Self>, item: Task<u32>) -> Result<(), Self::Error> {
            self.get_mut().0.start_send_unpin(item)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.get_mut().0.poll_flush_unpin(cx)
        }
        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.get_mut().0.poll_close_unpin(cx)
        }
    }
}

#[test]
fn an_idle_destination_is_polled_again_while_the_source_has_tasks() {
    let taken = Arc::new(AtomicU32::new(0));
    let counter = taken.clone();
    let source = stream::poll_fn(move |_| {
        let next = counter.load(Ordering::SeqCst);
        if next == 150 {
            return Poll::Pending;
        }
        counter.store(next + 1, Ordering::SeqCst);
        Poll::Ready(Some(Ok::<_, io::Error>(next)))
    });
    let mut pipe = source.pipe_to(Sinkhole(VecDequeBackend::new()));
    let worker = WorkerContext::new("pipe");
    let wakes = Arc::new(CountWakes(AtomicUsize::new(0)));
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    // Poll only when woken, as an executor does.
    let mut polls = 0;
    loop {
        polls += 1;
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        if wakes.0.swap(0, Ordering::SeqCst) == 0 {
            break;
        }
    }
    assert_eq!(taken.load(Ordering::SeqCst), 150);
    assert!(polls >= 3, "{polls}");
}

#[tokio::test]
async fn a_worker_runs_tasks_from_an_endless_source() {
    let taken = Arc::new(AtomicU32::new(0));
    let worker = WorkerBuilder::new("endless")
        .backend(endless(&taken).pipe_to(MemoryStorage::new()))
        .build(|value: u32, worker: WorkerContext| async move {
            if value == 200 {
                worker.stop().unwrap();
            }
        });
    tokio::time::timeout(Duration::from_secs(20), worker.run())
        .await
        .unwrap()
        .unwrap();
}
