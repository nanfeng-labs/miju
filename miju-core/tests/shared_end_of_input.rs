//! Every handle of a shared backend sees the end of its input.

#![cfg(feature = "shared")]

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use miju_core::{
    backend::{
        Backend,
        codec::Codec,
        custom::{BackendBuilder, CustomBackend},
        ext::{BackendExt, shared::Shared, with_codec::WithCodec},
    },
    task::Task,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};

#[derive(Clone)]
struct IdentityCodec;

impl Codec<u32> for IdentityCodec {
    type Compact = u32;
    type Error = Infallible;
    fn encode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
    fn decode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
}

type Tasks = BoxStream<'static, Result<Option<Task<u32>>, Infallible>>;

type EndingBackend =
    WithCodec<CustomBackend<u32, (), Tasks, futures_util::sink::Drain<Task<u32>>>, IdentityCodec>;

fn shared_backend(tasks: impl Fn() -> Tasks + Send + Sync + 'static) -> Shared<EndingBackend> {
    BackendBuilder::new()
        .database(())
        .fetcher(move |_, _, _| tasks())
        .sink(|_, _| futures_util::sink::drain())
        .build()
        .unwrap()
        .with_codec(IdentityCodec)
        .shared()
}

/// Yields `tasks` tasks, then ends. Polling it after the end panics.
fn finite(tasks: u32) -> Tasks {
    stream::unfold(0u32, move |n| async move {
        (n < tasks).then(|| (Ok(Some(Task::new(n))), n + 1))
    })
    .boxed()
}

#[test]
fn later_handles_see_the_end_without_polling_the_backend_again() {
    let mut first = shared_backend(|| finite(1));
    let mut second = first.clone();
    let worker = WorkerContext::new("ended");
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        first.poll_next(&mut cx, &worker),
        Poll::Ready(Some(Ok(_)))
    ));
    for handle in [&mut first, &mut second] {
        assert!(matches!(
            handle.poll_next(&mut cx, &worker),
            Poll::Ready(None)
        ));
    }
    assert!(matches!(
        second.clone().poll_next(&mut cx, &worker),
        Poll::Ready(None)
    ));
}

#[test]
fn a_waiting_handle_is_woken_when_another_sees_the_end() {
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    // Ends on its second poll without waking anyone.
    let mut waiting = shared_backend(|| {
        let mut polls = 0;
        stream::poll_fn(move |_| {
            polls += 1;
            if polls == 1 {
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        })
        .boxed()
    });
    let mut other = waiting.clone();
    let worker = WorkerContext::new("waiting");
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    assert!(
        waiting
            .poll_next(&mut Context::from_waker(&waker), &worker)
            .is_pending()
    );
    assert!(matches!(
        other.poll_next(&mut Context::from_waker(Waker::noop()), &worker),
        Poll::Ready(None)
    ));
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(matches!(
        waiting.poll_next(&mut Context::from_waker(&waker), &worker),
        Poll::Ready(None)
    ));
}

#[tokio::test]
async fn workers_sharing_an_ending_backend_all_finish() {
    let backend = shared_backend(|| finite(4));
    let mut runs = Vec::new();
    for name in ["shared-eof-a", "shared-eof-b"] {
        let worker = WorkerBuilder::new(name)
            .backend(backend.clone())
            .build(|_task: u32| async {
                tokio::time::sleep(Duration::from_millis(10)).await;
            });
        runs.push(tokio::spawn(worker.run()));
    }
    drop(backend);
    for run in runs {
        tokio::time::timeout(Duration::from_secs(2), run)
            .await
            .expect("worker did not finish")
            .expect("worker panicked")
            .unwrap();
    }
}
