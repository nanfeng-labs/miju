//! A send that follows readiness is accepted by every handle of a shared backend.

#![cfg(feature = "shared")]

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use futures_channel::mpsc;
use futures_util::{SinkExt, StreamExt, stream};
use miju_core::{
    backend::{
        TaskSink,
        codec::Codec,
        custom::{BackendBuilder, CustomBackend},
        ext::{BackendExt, shared::Shared, with_codec::WithCodec},
    },
    task::Task,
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

type ChannelBackend = WithCodec<
    CustomBackend<
        u32,
        Option<mpsc::Sender<Task<u32>>>,
        stream::Empty<Result<Option<Task<u32>>, mpsc::SendError>>,
        mpsc::Sender<Task<u32>>,
    >,
    IdentityCodec,
>;

fn channel_backend() -> (Shared<ChannelBackend>, mpsc::Receiver<Task<u32>>) {
    let (sender, receiver) = mpsc::channel(0);
    let backend = BackendBuilder::new()
        .database(Some(sender))
        .fetcher(|_, _, _| stream::empty())
        .sink(|sender, _| sender.take().unwrap())
        .build()
        .unwrap()
        .with_codec(IdentityCodec)
        .shared();
    (backend, receiver)
}

#[test]
fn handles_that_were_ready_together_can_both_send() {
    let (mut first, mut receiver) = channel_backend();
    let mut second = first.clone();
    let mut cx = Context::from_waker(Waker::noop());
    let mut received = || match receiver.poll_next_unpin(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Some(task)) => Some(task.args),
        _ => None,
    };
    for handle in [&mut first, &mut second] {
        assert!(matches!(
            handle.poll_ready_unpin(&mut cx),
            Poll::Ready(Ok(()))
        ));
    }

    // The channel has room for one task, which the first send uses at once.
    first.start_send_unpin(Task::new(1)).unwrap();
    second.start_send_unpin(Task::new(2)).unwrap();
    assert!(second.poll_flush_unpin(&mut cx).is_pending());
    assert_eq!(received(), Some(1));
    assert_eq!(received(), None);

    // The next flush sends the waiting task and completes once it is received.
    assert!(second.poll_flush_unpin(&mut cx).is_pending());
    assert_eq!(received(), Some(2));
    assert!(matches!(
        second.poll_flush_unpin(&mut cx),
        Poll::Ready(Ok(()))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_through_shared_handles_are_all_delivered() {
    const PRODUCERS: usize = 4;
    const PUSHES: usize = 500;
    let (backend, mut receiver) = channel_backend();
    let received = Arc::new(AtomicUsize::new(0));
    let counted = received.clone();
    let consumer = tokio::spawn(async move {
        while receiver.next().await.is_some() {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });

    let mut producers = Vec::new();
    for producer in 0..PRODUCERS {
        let mut handle = backend.clone();
        producers.push(tokio::spawn(async move {
            let mut errors = Vec::new();
            for i in 0..PUSHES {
                if let Err(e) = handle.push((producer * PUSHES + i) as u32).await {
                    errors.push(e.to_string());
                }
            }
            errors
        }));
    }
    let mut errors = Vec::new();
    for producer in producers {
        errors.extend(producer.await.unwrap());
    }
    drop(backend);
    let _ = tokio::time::timeout(Duration::from_secs(2), consumer).await;
    assert_eq!(errors, Vec::<String>::new());
    assert_eq!(received.load(Ordering::SeqCst), PRODUCERS * PUSHES);
}
