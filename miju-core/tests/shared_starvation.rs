//! A task that never has to wait does not starve the others that share its backend.

#![cfg(feature = "shared")]

use std::{
    convert::Infallible,
    future::{poll_fn, ready},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

use futures_util::SinkExt;
use miju_core::{
    backend::{
        Backend,
        codec::Codec,
        dequeue::VecDequeBackend,
        ext::{BackendExt, shared::Shared, with_codec::WithCodec},
    },
    task::Task,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use tokio::runtime::Handle;

#[derive(Clone, Debug)]
struct Identity;

impl Codec<u32> for Identity {
    type Compact = u32;
    type Error = Infallible;
    fn encode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
    fn decode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
}

type Queue = Shared<WithCodec<VecDequeBackend<u32>, Identity>>;

const TURNS: usize = 100;

/// The time between two turns, in which the busy task goes on.
const PAUSE: Duration = Duration::from_millis(1);

fn queue() -> Queue {
    VecDequeBackend::new().with_codec(Identity).shared()
}

async fn send(mut queue: Queue) {
    for _ in 0..TURNS {
        tokio::time::sleep(PAUSE).await;
        queue.send(Task::new(1)).await.unwrap();
    }
}

async fn receive(mut queue: Queue) {
    let worker = WorkerContext::new("consumer");
    for _ in 0..TURNS {
        tokio::time::sleep(PAUSE).await;
        let next = poll_fn(|cx| queue.poll_next(cx, &worker)).await;
        next.unwrap().unwrap();
    }
}

/// Runs `task` beside a busy one, which goes on until `stop` is set.
fn completes(task: impl Future<Output = ()> + Send + 'static, stop: &AtomicBool) {
    let (done, is_done) = mpsc::channel();
    tokio::spawn(async move {
        task.await;
        done.send(()).unwrap();
    });
    // The timers of the runtime may starve too, so this blocks the thread of the test.
    let result = is_done.recv_timeout(Duration::from_secs(30));
    // A task that never waits cannot be aborted.
    stop.store(true, Ordering::Relaxed);
    result.expect("the task starves");
}

fn busy_producer(queue: Queue) -> Arc<AtomicBool> {
    busy_producer_after(ready(()), queue)
}

fn busy_producer_after(
    start: impl Future<Output = ()> + Send + 'static,
    mut queue: Queue,
) -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    tokio::spawn(async move {
        start.await;
        while !stopped.load(Ordering::Relaxed) {
            queue.send(Task::new(0)).await.unwrap();
        }
    });
    stop
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_producer_lets_another_one_send() {
    let queue = queue();
    let stop = busy_producer(queue.clone());
    completes(send(queue), &stop);
}

/// The thread that waits for timers also runs the task whose timer ends. While that task
/// is busy, the other thread has to wait for timers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_producer_that_a_timer_started_lets_another_one_send() {
    for _ in 0..10 {
        let mut queue = queue();
        let start = tokio::time::sleep(Duration::from_millis(20));
        let stop = busy_producer_after(start, queue.clone());
        let send_later = async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            queue.send(Task::new(1)).await.unwrap();
        };
        completes(send_later, &stop);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_producer_lets_a_consumer_receive() {
    let queue = queue();
    let stop = busy_producer(queue.clone());
    completes(receive(queue), &stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_worker_lets_a_producer_send() {
    let mut queue = queue();
    queue.send(Task::new(0)).await.unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (stopped, next) = (stop.clone(), queue.clone());
    // The job queues another one, so the queue is never empty.
    let worker = WorkerBuilder::new("busy")
        .backend(queue.clone())
        .build(move |task: u32| {
            let (mut next, stopped) = (next.clone(), stopped.clone());
            async move {
                if !stopped.load(Ordering::Relaxed) {
                    next.send(Task::new(task)).await.unwrap();
                }
            }
        });
    tokio::spawn(worker.run());
    completes(send(queue), &stop);
}

/// Sends without a pause and returns how many tasks the runtime has in the end.
async fn tasks_after_many_sends() -> usize {
    let mut queue = queue();
    for _ in 0..20_000 {
        queue.send(Task::new(0)).await.unwrap();
    }
    Handle::current().metrics().num_alive_tasks()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn empty_tasks_do_not_pile_up_while_no_thread_is_idle() {
    let tasks = tokio::spawn(tasks_after_many_sends()).await.unwrap();
    // The producer itself, an empty task in the queue, and one in the slot.
    assert!(tasks <= 3, "{tasks} tasks");
}

#[tokio::test]
async fn a_runtime_with_one_thread_gets_no_empty_tasks() {
    assert_eq!(tasks_after_many_sends().await, 0);
}
