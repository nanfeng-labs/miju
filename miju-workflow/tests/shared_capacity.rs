//! Workflow queues that share task capacity do not starve each other.

use std::time::Duration;

use miju_core::{
    backend::TaskSink,
    worker::{builder::WorkerBuilder, capacity::SharedCapacity, context::WorkerContext},
};
use miju_workflow::in_memory::InMemoryWorkflow;
use tokio::sync::mpsc;

const SETTLE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_workflow_queue_does_not_starve_a_queue_sharing_its_capacity() {
    let capacity = SharedCapacity::new(1);
    let (done, mut handled) = mpsc::unbounded_channel::<(&'static str, u32)>();

    let idle_ctx = WorkerContext::new("idle");
    let idle = WorkerBuilder::new(&idle_ctx)
        .backend(InMemoryWorkflow::<u32>::create())
        .share_capacity(&capacity)
        .build({
            let done = done.clone();
            move |task: u32| {
                let done = done.clone();
                async move { done.send(("idle", task)).unwrap() }
            }
        });
    let idle = tokio::spawn(idle.run());
    tokio::time::sleep(SETTLE).await;
    assert_eq!(capacity.available(), 1, "the idle worker kept a slot");

    let busy_queue = InMemoryWorkflow::<u32>::create();
    let mut producer = busy_queue.clone();
    // Queue the task before the worker polls this queue's shared sink.
    producer.push(1).await.unwrap();
    let busy_ctx = WorkerContext::new("busy");
    let busy = WorkerBuilder::new(&busy_ctx)
        .backend(busy_queue)
        .share_capacity(&capacity)
        .build(move |task: u32| {
            let done = done.clone();
            async move { done.send(("busy", task)).unwrap() }
        });
    let busy = tokio::spawn(busy.run());

    let first = tokio::time::timeout(DEADLINE, handled.recv()).await;
    idle_ctx.stop().unwrap();
    busy_ctx.stop().unwrap();
    idle.await.unwrap().unwrap();
    busy.await.unwrap().unwrap();
    assert_eq!(first, Ok(Some(("busy", 1))));
    assert_eq!(capacity.available(), 1);
}
