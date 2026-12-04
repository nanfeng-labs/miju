//! A file-backed worker with no task holds none of the capacity it shares.

use std::time::Duration;

use miju_core::{
    backend::TaskSink,
    worker::{builder::WorkerBuilder, capacity::SharedCapacity, context::WorkerContext},
};
use miju_file_storage::JsonStorage;
use tokio::sync::mpsc;

const SETTLE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_file_worker_holds_no_shared_capacity() {
    let capacity = SharedCapacity::new(1);
    let (done, mut handled) = mpsc::unbounded_channel::<(&'static str, u32)>();

    let idle_ctx = WorkerContext::new("idle");
    let idle = WorkerBuilder::new(&idle_ctx)
        .backend(JsonStorage::<u32>::new_temp().unwrap())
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

    let busy_storage = JsonStorage::<u32>::new_temp().unwrap();
    let mut producer = busy_storage.clone();
    producer.push(7).await.unwrap();
    let busy_ctx = WorkerContext::new("busy");
    let busy = WorkerBuilder::new(&busy_ctx)
        .backend(busy_storage)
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
    assert_eq!(first, Ok(Some(("busy", 7))));
    assert_eq!(capacity.available(), 1);
}
