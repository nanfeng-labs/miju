//! Each storage handle writes and reports its own staged changes, and a
//! stopping worker leaves other handles' changes to them.

use std::{
    future::Future,
    path::{Path, PathBuf},
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{FutureExt, SinkExt, task::noop_waker_ref};
use miju_core::{
    backend::{Backend, TaskSink},
    task::{builder::TaskBuilder, task_id::TaskId},
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use miju_file_storage::{CsvStorage, JsonStorage};
use serde_json::{Value, json};

const DEADLINE: Duration = Duration::from_secs(5);

/// Makes result rewrites fail: the storage path becomes a directory, so the
/// rewritten file cannot replace it. Appends still reach the open file, which
/// is kept at the returned path until [`restore`].
fn block_rewrites(path: &Path) -> PathBuf {
    let saved = path.with_extension("saved");
    std::fs::rename(path, &saved).unwrap();
    std::fs::create_dir(path).unwrap();
    saved
}

fn restore(path: &Path, saved: &Path) {
    std::fs::remove_dir(path).unwrap();
    std::fs::rename(saved, path).unwrap();
}

fn records(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    future.poll_unpin(&mut Context::from_waker(noop_waker_ref()))
}

#[tokio::test]
async fn stopping_worker_leaves_another_handles_failed_write_to_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.json");
    let storage = JsonStorage::<u32>::new(&path).unwrap();
    let mut writer = storage.clone();
    writer.push(1).await.unwrap();
    let saved = block_rewrites(&path);
    assert!(writer.set_result(0, json!({"Ok": 2})).is_err());

    let context = WorkerContext::new("stopping-worker");
    let worker = WorkerBuilder::new(&context)
        .backend(storage)
        .build(|_: u32| async {});
    let mut run = Box::pin(worker.run());
    assert!(poll_once(&mut run).is_pending());
    context.stop().unwrap();
    let run = tokio::time::timeout(DEADLINE, run)
        .await
        .expect("worker stops");
    assert!(run.is_ok(), "the worker wrote nothing: {run:?}");

    // The failed rewrite is still the writer's to retry.
    assert!(writer.flush().is_err());
    restore(&path, &saved);
    writer.flush().unwrap();
    assert_eq!(records(&path)[0]["result"], json!({"Ok": 2}));
}

#[tokio::test]
async fn a_failed_result_write_does_not_fail_another_handles_push() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.json");
    let storage = JsonStorage::<u32>::new(&path).unwrap();
    let mut writer = storage.clone();
    writer.push(1).await.unwrap();
    let saved = block_rewrites(&path);
    assert!(writer.set_result(0, json!({"Ok": 2})).is_err());

    let mut producer = storage.clone();
    let pushed = producer.push(3).await;
    assert!(
        pushed.is_ok(),
        "the producer's append was written: {pushed:?}"
    );
    let written = records(&saved);
    assert_eq!(written.len(), 2);
    assert_eq!(written[1]["args"], 3);
    assert!(writer.flush().is_err(), "the writer's rewrite still fails");

    restore(&path, &saved);
    writer.flush().unwrap();
    let records = records(&path);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["result"], json!({"Ok": 2}));
    assert_eq!(records[1]["args"], 3);
}

#[tokio::test]
async fn the_next_flush_writes_what_a_dropped_handle_left() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.json");
    let storage = JsonStorage::<u32>::new(&path).unwrap();
    let mut writer = storage.clone();
    writer.push(1).await.unwrap();
    let saved = block_rewrites(&path);
    assert!(writer.set_result(0, json!({"Ok": 2})).is_err());
    drop(writer);
    restore(&path, &saved);

    let mut producer = storage.clone();
    producer.push(3).await.unwrap();
    let records = records(&path);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["result"], json!({"Ok": 2}));
    assert_eq!(records[1]["args"], 3);
}

fn delivered(storage: &mut CsvStorage<u32>) -> Vec<TaskId> {
    let worker = WorkerContext::new("reader");
    let mut ids = Vec::new();
    while let Poll::Ready(Some(Ok(task))) =
        Backend::poll_next(storage, &mut Context::from_waker(noop_waker_ref()), &worker)
    {
        ids.push(task.task_id().unwrap().clone());
    }
    ids
}

#[tokio::test]
async fn appends_reach_the_file_in_the_order_they_were_staged() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.csv");
    let mut first = CsvStorage::<u32>::new(&path).unwrap();
    let mut second = first.clone();

    // The first staged record also carries the CSV header.
    first
        .feed(
            TaskBuilder::new(Value::from(1))
                .task_id(TaskId::from_string("first"))
                .build(),
        )
        .await
        .unwrap();
    second
        .push_task(
            TaskBuilder::new(2)
                .task_id(TaskId::from_string("second"))
                .build(),
        )
        .await
        .unwrap();
    first.flush().unwrap();
    drop((first, second));

    let mut reopened = CsvStorage::<u32>::new(&path).unwrap();
    assert_eq!(
        delivered(&mut reopened),
        [TaskId::from_string("first"), TaskId::from_string("second")]
    );
}

fn keyed(value: u32, key: &str) -> miju_core::task::Task<u32> {
    TaskBuilder::new(value).idempotency_key(key).build()
}

fn written_keys(path: &Path) -> Vec<Value> {
    records(path)
        .into_iter()
        .map(|record| record["idempotency_key"].clone())
        .collect()
}

#[tokio::test]
async fn a_retry_with_the_key_of_a_failed_push_writes_the_task() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.json");
    let storage = JsonStorage::<u32>::new(&path).unwrap();
    let mut first = storage.clone();
    first.push(1).await.unwrap();
    let saved = block_rewrites(&path);
    assert!(first.set_result(0, json!({"Ok": 2})).is_err());
    // The failed rewrite is the first handle's, so its push fails too and the
    // append stays staged.
    assert!(first.push_task(keyed(7, "order-7")).await.is_err());
    restore(&path, &saved);

    let mut retry = storage.clone();
    retry.push_task(keyed(7, "order-7")).await.unwrap();
    drop((first, retry, storage));

    assert!(
        written_keys(&path).contains(&json!("order-7")),
        "the retry returned Ok, so its task is in the file: {:?}",
        records(&path)
    );
}

#[tokio::test]
async fn a_push_with_the_key_of_another_handles_staged_task_writes_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.json");
    let storage = JsonStorage::<u32>::new(&path).unwrap();
    let mut first = storage.clone();
    first
        .feed(
            TaskBuilder::new(Value::from(7))
                .idempotency_key("order-7")
                .build(),
        )
        .await
        .unwrap();

    let mut second = storage.clone();
    second.push_task(keyed(7, "order-7")).await.unwrap();
    drop((first, second, storage));

    assert_eq!(
        written_keys(&path),
        [json!("order-7")],
        "the push returned Ok, so the task is in the file once"
    );
}
