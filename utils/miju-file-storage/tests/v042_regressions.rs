//! Regression tests for v0.4.2 file storage fixes.

use std::task::{Context, Poll};

use futures_util::task::noop_waker_ref;
use miju_core::{
    backend::{
        Backend, TaskSink, WaitForCompletion, factory::BackendFactory, memory::MemoryStorage,
    },
    task::{builder::TaskBuilder, task_id::TaskId},
    worker::context::WorkerContext,
};
use miju_file_storage::{CsvStorage, JsonStorage, SharedJsonStore};

fn typed_ids() -> Vec<TaskId> {
    let mut ids = vec![TaskId::from_int(7), TaskId::from_string("alpha")];
    for text in [
        "550e8400-e29b-41d4-a716-446655440000",
        "01ARZ3NDEKTSV4RRFFQ69G5FAV",
    ] {
        if let Ok(id) = text.parse::<TaskId>() {
            if !matches!(id, TaskId::Int(_) | TaskId::String(_)) {
                ids.push(id);
            }
        }
    }
    ids
}

#[tokio::test]
async fn shared_json_store_preserves_idempotency_key() {
    let mut store = SharedJsonStore::new();
    let mut handle: MemoryStorage<u32> = store.create().unwrap();
    let task = TaskBuilder::new(99_u32)
        .idempotency_key("idem-key-1")
        .build();
    handle.push_task(task).await.unwrap();
    let mut cx = Context::from_waker(noop_waker_ref());
    let worker = WorkerContext::new("shared-idem");
    let received = match Backend::poll_next(&mut handle, &mut cx, &worker) {
        Poll::Ready(Some(Ok(task))) => task,
        other => panic!("expected task, got {other:?}"),
    };
    assert_eq!(received.args, 99);
    assert_eq!(received.idempotency_key(), Some("idem-key-1"));
}

#[tokio::test]
async fn json_storage_preserves_typed_task_id_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("typed.json");
    let ids = typed_ids();

    {
        let mut store = JsonStorage::<u32>::new(&path).unwrap();
        for (i, id) in ids.iter().enumerate() {
            store
                .push_task(TaskBuilder::new(i as u32).task_id(id.clone()).build())
                .await
                .unwrap();
        }
        futures_util::SinkExt::close(&mut store).await.unwrap();
    }

    let mut reopened = JsonStorage::<u32>::new(&path).unwrap();
    let mut cx = Context::from_waker(noop_waker_ref());
    let worker = WorkerContext::new("json-reopen");
    let mut seen = Vec::new();
    for _ in 0..ids.len() {
        let task = match Backend::poll_next(&mut reopened, &mut cx, &worker) {
            Poll::Ready(Some(Ok(task))) => task,
            other => panic!("expected task, got {other:?}"),
        };
        seen.push(task.task_id().cloned().unwrap());
    }
    assert_eq!(seen, ids);
    let statuses = WaitForCompletion::<u32>::check_status(&mut reopened, ids.clone())
        .await
        .unwrap();
    assert_eq!(statuses.len(), ids.len());
}

#[tokio::test]
async fn csv_storage_round_trips_mixed_keyed_and_unkeyed_tasks_and_rejects_bad_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.csv");
    {
        let mut store = CsvStorage::<u32>::new(&path).unwrap();
        store
            .push_task(
                TaskBuilder::new(1_u32)
                    .task_id(TaskId::from_string("k1"))
                    .idempotency_key("dedup-1")
                    .build(),
            )
            .await
            .unwrap();
        store
            .push_task(
                TaskBuilder::new(2_u32)
                    .task_id(TaskId::from_string("u1"))
                    .build(),
            )
            .await
            .unwrap();
        futures_util::SinkExt::close(&mut store).await.unwrap();
    }

    let mut reopened = CsvStorage::<u32>::new(&path).unwrap();
    let mut cx = Context::from_waker(noop_waker_ref());
    let worker = WorkerContext::new("csv-reopen");
    let first = match Backend::poll_next(&mut reopened, &mut cx, &worker) {
        Poll::Ready(Some(Ok(task))) => task,
        other => panic!("expected task, got {other:?}"),
    };
    let second = match Backend::poll_next(&mut reopened, &mut cx, &worker) {
        Poll::Ready(Some(Ok(task))) => task,
        other => panic!("expected task, got {other:?}"),
    };
    assert_eq!(first.args, 1);
    assert_eq!(first.idempotency_key(), Some("dedup-1"));
    assert_eq!(second.args, 2);
    assert_eq!(second.idempotency_key(), None);
    drop(reopened);

    // Corrupt row with extra column must fail to load.
    let corrupt = dir.path().join("corrupt.csv");
    std::fs::write(&corrupt, "args,result_v1,task_id_v1\n1,,\"a\",extra\n").unwrap();
    assert!(CsvStorage::<u32>::new(&corrupt).is_err());

    // Appending to an existing versioned CSV with an explicit idempotency_key column succeeds.
    let legacy_keyed = dir.path().join("legacy_keyed.csv");
    std::fs::write(
        &legacy_keyed,
        "args,idempotency_key,result_v1,task_id_v1\n10,old-k,5b5d,7b22496e74223a317d\n",
    )
    .unwrap();
    let mut store = CsvStorage::<u32>::new(&legacy_keyed).unwrap();
    store
        .push_task(
            TaskBuilder::new(20_u32)
                .task_id(TaskId::from_int(2))
                .idempotency_key("new-k")
                .build(),
        )
        .await
        .unwrap();
    store
        .push_task(
            TaskBuilder::new(30_u32)
                .task_id(TaskId::from_int(3))
                .build(),
        )
        .await
        .unwrap();
    futures_util::SinkExt::close(&mut store).await.unwrap();
}
