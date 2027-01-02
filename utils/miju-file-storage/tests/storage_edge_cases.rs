//! Regression tests for file storage edge cases.

use std::{
    cell::Cell,
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    task::{Context, Poll},
};

use futures_util::StreamExt;
use futures_util::task::noop_waker_ref;
use miju_core::{
    backend::{Backend, TaskSink},
    task::builder::TaskBuilder,
    worker::context::WorkerContext,
};
use miju_file_storage::{Adapter, CsvStorage, FileStorage, FileStorageError, JsonAdapter, RawTask};
use serde_json::{Value, json};

thread_local! {
    static PANIC_ON_HEADER: Cell<bool> = const { Cell::new(false) };
    static FAIL_SERIALIZE_LEFT: Cell<usize> = const { Cell::new(0) };
    static SERIALIZE_CALLS: Cell<usize> = const { Cell::new(0) };
}

#[derive(Clone, Default)]
struct ControlledAdapter(JsonAdapter);

impl Adapter for ControlledAdapter {
    type Line = Value;
    type Error = io::Error;

    fn serialize(&self, line: &Self::Line) -> Result<Vec<u8>, Self::Error> {
        SERIALIZE_CALLS.with(|calls| calls.set(calls.get() + 1));
        if line.get("args") == Some(&json!(3)) {
            let fail = FAIL_SERIALIZE_LEFT.with(|left| {
                let n = left.get();
                if n > 0 {
                    left.set(n - 1);
                    true
                } else {
                    false
                }
            });
            if fail {
                return Err(io::Error::other("transient serialize failure"));
            }
        }
        self.0.serialize(line).map_err(io::Error::other)
    }

    fn deserialize(&self, raw: &[u8]) -> Result<Self::Line, Self::Error> {
        self.0.deserialize(raw).map_err(io::Error::other)
    }

    fn to_entry(&self, line: Self::Line) -> Result<RawTask, Self::Error> {
        self.0.to_entry(line).map_err(io::Error::other)
    }

    fn from_entry(entry: &RawTask) -> Result<Self::Line, Self::Error> {
        JsonAdapter::from_entry(entry).map_err(io::Error::other)
    }

    fn header(&self, _entries: &Vec<RawTask>) -> Option<Vec<u8>> {
        if PANIC_ON_HEADER.with(Cell::get) {
            panic!("header panic");
        }
        None
    }
}

#[test]
fn csv_rejects_invalid_utf8_first_line() {
    for bytes in [&b"\xff\xfe\n"[..], &b"\xff\xfe\n\x80\x81\n"[..]] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("corrupt.csv");
        std::fs::write(&path, bytes).unwrap();
        let err = CsvStorage::<Value>::new(&path).unwrap_err();
        assert!(
            matches!(err, FileStorageError::AdapterError(_)),
            "expected AdapterError for invalid UTF-8 header, got {err:?}"
        );
    }
}

#[tokio::test]
async fn backend_poll_ready_reports_poisoned_lock() {
    PANIC_ON_HEADER.with(|flag| flag.set(false));
    FAIL_SERIALIZE_LEFT.with(|left| left.set(0));

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("poison.jsonl");
    let mut storage = FileStorage::<u32, ControlledAdapter>::new(&path).unwrap();
    storage
        .push_task(TaskBuilder::new(1).build())
        .await
        .unwrap();

    PANIC_ON_HEADER.with(|flag| flag.set(true));
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let _ = storage.set_result(0, json!(42));
    }));
    PANIC_ON_HEADER.with(|flag| flag.set(false));
    assert!(panicked.is_err());

    let mut cx = Context::from_waker(noop_waker_ref());
    let worker = WorkerContext::new("worker");
    let poll = Backend::poll_ready(&mut storage, &mut cx, &worker);
    assert!(
        matches!(poll, Poll::Ready(Err(FileStorageError::PoisonedLock))),
        "expected PoisonedLock error, got {poll:?}"
    );
}

#[tokio::test]
async fn failed_flush_does_not_clear_own_staged_via_dropped_handle_cleanup() {
    PANIC_ON_HEADER.with(|flag| flag.set(false));
    FAIL_SERIALIZE_LEFT.with(|left| left.set(0));
    SERIALIZE_CALLS.with(|calls| calls.set(0));

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("transient.jsonl");
    let mut storage = FileStorage::<u32, ControlledAdapter>::new(&path).unwrap();
    storage
        .push_task(TaskBuilder::new(1).build())
        .await
        .unwrap();
    storage
        .push_task(TaskBuilder::new(2).build())
        .await
        .unwrap();
    storage
        .push_task(TaskBuilder::new(3).build())
        .await
        .unwrap();

    let mut dropped = storage.clone();

    // Fail once during flush so storage's RewriteLine(0) stays staged first in pending.
    FAIL_SERIALIZE_LEFT.with(|left| left.set(1));
    assert!(storage.set_result(0, json!(10)).is_err());

    // Fail twice during flush so dropped's own flush and its dropped-entry cleanup both fail,
    // leaving pending = [own_rewrite(0), dropped_rewrite(1)].
    FAIL_SERIALIZE_LEFT.with(|left| left.set(2));
    assert!(dropped.set_result(1, json!(20)).is_err());
    drop(dropped);

    // Fail only the first write_staged attempt inside storage.flush().
    FAIL_SERIALIZE_LEFT.with(|left| left.set(1));
    assert!(storage.flush().is_err());

    // Own staged rewrite must still be pending, so retrying flush must serialize task 3 again.
    SERIALIZE_CALLS.with(|calls| calls.set(0));
    FAIL_SERIALIZE_LEFT.with(|left| left.set(0));
    storage.flush().unwrap();
    assert!(
        SERIALIZE_CALLS.with(Cell::get) > 0,
        "failed flush must not clear own staged changes via dropped-handle cleanup"
    );
}

#[tokio::test]
async fn csv_large_numeric_keys_do_not_overflow_or_oom() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large_keys.csv");
    let mut store = CsvStorage::<Value>::new(&path).unwrap();
    store
        .push_task(
            TaskBuilder::new(json!({
                "18446744073709551615": "max",
                "1000000000": "big"
            }))
            .build(),
        )
        .await
        .unwrap();
    drop(store);

    let mut restored = CsvStorage::<Value>::new(&path).unwrap();
    let first = restored.next().await.unwrap().unwrap().1;
    let first_args = &serde_json::to_value(first).unwrap()["args"];
    assert_eq!(first_args["18446744073709551615"], json!("max"));
    assert_eq!(first_args["1000000000"], json!("big"));

    let array_path = dir.path().join("array.csv");
    let mut array_store = CsvStorage::<Value>::new(&array_path).unwrap();
    array_store
        .push_task(
            TaskBuilder::new(json!({
                "items": ["a", "b", "c"]
            }))
            .build(),
        )
        .await
        .unwrap();
    drop(array_store);

    let mut restored_array = CsvStorage::<Value>::new(&array_path).unwrap();
    let second = restored_array.next().await.unwrap().unwrap().1;
    assert_eq!(
        serde_json::to_value(second).unwrap()["args"]["items"],
        json!(["a", "b", "c"])
    );
}
