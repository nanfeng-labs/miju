//! Completion queries report how many attempts a stored result took.

use futures_util::{StreamExt, future::poll_fn};
use miju_core::{
    backend::{Backend, TaskSink, WaitForCompletion},
    error::BoxDynError,
    task::{attempt::Attempt, builder::TaskBuilder, task_id::TaskId},
    worker::{builder::WorkerBuilder, context::WorkerContext, ext::ack::Acknowledge},
};
use miju_file_storage::{CsvStorage, JsonStorage};
use serde_json::json;
use std::time::Duration;

macro_rules! attempt_tests {
    ($format:ident, $storage:ident) => {
        mod $format {
            use super::*;

            async fn attempts(store: &mut $storage<u32>, count: u64) -> Vec<usize> {
                let mut results = <$storage<u32> as WaitForCompletion<u32>>::check_status(
                    store,
                    (1..=count).map(TaskId::from),
                )
                .await
                .unwrap();
                results.sort_by(|a, b| a.task_id.cmp(&b.task_id));
                results.iter().map(|result| result.attempt).collect()
            }

            #[tokio::test]
            async fn a_worker_stores_the_attempt_with_its_result() {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("tasks");
                let mut store = $storage::<u32>::new(&path).unwrap();
                let id = TaskId::from(1);
                let task = TaskBuilder::new(7).task_id(id.clone()).build();
                store.push_task(task).await.unwrap();
                drop(store);

                let store = $storage::<u32>::new(&path).unwrap();
                let mut query = store.clone();
                let worker = WorkerBuilder::new("attempt").backend(store).build(
                    |value: u32, attempt: Attempt, worker: WorkerContext| async move {
                        assert_eq!(attempt.current(), 1);
                        worker.stop().unwrap();
                        value
                    },
                );
                tokio::time::timeout(Duration::from_secs(5), worker.run())
                    .await
                    .unwrap()
                    .unwrap();
                let mut waiting =
                    <$storage<u32> as WaitForCompletion<u32>>::wait_for(&mut query, [id]);
                assert_eq!(waiting.next().await.unwrap().unwrap().attempt, 1);
                assert_eq!(attempts(&mut query, 1).await, [1]);
                let mut reopened = $storage::<u32>::new(&path).unwrap();
                assert_eq!(attempts(&mut reopened, 1).await, [1]);
            }

            #[tokio::test]
            async fn attempts_survive_rewrites_and_are_zero_when_unknown() {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("tasks");
                let mut store = $storage::<u32>::new(&path).unwrap();
                for id in 1..=4 {
                    let task = TaskBuilder::new(7).task_id(TaskId::from(id)).build();
                    store.push_task(task).await.unwrap();
                }
                let context = WorkerContext::new("attempts");
                let outcomes: [Result<u32, BoxDynError>; 2] = [Err("failed".into()), Ok(7)];
                for (outcome, attempt) in outcomes.iter().zip([12, 3]) {
                    let task = poll_fn(|cx| Backend::poll_next(&mut store, cx, &context))
                        .await
                        .unwrap()
                        .unwrap();
                    let task = task.into_builder().attempt(attempt).build();
                    store.ack(outcome, task.ctx()).await.unwrap();
                }
                // Replacing a result by hand keeps its attempt; the third has none.
                store.set_result(1, json!({"Ok": 8})).unwrap();
                store.set_result(2, json!({"Ok": 9})).unwrap();
                assert_eq!(attempts(&mut store, 4).await, [12, 3, 0, 0]);
                drop(store);
                let mut reopened = $storage::<u32>::new(&path).unwrap();
                assert_eq!(attempts(&mut reopened, 4).await, [12, 3, 0, 0]);
            }
        }
    };
}

attempt_tests!(json, JsonStorage);
attempt_tests!(csv, CsvStorage);
