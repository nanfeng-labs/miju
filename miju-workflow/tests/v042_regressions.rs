//! Regression tests for v0.4.2 workflow fixes.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use miju_core::{
    backend::{BackendConfig, TaskSink, Vacuum, ext::shared::Shared},
    error::BoxDynError,
    task::{
        Task,
        builder::TaskBuilder,
        metadata::Meta,
        status::Status,
        task_id::{RandomId, TaskId},
    },
    worker::{builder::WorkerBuilder, context::WorkerContext, service::IntoWorkerService},
};
use miju_workflow::{
    GraphFlow, SteppedFlow,
    graph::response::GraphNodeResponse,
    in_memory::InMemoryWorkflow,
    sequential::{repeat_until::RepeaterState, router::StepResponse},
};
use petgraph::graph::NodeIndex;
use serde_json::json;
use tower::{Layer, Service, ServiceExt, limit::ConcurrencyLimitLayer, service_fn};

#[tokio::test]
async fn repeat_until_runs_under_concurrency_limit_and_changes_output_type() {
    let backend: Shared<InMemoryWorkflow<u32>> = InMemoryWorkflow::create();
    let mut producer = backend.clone();
    producer.push(3_u32).await.unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let flow = SteppedFlow::new("repeat-limit")
        .repeat_until(move |value: u32, Meta(state): Meta<RepeaterState>| {
            let seen = seen.clone();
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                (state.iterations() >= 2).then_some(format!("done-{value}"))
            }
        })
        .and_then(async |value: String, worker: WorkerContext| {
            assert_eq!(value, "done-3");
            worker.stop().unwrap();
        });

    let worker = WorkerBuilder::new("repeat-limit-worker")
        .backend(backend)
        .layer(ConcurrencyLimitLayer::new(1))
        .build(flow);
    tokio::time::timeout(Duration::from_secs(5), worker.run())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn store_results_handles_missing_id_duplicate_and_destructor_panic() {
    let mut backend = InMemoryWorkflow::<u32>::create();
    let layer = backend.middleware(&mut WorkerContext::new("store-results"));
    let store = layer.store();

    // Missing task_id returns typed error instead of panicking.
    let err = layer
        .layer(service_fn(|_: Task<u32>| async {
            Ok::<_, BoxDynError>(1_u32)
        }))
        .oneshot(Task::new(1))
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<miju_core::worker::lifecycle::TaskLifecycleError>(),
        Some(miju_core::worker::lifecycle::TaskLifecycleError::MissingTaskId)
    ));

    // Duplicate error is ignored without overwriting stored result.
    let id = TaskId::from_string("dup-1");
    let err = layer
        .layer(service_fn(|_: Task<u32>| async {
            Err::<u32, BoxDynError>(
                miju_core::worker::lifecycle::TaskLifecycleError::Duplicate.into(),
            )
        }))
        .oneshot(TaskBuilder::new(1).task_id(id.clone()).build())
        .await
        .unwrap_err();
    assert!(miju_core::worker::lifecycle::TaskLifecycleError::is_duplicate(&err));
    assert!(store.get(&id).is_none());

    // Destructor panic on dropped future is contained.
    struct PanicDrop;
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            panic!("workflow future drop panic");
        }
    }
    struct PendingDrop(#[allow(dead_code)] PanicDrop);
    impl std::future::Future for PendingDrop {
        type Output = Result<u32, BoxDynError>;
        fn poll(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            std::task::Poll::Pending
        }
    }
    let mut svc = layer.layer(service_fn(|_: Task<u32>| PendingDrop(PanicDrop)));
    let fut = svc.call(
        TaskBuilder::new(1)
            .task_id(TaskId::from_string("drop-1"))
            .build(),
    );
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(fut))).is_ok());

    // Status::Done normalized to Failed on serialization error.
    struct Unserializable;
    impl serde::Serialize for Unserializable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("bad json"))
        }
    }
    let id2 = TaskId::from_string("ser-fail");
    let task2 = TaskBuilder::new(1)
        .task_id(id2.clone())
        .status(Status::Done)
        .build();
    assert!(
        layer
            .layer(service_fn(|_: Task<u32>| async {
                Ok::<_, BoxDynError>(Unserializable)
            }))
            .oneshot(task2)
            .await
            .is_err()
    );
    assert_eq!(store.get(&id2).unwrap().status, Status::Failed);
}

#[test]
fn step_and_graph_responses_preserve_typed_task_ids() {
    let mut ids = vec![TaskId::from_int(7), TaskId::from_string("node-a")];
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

    for id in ids {
        let step = StepResponse {
            result: json!(123),
            next_task_id: Some(id.clone()),
        };
        let encoded = serde_json::to_string(&step).unwrap();
        let decoded: StepResponse = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.next_task_id, Some(id.clone()));

        let graph = GraphNodeResponse::EntryFanOut {
            node_task_ids: [(NodeIndex::new(0), id)].into_iter().collect(),
        };
        let encoded = serde_json::to_string(&graph).unwrap();
        let decoded: GraphNodeResponse = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, graph);
    }
}

#[tokio::test]
async fn graph_builder_accepts_mixed_node_builder_and_handle_tuple_dependencies() {
    let graph = GraphFlow::new("mixed-join");
    let root = graph.add_task(|v: u32| async move { v });
    let left_handle = graph
        .add_task(|v: u32| async move { v + 1 })
        .depends_on(&root);
    let right = graph.add_task(|v: u32| async move { v + 2 });
    let join = graph
        .add_task(|(a, b): (u32, u32)| async move { a + b })
        .depends_on((&left_handle, &right));
    let _ = join;

    let backend: Shared<InMemoryWorkflow<Vec<u8>>> = InMemoryWorkflow::create();
    let _svc = graph.into_service(backend);
}

#[tokio::test]
async fn in_memory_workflow_implements_vacuum() {
    let mut backend: Shared<InMemoryWorkflow<u32>> = InMemoryWorkflow::create();
    let layer = backend.middleware(&mut WorkerContext::new("vacuum-store"));
    let done_id = TaskId::from_string(RandomId::default());
    let pending_id = TaskId::from_string(RandomId::default());
    let done_task = TaskBuilder::new(7_u32)
        .task_id(done_id.clone())
        .status(Status::Done)
        .build();
    let pending_task = TaskBuilder::new(8_u32)
        .task_id(pending_id.clone())
        .status(Status::Pending)
        .build();
    let _ = layer
        .layer(service_fn(|_: Task<u32>| async {
            Ok::<_, BoxDynError>(42_u32)
        }))
        .oneshot(done_task)
        .await
        .unwrap();
    let _ = layer
        .layer(service_fn(|_: Task<u32>| async {
            Err::<u32, BoxDynError>("still pending".into())
        }))
        .oneshot(pending_task)
        .await
        .unwrap_err();
    assert!(layer.store().get(&done_id).is_some());
    assert!(layer.store().get(&pending_id).is_some());
    let removed = backend.vacuum().await.unwrap();
    assert_eq!(removed, 1);
    assert!(layer.store().get(&done_id).is_none());
    assert!(layer.store().get(&pending_id).is_some());
}

#[tokio::test]
async fn filter_map_runs_under_concurrency_limit_without_deadlocking() {
    let backend: Shared<InMemoryWorkflow<Vec<u32>>> = InMemoryWorkflow::create();
    let mut producer = backend.clone();
    producer.push(vec![1_u32, 2, 3, 4]).await.unwrap();

    let flow = SteppedFlow::new("filter-limit")
        .filter_map(async |n: u32| (n % 2 == 0).then_some(n * 10))
        .and_then(async |values: Vec<u32>, worker: WorkerContext| {
            assert_eq!(values, vec![20, 40]);
            worker.stop().unwrap();
        });

    let worker = WorkerBuilder::new("filter-limit-worker")
        .backend(backend)
        .layer(ConcurrencyLimitLayer::new(1))
        .build(flow);
    tokio::time::timeout(Duration::from_secs(5), worker.run())
        .await
        .unwrap()
        .unwrap();
}
