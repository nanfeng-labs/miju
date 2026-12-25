//! Joins run once under their assigned task ID, whatever order tasks arrive in.

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{FutureExt, Sink, SinkExt, future::join3, task::noop_waker_ref};
use miju_core::{
    backend::{
        Backend, BackendConfig, TaskResult, WaitForCompletion, WireFormatBackend,
        ext::shared::Shared, memory::MemoryStorageError,
    },
    task::{Task, builder::TaskBuilder, metadata::Metadata, status::Status, task_id::TaskId},
    worker::{context::WorkerContext, service::IntoWorkerService},
};
use miju_workflow::{
    GraphFlow, WorkflowSink,
    graph::{
        GraphFlowContext, RootGraphService,
        error::{GraphFlowError, GraphServiceError},
        response::GraphNodeResponse,
    },
    in_memory::{InMemoryWorkflow, ResultStore},
};
use petgraph::graph::NodeIndex;
use serde_json::json;
use tower::Service;

type Inner = Shared<InMemoryWorkflow<Vec<u8>>>;
type Joined = Arc<Mutex<Vec<(&'static str, u32, u32)>>>;
const DEADLINE: Duration = Duration::from_secs(5);

/// Reads results one ID at a time, as a key-value store would, so a lookup of
/// several IDs is not a snapshot.
#[derive(Clone, Debug)]
struct OneByOne(Inner);

impl Backend for OneByOne {
    type Task = Task<Vec<u8>>;
    type Error = MemoryStorageError;

    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        Backend::poll_ready(&mut self.0, cx, worker)
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        Backend::poll_next(&mut self.0, cx, worker)
    }

    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        Backend::poll_close(&mut self.0, cx, worker)
    }
}

impl BackendConfig for OneByOne {
    type Args = <Inner as BackendConfig>::Args;
    type Id = <Inner as BackendConfig>::Id;
    type Kind = <Inner as BackendConfig>::Kind;
    type Config = <Inner as BackendConfig>::Config;
    type Layer = <Inner as BackendConfig>::Layer;

    fn config(&self) -> &Self::Config {
        self.0.config()
    }

    fn middleware(&mut self, worker: &mut WorkerContext) -> Self::Layer {
        self.0.middleware(worker)
    }
}

impl WireFormatBackend for OneByOne {
    type Compact = Vec<u8>;
    type Codec = <Inner as WireFormatBackend>::Codec;

    fn codec(&self) -> &Self::Codec {
        self.0.codec()
    }
}

impl Sink<Task<Vec<u8>>> for OneByOne {
    type Error = MemoryStorageError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready_unpin(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, task: Task<Vec<u8>>) -> Result<(), Self::Error> {
        self.0.start_send_unpin(task)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_flush_unpin(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_close_unpin(cx)
    }
}

impl WaitForCompletion<GraphNodeResponse> for OneByOne {
    type ResultStream = <Inner as WaitForCompletion<GraphNodeResponse>>::ResultStream;

    fn wait_for(&mut self, ids: impl IntoIterator<Item = TaskId>) -> Self::ResultStream {
        self.0.wait_for(ids)
    }

    async fn check_status(
        &mut self,
        ids: impl IntoIterator<Item = TaskId> + Send,
    ) -> Result<Vec<TaskResult<GraphNodeResponse>>, Self::Error> {
        let ids = ids.into_iter().collect::<Vec<_>>();
        let mut results = Vec::new();
        for id in ids {
            results.extend(self.0.check_status([id]).await?);
            tokio::task::yield_now().await;
        }
        Ok(results)
    }
}

/// Runs a graph's tasks by hand, so a test chooses their order and when each
/// result becomes visible.
struct Harness {
    queue: OneByOne,
    store: Arc<ResultStore>,
    service: RootGraphService<OneByOne>,
}

impl Harness {
    fn new(graph: GraphFlow<OneByOne>) -> Self {
        let mut backend = InMemoryWorkflow::<Vec<u8>>::create();
        let store = backend
            .middleware(&mut WorkerContext::new("results"))
            .store();
        let queue = OneByOne(backend);
        let service = graph.into_service(queue.clone()).service;
        Self {
            queue,
            store,
            service,
        }
    }

    async fn push(&mut self, value: &[u8]) {
        let task = TaskBuilder::new(value.to_vec())
            .task_id(TaskId::from_string("root"))
            .build();
        self.queue.send(task).await.unwrap();
    }

    fn queued(&mut self) -> Vec<Task<Vec<u8>>> {
        let mut cx = Context::from_waker(noop_waker_ref());
        let worker = WorkerContext::new("read");
        let mut tasks = Vec::new();
        while let Poll::Ready(task) = Backend::poll_next(&mut self.queue, &mut cx, &worker) {
            tasks.push(task.unwrap().unwrap());
        }
        tasks
    }

    fn store(&self, task: &Task<Vec<u8>>, status: Status, result: Result<GraphNodeResponse, &str>) {
        let task_id = task.task_id().unwrap().clone();
        self.store.insert(
            task_id.clone(),
            TaskResult {
                task_id,
                attempt: 1,
                status,
                result: result
                    .map(|response| serde_json::to_value(response).unwrap())
                    .map_err(str::to_owned),
            },
        );
    }

    /// Run one task and store its result. Nothing else runs meanwhile, so a task
    /// that waits for queued work misses the deadline.
    async fn run(&mut self, task: Task<Vec<u8>>) -> Result<GraphNodeResponse, GraphFlowError> {
        let response = tokio::time::timeout(DEADLINE, self.service.call(task.clone()))
            .await
            .expect("a task waited for work that is still queued")?;
        self.store(&task, Status::Done, Ok(response.clone()));
        Ok(response)
    }

    /// Run every task in queue order and return the errors.
    async fn run_all(&mut self) -> Vec<String> {
        let mut errors = Vec::new();
        loop {
            let tasks = self.queued();
            if tasks.is_empty() {
                return errors;
            }
            for task in tasks {
                if let Err(error) = self.run(task).await {
                    errors.push(error.to_string());
                }
            }
        }
    }
}

fn node(task: &Task<Vec<u8>>) -> Option<NodeIndex> {
    let context = GraphFlowContext::extract(task.metadata()).ok()?;
    Some(context.current_node)
}

fn record(
    joined: &Joined,
    name: &'static str,
) -> impl Fn((u32, u32)) -> std::future::Ready<u32> + Clone + use<> {
    let joined = joined.clone();
    move |(left, right)| {
        joined.lock().unwrap().push((name, left, right));
        std::future::ready(left + right)
    }
}

fn sorted(joined: &Joined) -> Vec<(&'static str, u32, u32)> {
    let mut joined = joined.lock().unwrap().clone();
    joined.sort_unstable();
    joined
}

/// `entry -> {left, right} -> join`, with the join's inputs recorded.
fn diamond(joined: &Joined) -> GraphFlow<OneByOne> {
    let graph = GraphFlow::new("diamond");
    let entry = graph.add_task(|value: u32| async move { value });
    let left = graph
        .add_task(|value: u32| async move { value + 1 })
        .depends_on(&entry);
    let right = graph
        .add_task(|value: u32| async move { value * 2 })
        .depends_on(&entry);
    let _join = graph
        .add_task(record(joined, "join"))
        .depends_on((&left, &right));
    graph
}

#[tokio::test]
async fn every_delivery_order_runs_each_join_once() {
    for seed in 1..=200_u64 {
        let joined = Joined::default();
        let graph = GraphFlow::new("joins");
        let step = |value: u32| async move { value + 1 };
        let entry = graph.add_task(|value: u32| async move { value });
        let left = graph.add_task(step).depends_on(&entry);
        let right = graph
            .add_task(|value: u32| async move { value * 2 })
            .depends_on(&entry);
        let left_middle = graph.add_task(step).depends_on(&left);
        let left_end = graph.add_task(step).depends_on(&left_middle);
        let right_middle = graph.add_task(step).depends_on(&right);
        let right_end = graph.add_task(step).depends_on(&right_middle);
        // The branches learn neither end's task from their own history.
        let ends = graph
            .add_task(record(&joined, "ends"))
            .depends_on((&left_end, &right_end));
        // A join that reads another join, and a node also reached through it.
        let nested = graph
            .add_task(record(&joined, "nested"))
            .depends_on((&ends, &right));
        let repeated = graph
            .add_task(record(&joined, "repeated"))
            .depends_on((&right_middle, &right_middle));
        let _last = graph
            .add_task(record(&joined, "last"))
            .depends_on((&nested, &repeated));

        let mut harness = Harness::new(graph);
        harness.push(b"7").await;
        let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut below = move |limit: usize| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random as usize % limit
        };
        let mut waiting = Vec::new();
        let mut completed = Vec::new();
        loop {
            waiting.extend(harness.queued());
            if waiting.is_empty() {
                break;
            }
            let task = waiting.swap_remove(below(waiting.len()));
            let response = harness.run(task.clone()).await.unwrap();
            // Deliver some predecessors and checks twice. The entry would start
            // another execution, and a join's handler runs again when redelivered.
            let entry_task = node(&task).is_none();
            let waited = matches!(response, GraphNodeResponse::WaitingForDependencies { .. });
            let single = node(&task).is_some_and(|node| node.index() <= right_end.id().index());
            if !entry_task && (waited || single) && below(4) == 0 {
                waiting.push(task);
            }
            if let GraphNodeResponse::Complete { result } = response {
                completed.push(result);
            }
        }
        assert_eq!(
            sorted(&joined),
            vec![
                ("ends", 10, 16),
                ("last", 40, 30),
                ("nested", 26, 14),
                ("repeated", 15, 15),
            ],
            "seed {seed}"
        );
        assert_eq!(completed, vec![json!(70)], "seed {seed}");
    }
}

#[tokio::test]
async fn checks_that_start_before_any_result_is_stored_enqueue_the_join() {
    // Each check must see its own predecessor before it looks up the other, or
    // both can miss the result stored last.
    for _ in 0..100 {
        let joined = Joined::default();
        let mut harness = Harness::new(diamond(&joined));
        harness.push(b"7").await;
        let entry = harness.queued().remove(0);
        harness.run(entry).await.unwrap();
        let mut branches = Vec::new();
        for task in harness.queued() {
            let response = harness.service.call(task.clone()).await.unwrap();
            branches.push((task, response));
        }
        let checks = harness.queued();
        assert_eq!(checks.len(), 2);
        let mut checks = checks
            .into_iter()
            .map(|task| harness.service.call(task))
            .collect::<Vec<_>>();
        for check in &mut checks {
            assert!(check.now_or_never().is_none());
        }
        for (task, response) in branches {
            harness.store(&task, Status::Done, Ok(response));
        }
        for check in checks {
            tokio::time::timeout(DEADLINE, check)
                .await
                .unwrap()
                .unwrap();
        }
        assert!(harness.run_all().await.is_empty());
        assert_eq!(sorted(&joined), vec![("join", 8, 14)]);
    }
}

#[tokio::test]
async fn a_check_waits_out_a_failure_of_its_own_predecessor_only() {
    let joined = Joined::default();
    let mut harness = Harness::new(diamond(&joined));
    harness.push(b"7").await;
    let entry = harness.queued().remove(0);
    harness.run(entry).await.unwrap();
    let mut branches = Vec::new();
    for task in harness.queued() {
        let response = harness.service.call(task.clone()).await.unwrap();
        branches.push((task, response));
    }
    let mut checks = harness.queued().into_iter();
    let (left_check, right_check) = (checks.next().unwrap(), checks.next().unwrap());
    let [left, right] = <[_; 2]>::try_from(branches).unwrap();
    // The left predecessor failed before; the attempt that enqueued the check
    // succeeded, but its result is not stored yet.
    harness.store(&left.0, Status::Failed, Err("first attempt"));
    harness.store(&right.0, Status::Done, Ok(right.1));

    let error = harness.run(right_check.clone()).await.unwrap_err();
    assert!(matches!(
        error,
        GraphFlowError::Service(GraphServiceError::DependencyTaskFailed(_))
    ));
    let mut check = harness.service.call(left_check);
    assert!((&mut check).now_or_never().is_none());
    harness.store(&left.0, Status::Done, Ok(left.1));
    tokio::time::timeout(DEADLINE, check)
        .await
        .unwrap()
        .unwrap();
    assert!(harness.run_all().await.is_empty());
    assert_eq!(sorted(&joined), vec![("join", 8, 14)]);
}

#[tokio::test]
async fn lost_results_are_reported_instead_of_waited_for_forever() {
    async fn execution(joined: &Joined) -> (Harness, Vec<Task<Vec<u8>>>) {
        let mut harness = Harness::new(diamond(joined));
        harness.push(b"7").await;
        let entry = harness.queued().remove(0);
        harness.run(entry).await.unwrap();
        let branches = harness.queued();
        (harness, branches)
    }
    let joined = Joined::default();

    let (mut lost, branches) = execution(&joined).await;
    lost.service.call(branches[0].clone()).await.unwrap();
    let lost_check = lost.queued().remove(0);

    let (mut failed, branches) = execution(&joined).await;
    failed.service.call(branches[0].clone()).await.unwrap();
    failed.store(&branches[0], Status::Failed, Err("failed for good"));
    let failed_check = failed.queued().remove(0);

    let (mut vacuumed, branches) = execution(&joined).await;
    for task in branches.clone() {
        vacuumed.run(task).await.unwrap();
    }
    for check in vacuumed.queued() {
        vacuumed.run(check).await.unwrap();
    }
    let join = vacuumed.queued().remove(0);
    vacuumed.store(&branches[1], Status::Pending, Err("result removed"));

    // All three wait for the same limit, so run them together.
    let (lost, failed, vacuumed) = tokio::time::timeout(
        Duration::from_secs(30),
        join3(
            lost.service.call(lost_check),
            failed.service.call(failed_check),
            vacuumed.service.call(join),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(
        lost,
        Err(GraphFlowError::Service(
            GraphServiceError::MissingTaskIdResult(_)
        ))
    ));
    assert!(matches!(
        failed,
        Err(GraphFlowError::Service(
            GraphServiceError::DependencyTaskFailed(_)
        ))
    ));
    assert!(vacuumed.is_err());
    assert!(joined.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_execution_started_at_a_node_runs_the_joins_it_can_complete() {
    let joined = Joined::default();
    let graph = GraphFlow::new("resumed");
    let entry = graph.add_task(|value: u32| async move { value });
    let outside = graph
        .add_task(|value: u32| async move { value })
        .depends_on(&entry);
    let start = graph
        .add_task(|value: u32| async move { value })
        .depends_on(&entry);
    let left = graph
        .add_task(|value: u32| async move { value + 1 })
        .depends_on(&start);
    let right = graph
        .add_task(|value: u32| async move { value * 2 })
        .depends_on(&start);
    let _inside = graph
        .add_task(record(&joined, "inside"))
        .depends_on((&left, &right));
    let _crossing = graph
        .add_task(record(&joined, "crossing"))
        .depends_on((&outside, &right));

    let mut harness = Harness::new(graph);
    harness.queue.push_node(7_u32, start.id()).await.unwrap();
    let errors = harness.run_all().await;
    assert_eq!(sorted(&joined), vec![("inside", 8, 14)]);
    // `outside` is not part of this execution, so its join cannot run.
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("Missing TaskId for incoming node"),
        "{errors:?}"
    );
}

#[tokio::test]
async fn a_repeated_dependency_gets_one_check() {
    let joined = Joined::default();
    let graph = GraphFlow::new("repeated");
    let entry = graph.add_task(|value: u32| async move { value });
    let _join = graph
        .add_task(record(&joined, "join"))
        .depends_on((&entry, &entry));

    let mut harness = Harness::new(graph);
    harness.push(b"7").await;
    let entry = harness.queued().remove(0);
    assert_eq!(
        harness.run(entry).await.unwrap(),
        GraphNodeResponse::EnqueuedNext { result: json!(7) }
    );
    let mut checks = harness.queued();
    assert_eq!(checks.len(), 1);
    harness.run(checks.remove(0)).await.unwrap();
    assert!(harness.run_all().await.is_empty());
    assert_eq!(sorted(&joined), vec![("join", 7, 7)]);
}

#[tokio::test]
async fn several_entries_agree_on_their_joins() {
    let joined = Joined::default();
    let graph = GraphFlow::new("entries");
    let first = graph.add_task(|value: u32| async move { value });
    let second = graph.add_task(|value: u32| async move { value });
    let third = graph.add_task(|value: u32| async move { value });
    let tail = graph
        .add_task(|value: u32| async move { value + 1 })
        .depends_on(&third);
    let pair = graph
        .add_task(record(&joined, "pair"))
        .depends_on((&first, &second));
    let _last = graph
        .add_task(record(&joined, "last"))
        .depends_on((&pair, &tail));

    let mut harness = Harness::new(graph);
    harness
        .queue
        .start_fan_out((1_u32, 2_u32, 3_u32))
        .await
        .unwrap();
    assert!(harness.run_all().await.is_empty());
    assert_eq!(sorted(&joined), vec![("last", 3, 4), ("pair", 1, 2)]);
}

#[test]
fn a_long_chain_into_a_join_does_not_overflow_the_stack() {
    let run = || {
        let joined = Joined::default();
        let graph = GraphFlow::new("chain");
        let entry = graph.add_task(|value: u32| async move { value });
        let short = graph
            .add_task(|value: u32| async move { value })
            .depends_on(&entry);
        let mut last = graph
            .add_task(|value: u32| async move { value })
            .depends_on(&entry);
        for _ in 0..10_000 {
            last = graph
                .add_task(|value: u32| async move { value })
                .depends_on(&last);
        }
        let _join = graph
            .add_task(record(&joined, "join"))
            .depends_on((&short, &last));
        let mut harness = Harness::new(graph);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            harness.push(b"7").await;
            let entry = harness.queued().remove(0);
            harness.run(entry).await.unwrap();
            let branches = harness.queued();
            let position = branches
                .iter()
                .position(|task| node(task) == Some(short.id()));
            let short = branches[position.unwrap()].clone();
            harness.run(short).await.unwrap();
            let check = harness.queued().remove(0);
            let GraphNodeResponse::WaitingForDependencies {
                pending_dependencies,
            } = harness.run(check).await.unwrap()
            else {
                panic!("the chain has not finished")
            };
            assert_eq!(
                pending_dependencies.into_keys().collect::<Vec<_>>(),
                [last.id()]
            );
        });
    };
    std::thread::Builder::new()
        // Tokio's default worker-thread stack size.
        .stack_size(2 * 1024 * 1024)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}
