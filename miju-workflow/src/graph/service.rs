//! Execute graph nodes and schedule their continuations through a backend.
//!
//! A [`GraphFlow`] becomes a [`RootGraphService`] through [`IntoWorkerService`].
//! Requests carry the backend's compact arguments and [`GraphFlowContext`]
//! metadata. The service injects the codec before invoking a node adapter.
//! A request without graph context fields starts a new execution at the sole
//! entry node. Existing but unreadable graph context returns a metadata error.
//! Multiple entries require a codec-encoded list of compact inputs in ascending
//! entry-node index order.
//!
//! Each predecessor of a join enqueues one check of the join's dependencies. The
//! check that finds a stored [`GraphNodeResponse`] for all of them enqueues the
//! join itself, which receives their values in incoming edge insertion order.
//! Result storage and idempotency keys are part of the backend contract.

use futures_util::future::BoxFuture;
use futures_util::future::try_join_all;
use futures_util::{FutureExt, Sink, SinkExt};
use miju_core::backend::Backend;
use miju_core::backend::BackendConfig;
use miju_core::backend::TaskResult;
use miju_core::backend::WireFormatBackend;
use miju_core::backend::codec::Codec;
use miju_core::task::builder::TaskBuilder;
use miju_core::task::metadata::Meta;
use miju_core::task::status::Status;
use miju_core::task::task_id::GenerateId;
use miju_core::timer::sleep;
use miju_core::worker::service::IntoWorkerService;
use miju_core::worker::service::WorkerService;
use miju_core::{
    backend::WaitForCompletion,
    error::BoxDynError,
    task::{Task, task_id::TaskId},
};
use petgraph::Direction;
use petgraph::graph::DiGraph;
use petgraph::graph::NodeIndex;
use serde_json::Value;
use std::collections::VecDeque;
use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Display};
use std::str::FromStr;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tower::{Service, ServiceExt};

use crate::GraphFlow;
use crate::NodeService;
use crate::graph::NodeInput;
use crate::graph::context::GraphFlowContext;
use crate::graph::error::{GraphFlowError, GraphServiceError};
use crate::graph::response::GraphNodeResponse;

/// Execute one graph node and enqueue its outgoing tasks.
///
/// Construct this through [`GraphFlow`]'s [`IntoWorkerService`] implementation.
/// It consumes compact tasks directly, without adding a backend decoding layer.
/// Workers therefore require the backend's configured argument type to match
/// its compact task type. The backend must provide a cloneable sink, codec, ID
/// generation and [`WaitForCompletion<GraphNodeResponse>`].
///
/// A terminal node returns [`GraphNodeResponse::Complete`], which describes that
/// node rather than completion of every disconnected branch. Successors get new
/// task IDs and graph metadata; arbitrary task data and other metadata are not
/// copied. Enqueueing multiple successors is not atomic.
///
/// Each call clones the graph's node services. Mutable state local to a service
/// clone is not retained across calls; explicitly shared state follows its own
/// clone semantics. Each call waits for its selected node service to become
/// ready before dispatching on that same instance.
///
/// Starting an execution, at an entry node or at a node without a previous node,
/// assigns task IDs to the joins it can complete and to their direct predecessors,
/// so that independent branches agree on them. Their tasks carry an idempotency key
/// derived from that ID: the backend must drop a task whose key it already accepted,
/// or a join may run more than once. Other nodes get an ID when they are enqueued.
/// Running the entry node again starts a separate execution with new IDs.
///
/// Every predecessor of a join enqueues a check of the join's dependencies. A check
/// waits up to ten seconds for its own predecessor's result, which is stored only
/// after that predecessor returns, and then looks up the others. The check that
/// finds them all done enqueues the join under its assigned ID, so a join never
/// occupies a worker while a dependency is still queued. This requires
/// [`WaitForCompletion::check_status`] to see every result stored before the
/// lookup started. If a dependency failed, the check returns
/// [`GraphServiceError::DependencyTaskFailed`] and the join does not run.
/// Progress positions are counters, not a reliable topological cursor, and
/// completed-node sets are not advanced.
/// If the next position cannot be represented, the completed node returns a
/// metadata error without enqueueing successors.
pub struct RootGraphService<B>
where
    B: Backend + WireFormatBackend,
{
    pub(super) graph: Arc<DiGraph<NodeService<B::Compact>, ()>>,
    pub(super) node_mapping: HashMap<String, NodeIndex>,
    pub(super) topological_order: Vec<NodeIndex>,
    pub(super) start_nodes: Vec<NodeIndex>,
    pub(super) end_nodes: Vec<NodeIndex>,
    pub(super) not_ready: VecDeque<NodeIndex>,
    pub(super) backend: B,
}

impl<B> std::fmt::Debug for RootGraphService<B>
where
    B: Backend + WireFormatBackend,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RootGraphService")
            .field("executor", &"<GraphExecutor>")
            .field("backend", &"<Backend>")
            .finish()
    }
}

impl<B> RootGraphService<B>
where
    B: Backend + WireFormatBackend,
{
    /// Borrow the node adapter associated with a name, or return `None`.
    ///
    /// Repeated names select the most recently registered node. Changes affect
    /// subsequent calls, which clone the graph; already running calls keep their
    /// copies. Direct adapter calls need the backend codec in task data, as
    /// described by [`GraphNodeService`](crate::graph::node::GraphNodeService).
    pub fn get_node_by_name_mut(&mut self, name: &str) -> Option<&mut NodeService<B::Compact>> {
        let index = *self.node_mapping.get(name)?;
        Arc::make_mut(&mut self.graph).node_weight_mut(index)
    }

    async fn handle_task(
        graph: &DiGraph<NodeService<B::Compact>, ()>,
        task: Task<B::Compact>,
    ) -> Result<(B::Compact, Value), GraphFlowError>
    where
        B::Compact: Send + Sync,
    {
        let context = task
            .extract::<Meta<GraphFlowContext>>()
            .await
            .map_err(|e| GraphFlowError::Metadata(e.into()))?
            .0;
        // Clone only the target node service instead of the entire graph.
        let mut service = graph
            .node_weight(context.current_node)
            .cloned()
            .ok_or_else(|| GraphFlowError::MissingService(context.current_node))?;

        let result = service
            .ready()
            .await
            .map_err(GraphServiceError::PollError)?
            .call(task.map_args(NodeInput::Single))
            .await
            .map_err(GraphFlowError::NodeExecutionError)?;
        Ok(result)
    }

    async fn handle_fan_in(
        graph: &DiGraph<NodeService<B::Compact>, ()>,
        task: Task<Vec<Value>>,
    ) -> Result<(B::Compact, Value), GraphFlowError>
    where
        B::Compact: Send + Sync,
    {
        let context = task
            .extract::<Meta<GraphFlowContext>>()
            .await
            .map_err(|e| GraphFlowError::Metadata(e.into()))?
            .0;
        let mut service = graph
            .node_weight(context.current_node)
            .cloned()
            .ok_or_else(|| GraphFlowError::MissingService(context.current_node))?;

        let result = service
            .ready()
            .await
            .map_err(GraphServiceError::PollError)?
            .call(task.map_args(NodeInput::FanIn))
            .await
            .map_err(GraphFlowError::NodeExecutionError)?;
        Ok(result)
    }
}

impl<B> Clone for RootGraphService<B>
where
    B: Backend + WireFormatBackend + Clone,
{
    fn clone(&self) -> Self {
        Self {
            graph: self.graph.clone(),
            node_mapping: self.node_mapping.clone(),
            topological_order: self.topological_order.clone(),
            start_nodes: self.start_nodes.clone(),
            end_nodes: self.end_nodes.clone(),
            not_ready: self.not_ready.clone(),
            backend: self.backend.clone(),
        }
    }
}

/// How long a join's tasks look for results that should already be stored.
const RESULT_TIMEOUT: Duration = Duration::from_secs(10);

fn is_join<N>(graph: &DiGraph<N, ()>, node: NodeIndex) -> bool {
    graph
        .neighbors_directed(node, Direction::Incoming)
        .nth(1)
        .is_some()
}

/// Whether branches must agree on the node's task ID before it is enqueued.
fn has_assigned_id<N>(graph: &DiGraph<N, ()>, node: NodeIndex) -> bool {
    is_join(graph, node) || graph.neighbors(node).any(|next| is_join(graph, next))
}

/// Assign the IDs that branches of an execution starting at `starts` must agree on.
///
/// A join that also depends on a node outside this execution gets none, so its
/// checks return an error instead of waiting for a task that is never enqueued.
fn assign_ids<N, Id: GenerateId>(
    graph: &DiGraph<N, ()>,
    context: &mut GraphFlowContext,
    starts: &[NodeIndex],
) {
    let mut completable = HashSet::new();
    let mut stack = Vec::new();
    for &node in starts {
        if completable.insert(node) {
            stack.push(node);
        }
    }
    while let Some(node) = stack.pop() {
        for next in graph.neighbors(node) {
            if !completable.contains(&next)
                && (!is_join(graph, next)
                    || graph
                        .neighbors_directed(next, Direction::Incoming)
                        .all(|dep| completable.contains(&dep)))
            {
                completable.insert(next);
                stack.push(next);
            }
        }
    }
    let mut assigned = HashMap::new();
    for join in graph.node_indices().filter(|&node| is_join(graph, node)) {
        let dependencies = graph.neighbors_directed(join, Direction::Incoming);
        if dependencies.clone().all(|node| completable.contains(&node)) {
            for node in dependencies.chain([join]) {
                assigned.entry(node).or_insert_with(Id::generate);
            }
        }
    }
    context.node_task_ids.extend(assigned);
}

/// Start an execution at `context.current_node`, whose task already has its ID.
fn start_execution<N, Id: GenerateId>(graph: &DiGraph<N, ()>, context: &mut GraphFlowContext) {
    let node = context.current_node;
    assign_ids::<_, Id>(graph, context, &[node]);
    // The node records the ID it really has when it enqueues its successors.
    context.node_task_ids.remove(&node);
}

fn successor_id<N, Id: GenerateId>(
    graph: &DiGraph<N, ()>,
    context: &GraphFlowContext,
    node: NodeIndex,
) -> TaskId {
    context
        .node_task_ids
        .get(&node)
        .filter(|_| has_assigned_id(graph, node))
        .cloned()
        .unwrap_or_else(Id::generate)
}

/// The only task that runs a node with an assigned ID, however often it is sent.
fn assigned_task<Compact>(input: Compact, context: &GraphFlowContext, id: TaskId) -> Task<Compact> {
    TaskBuilder::new(input)
        .idempotency_key(format!("miju_workflow.graph:{id}"))
        .task_id(id)
        .metadata(context)
        .build()
}

/// A task for `context.current_node`; for a join, a check of its dependencies.
fn successor_task<N, Compact, Id: GenerateId>(
    graph: &DiGraph<N, ()>,
    input: Compact,
    context: &GraphFlowContext,
    id: TaskId,
) -> Task<Compact> {
    let join = is_join(graph, context.current_node);
    if !join && has_assigned_id(graph, context.current_node) {
        return assigned_task(input, context, id);
    }
    TaskBuilder::new(input)
        .task_id(if join { Id::generate() } else { id })
        .metadata(context)
        .build()
}

/// Look up `ids` until `complete` accepts the results, or return the last outcome
/// after [`RESULT_TIMEOUT`]. A lookup may fail while the store is contended.
async fn lookup<B>(
    backend: &mut B,
    ids: &[TaskId],
    complete: impl Fn(&[TaskResult<GraphNodeResponse>]) -> bool,
) -> Result<Vec<TaskResult<GraphNodeResponse>>, GraphFlowError>
where
    B: WaitForCompletion<GraphNodeResponse>,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    let mut waited = Duration::ZERO;
    let mut pause = Duration::from_millis(1);
    loop {
        let timed_out = waited >= RESULT_TIMEOUT;
        match backend.check_status(ids.to_vec()).await {
            Ok(results) if timed_out || complete(&results) => return Ok(results),
            Err(error) if timed_out => return Err(GraphFlowError::Backend(error.into())),
            _ => {}
        }
        sleep(pause).await;
        waited += pause;
        pause = (pause * 2).min(Duration::from_millis(100));
    }
}

fn is_done(results: &[TaskResult<GraphNodeResponse>], id: &TaskId) -> bool {
    results
        .iter()
        .any(|result| result.task_id == *id && matches!(result.status, Status::Done))
}

fn check_not_failed(results: &[TaskResult<GraphNodeResponse>]) -> Result<(), GraphFlowError> {
    if results
        .iter()
        .any(|result| matches!(result.status, Status::Failed | Status::Killed))
    {
        return Err(GraphFlowError::Service(
            GraphServiceError::DependencyTaskFailed("An adjacent node failed. Terminating".into()),
        ));
    }
    Ok(())
}

/// Look up a join's dependencies after one of them, `context.prev_node`, returned.
/// Yields those not seen done; if there are none, the join can run.
async fn unfinished_dependencies<B, N>(
    backend: &mut B,
    graph: &DiGraph<N, ()>,
    context: &GraphFlowContext,
) -> Result<HashMap<NodeIndex, TaskId>, GraphFlowError>
where
    B: WaitForCompletion<GraphNodeResponse>,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    let prev_node = context
        .prev_node
        .ok_or(GraphServiceError::MissingPreviousNode)?;
    let mut pending = graph
        .neighbors_directed(context.current_node, Direction::Incoming)
        .map(|node| Some((node, context.node_task_ids.get(&node)?.clone())))
        .collect::<Option<HashMap<_, _>>>()
        .ok_or(GraphServiceError::MissingIncomingTaskId)?;
    let own = pending
        .remove(&prev_node)
        .ok_or(GraphServiceError::MissingIncomingTaskId)?;
    // Wait for this predecessor's result before looking up the others: whichever
    // result is stored last, its check then sees them all. A stored failure may
    // belong to an earlier attempt of the predecessor that enqueued this check.
    let results = lookup(backend, std::slice::from_ref(&own), |results| {
        is_done(results, &own)
    })
    .await?;
    check_not_failed(&results)?;
    if !is_done(&results, &own) {
        return Err(GraphServiceError::MissingTaskIdResult(format!("{own:?}")).into());
    }
    let ids = pending.values().cloned().collect::<Vec<_>>();
    let results = lookup(backend, &ids, |_| true).await?;
    check_not_failed(&results)?;
    let done = results
        .iter()
        .filter(|result| matches!(result.status, Status::Done))
        .map(|result| &result.task_id)
        .collect::<HashSet<_>>();
    pending.retain(|_, id| !done.contains(id));
    Ok(pending)
}

impl<B, Err, CdcErr, Id, Compact> Service<Task<Compact>> for RootGraphService<B>
where
    B: Backend<Error = Err>
        + BackendConfig<Id = Id>
        + WireFormatBackend<Compact = Compact>
        + Send
        + Sync
        + 'static
        + Clone
        + WaitForCompletion<GraphNodeResponse>,
    Id: GenerateId + Send + Sync + 'static + PartialEq + Debug + FromStr + Display,
    Compact: Send + Sync + 'static + Clone,
    Err: std::error::Error + Send + Sync + 'static,
    B: Sink<Task<B::Compact>, Error = Err> + Unpin,
    B::Codec:
        Codec<Vec<Compact>, Compact = Compact, Error = CdcErr> + Send + Sync + Clone + 'static,
    CdcErr: Into<BoxDynError>,
    <Id as FromStr>::Err: std::error::Error + Send + Sync + 'static,
{
    type Response = GraphNodeResponse;
    type Error = GraphFlowError;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        loop {
            // must wait for *all* services to be ready.
            // this will cause head-of-line blocking unless the underlying services are always ready.
            if self.not_ready.is_empty() {
                return Poll::Ready(Ok(()));
            } else {
                if Arc::make_mut(&mut self.graph)
                    .node_weight_mut(self.not_ready[0])
                    .ok_or(GraphFlowError::MissingService(self.not_ready[0]))?
                    .poll_ready(cx)
                    .map_err(GraphServiceError::PollError)
                    .map_err(GraphFlowError::Service)?
                    .is_pending()
                {
                    return Poll::Pending;
                }

                self.not_ready.pop_front();
            }
        }
    }

    fn call(&mut self, mut req: Task<B::Compact>) -> Self::Future {
        let backend = self.backend.clone();
        let codec = backend.codec().clone();
        let start_nodes = self.start_nodes.clone();
        let end_nodes = self.end_nodes.clone();
        let graph = Arc::clone(&self.graph);
        let mut backend = self.backend.clone();

        req.inject_data(codec); // Inject codec

        async move {
            let current_task_id = req.task_id().cloned();
            let ctx = match req.extract::<Meta<GraphFlowContext>>().await {
                Err(error) if GraphFlowContext::has_metadata(req.metadata()) => {
                    return Err(error.into());
                }
                context => context,
            };
            let ((compact, response), context) = if let Ok(Meta(mut context)) = ctx {
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    node = ?context.current_node,
                    "Extracted GraphFlowContext for task"
                );
                // No predecessor enqueued this task: it starts an execution, unless
                // an entry fan-out already assigned the IDs. IDs supplied to the
                // only entry node belong to an earlier execution.
                if context.prev_node.is_none()
                    && (context.node_task_ids.is_empty() || start_nodes == [context.current_node])
                {
                    start_execution::<_, Id>(&graph, &mut context);
                }
                let incoming_nodes = graph
                    .neighbors_directed(context.current_node, Direction::Incoming)
                    .collect::<Vec<_>>();
                match incoming_nodes.len() {
                    // Single entry node
                    0 if start_nodes.len() == 1 => {
                        #[cfg(feature = "tracing")]
                        tracing::trace!(
                            node = ?context.current_node,
                            "Found a single entry node"
                        );
                        let response = Self::handle_task(&graph, req).await?;
                        #[cfg(feature = "tracing")]
                        tracing::trace!(
                            node = ?context.current_node,
                            "Found a single entry node: done"
                        );
                        (response, context)
                    }
                    // Entry node with multiple start nodes
                    0 if start_nodes.len() > 1 => {
                        #[cfg(feature = "tracing")]
                        tracing::trace!(
                            node = ?context.current_node,
                            "Entry node with multiple start node"
                        );
                        let response = Self::handle_task(&graph, req).await?;
                        #[cfg(feature = "tracing")]
                        tracing::trace!(
                            node = ?context.current_node,
                            "Entry node with multiple start node: done"
                        );
                        (response, context)
                    }
                    // Single incoming node, proceed normally
                    1 => {
                        #[cfg(feature = "tracing")]
                        tracing::trace!(
                            node = ?context.current_node,
                            "Single incoming node"
                        );
                        let response = Self::handle_task(&graph, req).await?;
                        #[cfg(feature = "tracing")]
                        tracing::trace!(
                            node = ?context.current_node,
                            "Single incoming node complete"
                        );
                        (response, context)
                    }
                    // Multiple incoming nodes, fan-in scenario
                    _ => {
                        #[cfg(feature = "tracing")]
                        tracing::debug!(
                            node = ?context.current_node,
                            "Multiple incoming nodes, fan-in scenario"
                        );
                        let assigned = context.node_task_ids.get(&context.current_node);
                        if assigned.is_none() || assigned != current_task_id.as_ref() {
                            let pending =
                                unfinished_dependencies(&mut backend, &graph, &context).await?;
                            #[cfg(feature = "tracing")]
                            tracing::debug!(
                                prev_node = ?context.prev_node,
                                node = ?context.current_node,
                                pending = ?pending.len(),
                                "Checked the dependencies of a join",
                            );
                            if pending.is_empty() {
                                let id = assigned
                                    .ok_or(GraphServiceError::MissingIncomingTaskId)?
                                    .clone();
                                backend
                                    .send(assigned_task(req.args, &context, id))
                                    .await
                                    .map_err(|e| GraphFlowError::Backend(e.into()))?;
                            }
                            return Ok(GraphNodeResponse::WaitingForDependencies {
                                pending_dependencies: pending,
                            });
                        }

                        let dependencies = context
                            .get_dependency_task_ids(&incoming_nodes)
                            .into_values()
                            .collect::<Vec<_>>();
                        let results = lookup(&mut backend, &dependencies, |results| {
                            dependencies.iter().all(|id| is_done(results, id))
                        })
                        .await?;

                        check_not_failed(&results)?;
                        if results.iter().all(|s| matches!(s.status, Status::Done)) {
                            let sorted_results = {
                                // Match the order of incoming_nodes by matching NodeIndex
                                let res = incoming_nodes
                                    .iter()
                                    .rev()
                                    .map(|node_index| {
                                        let task_id = context
                                            .node_task_ids
                                            .iter()
                                            .find(|(n, _)| *n == node_index)
                                            .map(|(_, task_id)| task_id)
                                            .ok_or(GraphFlowError::Service(
                                                GraphServiceError::MissingIncomingTaskId,
                                            ))?;
                                        let task_result = results
                                            .iter()
                                            .find(|r| &r.task_id == task_id)
                                            .ok_or(GraphFlowError::Service(
                                                GraphServiceError::MissingTaskIdResult(format!(
                                                    "{task_id:?}"
                                                )),
                                            ))?;
                                        Ok(task_result)
                                    })
                                    .collect::<Result<Vec<_>, GraphFlowError>>();
                                // Nothing reschedules the join, so a waiting
                                // response here would stall it.
                                match res {
                                    Ok(v) => v,
                                    Err(error) => {
                                        #[cfg(feature = "tracing")]
                                        tracing::error!(
                                            node = ?context.current_node,
                                            error = ?error,
                                            "Encountered an error resolving result",
                                        );
                                        return Err(error);
                                    }
                                }
                            };
                            let res = sorted_results
                                .iter()
                                .map(|s| match &s.result {
                                    Ok(val) => match val {
                                        GraphNodeResponse::FanOut { response, .. } => {
                                            Ok(response.clone())
                                        }
                                        GraphNodeResponse::EnqueuedNext { result }
                                        | GraphNodeResponse::Complete { result } => {
                                            Ok(result.clone())
                                        }
                                        _ => Err(GraphFlowError::Service(
                                            GraphServiceError::InvalidFanInDependencyResult,
                                        )),
                                    },
                                    Err(e) => Err(GraphFlowError::Service(
                                        GraphServiceError::DependencyTaskFailed(e.as_str().into()),
                                    )),
                                })
                                .collect::<Result<Vec<_>, _>>()?;

                            let req = req.map_args(|_| res); // Replace args with fan-in input
                            let response = Self::handle_fan_in(&graph, req).await?;
                            (response, context)
                        } else {
                            let missing = dependencies
                                .iter()
                                .find(|id| !is_done(&results, id))
                                .map(|id| format!("{id:?}"))
                                .unwrap_or_default();
                            return Err(GraphFlowError::Service(
                                GraphServiceError::MissingTaskIdResult(missing),
                            ));
                        }
                    }
                }
            } else {
                #[cfg(feature = "tracing")]
                tracing::debug!("Extracting GraphFlowContext for task without meta");
                // if no metadata, we assume its an entry task
                if start_nodes.len() == 1 {
                    #[cfg(feature = "tracing")]
                    tracing::debug!("Single start node detected, proceeding with execution");
                    let mut context = GraphFlowContext::new(req.task_id().cloned());
                    context.current_node = start_nodes[0];
                    start_execution::<_, Id>(&graph, &mut context);
                    req.inject_metadata(&context)?;
                    let response = Self::handle_task(&graph, req).await?;
                    #[cfg(feature = "tracing")]
                    tracing::debug!(node = ?context.current_node, "Execution complete at node");
                    (response, context)
                } else {
                    #[cfg(feature = "tracing")]
                    tracing::debug!("Multiple nodes detected, proceeding with fan_out_entry_nodes");
                    let mut context = GraphFlowContext::new(req.task_id().cloned());
                    assign_ids::<_, Id>(&graph, &mut context, &start_nodes);
                    let new_node_task_ids =
                        fan_out_entry_nodes(&backend, &graph, &start_nodes, &context, &req.args)
                            .await?;
                    return Ok(GraphNodeResponse::EntryFanOut {
                        node_task_ids: new_node_task_ids,
                    });
                }
            };
            // At this point we know a node was executed and we have its context
            // We need to figure out the outgoing nodes and enqueue tasks for them
            let current_node = context.current_node;
            // A node that depends on this one several times gets one task.
            let mut seen = HashSet::new();
            let outgoing_nodes = graph
                .neighbors_directed(current_node, Direction::Outgoing)
                .filter(|node| seen.insert(*node))
                .collect::<Vec<_>>();

            match outgoing_nodes.len() {
                0 => {
                    assert!(
                        end_nodes.contains(&current_node),
                        "Current node is not an end node"
                    );
                    // This was an end node
                    return Ok(GraphNodeResponse::Complete { result: response });
                }
                1 => {
                    // Single outgoing node, enqueue task for it
                    let next_node = outgoing_nodes[0];
                    let mut new_context = context.clone();
                    new_context.prev_node = Some(current_node);
                    new_context.current_node = next_node;
                    new_context.current_position =
                        new_context.current_position.checked_add(1).ok_or_else(|| {
                            GraphFlowError::Metadata("Graph progress position overflow".into())
                        })?;
                    new_context.is_initial = false;
                    if is_join(&graph, next_node) {
                        if let Some(current_task_id) = current_task_id {
                            new_context
                                .node_task_ids
                                .insert(current_node, current_task_id);
                        }
                    }

                    let id = successor_id::<_, Id>(&graph, &new_context, next_node);
                    let task = successor_task::<_, _, Id>(&graph, compact, &new_context, id);

                    backend
                        .send(task)
                        .await
                        .map_err(|e| GraphFlowError::Backend(e.into()))?;
                }
                _ => {
                    // Multiple outgoing nodes, fan out
                    let mut new_context = context.clone();
                    new_context.prev_node = Some(current_node);
                    new_context.current_position =
                        new_context.current_position.checked_add(1).ok_or_else(|| {
                            GraphFlowError::Metadata("Graph progress position overflow".into())
                        })?;
                    new_context.is_initial = false;

                    let next_task_ids = fan_out_next_nodes(
                        &backend,
                        &graph,
                        outgoing_nodes,
                        &new_context,
                        current_task_id.as_ref(),
                        &compact,
                    )
                    .await?;
                    return Ok(GraphNodeResponse::FanOut {
                        response,
                        node_task_ids: next_task_ids,
                    });
                }
            }
            Ok(GraphNodeResponse::EnqueuedNext { result: response })
        }
        .boxed()
    }
}

async fn fan_out_next_nodes<B, N, Err, CdcErr>(
    backend: &B,
    graph: &DiGraph<N, ()>,
    outgoing_nodes: Vec<NodeIndex>,
    context: &GraphFlowContext,
    current_task_id: Option<&TaskId>,
    input: &B::Compact,
) -> Result<HashMap<NodeIndex, TaskId>, GraphFlowError>
where
    B::Id: GenerateId + Send + Sync + 'static + PartialEq,
    B::Compact: Send + Sync + 'static + Clone,
    B: Sink<Task<B::Compact>, Error = Err> + BackendConfig + Unpin,
    Err: std::error::Error + Send + Sync + 'static,
    B: Backend<Error = Err> + WireFormatBackend + Send + Sync + 'static + Clone,
    B::Codec: Codec<Vec<B::Compact>, Compact = B::Compact, Error = CdcErr>,
    CdcErr: Into<BoxDynError>,
    B::Id: FromStr + Display,
    <B::Id as FromStr>::Err: std::error::Error + Send + Sync + 'static,
{
    let current_position = context
        .current_position
        .checked_add(1)
        .ok_or_else(|| GraphFlowError::Metadata("Graph progress position overflow".into()))?;
    let mut enqueue_futures = vec![];
    let next_nodes = outgoing_nodes
        .iter()
        .map(|&node| (node, successor_id::<_, B::Id>(graph, context, node)))
        .collect::<HashMap<NodeIndex, TaskId>>();
    let mut node_task_ids = context.node_task_ids.clone();
    node_task_ids.extend(
        next_nodes
            .iter()
            .filter(|(node, _)| !is_join(graph, **node) || context.node_task_ids.contains_key(node))
            .map(|(&node, id)| (node, id.clone())),
    );
    // Every branch records this node's task: a join may be reached both directly
    // and through a branch that starts here.
    if let Some(current_task_id) = current_task_id {
        node_task_ids.insert(context.current_node, current_task_id.clone());
    }
    for outgoing_node in outgoing_nodes {
        let task_id = next_nodes
            .get(&outgoing_node)
            .ok_or(GraphFlowError::Service(GraphServiceError::MissingNextNode))?
            .clone();
        let context = GraphFlowContext {
            prev_node: context.prev_node,
            current_node: outgoing_node,
            completed_nodes: context.completed_nodes.clone(),
            node_task_ids: node_task_ids.clone(),
            current_position,
            is_initial: context.is_initial,
            root_task_id: context.root_task_id.clone(),
        };
        let task = successor_task::<_, _, B::Id>(graph, input.clone(), &context, task_id);
        let mut b = backend.clone();
        enqueue_futures.push(
            async move {
                b.send(task)
                    .await
                    .map_err(|e| GraphFlowError::Backend(e.into()))?;
                Ok::<(), GraphFlowError>(())
            }
            .boxed(),
        );
    }
    try_join_all(enqueue_futures).await?;
    Ok(next_nodes)
}

async fn fan_out_entry_nodes<B, N, Err, CdcErr>(
    backend: &B,
    graph: &DiGraph<N, ()>,
    start_nodes: &[NodeIndex],
    context: &GraphFlowContext,
    input: &B::Compact,
) -> Result<HashMap<NodeIndex, TaskId>, GraphFlowError>
where
    B::Id: GenerateId + Send + Sync + 'static + PartialEq + Debug,
    B::Compact: Send + Sync + 'static + Clone,
    B: Sink<Task<B::Compact>, Error = Err> + Unpin,
    Err: std::error::Error + Send + Sync + 'static,
    B: Backend<Error = Err> + WireFormatBackend + BackendConfig + Send + Sync + 'static + Clone,
    B::Codec: Codec<Vec<B::Compact>, Compact = B::Compact, Error = CdcErr> + Clone,
    CdcErr: Into<BoxDynError>,
    B::Id: FromStr + Display,
    <B::Id as FromStr>::Err: std::error::Error + Send + Sync + 'static,
{
    let codec = backend.codec().clone();
    let values: Vec<B::Compact> =
        B::Codec::decode(&codec, input).map_err(|e: CdcErr| GraphFlowError::Codec(e.into()))?;
    if values.len() != start_nodes.len() {
        return Err(GraphFlowError::InputCountMismatch {
            expected: start_nodes.len(),
            actual: values.len(),
        });
    }
    let mut enqueue_futures = vec![];
    let next_nodes = start_nodes
        .iter()
        .map(|&node| (node, successor_id::<_, B::Id>(graph, context, node)))
        .collect::<HashMap<NodeIndex, TaskId>>();
    let mut node_task_ids = next_nodes.clone();
    node_task_ids.extend(context.node_task_ids.clone());
    for (outgoing_node, input) in start_nodes.iter().zip(values) {
        let task_id = next_nodes
            .get(outgoing_node)
            .ok_or(GraphFlowError::Service(GraphServiceError::MissingNextNode))?;
        let context = GraphFlowContext {
            prev_node: None,
            current_node: *outgoing_node,
            completed_nodes: Default::default(),
            node_task_ids: node_task_ids.clone(),
            current_position: context.current_position,
            is_initial: true,
            root_task_id: context.root_task_id.clone(),
        };
        let task = successor_task::<_, _, B::Id>(graph, input, &context, task_id.clone());
        let mut b = backend.clone();
        enqueue_futures.push(
            async move {
                b.send(task)
                    .await
                    .map_err(|e| GraphFlowError::Backend(BoxDynError::from(e)))?;
                Ok::<(), GraphFlowError>(())
            }
            .boxed(),
        );
    }
    try_join_all(enqueue_futures).await?;
    Ok(next_nodes)
}

impl<B, Compact, Err> IntoWorkerService<B, RootGraphService<B>> for GraphFlow<B>
where
    B: Backend<Error = Err, Task = Task<Compact>> + WireFormatBackend<Compact = Compact> + Clone,
    Err: std::error::Error + Send + Sync + 'static,
    B::Compact: Send + Sync + 'static + Clone,
    RootGraphService<B>: Service<Task<Compact>>,
{
    type Task = Task<Compact>;
    type Backend = B;
    /// Validate the graph and attach its execution service to this backend.
    ///
    /// # Panics
    /// Panics if the graph contains a cycle or an internal lock is poisoned.
    fn into_service(self, b: B) -> WorkerService<B, RootGraphService<B>> {
        let service = self.build(b.clone()).expect("Execution should be valid");
        WorkerService {
            backend: b,
            service,
        }
    }
}
