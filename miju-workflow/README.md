<p align="center">
  <img src="https://raw.githubusercontent.com/nanfeng-labs/miju/main/assets/miju-workflow-header.svg" alt="miju-workflow" width="480" />
</p>

<h1 align="center">miju-workflow</h1>

<p align="center">
  <a href="https://github.com/nanfeng-labs/miju/blob/main/miju-workflow/README.zh-CN.md">简体中文</a>
</p>

Build typed sequences, dependency graphs and broadcasts of tasks for miju workers.

- **[Sequential workflows](#sequential-workflows):** ordinary nonterminal steps encode their outputs and
  enqueue tasks for the next step. Collection steps filter and map elements or
  reduce them into an accumulator.
- **[Graph workflows](#graph-workflows):** graph services execute nodes, enqueue outgoing tasks and
  collect stored results when branches converge.
- **[Broadcast workflows](#broadcast-workflows):** one publication sends a task to
  every subscriber's queue, and each subscriber's worker decides whether to handle it.

## Sequential workflows

### Sequential execution

This diagram follows ordinary `and_then` steps with valid step metadata.
Each continuation is a new queued task, rather than a direct call to the next
handler in the same invocation.

```mermaid
flowchart LR
    queued["Queued step task<br/>Encoded input · step metadata"] -->|Worker fetches task| dispatch["Sequential workflow service<br/>Dispatch by step_index"]
    dispatch --> step["Current and_then step<br/>Decode input → call handler"]
    step -->|Success with a next step| next["Build continuation task<br/>Encode output · generate TaskId<br/>Set step_index + 1"]
    next -->|Submit to backend| queued
    next -.->|Submission and response conversion succeed| result["GoTo::Next(StepResponse)<br/>Step result · continuation ID"]
    step -->|Success with no next step| done["GoTo::Done<br/>End this sequential path<br/>Response omits final step output"]
    step -.->|Decode or handler error| error["Return error<br/>No continuation from this call"]
    classDef source fill:#eff6ff,stroke:#3b82f6,color:#172554
    classDef action fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef outcome fill:#f5f3ff,stroke:#8b5cf6,color:#2e1065
    class queued source
    class dispatch,step,next action
    class done,error,result outcome
```

The service dispatches by `step_index`. When another step exists, it encodes
the current output, generates a fresh task ID, and submits a task with the next
index. `StepResponse` reports this invocation's result and continuation ID;
it does not mean the next step has finished. The last ordinary step returns
`GoTo::Done` without retaining its output in that response.

Submission and response conversion are not atomic: conversion can fail after
the continuation has been submitted. Retrying that invocation can enqueue
another continuation. Decoding or handler errors do not schedule a next step
from the failing call. Delay, collection, and other routing operations are
covered in their own sections below.

This example runs in memory and waits for the entry task's stored result:

```rust
use miju_core::{
    backend::{TaskSink, WaitForCompletion},
    task::{builder::TaskBuilder, task_id::{GenerateId, RandomId}},
    error::BoxDynError,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use futures_util::StreamExt;
use miju_workflow::{SteppedFlow, in_memory::InMemoryWorkflow, sequential::{GoTo, StepResponse}};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxDynError> {
    let mut backend = InMemoryWorkflow::create();
    let mut observer = backend.clone();
    let entry_id = RandomId::generate();
    backend.push_task(TaskBuilder::new(12u32).task_id(entry_id.clone()).build()).await?;
    let flow = SteppedFlow::new("format-count")
        .and_then(async |count: u32| count + 1)
        .and_then(async |count: u32| format!("count={count}"))
        .and_then(async |message: String, worker: WorkerContext| {
            assert_eq!(message, "count=13");
            worker.stop().unwrap();
        });
    let worker = WorkerBuilder::new("format-worker").backend(backend).build(flow);
    tokio::time::timeout(std::time::Duration::from_secs(5), worker.run()).await??;
    let mut results = WaitForCompletion::<GoTo<StepResponse>>::wait_for(&mut observer, [entry_id]);
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), results.next())
        .await?.expect("entry result")?;
    assert!(matches!(result.result, Ok(GoTo::Next(_))));
    Ok(())
}
```

Handlers use the same argument extraction as ordinary core tasks. A step can
read `Data<StepContext<B>>` for its position and backend. Each continuation has
a fresh task ID and step metadata; arbitrary metadata and application data from
the preceding task are not automatically copied.

### Step context

`WorkflowContext` stores a step index
in task metadata; `StepContext<B>` carries a backend, the current step index, and
whether another step follows.

Use the core `Metadata` trait to write and read workflow progress:

```rust
use miju_core::task::metadata::{Metadata, MetadataStore};
use miju_workflow::sequential::WorkflowContext;

let mut metadata = MetadataStore::new();
WorkflowContext { step_index: 2 }.inject(&mut metadata)?;
let restored = WorkflowContext::extract(&metadata)?;
assert_eq!(restored.step_index, 2);
# Ok::<(), miju_workflow::sequential::context::WorkflowContextError>(())
```

The metadata key is `miju_workflow.context.step_index`. Missing keys, invalid
unsigned integer values, and duplicate writes return `WorkflowContextError`.
A default context starts at index zero, but extracting from empty metadata returns
an error. Neither context checks whether its index names an existing step.

Cloning a `StepContext` clones its backend; sharing behavior depends on that
backend's `Clone` implementation. The context types carry state only;
`SteppedFlow` constructs the pipeline and its workflow service dispatches tasks
to their steps.

### Delay steps

Use `delay_for` for a fixed duration or `delay_with` to compute it from the
decoded task. Both add a separate step that re-enqueues the original payload
with a fresh task ID, the next step index, and a `run_at` timestamp:

```rust
use std::time::Duration;
use miju_core::{backend::ext::shared::Shared, task::Task};
use miju_workflow::{SteppedFlow, in_memory::InMemoryWorkflow};

let flow = SteppedFlow::<u32, u32, Shared<InMemoryWorkflow<u32>>>::new("scheduled")
    .delay_for(Duration::from_secs(30))
    .delay_with(|task: Task<u32>| Duration::from_secs(u64::from(task.args)))
    .and_then(async |value: u32| value.to_string());
```

This constructs the workflow; executing it requires a worker and a backend.
Delay steps do not sleep. The backend must enforce scheduling timestamps, which
use whole Unix seconds. The in-memory backend currently delivers these tasks
immediately. A delay result contains the duration and the next task ID.

A terminal fixed or computed delay returns `GoTo::Done` without scheduling a
successor. Computed delays still decode the input and invoke the duration
function before finishing.

### Filter and map collections

Use `filter_map` on an iterable to run a handler for each element. Returning
`Some(value)` keeps the mapped value; `None` discards it. The workflow enqueues
element tasks and a collector, which waits for their results before forwarding
a nonempty `Vec<Output>` to the next step. This requires a backend that records
results and implements `WaitForCompletion`, such as `InMemoryWorkflow`:

```rust
use miju_core::{
    backend::TaskSink,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use miju_workflow::{SteppedFlow, in_memory::InMemoryWorkflow};

# #[tokio::main]
# async fn main() {
let backend = InMemoryWorkflow::create();
let mut producer = backend.clone();
producer.push(vec![1u32, 2, 3, 4]).await.unwrap();

let flow = SteppedFlow::new("even-labels")
    .filter_map(async |n: u32| (n % 2 == 0).then(|| format!("item-{n}")))
    .and_then(async |mut labels: Vec<String>, worker: WorkerContext| {
        labels.sort();
        assert_eq!(labels, ["item-2", "item-4"]);
        worker.stop().unwrap();
    });
let worker = WorkerBuilder::new("even-labels").backend(backend).build(flow);
# tokio::time::timeout(std::time::Duration::from_secs(5), async {
worker.run().await.unwrap();
# }).await.unwrap();
# }
```

Output order follows the backend's result stream and need not match input order.
Empty inputs and all-filtered collections currently stop at the collector with
`GoTo::Break([])`; subsequent steps do not run. The entry task returns `GoTo::Done`
after enqueueing, so waiting for its ID alone does not observe collection
completion. Fan-out is not transactional: an enqueue failure can leave already
created element tasks without a collector. Invalid element payloads return decoding errors.
Result-stream errors, child-result errors, and malformed collected values propagate;
collected transitions other than `GoTo::Break` are skipped, except for a
`GoTo::Next` with a null result, which records a kept value that serializes to
null, such as `Some(())` or `Some(None)`.

### Fold collections

Use `fold` to reduce an iterable into a single value. The handler receives
`(accumulator, item)` and returns an accumulator of the same type. Its initial
value comes from `Default`; each item is processed in iterator order by a
separate queued task. When `fold` is the first step, worker construction currently
needs an explicit collection type in `WorkflowService`. The accumulator may have
a different type from the items:

```rust
use miju_core::{
    backend::TaskSink,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use miju_workflow::{
    SteppedFlow, in_memory::InMemoryWorkflow, sequential::service::WorkflowService,
};

# #[tokio::main]
# async fn main() {
let backend = InMemoryWorkflow::create();
let mut producer = backend.clone();
producer.push(vec![2u32, 4, 6]).await.unwrap();

let flow = SteppedFlow::new("sum")
    .fold(async |(sum, value): (u64, u32)| sum + u64::from(value))
    .and_then(async |total: u64, worker: WorkerContext| {
        assert_eq!(total, 12);
        worker.stop().unwrap();
    });
let worker = WorkerBuilder::new("sum")
    .backend(backend)
    .build::<_, WorkflowService<_, Vec<u32>, Vec<u32>>, _>(flow);
# tokio::time::timeout(std::time::Duration::from_secs(5), async {
worker.run().await.unwrap();
# }).await.unwrap();
# }
```

The initializer and intermediate tasks return `GoTo::Next` with a continuation
ID. The last item returns `GoTo::Break` containing the final value. If a later
workflow step exists, it is already enqueued and its ID is included in that
`Break` response; the variant alone does not mean that execution has stopped.
A terminal fold retains its final value and has no next task ID.

Fold requires a codec and task sink, without requiring `WaitForCompletion`.
Every continuation serializes the accumulator and all remaining items, so large
collections incur repeated copying and encoding. An empty collection completes
with its existing accumulator without calling the handler; a new fold uses its
default value. When composed after `filter_map`, an all-filtered result stops
before reaching the fold. Missing or unrecognized fold-state metadata starts
initialization.

### Repeat until a result is ready

Use `repeat_until` when a step should run again with the same input until its
handler returns `Some(output)`. Returning `None` creates a new task at the same
step with the original encoded arguments. Read `Meta<RepeaterState>` to inspect
the number of prior repetitions and the previous task ID:

```rust
use miju_core::{
    backend::TaskSink,
    task::metadata::Meta,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use miju_workflow::{
    SteppedFlow, in_memory::InMemoryWorkflow, sequential::repeat_until::RepeaterState,
};

# #[tokio::main]
# async fn main() {
let backend = InMemoryWorkflow::create();
let mut producer = backend.clone();
producer.push(7u32).await.unwrap();

let flow = SteppedFlow::new("repeat")
    .repeat_until(async |value: u32, Meta(state): Meta<RepeaterState>| {
        (state.iterations() >= 2).then_some(value)
    })
    .and_then(async |value: u32, worker: WorkerContext| {
        assert_eq!(value, 7);
        worker.stop().unwrap();
    });
let worker = WorkerBuilder::new("repeat").backend(backend).build(flow);
# tokio::time::timeout(std::time::Duration::from_secs(5), async {
worker.run().await.unwrap();
# }).await.unwrap();
# }
```

The example calls the handler three times, with iteration counts zero, one and
two. There is no built-in delay or maximum count; the handler controls when to
exit. `None` preserves the original payload, without carrying changes to the
decoded input into the next task. Arbitrary task metadata and application data
are not automatically copied into that new task.

A repeated task returns `GoTo::Break` with a null result and the next iteration's
ID. `Some(output)` returns `GoTo::Next` when another step follows, or a terminal
`GoTo::Break` retaining the output. Inspect `next_task_id` to distinguish another
iteration from completion. Current registration bounds require matching input
and output types when chaining a typed next step; a terminal repeater may change
types. Missing repetition metadata defaults to the initial state. Malformed
metadata also resets the service's state, although a handler requesting
`Meta<RepeaterState>` receives an extraction error instead.

## Graph workflows

### Graph construction

`GraphFlow` registers task functions or Tower services and connects their outputs
to dependent inputs. `add_task` uses a function's Rust type name as its label;
`add_node` accepts an explicit name. `depends_on` adds incoming edges and returns
a handle exposing the node and edge indices:

```rust
use miju_core::task::task_fn::task_fn;
use miju_workflow::{GraphFlow, in_memory::InMemoryWorkflow};

let graph = GraphFlow::<InMemoryWorkflow<u32>>::new("counts");
let first = graph.add_node("first", task_fn(|value: u32| async move { value + 1 }));
let second = graph.add_node("second", task_fn(|value: u32| async move { value + 2 }));
let total = graph.add_task(|(left, right): (u32, u32)| async move { left + right })
    .depends_on((&first, &second));
let values = graph.add_task(|values: Vec<u32>| async move { values.len() })
    .depends_on(vec![&first, &second]);

graph.validate()?;
assert_eq!(total.edges().len(), 2);
assert_eq!(values.edges().len(), 2);
assert!(graph.to_dot().contains("first"));
# Ok::<(), miju_workflow::graph::error::GraphFlowError>(())
```

Dependency output types must match the receiving node's input. Single builders
and handles supply one output, borrowed tuples support up to eight outputs, and
vectors supply a homogeneous collection. Vector dependencies currently require
at least two entries; shorter vectors panic. Custom `DepsCheck` implementations
can supply indices directly.

Connecting nodes does not execute handlers or check for cycles. `validate`
detects directed cycles, including self-loops, while accepting empty graphs and
disconnected acyclic components. It does not check graph ownership, names or wire
compatibility. `new_typed` currently behaves the same as `new`. `route` registers
a function with an additional output-to-node-index bound, but execution follows
ordinary outgoing edges and does not use that conversion to select a route.

Builders and handles must refer to the same graph. Their indices do not retain
graph identity: a foreign in-range index can connect an unintended node, while
an out-of-range index panics and can poison the graph lock. Repeated dependencies
create parallel edges. Cloned builders append to the same node, and each returned
handle lists only the edges added by its own `depends_on` call.

DOT export inserts labels without escaping. Repeated names retain all nodes but
only label the newest one. Use distinct names without quotes, backslashes or
newlines when relying on DOT output. `RootGraphService::get_node_by_name_mut`
also selects the most recently registered node when names repeat.

### Graph execution

The diagram follows a simple diamond, `A → B, C → D`, with B finishing before C.
Arrows into a node represent queued tasks. D is a join: it depends on several
nodes, so its predecessors enqueue checks of its dependencies rather than D itself.

```mermaid
flowchart LR
    a["A · execute entry node<br/>Assign the task IDs of B, C and D<br/>Enqueue B and C · return FanOut"] -->|Branch task B| b["B · execute<br/>Enqueue a check of D<br/>Return EnqueuedNext"]
    a -->|Branch task C| c["C · execute<br/>Enqueue a check of D<br/>Return EnqueuedNext"]
    b -->|Check: prev_node = B| first["B is done, C is not<br/>Return WaitingForDependencies<br/>Skip D"]
    c -->|Check: prev_node = C| enqueue["B and C are done<br/>Enqueue D under its assigned ID<br/>Return WaitingForDependencies"]
    b -.->|Stored by backend integration| results[("Task results for B and C<br/>WaitForCompletion")]
    c -.->|Stored by backend integration| results
    results -.->|check_status| first
    results -.->|check_status| enqueue
    enqueue -->|D: idempotency key| d["Combine values in incoming-edge insertion order<br/>Call the handler for D<br/>Return Complete"]
    classDef source fill:#eff6ff,stroke:#3b82f6,color:#172554
    classDef action fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef outcome fill:#f5f3ff,stroke:#8b5cf6,color:#2e1065
    class a,results source
    class b,c,enqueue,d action
    class first outcome
```

A returns `FanOut` after submitting B and C. Each branch enqueues one check of D
and returns `EnqueuedNext`. A check first waits until its own predecessor's result
is stored, then looks up the others. If one is unfinished, that dependency's own
check comes later, so this one returns `WaitingForDependencies` and ends. The check
that finds every dependency done enqueues D. When several checks do, they enqueue
the same task ID and idempotency key, and the backend keeps one task.

D therefore never occupies a worker while a dependency is still queued. It
receives the stored values in incoming-edge insertion order. D's `Complete`
response describes that terminal node; it is not a general guarantee that an
entire graph has finished.

Passing a `GraphFlow` to `WorkerBuilder::build` converts it through
`IntoWorkerService` into a `graph::RootGraphService`. Conversion validates cycles
and panics if validation fails; call `graph.validate()` first to handle that error.
The graph service receives compact tasks directly. For an in-memory worker, use
`InMemoryWorkflow<Vec<u8>>`; `WorkflowSink::push_start` encodes the entry input:

```rust
use miju_core::worker::{builder::WorkerBuilder, context::WorkerContext};
use miju_workflow::{GraphFlow, WorkflowSink, in_memory::InMemoryWorkflow};

# #[tokio::main]
# async fn main() {
let backend = InMemoryWorkflow::<Vec<u8>>::create();
let mut producer = backend.clone();
let graph = GraphFlow::new("counts");
let first = graph.add_task(|value: u32| async move { value + 1 });
let _last = graph
    .add_task(|value: u32, worker: WorkerContext| async move {
        assert_eq!(value, 8);
        worker.stop().unwrap();
        value * 2
    })
    .depends_on(&first);
graph.validate().unwrap();

producer.push_start(7_u32).await.unwrap();
let worker = WorkerBuilder::new("counts").backend(backend).build(graph);
# tokio::time::timeout(std::time::Duration::from_secs(5), async {
worker.run().await.unwrap();
# }).await.unwrap();
# }
```

The worker backend's configured argument type must match its compact task type.
Using `TaskSink::push` with an already encoded byte vector would encode the bytes
again. Direct service calls are also available through
`IntoWorkerService::into_service(backend).service`.

With several entry nodes, the initial argument is a codec-encoded
`Vec<B::Compact>`, with one separately encoded input per entry in ascending node
index order. For JSON, this is a list of byte arrays, not an ordinary JSON tuple
of the handler values. `WorkflowSink::start_fan_out` accepts tuples with two to
twelve elements or vectors and prepares that layout. The input count must equal
the entry count. An empty graph accepts an encoded empty list and returns
`EntryFanOut` with no tasks.

Each node call reports one scheduling outcome:

| Response | Meaning |
| --- | --- |
| `EntryFanOut` | Initial inputs have been enqueued for the entry nodes. |
| `FanOut` | Several successors were enqueued; includes this node's result and their IDs. |
| `EnqueuedNext` | One successor was enqueued; includes this node's result. |
| `WaitingForDependencies` | This call checked a join without executing it; lists the dependencies not yet done. If none are listed, it enqueued the join. |
| `Complete` | A terminal node finished; includes its result. |

These responses do not certify completion of an entire graph. In particular,
waiting for the root task's result does not wait for all branches. Dependency
results must have `Done` status and contain `FanOut`, `EnqueuedNext` or `Complete`.
If a dependency failed, each check that sees it returns `DependencyTaskFailed` and
the join does not run, so a wait for the join's task ID needs its own deadline.

Joins place these requirements on the backend:

- It stores every response and implements `WaitForCompletion<GraphNodeResponse>`.
  `check_status` returns the results stored so far, including any stored before
  the call started, and reports a failed task as a result with `Failed` status.
- It drops a task whose `idempotency_key` it already accepted. Otherwise a join
  whose dependencies finish together can run more than once.
- It keeps results until the whole graph has finished.
- It stores a result within ten seconds of the node returning. Worker middleware
  you add runs before the result is stored and counts towards that limit. A check
  that waits longer fails with `MissingTaskIdResult`; retrying it is safe.

A task without graph context fields starts at the sole entry node, regardless
of node registration order. If any graph context field is present, extraction
errors are returned without starting new entry tasks. Node indices must fit in
`u32`; the progress position remains `usize`. Use fresh metadata for an initial
task.

The root service clones node services for each call and waits for the selected
node to be ready before invoking it. Clone-local mutable state does not persist
between calls. New tasks copy graph metadata but omit arbitrary application data
and unrelated metadata.

Starting an execution, at an entry node or through `push_node`, assigns task IDs
to its joins and to the nodes that joins directly depend on. Every task of the
execution carries those IDs, so metadata grows with the number of joins. Other
nodes get a fresh ID when they are enqueued. Fan-out and continuations into a join
also record the current node's own task ID. Fan-out increments the position twice,
and completed-node sets are not updated. Do not rely on those fields as a complete
execution history. If you build a `GraphFlowContext` with dependency task IDs
yourself, include the join's own ID, or its checks fail with
`MissingIncomingTaskId`.

Every check reads the results of the dependencies, so large results are expensive
in a join of many branches; pass references to large data instead. Enqueueing
several successors has no rollback on partial failure. Retrying a node repeats its
handler's effects but does not run its joins again; running the entry node again
starts another execution. To send a failed task again, keep its task ID and use a
new idempotency key, or a backend may drop it as a duplicate. Nested workflow
composition is not available yet.

Graph tasks queued by miju-workflow 0.3 follow a different join protocol. Let them
finish before upgrading, and do not run both versions on one queue: a join can run
twice or report a missing dependency.

### Graph data types

The `graph` module provides progress metadata, response records and error types.
`GraphFlowContext` tracks the current and previous nodes, completed nodes,
dependency task IDs, topological position and root task ID. It can be stored in
task metadata or serialized with Serde:

```rust
use miju_core::task::{metadata::{Metadata, MetadataStore}, task_id::TaskId};
use miju_workflow::graph::GraphFlowContext;
use petgraph::graph::NodeIndex;

let mut context = GraphFlowContext::new(Some(TaskId::from_string("root")));
context.current_node = NodeIndex::new(2);
context.current_position = 1;
context.prev_node = Some(NodeIndex::new(0));
context.completed_nodes.insert(NodeIndex::new(0));
context.node_task_ids.insert(NodeIndex::new(0), TaskId::from_string("entry"));
context.is_initial = false;

let mut metadata = MetadataStore::new();
context.inject(&mut metadata)?;
let restored = GraphFlowContext::extract(&metadata)?;
let dependencies = restored.get_dependency_task_ids(&[NodeIndex::new(0), NodeIndex::new(1)]);
assert_eq!(restored.current_node, NodeIndex::new(2));
assert_eq!(dependencies.len(), 1);
# Ok::<(), miju_workflow::graph::context::GraphFlowContextError>(())
```

Metadata keys use the `miju_workflow.graph.` prefix. Extraction requires
`current_node` and `current_position`; missing optional fields use empty/default
values. Dependency lookup omits nodes without a recorded task ID and does not
check completion. `new` starts at node zero with `is_initial = true`, while
derived `Default` sets that flag to false. Neither validates node indices or
selects a graph's actual entry node.

Missing or malformed `is_initial` metadata becomes true. Injection writes the
node/task mapping and root task ID as tagged JSON and records
`miju_workflow.graph.task_id_encoding = 1`, so ID variants and commas round-trip.
Metadata without that marker is read in the legacy format: comma-separated
`node=task_id` pairs and a displayed root ID, where ID variants and commas remain
ambiguous. Unknown encodings or unavailable typed ID features return an error, and
older `miju-workflow` versions cannot read the tagged fields. Injection is not
atomic: an existing key returns `GraphFlowContextError::DuplicateEntry` after
earlier fields have been written, so inject into a fresh metadata store.

`graph::response::GraphNodeResponse` represents entry fan-out, node fan-out,
next-step enqueueing, waiting dependencies and completion. Its values carry JSON
results and node/task mappings. `graph::error` supplies `GraphFlowError` and
`GraphServiceError`, including wrapped source errors. `RootGraphService` uses
these records to report node execution and continuation scheduling.

### Graph node adapters

`graph::node::GraphNodeService` wraps a typed Tower service. It accepts
`graph::NodeInput::Single` containing a backend compact value, or
`NodeInput::FanIn` containing ordered JSON dependency results. The task must carry
the backend codec in runtime data. For example, a standalone adapter can add two
dependency results and return both encoded bytes and JSON:

```rust
use miju_codec::json::JsonCodec;
use miju_core::task::{builder::TaskBuilder, task_fn::task_fn};
use miju_workflow::{
    graph::{NodeInput, node::GraphNodeService},
    in_memory::InMemoryWorkflow,
};
use serde_json::json;
use tower::ServiceExt;

# #[tokio::main]
# async fn main() -> Result<(), miju_core::error::BoxDynError> {
let handler = task_fn(|(left, right): (u32, u32)| async move { left + right });
let node = GraphNodeService::<_, InMemoryWorkflow<u32>, (u32, u32)>::new(handler);
let task = TaskBuilder::new(NodeInput::FanIn(vec![json!(4), json!(5)]))
    .data(JsonCodec::<Vec<u8>>::default())
    .build();
let (compact, value) = node.oneshot(task).await?;
assert_eq!(compact, b"9");
assert_eq!(value, json!(9));
# Ok(())
# }
```

The adapter delegates readiness and preserves the task's execution context.
Input decoding errors skip the handler. Handler errors, output encoding errors
and JSON serialization errors are returned; handler effects are not rolled back
if serialization fails. Missing codec data panics before a future is returned,
including for fan-in inputs.

Single inputs use `graph::decode::GraphCodec`. Scalars, options and results pass
through the backend codec. Tuples with two to twelve elements use a list of
individually encoded elements and return `GraphFlowError::InputCountMismatch` if
its decoded length is wrong. Their codec errors are wrapped in
`GraphFlowError::Codec` and retain the original error as their source. Vectors
and one-element tuples have asymmetric encoding/decoding; for example, byte JSON
cannot round-trip a nonempty `Vec<u32>` or `(u32,)` through this trait. Node output
uses ordinary codec encoding, which can differ from the graph tuple layout.

Fan-in inputs bypass `GraphCodec::decode`: their JSON values are deserialized as
an array into the handler input. This preserves the supplied order but does not
fetch results, check readiness or infer which dependency belongs in each position.
`RootGraphService` performs that dependency lookup before calling the adapter.

## Broadcast workflows

### Broadcast execution

This diagram follows one publication to two subscribers. Each subscriber has
its own queue and worker; the workers decide independently.

```mermaid
flowchart LR
    publish["Publisher::publish(args)<br/>Encode once · publication ID"] -->|Task · fresh TaskId| qa["Queue of subscriber A"]
    publish -->|Task · fresh TaskId| qb["Queue of subscriber B"]
    publish -.->|Return| receipt["PublishReceipt<br/>Deliveries · failures"]
    qa -->|Worker A fetches| wa["when(predicate, handler)<br/>Decode → predicate"]
    qb -->|Worker B fetches| wb["when(predicate, handler)<br/>Decode → predicate"]
    wa -->|true| ha["Call handler<br/>Decision::Handled(output)"]
    wa -.->|false| sa["Decision::Skipped<br/>Handler not called"]
    wb -->|true| hb["Call handler<br/>Decision::Handled(output)"]
    wb -.->|false| sb["Decision::Skipped<br/>Handler not called"]
    classDef source fill:#eff6ff,stroke:#3b82f6,color:#172554
    classDef action fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef outcome fill:#f5f3ff,stroke:#8b5cf6,color:#2e1065
    class publish,qa,qb source
    class wa,wb,ha,hb action
    class receipt,sa,sb outcome
```

Give each subscriber its own queue. `in_memory()` creates one
`InMemoryWorkflow` queue and result store per name. With `build_with`, the
factory creates a separate queue for each name, and clones of that queue's
handle connect its worker and publisher. The backend must decode the shared
wire format into the broadcast's argument type when the worker takes a task.

Give each worker its subscriber's `backend` and wrap the handler with `when`.
The predicate receives the decoded arguments. A match runs the handler and
returns `Decision::Handled(output)`. A decline completes successfully with
`Decision::Skipped`. Use `When::new` to wrap a Tower service.

```rust
use futures_util::StreamExt;
use miju_core::{backend::WaitForCompletion, error::BoxDynError, worker::builder::WorkerBuilder};
use miju_workflow::broadcast::{BroadcastFlow, Decision, when};

# #[tokio::main]
# async fn main() -> Result<(), BoxDynError> {
let orders = BroadcastFlow::<u32>::new("orders")
    .subscriber("large")
    .subscriber("small")
    .in_memory()?;
let large = WorkerBuilder::new("large")
    .backend(orders.backend("large").unwrap())
    .build(when(|amount: &u32| *amount >= 100, async |amount: u32| amount * 2));
let small = WorkerBuilder::new("small")
    .backend(orders.backend("small").unwrap())
    .build(when(|amount: &u32| *amount < 100, async |amount: u32| amount));
tokio::spawn(large.run());
tokio::spawn(small.run());

let receipt = orders.publisher().publish(150).await?;
assert_eq!(receipt.deliveries.len(), 2);

for (delivery, expected) in receipt.deliveries.iter().zip([Decision::Handled(300), Decision::Skipped]) {
    let mut backend = orders.backend(&delivery.subscriber).unwrap();
    let mut results =
        WaitForCompletion::<Decision<u32>>::wait_for_single(&mut backend, delivery.task_id.clone());
    let stored = results.next().await.expect("one result per delivery")?;
    assert_eq!(stored.result, Ok(expected));
}
# Ok(())
# }
```

One `publish` call encodes the arguments once. It sends one task with a fresh
ID to each subscriber, in declaration order. The returned `PublishReceipt`
identifies the publication. Its `deliveries` field lists tasks accepted by a backend.
Each worker's result is available separately under its delivery ID. Check
`failures` even when `publish` returns `Ok`.

- `NotSent` means the backend failed, or panicked, before taking the task.
- `Unconfirmed` means the task may still run. Use its delivery ID to check
  the backend before deciding whether to resend that subscriber's task.
- `Disabled` means sending to that subscriber panicked during an earlier
  publication by the same publisher, so it was not tried. A new `publisher()`
  tries it again.

Each send has the guarantees of sending to that backend directly, whatever the
backend. An error affects only that delivery: the next publication sends to the
subscriber again, so a transient error on a durable backend does not stop later
deliveries. A panic while sending to one subscriber is caught, so the others
still receive the task; this needs the default `panic = "unwind"`. A failed
subscriber leaves earlier deliveries intact and publishing continues with the
remaining subscribers. An encoding error returns `PublishError::Codec` before
any send. A broadcast without subscribers returns an empty receipt.

Each subscriber's in-memory queue keeps one publisher's tasks in publication
order. The predicate sees tasks in the order they reach `when`, which matches
publication order only with a FIFO backend and middleware that keeps order:
`filter_async`, for example, can let a later task through first. Tasks published
before a worker starts wait in its queue. Each `publisher()` owns its own
handles, so publishers on different threads publish concurrently without a lock
in this layer. Each send goes through a fresh clone of the subscriber's handle,
dropped when the send ends, panics or is cancelled, so a backend whose handles
hold a lock or a turn on a shared sink never leaves another publisher waiting
on a handle that is no longer used. Concurrent publishers have no global order
across subscribers.
Handler completion order follows the worker's concurrency settings.

The predicate runs inside the worker's service call, on the worker's task. Keep
it cheap, non-blocking and pure: a blocking predicate occupies a runtime thread,
and a retry layer runs it again after a handler error. Declining does not emit
an error event or trigger a retry. Middleware added to the worker still sees
skipped tasks, so rate limits and timeouts apply to them too. Inside `when`, a
skipped task releases any capacity the handler service reserved in `poll_ready`,
such as a shared concurrency permit; this is why the wrapped handler or service
must be `Clone`. With `catch_panic`, a panic in the predicate or handler fails
that delivery. An uncaught panic stops the affected worker's task.

Membership is fixed when the broadcast is built. The in-memory queues are
process-local, unbounded and not persistent; `build_with` also accepts durable
backends, such as one `Shared<JsonStorage>` per subscriber. A subscriber whose
worker has stopped keeps accumulating tasks while the `Broadcast` or any
`Publisher` holds its handle. `publish` awaits subscribers one at a time, so a
backend that applies backpressure delays the subscribers after it. Dropping a
`publish` future can leave a partial delivery without a receipt. Every
subscriber must use the same wire format because the first subscriber's codec
encodes the publication.

## Backends and task submission

### In-memory results

`InMemoryWorkflow::create()` returns a cloneable `Shared` handle. Arguments are
encoded as JSON bytes; a result-storage layer records each executed task. The
public `ResultStore`, `StoreResultsLayer`, and `StoreResultsService` types also
allow inspecting or composing that middleware directly. A task passed directly
to the layer must already have an ID.

`wait_for` yields results for the requested IDs and finishes after every unique
requested ID has been observed. Repeated IDs yield one result per task. Waiting
for an entry task does not wait for all subsequent steps; inspect
`StepResponse.next_task_id` for continuations, including a fold's final
`GoTo::Break` and a repeater's `GoTo::Break` between iterations.
`check_status` returns only results currently stored and omits missing IDs.

Handler errors and output serialization errors are returned as stream errors;
`check_status` instead returns the error inside `TaskResult.result`, next to the
other requested results. A successful value that cannot be decoded into the
requested output type also produces an error inside `TaskResult.result`.

Results are process-local, unbounded, and retained after being read. There is no
persistence or automatic eviction. Wait streams own independent registrations
and remove them when dropped.
Reusing the in-memory sink after a failed send to a closed channel can also panic;
the underlying error mapper is consumed by its first failure.

The backend delivers queued tasks without enforcing scheduling timestamps.
For temporary-file integration, `miju-file-storage::JsonStorage` remains available
and is exercised by the sequential integration tests.

### Enqueue workflow tasks

Import `WorkflowSink` to encode and send entry, step or node inputs through a
compatible backend. Each call generates an ID and enqueues one task:

| Method | Encoding | Workflow metadata |
| --- | --- | --- |
| `push_start(args)` | Ordinary backend codec | None; execution starts through the service's entry path. |
| `start_fan_out(args)` | `GraphCodec` | None; the executor distributes multiple entry inputs. |
| `push_step(args, index)` | Ordinary backend codec | The requested sequential step index. |
| `push_node(args, index)` | Ordinary backend codec | Fresh graph context rooted at the generated task ID. |

Inputs may differ from the backend's configured argument type, which supports
later steps accepting a different type. These helpers do not inspect a workflow
or validate indices, input types or entry counts. `push_node` leaves the previous
node and dependency IDs empty and starts a separate execution at that node; it
does not restore existing progress. A join that also depends on a node outside
that execution fails with `MissingIncomingTaskId`. `start_fan_out` encodes
according to the input type rather than graph topology. See the
[sink module](sink) for a runnable multi-entry example.

For byte-based JSON, a single tuple node with two or more fields needs the graph
tuple layout from `start_fan_out`. A single vector node instead expects ordinary
codec encoding from `push_start`; graph vector encoding is for separately encoded
entry inputs. The existing `GraphCodec` singleton and collection limits apply.

Encoding failures return `TaskSinkError::CodecError` before sending; backend send
failures return `TaskSinkError::PushError`. Success means the sink's send operation
completed, not that handlers ran. Cancellation and partial-send behavior depend
on the backend. The helpers return no task ID and cannot carry caller-supplied
metadata, scheduling options or application data; use a task builder and a compact
backend sink when those details are needed.

## Features

The default `tracing` feature enables graph execution, result-storage and core
worker diagnostics. Disable default features to omit those events. Shared backend handles and
JSON encoding remain available in both configurations.

## Execution limits

Backends must provide compact task delivery, a codec, a sink, configuration, and
cloneable handles. Backend persistence, scheduling, and wakeup limits still apply;
neither the in-memory backend nor the file-backed integration establishes
crash recovery or exactly-once execution.

In sequential workflows, ordinary handler and decoding failures are returned by the service without
scheduling the next step. The last ordinary step returns `GoTo::Done`; its output is not retained
in that response. Missing or malformed workflow metadata currently dispatches to
step zero. An unknown index or an empty workflow returns an `AbortError`; workers
mark that task as `Killed`, and built-in retry policies do not retry it. The service also has
inherited readiness limitations, so custom steps must not assume every inner
service is polled for readiness before its first call.

The low-level `GoTo::DelayFor` transition also attaches scheduling metadata;
actual delay enforcement depends on the backend. Graph- and broadcast-specific
execution limits are described above.
