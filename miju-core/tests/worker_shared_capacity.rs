//! Task capacity shared between workers.
//!
//! A worker must not hold one shared resource while it waits for the other:
//! an idle, paused or saturated worker must not hold a slot of a
//! [`SharedCapacity`], and a worker waiting for capacity must not take a task.

use std::{sync::Arc, time::Duration};

use futures_channel::mpsc::UnboundedSender;
use futures_util::{SinkExt, lock::Mutex};
use miju_core::{
    backend::{
        dequeue::VecDequeBackend,
        memory::{MemorySink, MemoryStorage, MemoryStorageError},
    },
    error::WorkerError,
    task::{
        Task,
        builder::TaskBuilder,
        task_id::{RandomId, TaskId},
    },
    worker::{builder::WorkerBuilder, capacity::SharedCapacity, context::WorkerContext},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tower::limit::ConcurrencyLimitLayer;

const SETTLE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(5);

/// A channel-backed [`MemoryStorage`] plus a sender that pushes into it.
///
/// The test's sender is not the storage's sink, so a push never contends with
/// the worker polling that sink's readiness.
fn memory_queue() -> (MemoryStorage<u32>, UnboundedSender<Task<u32>>) {
    let (sender, receiver) = futures_channel::mpsc::unbounded::<Task<u32>>();
    let sink = sender.clone().sink_map_err(MemoryStorageError::from);
    let sink = MemorySink::new(Arc::new(Mutex::new(Box::new(sink))));
    (MemoryStorage::new_with(sink, Box::pin(receiver)), sender)
}

/// A task with an ID, as `MemorySink` assigns one before sending.
fn task(value: u32) -> Task<u32> {
    TaskBuilder::new(value)
        .task_id(TaskId::from_string(RandomId::default()))
        .build()
}

/// Records which worker starts which task, and holds tasks until released.
#[derive(Clone)]
struct Probe {
    started: mpsc::UnboundedSender<(&'static str, u32)>,
    released: watch::Receiver<bool>,
}

impl Probe {
    fn new() -> (
        Self,
        mpsc::UnboundedReceiver<(&'static str, u32)>,
        watch::Sender<bool>,
    ) {
        let (started, starts) = mpsc::unbounded_channel();
        let (release, released) = watch::channel(false);
        (Self { started, released }, starts, release)
    }

    /// A handler that reports its task and, if `hold` is set, waits for release.
    fn handler(
        &self,
        name: &'static str,
        hold: bool,
    ) -> impl Fn(u32) -> futures_util::future::BoxFuture<'static, ()> + Clone + Send + 'static {
        let probe = self.clone();
        move |task: u32| {
            let probe = probe.clone();
            Box::pin(async move {
                probe.started.send((name, task)).unwrap();
                if hold {
                    let mut released = probe.released.clone();
                    released.wait_for(|done| *done).await.unwrap();
                }
            })
        }
    }
}

async fn next_start(
    starts: &mut mpsc::UnboundedReceiver<(&'static str, u32)>,
) -> Option<(&'static str, u32)> {
    tokio::time::timeout(DEADLINE, starts.recv())
        .await
        .ok()
        .flatten()
}

async fn stop(ctx: &WorkerContext, worker: JoinHandle<Result<(), WorkerError>>) {
    ctx.stop().unwrap();
    worker.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_capacity_bounds_tasks_across_workers() {
    let capacity = SharedCapacity::new(1);
    let (probe, mut starts, release) = Probe::new();

    let mut workers = Vec::new();
    for name in ["a", "b"] {
        let (queue, sink) = memory_queue();
        let ctx = WorkerContext::new(name);
        let worker = WorkerBuilder::new(&ctx)
            .backend(queue)
            .share_capacity(&capacity)
            .build(probe.handler(name, true));
        workers.push((ctx, tokio::spawn(worker.run())));
        sink.unbounded_send(task(1)).unwrap();
    }

    let first = next_start(&mut starts).await;
    assert!(first.is_some(), "no worker started its task");
    tokio::time::sleep(SETTLE).await;
    assert!(starts.try_recv().is_err(), "both workers ran at once");
    assert_eq!(capacity.available(), 0);

    release.send(true).unwrap();
    let second = next_start(&mut starts).await;
    assert!(second.is_some_and(|second| Some(second) != first));

    for (ctx, worker) in workers {
        stop(&ctx, worker).await;
    }
    assert_eq!(capacity.available(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_worker_holds_no_shared_capacity() {
    let capacity = SharedCapacity::new(1);
    let (probe, mut starts, _release) = Probe::new();

    let (idle_queue, _idle_sink) = memory_queue();
    let idle_ctx = WorkerContext::new("idle");
    let idle = WorkerBuilder::new(&idle_ctx)
        .backend(idle_queue)
        .share_capacity(&capacity)
        .build(probe.handler("idle", false));
    let idle = tokio::spawn(idle.run());
    // Let the idle worker reach its empty queue first.
    tokio::time::sleep(SETTLE).await;
    assert_eq!(capacity.available(), 1, "the idle worker kept a slot");

    let (busy_queue, busy_sink) = memory_queue();
    let busy_ctx = WorkerContext::new("busy");
    let busy = WorkerBuilder::new(&busy_ctx)
        .backend(busy_queue)
        .share_capacity(&capacity)
        .build(probe.handler("busy", false));
    let busy = tokio::spawn(busy.run());
    busy_sink.unbounded_send(task(1)).unwrap();

    assert_eq!(next_start(&mut starts).await, Some(("busy", 1)));

    stop(&idle_ctx, idle).await;
    stop(&busy_ctx, busy).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_worker_holds_no_shared_capacity() {
    let capacity = SharedCapacity::new(1);
    let (probe, mut starts, _release) = Probe::new();

    let (paused_queue, paused_sink) = memory_queue();
    let paused_ctx = WorkerContext::new("paused");
    let paused = WorkerBuilder::new(&paused_ctx)
        .backend(paused_queue)
        .share_capacity(&capacity)
        .build(probe.handler("paused", false));
    let paused = tokio::spawn(paused.run());
    tokio::time::sleep(SETTLE).await;
    paused_ctx.pause().unwrap();
    // A task wakes the paused worker without letting it run anything.
    paused_sink.unbounded_send(task(0)).unwrap();
    tokio::time::sleep(SETTLE).await;
    assert_eq!(capacity.available(), 1, "the paused worker kept a slot");

    let (other_queue, other_sink) = memory_queue();
    let other_ctx = WorkerContext::new("other");
    let other = WorkerBuilder::new(&other_ctx)
        .backend(other_queue)
        .share_capacity(&capacity)
        .build(probe.handler("other", false));
    let other = tokio::spawn(other.run());
    other_sink.unbounded_send(task(1)).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("other", 1)));

    paused_ctx.resume().unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("paused", 0)));

    stop(&paused_ctx, paused).await;
    stop(&other_ctx, other).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_worker_holds_no_extra_shared_capacity() {
    let capacity = SharedCapacity::new(2);
    let (probe, mut starts, release) = Probe::new();

    let (busy_queue, busy_sink) = memory_queue();
    let busy_ctx = WorkerContext::new("busy");
    let busy = WorkerBuilder::new(&busy_ctx)
        .backend(busy_queue)
        .share_capacity(&capacity)
        .layer(ConcurrencyLimitLayer::new(1))
        .build(probe.handler("busy", true));
    let busy = tokio::spawn(busy.run());
    busy_sink.unbounded_send(task(0)).unwrap();
    busy_sink.unbounded_send(task(1)).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("busy", 0)));
    tokio::time::sleep(SETTLE).await;
    assert_eq!(
        capacity.available(),
        1,
        "the worker held a slot while its own limit was full"
    );

    let (other_queue, other_sink) = memory_queue();
    let other_ctx = WorkerContext::new("other");
    let other = WorkerBuilder::new(&other_ctx)
        .backend(other_queue)
        .share_capacity(&capacity)
        .build(probe.handler("other", false));
    let other = tokio::spawn(other.run());
    other_sink.unbounded_send(task(2)).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("other", 2)));

    release.send(true).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("busy", 1)));
    stop(&busy_ctx, busy).await;
    stop(&other_ctx, other).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_waiting_for_capacity_leaves_task_to_a_peer() {
    let capacity = SharedCapacity::new(1);
    let (probe, mut starts, release) = Probe::new();

    // `holder` takes the only slot from another queue.
    let (holder_queue, holder_sink) = memory_queue();
    let holder_ctx = WorkerContext::new("holder");
    let holder = WorkerBuilder::new(&holder_ctx)
        .backend(holder_queue)
        .share_capacity(&capacity)
        .build(probe.handler("holder", true));
    let holder = tokio::spawn(holder.run());
    holder_sink.unbounded_send(task(0)).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("holder", 0)));

    // `waiting` shares the capacity, `free` does not; both consume one queue.
    let queue = VecDequeBackend::<u32>::new();
    let mut producer = queue.clone();
    let waiting_ctx = WorkerContext::new("waiting");
    let waiting = WorkerBuilder::new(&waiting_ctx)
        .backend(queue.clone())
        .share_capacity(&capacity)
        .build(probe.handler("waiting", false));
    let waiting = tokio::spawn(waiting.run());
    tokio::time::sleep(SETTLE).await;
    let free_ctx = WorkerContext::new("free");
    let free = WorkerBuilder::new(&free_ctx)
        .backend(queue)
        .build(probe.handler("free", false));
    let free = tokio::spawn(free.run());
    tokio::time::sleep(SETTLE).await;

    producer.send(Task::new(1)).await.unwrap();
    assert_eq!(
        next_start(&mut starts).await,
        Some(("free", 1)),
        "a worker took a task while it waited for capacity"
    );

    // The slot now goes to `waiting`, whose queue is empty again.
    release.send(true).unwrap();
    tokio::time::sleep(SETTLE).await;
    assert_eq!(capacity.available(), 1, "a worker with no task kept a slot");

    stop(&holder_ctx, holder).await;
    stop(&waiting_ctx, waiting).await;
    stop(&free_ctx, free).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_paused_while_waiting_for_capacity_returns_the_slot() {
    let capacity = SharedCapacity::new(1);
    let (probe, mut starts, release) = Probe::new();

    let (holder_queue, holder_sink) = memory_queue();
    let holder_ctx = WorkerContext::new("holder");
    let holder = WorkerBuilder::new(&holder_ctx)
        .backend(holder_queue)
        .share_capacity(&capacity)
        .build(probe.handler("holder", true));
    let holder = tokio::spawn(holder.run());
    holder_sink.unbounded_send(task(0)).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("holder", 0)));

    let (waiting_queue, waiting_sink) = memory_queue();
    let waiting_ctx = WorkerContext::new("waiting");
    let waiting = WorkerBuilder::new(&waiting_ctx)
        .backend(waiting_queue)
        .share_capacity(&capacity)
        .build(probe.handler("waiting", false));
    let waiting = tokio::spawn(waiting.run());
    waiting_sink.unbounded_send(task(1)).unwrap();
    tokio::time::sleep(SETTLE).await;
    waiting_ctx.pause().unwrap();

    release.send(true).unwrap();
    tokio::time::sleep(SETTLE).await;
    assert!(starts.try_recv().is_err(), "the paused worker ran its task");
    assert_eq!(capacity.available(), 1, "the paused worker kept a slot");

    waiting_ctx.resume().unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("waiting", 1)));
    stop(&holder_ctx, holder).await;
    stop(&waiting_ctx, waiting).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn draining_worker_does_not_wait_for_capacity() {
    let capacity = SharedCapacity::new(2);
    let (draining_probe, mut draining_starts, finish_draining) = Probe::new();
    let (holder_probe, mut holder_starts, finish_holder) = Probe::new();

    // `holder` takes one slot.
    let (holder_queue, holder_sink) = memory_queue();
    let holder_ctx = WorkerContext::new("holder");
    let holder = WorkerBuilder::new(&holder_ctx)
        .backend(holder_queue)
        .share_capacity(&capacity)
        .build(holder_probe.handler("holder", true));
    let holder = tokio::spawn(holder.run());
    holder_sink.unbounded_send(task(0)).unwrap();
    assert_eq!(next_start(&mut holder_starts).await, Some(("holder", 0)));

    // `draining` takes the other and queues for a third with its next task.
    let (draining_queue, draining_sink) = memory_queue();
    let draining_ctx = WorkerContext::new("draining");
    let draining = WorkerBuilder::new(&draining_ctx)
        .backend(draining_queue)
        .share_capacity(&capacity)
        .build(draining_probe.handler("draining", true));
    let draining = tokio::spawn(draining.run());
    draining_sink.unbounded_send(task(1)).unwrap();
    draining_sink.unbounded_send(task(2)).unwrap();
    assert_eq!(
        next_start(&mut draining_starts).await,
        Some(("draining", 1))
    );
    tokio::time::sleep(SETTLE).await;

    // While it drains task 1, the holder's slot must stay free for others.
    draining_ctx.stop().unwrap();
    finish_holder.send(true).unwrap();
    tokio::time::sleep(SETTLE).await;
    assert_eq!(capacity.available(), 1, "a draining worker took a slot");

    finish_draining.send(true).unwrap();
    draining.await.unwrap().unwrap();
    assert!(draining_starts.try_recv().is_err());
    stop(&holder_ctx, holder).await;
    assert_eq!(capacity.available(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn busy_worker_leaves_queued_task_to_an_idle_peer() {
    let queue = VecDequeBackend::<u32>::new();
    let mut producer = queue.clone();
    let (probe, mut starts, release) = Probe::new();
    let build = |ctx: &WorkerContext, name: &'static str| {
        WorkerBuilder::new(ctx)
            .backend(queue.clone())
            .layer(ConcurrencyLimitLayer::new(1))
            .build(probe.handler(name, true))
    };

    let first_ctx = WorkerContext::new("first");
    let first = tokio::spawn(build(&first_ctx, "first").run());
    producer.send(Task::new(1)).await.unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("first", 1)));

    let second_ctx = WorkerContext::new("second");
    let second = tokio::spawn(build(&second_ctx, "second").run());
    tokio::time::sleep(SETTLE).await;
    producer.send(Task::new(2)).await.unwrap();
    assert_eq!(
        next_start(&mut starts).await,
        Some(("second", 2)),
        "the saturated worker took a task that an idle peer could run"
    );

    release.send(true).unwrap();
    stop(&first_ctx, first).await;
    stop(&second_ctx, second).await;
}

/// Polls `events` until it yields `Success`, failing after [`DEADLINE`].
async fn next_success<S>(events: &mut S)
where
    S: futures_util::Stream<Item = Result<miju_core::worker::event::Event, WorkerError>> + Unpin,
{
    use futures_util::StreamExt;
    tokio::time::timeout(DEADLINE, async {
        loop {
            match events.next().await {
                Some(Ok(miju_core::worker::event::Event::Success(_))) => return,
                Some(Ok(_)) => {}
                other => panic!("the worker ended before a Success: {other:?}"),
            }
        }
    })
    .await
    .expect("the worker yields Success");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn yielding_a_result_leaves_the_released_slot_to_a_peer() {
    use futures_util::StreamExt;
    let capacity = SharedCapacity::new(1);
    let (probe, mut starts, release) = Probe::new();

    let (queue_a, sink_a) = memory_queue();
    let ctx_a = WorkerContext::new("a");
    let a = WorkerBuilder::new(&ctx_a)
        .backend(queue_a)
        .share_capacity(&capacity)
        .build(probe.handler("a", true));
    sink_a.unbounded_send(task(1)).unwrap();
    let mut a_events = Box::pin(a.stream());
    // Drive A until its task holds the slot and A waits for another one.
    let started = tokio::time::timeout(DEADLINE, async {
        loop {
            tokio::select! {
                start = starts.recv() => return start,
                _ = a_events.next() => {}
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(started, Some(("a", 1)));
    assert!(
        tokio::time::timeout(SETTLE, a_events.next()).await.is_err(),
        "A waits for a slot"
    );

    let (queue_b, sink_b) = memory_queue();
    let ctx_b = WorkerContext::new("b");
    let b = WorkerBuilder::new(&ctx_b)
        .backend(queue_b)
        .share_capacity(&capacity)
        .build(probe.handler("b", false));
    sink_b.unbounded_send(task(2)).unwrap();
    let b = tokio::spawn(b.run());
    tokio::time::sleep(SETTLE).await;

    // A's task finishes and releases the slot. A's consumer reads the result
    // and then stops polling A, for example to wait for B.
    release.send(true).unwrap();
    next_success(&mut a_events).await;
    assert_eq!(ctx_a.task_count(), 0);
    assert_eq!(
        next_start(&mut starts).await,
        Some(("b", 2)),
        "B gets the slot A's finished task released"
    );
    stop(&ctx_b, b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_waiting_for_capacity_is_not_ready() {
    let capacity = SharedCapacity::new(1);
    let (probe, mut starts, release) = Probe::new();

    let (busy_queue, busy_sink) = memory_queue();
    let busy_ctx = WorkerContext::new("busy");
    let busy = WorkerBuilder::new(&busy_ctx)
        .backend(busy_queue)
        .share_capacity(&capacity)
        .build(probe.handler("busy", true));
    let busy = tokio::spawn(busy.run());
    busy_sink.unbounded_send(task(1)).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("busy", 1)));

    let (queue, sink) = memory_queue();
    let ctx = WorkerContext::new("waiting");
    let waiting = WorkerBuilder::new(&ctx)
        .backend(queue)
        .share_capacity(&capacity)
        .build(probe.handler("waiting", false));
    sink.unbounded_send(task(2)).unwrap();
    let waiting = tokio::spawn(waiting.run());
    tokio::time::sleep(SETTLE).await;
    assert!(ctx.is_running());
    assert!(!ctx.is_ready(), "the worker cannot dispatch without a slot");

    release.send(true).unwrap();
    assert_eq!(next_start(&mut starts).await, Some(("waiting", 2)));
    tokio::time::sleep(SETTLE).await;
    assert!(
        ctx.is_ready(),
        "the worker is ready again once it can dispatch"
    );

    stop(&ctx, waiting).await;
    stop(&busy_ctx, busy).await;
}
