//! An idle Persisted driver fetches again on a polling strategy's schedule,
//! independently of its heartbeat interval, and waits for that wakeup after
//! an empty batch even when the storage round trip completes later. A request that
//! arrives during a fetch starts another one, and workers that share a driver
//! each hear of an empty batch once instead of fetching in turns.

#![cfg(feature = "sleep")]

use std::{
    collections::VecDeque,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures_channel::mpsc;
use futures_util::{stream, task::noop_waker_ref};
use miju_core::{
    backend::{
        Backend, BackendConfig, WireFormatBackend,
        codec::Codec,
        ext::{
            BackendExt,
            poll_strategy::{FutureStrategy, Strategy},
        },
        finalize::Durable,
        persistence::{Persisted, Persistence, TaskEvent, TaskPersistLayer},
    },
    error::WorkerError,
    monitor::Monitor,
    task::{Task, builder::TaskBuilder, data::Data},
    worker::{builder::WorkerBuilder, context::WorkerContext},
};

#[derive(Clone, Debug, Default)]
struct Provider {
    tasks: Arc<Mutex<VecDeque<Task<u32>>>>,
    fetches: Arc<AtomicUsize>,
    // A database round trip completes on a later poll.
    latency: Option<Duration>,
}

impl Persistence for Provider {
    type Compact = u32;
    type Response = u32;
    type Error = io::Error;

    async fn register(&mut self, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }

    async fn heartbeat(&mut self, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }

    async fn fetch_next(&mut self, _: &WorkerContext) -> io::Result<Vec<Task<u32>>> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        // The database reads its rows before the reply travels back.
        let rows = self.tasks.lock().unwrap().pop_front().into_iter().collect();
        if let Some(latency) = self.latency {
            tokio::time::sleep(latency).await;
        }
        Ok(rows)
    }

    async fn reenqueue_abandoned(
        &mut self,
        tasks: Vec<Task<u32>>,
        _: &WorkerContext,
    ) -> io::Result<u64> {
        let len = tasks.len() as u64;
        self.tasks.lock().unwrap().extend(tasks);
        Ok(len)
    }

    async fn handle_events(&mut self, _: Vec<TaskEvent<u32>>, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }

    async fn push_tasks(&mut self, tasks: Vec<Task<u32>>) -> io::Result<()> {
        self.tasks.lock().unwrap().extend(tasks);
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct NumberCodec;

impl Codec<u32> for NumberCodec {
    type Compact = u32;
    type Error = io::Error;

    fn encode(&self, value: &u32) -> io::Result<u32> {
        Ok(*value)
    }

    fn decode(&self, value: &u32) -> io::Result<u32> {
        Ok(*value)
    }
}

#[derive(Clone)]
struct Adapter(Persisted<Provider>);

impl Backend for Adapter {
    type Task = Task<u32>;
    type Error = io::Error;

    fn poll_ready(&mut self, cx: &mut Context<'_>, worker: &WorkerContext) -> Poll<io::Result<()>> {
        // Far longer than the test, so only the polling strategy can wake the worker.
        self.0.poll_ready(cx, worker, Duration::from_secs(3600))
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<io::Result<Self::Task>>> {
        self.0.poll_next(cx, worker)
    }

    fn poll_close(&mut self, cx: &mut Context<'_>, worker: &WorkerContext) -> Poll<io::Result<()>> {
        self.0.poll_close(cx, worker)
    }
}

impl WireFormatBackend for Adapter {
    type Codec = NumberCodec;
    type Compact = u32;

    fn codec(&self) -> &NumberCodec {
        &NumberCodec
    }
}

impl BackendConfig for Adapter {
    type Args = u32;
    type Id = String;
    type Kind = Durable;
    type Config = ();
    type Layer = TaskPersistLayer<NumberCodec, u32>;

    fn config(&self) -> &() {
        &()
    }

    fn middleware(&mut self, _: &mut WorkerContext) -> Self::Layer {
        self.0.shared_layer(NumberCodec, 4)
    }
}

type Ran = Arc<Mutex<Vec<u32>>>;

async fn record(value: u32, ran: Data<Ran>) -> io::Result<u32> {
    ran.lock().unwrap().push(value);
    Ok(value)
}

async fn wait_for_first_run(ran: &Ran) -> Vec<u32> {
    for _ in 0..100 {
        if !ran.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ran.lock().unwrap().clone()
}

async fn picks_up_a_task_added_while_idle(latency: Option<Duration>) {
    let provider = Provider {
        latency,
        ..Provider::default()
    };
    let tasks = provider.tasks.clone();
    let ran = Ran::default();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    // A separate task, so only the worker's own timers can wake it.
    let worker = tokio::spawn(
        WorkerBuilder::new("idle")
            .backend(
                Adapter(Persisted::new(provider)).poll_with_interval(Duration::from_millis(20)),
            )
            .data(ran.clone())
            .build(record)
            .run_until(async move {
                let _ = stopped.await;
                Ok::<(), WorkerError>(())
            }),
    );
    // Let the worker fetch an empty batch, then add a task without waking it.
    tokio::time::sleep(Duration::from_millis(100)).await;
    tasks
        .lock()
        .unwrap()
        .push_back(TaskBuilder::new(7).task_id(1u64.into()).build());
    let observed = wait_for_first_run(&ran).await;
    stop.send(()).unwrap();
    worker.await.unwrap().unwrap();
    assert_eq!(observed, [7]);
}

#[tokio::test]
async fn idle_driver_fetches_on_each_notification() {
    let provider = Provider::default();
    let tasks = provider.tasks.clone();
    let ran = Ran::default();
    let (notify, notifications) = mpsc::unbounded::<()>();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let worker = tokio::spawn(
        WorkerBuilder::new("notified")
            .backend(Adapter(Persisted::new(provider)).poll_with_stream(notifications))
            .data(ran.clone())
            .build(record)
            .run_until(async move {
                let _ = stopped.await;
                Ok::<(), WorkerError>(())
            }),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The announced task was claimed by another worker before this one fetched.
    notify.unbounded_send(()).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    tasks
        .lock()
        .unwrap()
        .push_back(TaskBuilder::new(7).task_id(1u64.into()).build());
    notify.unbounded_send(()).unwrap();
    let observed = wait_for_first_run(&ran).await;
    stop.send(()).unwrap();
    worker.await.unwrap().unwrap();
    assert_eq!(observed, [7]);
}

#[tokio::test]
async fn idle_driver_fetches_each_time_the_polling_future_completes() {
    let provider = Provider::default();
    let tasks = provider.tasks.clone();
    let ran = Ran::default();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let strategy = FutureStrategy::new(|_| miju_core::timer::sleep(Duration::from_millis(20)));
    let worker = tokio::spawn(
        WorkerBuilder::new("future-polling")
            .backend(Adapter(Persisted::new(provider)).poll_with_strategy(strategy))
            .data(ran.clone())
            .build(record)
            .run_until(async move {
                let _ = stopped.await;
                Ok::<(), WorkerError>(())
            }),
    );
    // The first future completes while the store is still empty.
    tokio::time::sleep(Duration::from_millis(100)).await;
    tasks
        .lock()
        .unwrap()
        .push_back(TaskBuilder::new(7).task_id(1u64.into()).build());
    let observed = wait_for_first_run(&ran).await;
    stop.send(()).unwrap();
    worker.await.unwrap().unwrap();
    assert_eq!(observed, [7]);
}

#[tokio::test]
async fn idle_driver_fetches_on_the_polling_interval() {
    picks_up_a_task_added_while_idle(None).await;
}

#[tokio::test]
async fn idle_driver_with_a_slow_fetch_fetches_on_the_polling_interval() {
    picks_up_a_task_added_while_idle(Some(Duration::from_millis(5))).await;
}

/// Counts the fetches of an idle worker whose storage round trip takes 5ms.
async fn slow_idle_fetches(interval: Option<Duration>) -> usize {
    let provider = Provider {
        latency: Some(Duration::from_millis(5)),
        ..Provider::default()
    };
    let fetches = provider.fetches.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let stopped = async move {
        let _ = stopped.await;
        Ok::<(), WorkerError>(())
    };
    let adapter = Adapter(Persisted::new(provider));
    let worker = match interval {
        None => tokio::spawn(
            WorkerBuilder::new("idle")
                .backend(adapter)
                .data(Ran::default())
                .build(record)
                .run_until(stopped),
        ),
        Some(interval) => tokio::spawn(
            WorkerBuilder::new("idle")
                .backend(adapter.poll_with_interval(interval))
                .data(Ran::default())
                .build(record)
                .run_until(stopped),
        ),
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let count = fetches.load(Ordering::SeqCst);
    stop.send(()).unwrap();
    worker.await.unwrap().unwrap();
    count
}

#[tokio::test]
async fn slow_empty_fetch_waits_for_the_next_heartbeat() {
    // The heartbeat is an hour away, so nothing should fetch again.
    let count = slow_idle_fetches(None).await;
    assert!(count <= 2, "{count} fetches in 500ms");
}

#[tokio::test]
async fn slow_empty_fetch_waits_for_the_polling_interval() {
    // The first fetch plus about one per 100ms tick.
    let count = slow_idle_fetches(Some(Duration::from_millis(100))).await;
    assert!(count <= 7, "{count} fetches in 500ms");
}

#[tokio::test]
async fn notification_during_a_fetch_starts_another_fetch() {
    let provider = Provider {
        latency: Some(Duration::from_millis(50)),
        ..Provider::default()
    };
    let tasks = provider.tasks.clone();
    let ran = Ran::default();
    let (notify, notifications) = mpsc::unbounded::<()>();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let worker = tokio::spawn(
        WorkerBuilder::new("notified")
            .backend(Adapter(Persisted::new(provider)).poll_with_stream(notifications))
            .data(ran.clone())
            .build(record)
            .run_until(async move {
                let _ = stopped.await;
                Ok::<(), WorkerError>(())
            }),
    );
    // The first fetch has read its rows, and its reply is still on the way.
    tokio::time::sleep(Duration::from_millis(20)).await;
    tasks
        .lock()
        .unwrap()
        .push_back(TaskBuilder::new(7).task_id(1u64.into()).build());
    notify.unbounded_send(()).unwrap();
    let observed = wait_for_first_run(&ran).await;
    stop.send(()).unwrap();
    worker.await.unwrap().unwrap();
    assert_eq!(observed, [7]);
}

#[tokio::test]
async fn waking_a_worker_during_a_fetch_starts_another_fetch() {
    let provider = Provider {
        latency: Some(Duration::from_millis(50)),
        ..Provider::default()
    };
    let tasks = provider.tasks.clone();
    let ran = Ran::default();
    let data = ran.clone();
    let monitor = Monitor::new().register(move |_| {
        WorkerBuilder::new("woken")
            .backend(Adapter(Persisted::new(provider.clone())))
            .data(data.clone())
            .build(record)
    });
    let context = monitor.context();
    let running = tokio::spawn(monitor.run());
    tokio::time::sleep(Duration::from_millis(20)).await;
    tasks
        .lock()
        .unwrap()
        .push_back(TaskBuilder::new(7).task_id(1u64.into()).build());
    context.wake_worker(&context.workers()[0].name()).unwrap();
    let observed = wait_for_first_run(&ran).await;
    context.shutdown().unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(observed, [7]);
}

#[tokio::test]
async fn exhausted_strategy_does_not_ask_for_more_fetches() {
    let provider = Provider {
        latency: Some(Duration::from_millis(5)),
        ..Provider::default()
    };
    let fetches = provider.fetches.clone();
    let strategy = Strategy::new().stream(stream::empty::<()>());
    let worker = WorkerContext::new("exhausted");
    let run = tokio::spawn(
        WorkerBuilder::new(&worker)
            .backend(Adapter(Persisted::new(provider)).poll_with_strategy(strategy))
            .data(Ran::default())
            .build(record)
            .run(),
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let count = fetches.load(Ordering::SeqCst);
    worker.stop().unwrap();
    run.await.unwrap().unwrap();
    assert!(count <= 2, "{count} fetches in 500ms");
}

#[tokio::test]
async fn an_empty_fetch_answers_each_worker_once() {
    fn poll(driver: &mut Adapter, worker: &WorkerContext) {
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(driver.poll_ready(&mut cx, worker).is_ready());
        assert!(driver.poll_next(&mut cx, worker).is_pending());
    }
    let provider = Provider {
        latency: Some(Duration::from_millis(5)),
        ..Provider::default()
    };
    let fetches = provider.fetches.clone();
    let count = || fetches.load(Ordering::SeqCst);
    let mut driver = Adapter(Persisted::new(provider));
    let (first, second) = (WorkerContext::new("first"), WorkerContext::new("second"));
    poll(&mut driver, &first);
    poll(&mut driver, &second);
    tokio::time::sleep(Duration::from_millis(20)).await;
    // Its completion wakes both workers, whichever of them started it.
    poll(&mut driver, &second);
    poll(&mut driver, &first);
    assert_eq!(count(), 1);
    // A later wakeup has another cause.
    poll(&mut driver, &first);
    assert_eq!(count(), 2);
    tokio::time::sleep(Duration::from_millis(20)).await;
    poll(&mut driver, &first);
    assert_eq!(count(), 2);
    // A worker that was busy when the fetch ended needs a current answer.
    tokio::time::sleep(Duration::from_millis(150)).await;
    poll(&mut driver, &second);
    assert_eq!(count(), 3);
}

#[cfg(feature = "shared")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_workers_sharing_a_driver_wait_for_the_next_heartbeat() {
    let provider = Provider {
        latency: Some(Duration::from_millis(5)),
        ..Provider::default()
    };
    let fetches = provider.fetches.clone();
    let shared = Adapter(Persisted::new(provider)).shared();
    let workers: Vec<_> = ["a", "b", "c", "d"].map(WorkerContext::new).into();
    let runs: Vec<_> = workers
        .iter()
        .map(|worker| {
            tokio::spawn(
                WorkerBuilder::new(worker)
                    .backend(shared.clone())
                    .data(Ran::default())
                    .build(record)
                    .run(),
            )
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let count = fetches.load(Ordering::SeqCst);
    for worker in &workers {
        worker.stop().unwrap();
    }
    for run in runs {
        run.await.unwrap().unwrap();
    }
    assert!(count <= 8, "{count} fetches in 500ms");
}
