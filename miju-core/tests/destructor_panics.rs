//! A future whose destructor panics must not leak the futures dropped with it, or lose
//! its own result.

use futures_util::{FutureExt, StreamExt};
use miju_core::{
    backend::{TaskSink, memory::MemoryStorage},
    error::{BoxDynError, WorkerError},
    monitor::Monitor,
    worker::{
        builder::WorkerBuilder,
        capacity::SharedCapacity,
        event::Event,
        ext::long_running::{LongRunningExt, TaskRunner},
    },
};
use std::{
    future::{Future, pending},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

const TASKS: usize = 3;

struct PanicsOnDrop(Arc<AtomicUsize>);

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("the destructor panics");
    }
}

fn storage(tasks: usize) -> MemoryStorage<u32> {
    let mut storage = MemoryStorage::new();
    for task in 0..tasks as u32 {
        storage.push(task).now_or_never().unwrap().unwrap();
    }
    storage
}

/// A handler whose tasks never finish and panic when they are dropped.
fn stuck(
    dropped: &Arc<AtomicUsize>,
) -> impl Fn(u32) -> Pin<Box<dyn Future<Output = ()> + Send>> + Clone + Send + Sync + use<> {
    let dropped = dropped.clone();
    move |_: u32| {
        let capture = PanicsOnDrop(dropped.clone());
        Box::pin(async move {
            let _capture = capture;
            pending::<()>().await;
        })
    }
}

#[tokio::test]
async fn dropping_a_worker_releases_every_task_and_its_shared_capacity() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let capacity = SharedCapacity::new(TASKS);
    let mut events = Box::pin(
        WorkerBuilder::new("cut-off")
            .backend(storage(TASKS))
            .share_capacity(&capacity)
            .build(stuck(&dropped))
            .stream(),
    );
    assert!(matches!(events.next().await, Some(Ok(Event::Start))));
    while capacity.available() > 0 {
        assert!(events.next().now_or_never().is_none());
        tokio::task::yield_now().await;
    }

    let escaped = catch_unwind(AssertUnwindSafe(|| drop(events))).is_err();
    assert_eq!(dropped.load(Ordering::SeqCst), TASKS);
    assert_eq!(capacity.available(), TASKS);
    assert!(!escaped, "a destructor panic escaped the worker");
}

#[tokio::test]
async fn a_task_keeps_its_shared_capacity_until_its_values_are_gone() {
    /// Panics with a payload whose destructor panics too.
    struct Looks(SharedCapacity, Arc<AtomicUsize>);
    impl Drop for Looks {
        fn drop(&mut self) {
            self.1.store(self.0.available(), Ordering::SeqCst);
            std::panic::panic_any(PanicsOnDrop(Arc::default()));
        }
    }
    let seen = Arc::new(AtomicUsize::new(0));
    // One slot more than needed, so that the worker does not wait for this one.
    let capacity = SharedCapacity::new(2);
    let mut events = Box::pin({
        let (seen, capacity) = (seen.clone(), capacity.clone());
        WorkerBuilder::new("looks")
            .backend(storage(1))
            .share_capacity(&capacity.clone())
            .build(move |_: u32| {
                let looks = Looks(capacity.clone(), seen.clone());
                async move {
                    let _looks = looks;
                    pending::<()>().await;
                }
            })
            .stream()
    });
    assert!(matches!(events.next().await, Some(Ok(Event::Start))));
    while capacity.available() > 1 {
        assert!(events.next().now_or_never().is_none());
        tokio::task::yield_now().await;
    }

    let escaped = catch_unwind(AssertUnwindSafe(|| drop(events)))
        .map_err(std::mem::forget) // Dropping the payload would panic.
        .is_err();
    assert_eq!(
        seen.load(Ordering::SeqCst),
        1,
        "the slot was free too early"
    );
    assert_eq!(capacity.available(), 2);
    assert!(!escaped, "a destructor panic escaped the worker");
}

#[tokio::test]
async fn dropping_a_task_releases_all_its_long_running_operations() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let handler = {
        let (dropped, started) = (dropped.clone(), started.clone());
        move |_: u32, mut runner: TaskRunner<()>| {
            for _ in 0..TASKS {
                let capture = PanicsOnDrop(dropped.clone());
                runner.execute(async move {
                    let _capture = capture;
                    pending::<Result<(), BoxDynError>>().await
                });
            }
            started.fetch_add(1, Ordering::SeqCst);
            async move { while runner.next().await.is_some() {} }
        }
    };
    let mut events = Box::pin(
        WorkerBuilder::new("long-running")
            .backend(storage(1))
            .long_running()
            .build(handler)
            .stream(),
    );
    assert!(matches!(events.next().await, Some(Ok(Event::Start))));
    while started.load(Ordering::SeqCst) == 0 {
        assert!(events.next().now_or_never().is_none());
        tokio::task::yield_now().await;
    }

    let escaped = catch_unwind(AssertUnwindSafe(|| drop(events))).is_err();
    assert_eq!(dropped.load(Ordering::SeqCst), TASKS);
    assert!(!escaped, "a destructor panic escaped the task");
}

#[tokio::test]
async fn dropping_a_monitor_releases_every_worker() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let capacity = SharedCapacity::new(TASKS);
    let monitor = Monitor::new()
        .register({
            let capacity = capacity.clone();
            move |_| {
                WorkerBuilder::new("busy")
                    .backend(storage(TASKS))
                    .share_capacity(&capacity)
                    .build(|_: u32| pending::<()>())
            }
        })
        .register({
            let dropped = dropped.clone();
            move |_| {
                let capture = Arc::new(PanicsOnDrop(dropped.clone()));
                WorkerBuilder::new("panics")
                    .backend(MemoryStorage::new())
                    .build(move |_: u32| {
                        let _capture = &capture;
                        async {}
                    })
            }
        });
    let control = monitor.context();
    let mut run = Box::pin(monitor.run());
    while capacity.available() > 0 {
        assert!(run.as_mut().now_or_never().is_none());
        tokio::task::yield_now().await;
    }
    // The worker that was polled last is dropped first.
    let workers = control.workers();
    let last = workers.iter().find(|worker| worker.name() == "panics");
    last.unwrap().pause().unwrap();
    last.unwrap().resume().unwrap();
    assert!(run.as_mut().now_or_never().is_none());

    let escaped = catch_unwind(AssertUnwindSafe(|| drop(run))).is_err();
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(capacity.available(), TASKS, "the other worker leaked");
    assert!(!escaped, "a destructor panic escaped the monitor");
}

#[tokio::test]
async fn a_restarting_worker_releases_every_task_and_its_monitor_goes_on() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let monitor = {
        let dropped = dropped.clone();
        Monitor::new()
            .should_restart(|worker, _| worker.restarts() < 1)
            .register(move |restarts| {
                let tasks = futures_util::stream::iter((0..TASKS as u32).map(Ok));
                let backend = if restarts == 0 {
                    let error = Err(std::io::Error::other("connection lost"));
                    tasks.chain(futures_util::stream::iter([error])).boxed()
                } else {
                    futures_util::stream::empty().boxed()
                };
                WorkerBuilder::new("restarting")
                    .backend(backend)
                    .build(stuck(&dropped))
            })
    };
    let run = AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(5), monitor.run()));
    let ended = run.catch_unwind().await;
    assert_eq!(dropped.load(Ordering::SeqCst), TASKS);
    let ended = ended.expect("a destructor panic escaped the monitor");
    ended.expect("the monitor stalled").unwrap();
}

/// Finishes at once and panics when it is dropped.
struct Finishes<T>(Option<T>, #[allow(dead_code)] PanicsOnDrop);

impl<T: Unpin> Future for Finishes<T> {
    type Output = T;
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<T> {
        Poll::Ready(self.0.take().unwrap())
    }
}

#[tokio::test]
async fn a_finished_task_keeps_its_result() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let finishes = dropped.clone();
    let events = WorkerBuilder::new("finishes")
        .backend(futures_util::stream::iter((0..TASKS as u32).map(Ok::<_, std::io::Error>)).boxed())
        .build(tower::service_fn(move |_: miju_core::task::Task<u32>| {
            Finishes(
                Some(Ok::<_, WorkerError>(())),
                PanicsOnDrop(finishes.clone()),
            )
        }))
        .stream()
        .collect::<Vec<_>>();
    let events = AssertUnwindSafe(events).catch_unwind().await;
    let events = events.expect("a destructor panic escaped the worker");
    let succeeded = events
        .iter()
        .filter(|event| matches!(event, Ok(Event::Success(_))));
    assert_eq!(succeeded.count(), TASKS);
    assert_eq!(dropped.load(Ordering::SeqCst), TASKS);
}

#[tokio::test]
async fn a_finished_long_running_operation_keeps_its_result() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let results = Arc::new(AtomicUsize::new(0));
    let handler = {
        let (dropped, results) = (dropped.clone(), results.clone());
        move |_: u32, mut runner: TaskRunner<usize>| {
            let result = Ok::<_, BoxDynError>(1);
            runner.execute(Finishes(Some(result), PanicsOnDrop(dropped.clone())));
            let results = results.clone();
            async move {
                while let Some(result) = runner.next().await {
                    results.fetch_add(result.unwrap(), Ordering::SeqCst);
                }
            }
        }
    };
    let run = WorkerBuilder::new("long-running")
        .backend(futures_util::stream::iter([Ok::<_, std::io::Error>(0)]).boxed())
        .long_running()
        .build(handler)
        .run();
    let ended = AssertUnwindSafe(run).catch_unwind().await;
    ended
        .expect("a destructor panic escaped the worker")
        .unwrap();
    assert_eq!(results.load(Ordering::SeqCst), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}
