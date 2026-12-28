//! A pipe leaves tasks in its source while many of those it moved still wait in memory.

use std::{
    collections::VecDeque,
    convert::Infallible,
    future::{Future, pending, poll_fn, ready},
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use futures_util::{
    FutureExt, Sink, SinkExt, Stream, StreamExt, future::BoxFuture, sink::drain, stream,
};
use miju_core::{
    backend::{
        Backend, TaskSink,
        custom::{BackendBuilder, CustomBackend},
        dequeue::VecDequeBackend,
        ext::pipe::{Pipe, PipeExt},
    },
    error::BoxDynError,
    task::Task,
    worker::{builder::WorkerBuilder, context::WorkerContext},
};
use tower::{Service, layer::layer_fn, limit::ConcurrencyLimitLayer};

/// How many tasks of a pipe may wait.
const LIMIT: usize = 1024;

/// How many jobs a worker with a concurrency limit runs at a time.
const RUNNING: usize = 10;

/// How long a pipe waits for somebody to take a task that the destination keeps.
const QUIET: Duration = Duration::from_secs(1);

const DEADLINE: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wakes {
    fn take(&self) -> usize {
        self.0.swap(0, Ordering::SeqCst)
    }
}

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Yields `value` without an end and counts how often. It panics when a pipe keeps
/// taking tasks, which would otherwise use up the memory.
fn endless(
    value: u32,
    taken: &Arc<AtomicUsize>,
) -> impl Stream<Item = io::Result<u32>> + Unpin + use<> {
    let taken = taken.clone();
    stream::poll_fn(move |_| {
        let taken = taken.fetch_add(1, Ordering::SeqCst);
        assert!(taken < 200_000, "the pipe does not stop taking tasks");
        Poll::Ready(Some(Ok(value)))
    })
}

#[test]
fn a_queue_in_memory_holds_a_limited_number_of_piped_tasks() {
    let taken = Arc::new(AtomicUsize::new(0));
    let mut pipe = endless(1, &taken).pipe_to(VecDequeBackend::new());
    let worker = WorkerContext::new("pipe");
    let mut cx = Context::from_waker(Waker::noop());
    for handled in 1..=2000 {
        assert!(matches!(
            pipe.poll_next(&mut cx, &worker),
            Poll::Ready(Some(Ok(_)))
        ));
        let waiting = taken.load(Ordering::SeqCst) - handled;
        assert!(waiting <= LIMIT, "{waiting} tasks wait");
    }
}

#[test]
fn nested_pipes_each_hold_a_limited_number_of_tasks() {
    let (outer, inner) = (Arc::default(), Arc::default());
    let mut pipe = endless(1, &outer).pipe_to(endless(2, &inner).pipe_to(VecDequeBackend::new()));
    let worker = WorkerContext::new("pipe");
    let mut cx = Context::from_waker(Waker::noop());
    let mut handled = [0, 0];
    for _ in 0..5000 {
        let Poll::Ready(Some(Ok(task))) = pipe.poll_next(&mut cx, &worker) else {
            panic!("both sources have tasks");
        };
        handled[task.args as usize - 1] += 1;
        assert!(outer.load(Ordering::SeqCst) - handled[0] <= LIMIT);
        assert!(inner.load(Ordering::SeqCst) - handled[1] <= LIMIT);
    }
    assert!(handled[0] > LIMIT && handled[1] > LIMIT, "{handled:?}");
}

#[test]
fn a_pipe_goes_on_when_somebody_else_has_handled_a_task() {
    let taken = Arc::new(AtomicUsize::new(0));
    let mut queue = VecDequeBackend::new();
    let mut pipe = endless(1, &taken).pipe_to(queue.clone());
    let worker = WorkerContext::new("pipe");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);

    // Another consumer takes the tasks and still has them.
    let mut others = Vec::new();
    while let Poll::Ready(Some(Ok(task))) = pipe.poll_next(&mut cx, &worker) {
        others.push(task);
        while let Poll::Ready(Some(Ok(task))) =
            queue.poll_next(&mut Context::from_waker(Waker::noop()), &worker)
        {
            others.push(task);
        }
    }
    assert_eq!(others.len(), LIMIT);
    assert_eq!(taken.load(Ordering::SeqCst), LIMIT);
    wakes.take();
    assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    assert_eq!(wakes.take(), 0, "the pipe has nothing to do");

    others.pop();
    assert!(wakes.take() > 0, "the pipe may move a task");
    assert!(pipe.poll_next(&mut cx, &worker).is_ready());
}

/// A database that writes nothing until it is opened.
#[derive(Clone, Default)]
struct Database(Arc<Mutex<Tables>>);

#[derive(Default)]
struct Tables {
    open: bool,
    writer: Option<Waker>,
    /// Sent but not written, and so still in memory.
    buffered: Vec<Task<u32>>,
    /// Turns each task into a row at once. This many are not written.
    rows: Option<usize>,
    /// Every write fails. What was not written stays in memory.
    fails: bool,
    /// Also keeps the stored tasks in memory.
    kept: Option<Vec<Task<u32>>>,
    stored: usize,
}

impl Database {
    fn open(&self) {
        let mut tables = self.0.lock().unwrap();
        tables.open = true;
        let writer = tables.writer.take();
        drop(tables);
        writer.expect("a write waits").wake();
    }

    fn stored(&self) -> usize {
        self.0.lock().unwrap().stored
    }
}

impl Sink<Task<u32>> for Database {
    type Error = BoxDynError;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        let mut tables = self.0.lock().unwrap();
        match &mut tables.rows {
            Some(rows) => *rows += 1,
            None => tables.buffered.push(task),
        }
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let mut tables = self.0.lock().unwrap();
        if !tables.open {
            tables.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if tables.fails {
            return Poll::Ready(Err("the write failed".into()));
        }
        let written = std::mem::take(&mut tables.buffered);
        tables.stored += written.len();
        if let Some(kept) = &mut tables.kept {
            kept.extend(written);
        }
        if let Some(rows) = &mut tables.rows {
            let rows = std::mem::take(rows);
            tables.stored += rows;
        }
        drop(tables);
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }
}

type Fetch = stream::Pending<Result<Option<Task<u32>>, BoxDynError>>;

fn stored_in(database: &Database) -> CustomBackend<u32, Database, Fetch, Database> {
    BackendBuilder::new()
        .database(database.clone())
        .fetcher(|_, _, _| stream::pending())
        .sink(|database, _| database.clone())
        .build()
        .unwrap()
}

#[test]
fn a_slow_database_has_a_limited_number_of_piped_tasks_to_write() {
    slow_database(&Database::default());
}

#[test]
fn a_slow_database_has_a_limited_number_of_rows_to_write() {
    let database = Database::default();
    database.0.lock().unwrap().rows = Some(0);
    slow_database(&database);
}

fn slow_database(database: &Database) {
    let taken = Arc::new(AtomicUsize::new(0));
    let mut pipe = endless(1, &taken).pipe_to(stored_in(database));
    let worker = WorkerContext::new("pipe");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    for _ in 0..100 {
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert!(taken.load(Ordering::SeqCst) <= LIMIT);
    }

    // However long the write takes, the pipe waits for it.
    std::thread::sleep(QUIET + QUIET / 4);
    for _ in 0..100 {
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        assert!(taken.load(Ordering::SeqCst) <= LIMIT);
    }

    // Stored tasks do not count. From here on, poll only when woken, as an executor does.
    wakes.take();
    database.open();
    while database.stored() < 10 * LIMIT {
        assert!(wakes.take() > 0, "the pipe may move tasks");
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    }
}

/// A caller may go on after an error.
#[test]
fn a_database_that_fails_has_a_limited_number_of_rows_to_write() {
    let taken = Arc::new(AtomicUsize::new(0));
    let database = Database::default();
    *database.0.lock().unwrap() = Tables {
        open: true,
        rows: Some(0),
        fails: true,
        ..Tables::default()
    };
    let mut pipe = endless(1, &taken).pipe_to(stored_in(&database));
    let worker = WorkerContext::new("pipe");
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..100 {
        assert!(matches!(
            pipe.poll_next(&mut cx, &worker),
            Poll::Ready(Some(Err(_)))
        ));
        assert!(taken.load(Ordering::SeqCst) <= LIMIT);
    }

    database.0.lock().unwrap().fails = false;
    for _ in 0..100 {
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    }
    assert!(database.stored() > LIMIT);
}

/// The destination could not hand out the tasks before they were written.
#[test]
fn the_time_of_a_write_does_not_lift_the_limit() {
    let taken = Arc::new(AtomicUsize::new(0));
    let database = Database::default();
    database.0.lock().unwrap().kept = Some(Vec::new());
    let mut pipe = endless(1, &taken).pipe_to(stored_in(&database));
    let worker = WorkerContext::new("pipe");
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..100 {
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    }
    assert_eq!(taken.load(Ordering::SeqCst), LIMIT);
    std::thread::sleep(QUIET + QUIET / 4);
    assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    database.open();
    for _ in 0..100 {
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    }
    assert_eq!(database.stored(), LIMIT);
    assert_eq!(taken.load(Ordering::SeqCst), LIMIT);
}

/// Every job queues its next step behind the others, as a workflow does.
#[tokio::test]
async fn jobs_with_many_steps_finish_while_the_source_always_has_more() {
    const STEPS: u32 = 12;
    let taken = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let queue = VecDequeBackend::new();
    let (next, all) = (queue.clone(), taken.clone());
    let worker = WorkerBuilder::new("steps")
        .backend(endless(STEPS, &taken).pipe_to(queue))
        .layer(ConcurrencyLimitLayer::new(RUNNING))
        .build(move |step: u32, worker: WorkerContext| {
            let (mut next, all, finished) = (next.clone(), all.clone(), finished.clone());
            async move {
                tokio::task::yield_now().await;
                if step > 1 {
                    next.push(step - 1).await.unwrap();
                    return;
                }
                let finished = finished.fetch_add(1, Ordering::SeqCst) + 1;
                let unfinished = all.load(Ordering::SeqCst) - finished;
                // While the queue goes round once, every job in it goes on by one step.
                let limit = (LIMIT + RUNNING) * STEPS as usize;
                assert!(unfinished <= limit, "{unfinished}");
                if finished == 2 * LIMIT {
                    worker.stop().unwrap();
                }
            }
        });
    tokio::time::timeout(DEADLINE, worker.run())
        .await
        .expect("jobs finish")
        .unwrap();
}

#[tokio::test]
async fn a_source_gets_its_turn_beside_jobs_that_repeat_for_ever() {
    const REPEATING: u32 = 0;
    let taken = Arc::new(AtomicUsize::new(0));
    let mut queue = VecDequeBackend::new();
    queue.push_bulk(vec![REPEATING; 3000]).await.unwrap();
    let (again, all) = (queue.clone(), taken.clone());
    let handled = Arc::new(AtomicUsize::new(0));
    let worker = WorkerBuilder::new("repeating")
        .backend(endless(1, &taken).pipe_to(queue))
        .layer(ConcurrencyLimitLayer::new(RUNNING))
        .build(move |job: u32, worker: WorkerContext| {
            let (mut again, all, handled) = (again.clone(), all.clone(), handled.clone());
            async move {
                tokio::task::yield_now().await;
                if job == REPEATING {
                    again.push(REPEATING).await.unwrap();
                    return;
                }
                let handled = handled.fetch_add(1, Ordering::SeqCst) + 1;
                let waiting = all.load(Ordering::SeqCst) - handled;
                assert!(waiting <= LIMIT + RUNNING, "{waiting}");
                if handled == 3 * LIMIT {
                    worker.stop().unwrap();
                }
            }
        });
    tokio::time::timeout(DEADLINE, worker.run())
        .await
        .expect("the source gets its turn")
        .unwrap();
}

fn tasks(count: usize) -> impl Stream<Item = io::Result<u32>> + Send + Unpin + 'static {
    stream::iter((0..count).map(|_| Ok(1))).chain(stream::pending())
}

/// Keeps the tasks in front of the job and never starts one.
struct Hold<S> {
    inner: S,
    arrived: Arc<AtomicUsize>,
}

impl<S: Service<Task<u32>, Response: Send, Error: Send>> Service<Task<u32>> for Hold<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, task: Task<u32>) -> Self::Future {
        self.arrived.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let _task = task;
            pending().await
        })
    }
}

/// The limit is for tasks in the destination, not for those that a worker has taken,
/// even if a layer keeps them. It need not be the worker that polls the pipe.
#[tokio::test]
async fn tasks_that_a_worker_took_do_not_count() {
    let queue = VecDequeBackend::new();
    let mut pipe = tasks(3 * LIMIT).pipe_to(queue.clone());
    let context = WorkerContext::new("pipe");
    let arrived = Arc::new(AtomicUsize::new(0));
    let taken = arrived.clone();
    let worker = WorkerBuilder::new("hold")
        .backend(queue)
        .layer(layer_fn(move |inner| Hold {
            inner,
            arrived: arrived.clone(),
        }))
        .build(|_: u32| async {});
    let mut run = std::pin::pin!(worker.run());
    let mut cx = Context::from_waker(Waker::noop());
    let mut handled = 0;
    // Far fewer rounds than fit into the time after which a pipe goes on anyway.
    for _ in 0..200 {
        handled += usize::from(pipe.poll_next(&mut cx, &context).is_ready());
        assert!(run.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(taken.load(Ordering::SeqCst) + handled, 3 * LIMIT);
}

/// A destination may keep its tasks until it gets more. Here somebody has taken them
/// without a worker.
#[tokio::test]
async fn a_pipe_goes_on_after_nobody_took_a_task_for_a_while() {
    let taken = Arc::new(AtomicUsize::new(0));
    let mut pipe = endless(1, &taken).pipe_to(VecDequeBackend::new());
    let mut kept = take_all(&mut pipe);
    assert_eq!(kept.len(), LIMIT);

    // While tasks are handled, however slowly, the limit holds.
    let start = Instant::now();
    let mut quiet_since = start;
    while start.elapsed() < QUIET * 3 / 2 {
        tokio::time::sleep(QUIET / 20).await;
        kept.pop();
        quiet_since = Instant::now();
        kept.extend(take_all(&mut pipe));
        assert_eq!(kept.len(), LIMIT);
    }

    let worker = WorkerContext::new("pipe");
    let more = async {
        while kept.len() < 2 * LIMIT {
            let next = poll_fn(|cx| pipe.poll_next(cx, &worker)).await;
            kept.push(next.unwrap().unwrap());
        }
    };
    let result = tokio::time::timeout(DEADLINE, more).await;
    result.expect("the pipe goes on");
    let waited = quiet_since.elapsed();
    // The deadline would have woken a pipe that forgot to.
    assert!(QUIET <= waited && waited < DEADLINE, "{waited:?}");
    assert!(take_all(&mut pipe).is_empty(), "the limit holds again");
}

/// The next poll goes on if the flush was all that a pipe with a low limit waited for.
#[test]
fn a_fast_database_gets_all_tasks_in_spite_of_a_low_limit() {
    let taken = Arc::new(AtomicUsize::new(0));
    let database = Database::default();
    database.0.lock().unwrap().open = true;
    let mut pipe = endless(1, &taken)
        .pipe_to(stored_in(&database))
        .max_waiting(3);
    let worker = WorkerContext::new("pipe");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    while database.stored() < LIMIT {
        assert!(wakes.take() > 0, "the pipe may move tasks");
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    }
}

/// The destination has a task of somebody else while the pipe waits.
#[test]
fn a_destination_wakes_a_pipe_at_the_limit() {
    let taken = Arc::new(AtomicUsize::new(0));
    let mut queue = VecDequeBackend::new();
    let mut pipe = endless(1, &taken).pipe_to(queue.clone());
    let kept = take_all(&mut pipe);
    assert_eq!(kept.len(), LIMIT);
    let worker = WorkerContext::new("pipe");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(pipe.poll_next(&mut cx, &worker).is_pending());
    wakes.take();
    queue.push(2).now_or_never().unwrap().unwrap();
    assert!(wakes.take() > 0);
    assert!(pipe.poll_next(&mut cx, &worker).is_ready());
}

/// A queue in memory hands out one task at a time and pauses in between, once for long.
/// The tasks that the pipe stopped counting then are the first in the queue.
#[test]
fn a_long_pause_does_not_lift_the_limit_for_good() {
    let taken = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(Mutex::new(VecDeque::new()));
    let open = Arc::new(AtomicBool::new(false));
    let is_open = open.clone();
    let destination = BackendBuilder::new()
        .database(queue)
        .fetcher(move |queue, _, _| {
            let (queue, is_open) = (queue.clone(), is_open.clone());
            stream::poll_fn(move |_| {
                if is_open.swap(false, Ordering::SeqCst) {
                    Poll::Ready(Some(Ok(queue.lock().unwrap().pop_front())))
                } else {
                    Poll::Pending
                }
            })
        })
        .sink(|queue: &mut Arc<Mutex<VecDeque<Task<u32>>>>, _| {
            let queue = queue.clone();
            drain().with(move |task| {
                queue.lock().unwrap().push_back(task);
                ready(Ok::<_, Infallible>(()))
            })
        })
        .build()
        .unwrap();
    let mut pipe = endless(1, &taken).pipe_to(destination);
    let worker = WorkerContext::new("pipe");
    let mut cx = Context::from_waker(Waker::noop());
    let start = Instant::now();
    while taken.load(Ordering::SeqCst) < 2 * LIMIT {
        assert!(start.elapsed() < DEADLINE, "the pipe goes on");
        assert!(pipe.poll_next(&mut cx, &worker).is_pending());
        std::thread::sleep(QUIET / 100);
    }

    let start = Instant::now();
    while start.elapsed() < QUIET * 3 / 2 {
        std::thread::sleep(QUIET / 20);
        open.store(true, Ordering::SeqCst);
        while let Poll::Ready(task) = pipe.poll_next(&mut cx, &worker) {
            assert!(task.unwrap().is_ok());
        }
        assert_eq!(taken.load(Ordering::SeqCst), 2 * LIMIT);
    }
}

/// A destination that keeps the tasks of the pipe. It hands out a task of somebody else
/// each second time it is asked.
struct Others {
    /// Has a task again at once when it had none, and says so.
    wakes: bool,
    /// How long the pipe is not polled after the destination had none.
    after_none: Duration,
    /// How long the pipe is not polled after a task.
    after_task: Duration,
}

impl Others {
    /// Returns how many tasks a pipe moved into the destination, at the latest after `time`.
    fn moved_within(self, time: Duration) -> usize {
        let taken = Arc::new(AtomicUsize::new(0));
        let wakes = self.wakes;
        let destination = BackendBuilder::new()
            .database(())
            .fetcher(move |(), _, _| {
                let mut none = false;
                stream::poll_fn(move |cx| {
                    none = !none;
                    if !none {
                        return Poll::Ready(Some(Ok(Some(Task::new(2)))));
                    }
                    if wakes {
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                })
            })
            .sink(|(), _| Vec::new())
            .build()
            .unwrap();
        let mut pipe = endless(1, &taken).pipe_to(destination);
        let worker = WorkerContext::new("pipe");
        let mut cx = Context::from_waker(Waker::noop());
        let start = Instant::now();
        while start.elapsed() < time && taken.load(Ordering::SeqCst) <= LIMIT {
            let next = pipe.poll_next(&mut cx, &worker);
            std::thread::sleep(if next.is_ready() {
                self.after_task
            } else {
                self.after_none
            });
        }
        taken.load(Ordering::SeqCst)
    }
}

#[test]
fn the_limit_holds_behind_a_long_queue() {
    let others = Others {
        wakes: false,
        after_none: Duration::ZERO,
        after_task: QUIET / 50,
    };
    assert_eq!(others.moved_within(QUIET * 5 / 2), LIMIT);
}

/// The worker has no capacity, so it does not ask again as soon as it is woken.
#[test]
fn the_limit_holds_while_the_worker_is_busy() {
    let others = Others {
        wakes: true,
        after_none: QUIET / 20,
        after_task: Duration::ZERO,
    };
    assert_eq!(others.moved_within(QUIET * 5 / 2), LIMIT);
}

#[test]
fn a_pipe_goes_on_beside_other_tasks() {
    let others = Others {
        wakes: false,
        after_none: QUIET / 20,
        after_task: Duration::ZERO,
    };
    assert!(others.moved_within(DEADLINE) > LIMIT);
}

/// Takes tasks until the pipe has none, and keeps them.
fn take_all<S>(pipe: &mut Pipe<VecDequeBackend<u32>, S>) -> Vec<Task<u32>>
where
    Pipe<VecDequeBackend<u32>, S>: Backend<Task = Task<u32>, Error: std::fmt::Debug>,
{
    let worker = WorkerContext::new("pipe");
    let mut cx = Context::from_waker(Waker::noop());
    std::iter::from_fn(|| match pipe.poll_next(&mut cx, &worker) {
        Poll::Ready(next) => Some(next.unwrap().unwrap()),
        Poll::Pending => None,
    })
    .collect()
}

#[tokio::test]
async fn the_limit_can_be_changed() {
    let mut source = VecDequeBackend::new();
    source.push_bulk(vec![1; 10_000]).await.unwrap();
    let pipe = || Pipe::new(source.clone(), VecDequeBackend::new());
    assert_eq!(take_all(&mut pipe().max_waiting(5000)).len(), 5000);
    assert_eq!(take_all(&mut pipe().max_waiting(0)).len(), 1);

    let mut first = pipe().max_waiting(5);
    let kept = take_all(&mut first);
    assert_eq!(kept.len(), 5);
    let mut second = first.clone();
    assert_eq!(take_all(&mut second).len(), 5, "a clone moved nothing yet");
    assert!(take_all(&mut first).is_empty());
}
