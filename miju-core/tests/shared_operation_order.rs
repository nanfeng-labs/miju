//! Asynchronous operations of a shared backend, which hold it while they wait, take turns
//! with each other and with the handles that are polled.

#![cfg(feature = "shared")]

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    convert::Infallible,
    fmt::Debug,
    future::{Future, poll_fn},
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use futures_util::{
    FutureExt, Sink, SinkExt, StreamExt,
    future::join_all,
    stream::{self, Empty, empty},
    task::noop_waker_ref,
};
use miju_core::{
    backend::{
        Backend, BackendConfig, FetchById, TaskResult, WaitForCompletion, WireFormatBackend,
        codec::Codec,
        ext::{BackendExt, pipe::PipeExt, shared::Shared},
        finalize::Ephemeral,
    },
    task::{
        Task,
        task_id::{RandomId, TaskId},
    },
    worker::context::WorkerContext,
};
use tokio::task::yield_now;
use tower::layer::util::Identity as NoLayer;

const DEADLINE: Duration = Duration::from_secs(30);

/// A handle that could not use the backend for less than this is not late.
const LATE: Duration = Duration::from_micros(250);

#[derive(Clone, Debug)]
struct Identity;

impl Codec<u32> for Identity {
    type Compact = u32;
    type Error = Infallible;
    fn encode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
    fn decode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
}

thread_local! {
    /// Runs while the next poll of the backend by a worker holds it.
    static MEANWHILE: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// A queue whose lookups wait once while they hold it.
#[derive(Debug, Default)]
struct Database {
    tasks: VecDeque<Task<u32>>,
    waker: Option<Waker>,
}

impl WireFormatBackend for Database {
    type Codec = Identity;
    type Compact = u32;
    fn codec(&self) -> &Identity {
        &Identity
    }
}

impl BackendConfig for Database {
    type Id = RandomId;
    type Args = u32;
    type Kind = Ephemeral;
    type Config = ();
    type Layer = NoLayer;
    fn config(&self) -> &() {
        &()
    }
    fn middleware(&mut self, _: &mut WorkerContext) -> NoLayer {
        NoLayer::new()
    }
}

impl Backend for Database {
    type Task = Task<u32>;
    type Error = Infallible;
    fn poll_ready(
        &mut self,
        _: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Result<(), Infallible>> {
        if let Some(meanwhile) = MEANWHILE.take() {
            meanwhile();
        }
        Poll::Ready(Ok(()))
    }
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Option<Result<Task<u32>, Infallible>>> {
        if let Some(task) = self.tasks.pop_front() {
            return Poll::Ready(Some(Ok(task)));
        }
        self.waker = Some(cx.waker().clone());
        Poll::Pending
    }
    fn poll_close(
        &mut self,
        _: &mut Context<'_>,
        _: &WorkerContext,
    ) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }
}

impl Sink<Task<u32>> for Database {
    type Error = Infallible;
    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }
    fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Infallible> {
        self.tasks.push_back(task);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
        Ok(())
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }
}

impl WaitForCompletion<u32> for Database {
    type ResultStream = Empty<Result<TaskResult<u32>, Infallible>>;
    fn wait_for(&mut self, _: impl IntoIterator<Item = TaskId>) -> Self::ResultStream {
        empty()
    }
    async fn check_status(
        &mut self,
        _: impl IntoIterator<Item = TaskId> + Send,
    ) -> Result<Vec<TaskResult<u32>>, Infallible> {
        Ok(Vec::new())
    }
}

impl FetchById for Database {
    async fn fetch_by_id(&mut self, _: &TaskId) -> Result<Option<Task<u32>>, Infallible> {
        yield_now().await;
        Ok(None)
    }
}

type Handle = Shared<Database>;

fn database() -> Handle {
    Database::default().shared()
}

async fn look_up(handle: &mut Handle) {
    handle.fetch_by_id(&TaskId::from(1u64)).await.unwrap();
}

/// Looks tasks up one after the other and counts the lookups.
async fn look_up_all(mut handle: Handle, count: Rc<Cell<usize>>, lookups: usize) {
    for _ in 0..lookups {
        look_up(&mut handle).await;
        count.set(count.get() + 1);
    }
}

async fn send_all<S>(mut handle: S, tasks: u32)
where
    S: Sink<Task<u32>, Error = Infallible> + Unpin,
{
    for task in 0..tasks {
        handle.send(Task::new(task)).await.unwrap();
        yield_now().await;
    }
}

async fn receive_all<B>(mut handle: B, tasks: u32)
where
    B: Backend<Task = Task<u32>, Error: Debug>,
{
    let worker = WorkerContext::new("consumer");
    for _ in 0..tasks {
        poll_fn(|cx| handle.poll_next(cx, &worker))
            .await
            .unwrap()
            .unwrap();
    }
}

/// Runs the futures as tasks of one thread, where nothing but their order matters.
async fn run_together(tasks: Vec<Pin<Box<dyn Future<Output = ()>>>>) {
    let local = tokio::task::LocalSet::new();
    let tasks = tasks.into_iter().map(|task| local.spawn_local(task));
    let all = join_all(tasks.collect::<Vec<_>>());
    for result in local.run_until(all).await {
        result.unwrap();
    }
}

#[tokio::test]
async fn lookups_in_a_loop_let_a_producer_and_a_consumer_go() {
    let mut handle = database();
    let others: [Pin<Box<dyn Future<Output = ()>>>; 2] = [
        Box::pin(send_all(handle.clone(), 100)),
        Box::pin(receive_all(handle.clone(), 100)),
    ];
    let running = Rc::new(Cell::new(others.len()));
    let others = others.map(|other| {
        let running = running.clone();
        Box::pin(async move {
            other.await;
            running.set(running.get() - 1);
        }) as Pin<Box<dyn Future<Output = ()>>>
    });
    let lookups = async move {
        let start = Instant::now();
        while running.get() > 0 {
            // For each task, the others wait for about `LATE`. How many lookups that makes
            // depends on the machine.
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "{} of the others still wait",
                running.get()
            );
            look_up(&mut handle).await;
        }
    };
    run_together(others.into_iter().chain([Box::pin(lookups) as _]).collect()).await;
}

/// The loops use the inner handle, and the others reach it through another backend.
#[tokio::test]
async fn lookups_in_loops_let_nested_backends_go() {
    let handle = database();
    let count = Rc::new(Cell::new(0));
    let ends = [(); 3].map(|()| Rc::new(Cell::new(0)));
    let nested = Shared::new(Shared::new(handle.clone()));
    let source = stream::iter(0..100).map(Ok::<u32, Infallible>);
    let piped = source.pipe_to(handle.clone());
    let others: [Pin<Box<dyn Future<Output = ()>>>; 3] = [
        Box::pin(send_all(nested.clone(), 100)),
        Box::pin(receive_all(nested, 100)),
        Box::pin(receive_all(piped, 100)),
    ];
    let others = others.into_iter().zip(&ends).map(|(other, end)| {
        let (count, end) = (count.clone(), end.clone());
        Box::pin(async move {
            other.await;
            end.set(count.get());
        }) as Pin<Box<dyn Future<Output = ()>>>
    });
    let loops = (0..3).map(|_| {
        let lookups = look_up_all(handle.clone(), count.clone(), 5_000);
        Box::pin(lookups) as Pin<Box<dyn Future<Output = ()>>>
    });
    run_together(loops.chain(others).collect()).await;
    let ends = ends.map(|end| end.get());
    assert!(
        ends.iter().all(|end| *end < 2_000),
        "the others needed {ends:?} lookups"
    );
}

#[tokio::test]
async fn several_loops_of_lookups_take_turns() {
    let handle = database();
    let counts: Vec<_> = (0..8).map(|_| Rc::new(Cell::new(0))).collect();
    let spread = Rc::new(Cell::new(0));
    let loops = counts.iter().map(|count| {
        let (handle, count) = (handle.clone(), count.clone());
        let (counts, spread) = (counts.clone(), spread.clone());
        Box::pin(async move {
            for lookup in 0..500 {
                look_up_all(handle.clone(), count.clone(), 1).await;
                // The first loops start alone.
                if lookup > 0 {
                    let (min, max) = counts.iter().fold((usize::MAX, 0), |(min, max), count| {
                        (min.min(count.get()), max.max(count.get()))
                    });
                    spread.set(spread.get().max(max - min));
                }
            }
        }) as Pin<Box<dyn Future<Output = ()>>>
    });
    run_together(loops.collect()).await;
    // A loop may go again if the thread stops for longer than others are waited for.
    assert!(
        spread.get() <= 50,
        "one loop was {} lookups ahead",
        spread.get()
    );
}

#[derive(Default)]
struct CountWakes(AtomicUsize);

impl Wake for CountWakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A future that is polled only on request, as one on another thread would be.
struct Manual<F> {
    future: Pin<Box<F>>,
    wakes: Arc<CountWakes>,
}

impl<F: Future> Manual<F> {
    fn new(future: F) -> Self {
        Self {
            future: Box::pin(future),
            wakes: Arc::default(),
        }
    }
    fn poll(&mut self) -> Poll<F::Output> {
        self.wakes.0.store(0, Ordering::SeqCst);
        let waker = Waker::from(self.wakes.clone());
        self.future.as_mut().poll(&mut Context::from_waker(&waker))
    }
    fn is_woken(&self) -> bool {
        self.wakes.0.load(Ordering::SeqCst) > 0
    }
    async fn woken(&self) {
        let woken = async {
            while !self.is_woken() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::time::timeout(DEADLINE, woken)
            .await
            .expect("nobody wakes the operation");
    }
}

fn lookup(handle: &Handle) -> Manual<impl Future<Output = ()> + use<>> {
    let mut handle = handle.clone();
    Manual::new(async move { look_up(&mut handle).await })
}

fn sending(handle: &Handle) -> Manual<impl Future<Output = ()> + use<>> {
    let mut handle = handle.clone();
    Manual::new(async move { handle.send(Task::new(1)).await.unwrap() })
}

/// A woken task may need a while to run on another thread. The one that loops is polled
/// in the meantime, but not for as long as the backend is kept.
#[tokio::test]
async fn the_backend_is_kept_for_those_that_came_too_late() {
    // A test that takes longer proves nothing, so it tries again.
    for _ in 0..1_000 {
        for operation in [false, true] {
            let handle = database();
            let mut late: Pin<Box<dyn Future<Output = ()>>> = if operation {
                lookup(&handle).future
            } else {
                sending(&handle).future
            };
            let mut quiet = Context::from_waker(noop_waker_ref());
            let [mut first, mut second, mut third] = [(); 3].map(|()| lookup(&handle));
            assert!(first.poll().is_pending());
            assert!(late.as_mut().poll(&mut quiet).is_pending());
            assert!(first.poll().is_ready());
            // The next one is faster, once.
            assert!(second.poll().is_pending());
            std::thread::sleep(if operation { Duration::ZERO } else { LATE });
            // It may be polled more often than it is woken.
            for _ in 0..2 {
                assert!(late.as_mut().poll(&mut quiet).is_pending());
            }
            let start = Instant::now();
            assert!(second.poll().is_ready());
            let waits = third.poll().is_pending() && third.poll().is_pending();
            let came = late.as_mut().poll(&mut quiet).is_ready();
            // A lookup needs another poll for its result.
            let came = came || (operation && late.as_mut().poll(&mut quiet).is_ready());
            if start.elapsed() > Duration::from_micros(500) {
                continue;
            }
            assert!(waits && came, "the lookup did not let the others go");
            assert!(third.is_woken());
            assert!(third.poll().is_pending());
            assert!(third.poll().is_ready());
            if operation {
                return;
            }
        }
    }
    panic!("this machine is too busy for the test");
}

/// A producer that is late each time does not wait longer after it came in time.
#[tokio::test]
async fn the_backend_is_kept_again_after_a_handle_came_in_time() {
    // A test that takes longer proves nothing, so it tries again.
    let proven = (0..1_000).any(|_| {
        let handle = database();
        let mut quiet = Context::from_waker(noop_waker_ref());
        (0..3).all(|_| {
            let mut late = sending(&handle);
            let [mut first, mut next] = [(); 2].map(|()| lookup(&handle));
            assert!(first.poll().is_pending());
            assert!(late.future.as_mut().poll(&mut quiet).is_pending());
            std::thread::sleep(LATE);
            assert!(late.future.as_mut().poll(&mut quiet).is_pending());
            let start = Instant::now();
            assert!(first.poll().is_ready());
            let waits = next.poll().is_pending();
            let came = late.future.as_mut().poll(&mut quiet).is_ready();
            if start.elapsed() > Duration::from_micros(200) {
                return false;
            }
            assert!(waits && came, "the lookup did not let it go again");
            assert!(next.poll().is_pending());
            assert!(next.poll().is_ready());
            true
        })
    });
    assert!(proven, "this machine is too busy for the test");
}

/// The thread of a task may always need longer than others to come. It gets more time if
/// it has waited for some, but not each time, as nobody uses the backend meanwhile.
#[tokio::test]
async fn the_backend_is_sometimes_kept_longer_for_those_that_waited_long() {
    // The thread may stop while a lookup waits, so it tries again.
    let proven = (0..100).any(|_| {
        let handle = database();
        let start = Instant::now();
        let (first, came) = let_one_go_that_waited_long(&handle);
        let (second, came_again) = let_one_go_that_waited_long(&handle);
        first > Duration::from_millis(3)
            && came
            && second < Duration::from_millis(1)
            && !came_again
            && start.elapsed() < Duration::from_millis(50)
    });
    assert!(proven, "it gets too little time, or too much");
}

/// Returns how long a lookup lets another one go first, and whether this one, which comes
/// after 3.5 milliseconds, is in time.
fn let_one_go_that_waited_long(handle: &Handle) -> (Duration, bool) {
    let mut quiet = Context::from_waker(noop_waker_ref());
    let mut other = handle.clone();
    let [mut first, mut second, mut third, mut late] = [(); 4].map(|()| lookup(handle));
    assert!(first.poll().is_pending());
    assert!(late.poll().is_pending());
    std::thread::sleep(Duration::from_millis(4));
    assert!(first.poll().is_ready());
    // The next one is faster, once.
    assert!(second.poll().is_pending());
    assert!(late.poll().is_pending());
    assert!(late.poll().is_pending());
    assert!(second.poll().is_ready());
    let start = Instant::now();
    // The backend has a timer for those that do not come, which starts again meanwhile and
    // must not end this. Two timers one after another show that this one had the time to.
    let mut timers = Box::pin(async {
        for _ in 0..2 {
            futures_timer::Delay::new(Duration::from_millis(1)).await;
        }
    })
    .fuse();
    let mut in_time = false;
    let mut waited = Duration::ZERO;
    loop {
        let time = start.elapsed();
        if time > Duration::from_micros(3_500) {
            break;
        }
        assert!(third.poll().is_pending());
        if other.poll_ready_unpin(&mut quiet).is_pending() {
            return (start.elapsed(), false);
        }
        waited = time;
        in_time |= timers.poll_unpin(&mut quiet).is_ready() && time < Duration::from_millis(3);
    }
    // It has the backend with the first poll, and its result with the second.
    let came = late.poll().is_pending() && late.poll().is_ready();
    // After four milliseconds, others would not have waited any more.
    let in_time = in_time && start.elapsed() < Duration::from_millis(4);
    (waited, came && in_time)
}

/// A poll that has the backend ends soon, and an operation goes on then, not later.
#[tokio::test]
async fn an_operation_that_meets_a_poll_goes_on_after_it() {
    let mut handle = database();
    let mut running = lookup(&handle);
    let next = Rc::new(RefCell::new(lookup(&handle)));
    assert!(running.poll().is_pending());
    assert!(next.borrow_mut().poll().is_pending());
    assert!(running.poll().is_ready());
    assert!(next.borrow().is_woken());
    let meets = next.clone();
    MEANWHILE.set(Some(Box::new(move || {
        assert!(meets.borrow_mut().poll().is_pending());
    })));
    let mut quiet = Context::from_waker(noop_waker_ref());
    let worker = WorkerContext::new("worker");
    assert!(Backend::poll_ready(&mut handle, &mut quiet, &worker).is_ready());
    assert!(
        next.borrow().is_woken(),
        "it waits although nobody has the backend"
    );
    assert!(next.borrow_mut().poll().is_pending());
    assert!(next.borrow_mut().poll().is_ready());
}

/// Not only when the time for those that came too late is over.
#[tokio::test]
async fn an_operation_goes_as_soon_as_nobody_is_late() {
    for leaves in [false, true] {
        // A test that takes longer proves nothing, so it tries again.
        let proven = (0..1_000).any(|_| {
            let handle = database();
            let mut quiet = Context::from_waker(noop_waker_ref());
            let mut producers = [(); 2].map(|()| handle.clone());
            let [mut first, mut second, mut next] = [(); 3].map(|()| lookup(&handle));
            for running in [&mut first, &mut second] {
                assert!(running.poll().is_pending());
                std::thread::sleep(LATE);
                for producer in &mut producers {
                    if producer.poll_ready_unpin(&mut quiet).is_ready() {
                        // The thread stopped before, and the lookup let it go.
                        return false;
                    }
                }
                assert!(running.poll().is_ready());
            }
            let start = Instant::now();
            // It does not sleep meanwhile, so the runtime is not idle.
            let waits = (0..3).all(|_| next.poll().is_pending() && next.is_woken());
            let came = producers
                .into_iter()
                .all(|mut producer| leaves || producer.poll_ready_unpin(&mut quiet).is_ready());
            let goes = next.poll().is_pending() && next.poll().is_ready();
            if start.elapsed() > Duration::from_micros(200) {
                return false;
            }
            assert!(waits && came, "the producers did not go first");
            assert!(goes, "the operation still waits");
            true
        });
        assert!(proven, "this machine is too busy for the test");
    }
}

/// In a `select!`, a handle or an operation may wait while its task runs another one. It
/// comes too late each time then, and cannot come while others let it go first.
#[tokio::test]
async fn operations_rarely_wait_for_those_that_do_not_come() {
    for operation in [false, true] {
        // The thread may stop while a lookup waits, so it tries again.
        let proven = (0..20).any(|_| {
            let (waited, all) = wait_for_one_that_does_not_come(operation);
            assert!(!waited.is_zero(), "nobody let the other one go first");
            waited < all / 4
        });
        assert!(proven, "lookups wait too long");
    }
}

/// Returns how long lookups waited, and how long all of it took.
fn wait_for_one_that_does_not_come(operation: bool) -> (Duration, Duration) {
    let handle = database();
    let mut quiet = Context::from_waker(noop_waker_ref());
    let (mut producer, mut other) = (handle.clone(), handle.clone());
    let mut stuck = lookup(&handle);
    let start = Instant::now();
    let mut waited = Duration::ZERO;
    while start.elapsed() < Duration::from_millis(200) {
        let mut running = lookup(&handle);
        assert!(running.poll().is_pending());
        let since = Instant::now();
        let mut waits = false;
        while other.poll_ready_unpin(&mut quiet).is_ready() {
            // The lookup does not have the backend yet.
            waits = true;
            assert!(running.poll().is_pending());
        }
        if waits {
            waited += since.elapsed();
        }
        if operation {
            assert!(stuck.poll().is_pending());
        } else {
            assert!(producer.poll_ready_unpin(&mut quiet).is_pending());
        }
        assert!(running.poll().is_ready());
    }
    (waited, start.elapsed())
}

/// A handle that was late may get the backend while operations let nobody go first.
#[tokio::test]
async fn an_operation_does_not_wait_for_a_handle_that_has_come() {
    let handle = database();
    let mut quiet = Context::from_waker(noop_waker_ref());
    let mut producer = handle.clone();
    let mut come_late = |producer: &mut Handle| {
        let mut running = lookup(&handle);
        assert!(running.poll().is_pending());
        assert!(producer.poll_ready_unpin(&mut quiet).is_pending());
        std::thread::sleep(LATE);
        assert!(producer.poll_ready_unpin(&mut quiet).is_pending());
        assert!(running.poll().is_ready());
    };
    come_late(&mut producer);
    // It does not come, so the next operations do not wait for a while.
    let mut running = lookup(&handle);
    while running.poll().is_pending() {}
    come_late(&mut producer);
    assert!(producer.poll_ready_unpin(&mut quiet).is_ready());
    // Operations would let others go first again.
    std::thread::sleep(Duration::from_millis(10));
    look_up(&mut handle.clone()).await;
    let mut next = lookup(&handle);
    assert!(next.poll().is_pending());
    assert!(next.poll().is_ready(), "it waits for nobody");
}

#[tokio::test]
async fn an_operation_that_is_no_longer_polled_stops_nobody() {
    let handle = database();
    let mut running = lookup(&handle);
    assert!(running.poll().is_pending());
    let mut stuck: Vec<_> = (0..1_000).map(|_| lookup(&handle)).collect();
    for stuck in &mut stuck {
        assert!(stuck.poll().is_pending());
    }
    let mut waiting = lookup(&handle);
    assert!(waiting.poll().is_pending());
    let start = Instant::now();
    assert!(running.poll().is_ready());
    waiting.woken().await;
    let needed = start.elapsed();
    assert!(needed < Duration::from_millis(500), "it took {needed:?}");
    while waiting.poll().is_pending() {
        // `yield_now` wakes it once this task has returned to the runtime.
        yield_now().await;
        waiting.woken().await;
    }
    // Later ones do not wait for them again.
    for _ in 0..100 {
        tokio::time::timeout(DEADLINE, look_up(&mut handle.clone()))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_cancelled_send_does_not_stop_operations() {
    let handle = database();
    let mut running = lookup(&handle);
    let mut producer = handle.clone();
    assert!(running.poll().is_pending());
    let mut cx = Context::from_waker(noop_waker_ref());
    assert!(producer.send(Task::new(1)).poll_unpin(&mut cx).is_pending());
    assert!(running.poll().is_ready());
    tokio::time::timeout(DEADLINE, look_up(&mut handle.clone()))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_cancelled_operation_passes_its_turn_on() {
    for woken in [false, true] {
        let handle = database();
        let mut running = lookup(&handle);
        let (mut cancelled, mut next) = (lookup(&handle), lookup(&handle));
        assert!(running.poll().is_pending());
        assert!(cancelled.poll().is_pending());
        assert!(next.poll().is_pending());
        if woken {
            assert!(running.poll().is_ready());
            assert!(cancelled.is_woken());
            drop(cancelled);
        } else {
            drop(cancelled);
            assert!(!next.is_woken(), "it cannot use the backend yet");
            assert!(running.poll().is_ready());
        }
        assert!(next.is_woken());
        assert!(next.poll().is_pending());
        assert!(next.poll().is_ready());
    }
}

/// `wait_for` holds the backend only for a moment, but waits in line like the others.
#[tokio::test]
async fn an_operation_that_does_not_wait_passes_its_turn_on() {
    let mut handle = database();
    let (mut running, mut next) = (lookup(&handle), lookup(&handle));
    let mut results = WaitForCompletion::<u32>::wait_for(&mut handle, []);
    let mut quiet = Context::from_waker(noop_waker_ref());
    assert!(running.poll().is_pending());
    assert!(results.poll_next_unpin(&mut quiet).is_pending());
    assert!(next.poll().is_pending());
    assert!(running.poll().is_ready());
    assert!(results.poll_next_unpin(&mut quiet).is_ready());
    assert!(next.is_woken());
    assert!(next.poll().is_pending());
    assert!(next.poll().is_ready());
}

/// Middleware is built without a task, so nothing but the lock lets it go.
#[test]
fn lookups_in_a_loop_let_a_worker_start() {
    let handle = database();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let stop = Arc::new(AtomicUsize::new(0));
    let loops: Vec<_> = (0..3)
        .map(|_| {
            let (mut handle, stop) = (handle.clone(), stop.clone());
            runtime.spawn(async move {
                while stop.load(Ordering::SeqCst) == 0 {
                    look_up(&mut handle).await;
                }
            })
        })
        .collect();
    let (done, is_done) = std::sync::mpsc::channel();
    let mut starting = handle;
    std::thread::spawn(move || {
        for _ in 0..100 {
            let _: NoLayer = starting.middleware(&mut WorkerContext::new("starting"));
        }
        done.send(()).unwrap();
    });
    let result = is_done.recv_timeout(DEADLINE);
    stop.store(1, Ordering::SeqCst);
    result.expect("the worker cannot start");
    runtime.block_on(join_all(loops));
}

/// Building middleware blocks the thread, so operations on that thread cannot go first.
#[test]
fn a_starting_worker_does_not_wait_for_operations_that_do_not_run() {
    let mut handle = database();
    let mut running = lookup(&handle);
    assert!(running.poll().is_pending());
    let mut waiting: Vec<_> = (0..200).map(|_| lookup(&handle)).collect();
    assert!(waiting.iter_mut().all(|lookup| lookup.poll().is_pending()));
    assert!(running.poll().is_ready());
    let mut faster = lookup(&handle);
    assert!(faster.poll().is_pending());
    assert!(waiting[0].poll().is_pending());
    assert!(faster.poll().is_ready());
    let start = Instant::now();
    let _: NoLayer = handle.middleware(&mut WorkerContext::new("starting"));
    let needed = start.elapsed();
    assert!(needed < Duration::from_millis(100), "it took {needed:?}");
}

/// `select!` may stop polling an operation and go on with another one in the same task.
#[tokio::test]
async fn an_operation_in_a_select_does_not_stop_its_own_task() {
    let handle = database();
    let mut busy = handle.clone();
    let (mut first, mut second) = (handle.clone(), handle);
    let test = async {
        let mut holding = pin!(look_up(&mut busy));
        assert!(poll_fn(|cx| Poll::Ready(holding.as_mut().poll(cx).is_pending())).await);
        let mut waiting = pin!(look_up(&mut first));
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
        holding.await;
        // `waiting` is next, but it is not polled until this ends.
        look_up(&mut second).await;
        waiting.await;
    };
    tokio::time::timeout(DEADLINE, test).await.unwrap();
}
