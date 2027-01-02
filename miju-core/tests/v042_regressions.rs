//! Regression tests for v0.4.2 core fixes.

use std::{
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use futures_util::{Sink, SinkExt, StreamExt, future::poll_fn, stream, task::noop_waker_ref};
use miju_core::{
    backend::{
        Backend, BackendConfig, TaskSink,
        custom::{BackendBuilder, CustomBackend},
        ext::{BackendExt, pipe::PipeExt, shared::Shared},
        finalize::Durable,
        memory::MemoryStorage,
        persistence::{Persisted, Persistence, TaskEvent, TaskPersistLayer},
    },
    error::{BoxDynError, RetryAfterError},
    monitor::Monitor,
    task::{
        Task,
        builder::TaskBuilder,
        metadata::{Metadata, MetadataStore},
        status::Status,
    },
    worker::{
        builder::WorkerBuilder,
        context::WorkerContext,
        event::Event,
        ext::{
            event_listener::EventListenerExt,
            long_running::{LongRunningConfig, LongRunningLayer, TaskRunner},
        },
    },
};
use tower::{Layer, ServiceExt, service_fn};

#[test]
fn try_metadata_returns_error_on_unserializable_metadata() {
    struct BadMeta;

    impl Metadata for BadMeta {
        type Error = io::Error;

        fn extract(_: &MetadataStore) -> Result<Self, Self::Error> {
            Err(io::Error::other("unsupported"))
        }

        fn inject(&self, _: &mut MetadataStore) -> Result<(), Self::Error> {
            Err(io::Error::other("cannot serialize"))
        }
    }

    let err = TaskBuilder::new(1_u32).try_metadata(&BadMeta).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other);
    assert_eq!(err.to_string(), "cannot serialize");
}

#[tokio::test]
async fn before_start_retries_after_error_and_after_stop_closes_backend_once() {
    let before_calls = Arc::new(AtomicUsize::new(0));
    let before_seen = before_calls.clone();
    let mut backend = MemoryStorage::<u32>::new().before_start(move |_| {
        let count = before_seen.fetch_add(1, Ordering::SeqCst);
        async move {
            if count == 0 {
                Err(miju_core::backend::memory::MemoryStorageError::Other(
                    io::Error::other("transient start failure").into(),
                ))
            } else {
                Ok(())
            }
        }
    });

    let worker = WorkerBuilder::new("retry-before-start")
        .backend(MemoryStorage::<u32>::new())
        .build(|_: u32| async {});
    drop(worker);

    let ctx = WorkerContext::new("hook-ctx");
    let first = poll_fn(|cx| Backend::poll_ready(&mut backend, cx, &ctx)).await;
    assert!(first.is_err());
    let second = poll_fn(|cx| Backend::poll_ready(&mut backend, cx, &ctx)).await;
    assert!(second.is_ok());
    assert_eq!(before_calls.load(Ordering::SeqCst), 2);

    struct CountingCloseBackend(Arc<AtomicUsize>);

    impl Backend for CountingCloseBackend {
        type Task = Task<u32>;
        type Error = io::Error;

        fn poll_ready(&mut self, _: &mut Context<'_>, _: &WorkerContext) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_next(
            &mut self,
            _: &mut Context<'_>,
            _: &WorkerContext,
        ) -> Poll<Option<io::Result<Self::Task>>> {
            Poll::Ready(None)
        }

        fn poll_close(&mut self, _: &mut Context<'_>, _: &WorkerContext) -> Poll<io::Result<()>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(Ok(()))
        }
    }

    let closes = Arc::new(AtomicUsize::new(0));
    let yielded = Arc::new(AtomicBool::new(false));
    let hook_yielded = yielded.clone();
    let mut wrapped = CountingCloseBackend(closes.clone()).after_stop(move |_| {
        let hook_yielded = hook_yielded.clone();
        async move {
            if !hook_yielded.swap(true, Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
            Ok(())
        }
    });
    poll_fn(|cx| Backend::poll_close(&mut wrapped, cx, &ctx))
        .await
        .unwrap();
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn long_running_config_new_enforces_timeout_even_without_sleep_feature() {
    let mut storage = MemoryStorage::new();
    storage.push(2_u32).await.unwrap();
    let seen = Arc::new(Mutex::new(None));
    let capture = seen.clone();
    let worker = WorkerBuilder::new("lr-timeout")
        .backend(storage)
        .layer(LongRunningLayer::new(LongRunningConfig::new(
            Duration::from_millis(20),
        )))
        .on_event(move |ctx, ev| {
            if let Event::Error(err) = ev {
                *capture.lock().unwrap() = Some(err.to_string());
                let _ = ctx.stop();
            }
        })
        .build(|_: u32, mut runner: TaskRunner<u32>| async move {
            runner.execute(std::future::pending::<Result<u32, BoxDynError>>());
            runner.next().await.expect("runner yields timeout error")
        });
    tokio::time::timeout(Duration::from_secs(2), worker.run())
        .await
        .unwrap()
        .unwrap();
    let msg = seen
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_default()
        .to_lowercase();
    assert!(
        msg.contains("exceeded maximum duration"),
        "unexpected error: {msg}"
    );
}

#[tokio::test]
async fn monitor_stops_paused_worker_on_shutdown() {
    let saw_stop = Arc::new(AtomicBool::new(false));
    let stop_flag = saw_stop.clone();
    let ready = Arc::new(tokio::sync::Notify::new());
    let ready_tx = ready.clone();

    let monitor = Monitor::new().register(move |_| {
        let stop_flag = stop_flag.clone();
        let ready_tx = ready_tx.clone();
        let ctx = WorkerContext::new("paused-worker");
        let ctx_for_event = ctx.clone();
        WorkerBuilder::new(&ctx)
            .backend(MemoryStorage::<u32>::new())
            .on_event(move |_, ev| match ev {
                Event::Start => {
                    let _ = ctx_for_event.pause();
                    ready_tx.notify_one();
                }
                Event::Stop => {
                    stop_flag.store(true, Ordering::SeqCst);
                }
                _ => {}
            })
            .build(|_: u32| async {})
    });
    let monitor_ctx = monitor.context();
    let handle = tokio::spawn(monitor.run());
    tokio::time::timeout(Duration::from_secs(2), ready.notified())
        .await
        .unwrap();
    monitor_ctx.shutdown().unwrap();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(saw_stop.load(Ordering::SeqCst));
}

#[tokio::test]
async fn monitor_skips_should_restart_while_shutting_down() {
    let restart_calls = Arc::new(AtomicUsize::new(0));
    let seen = restart_calls.clone();
    let failing = Arc::new(tokio::sync::Notify::new());
    let fail_tx = failing.clone();
    let gate = Arc::new(tokio::sync::Notify::new());
    let gate_rx = gate.clone();

    let monitor = Monitor::new()
        .should_restart(move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            true
        })
        .register(move |_| {
            let fail_tx = fail_tx.clone();
            let gate_rx = gate_rx.clone();
            let tasks = stream::once(async move {
                fail_tx.notify_one();
                gate_rx.notified().await;
                Err::<u32, _>(io::Error::other("shutdown error"))
            })
            .boxed();
            WorkerBuilder::new("shutdown-err")
                .backend(tasks)
                .build(|_: u32| async {})
        });
    let ctx = monitor.context();
    let handle = tokio::spawn(monitor.run());
    tokio::time::timeout(Duration::from_secs(2), failing.notified())
        .await
        .unwrap();
    ctx.shutdown().unwrap();
    gate.notify_one();
    let _result = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restart_calls.load(Ordering::SeqCst), 0);
}

#[derive(Clone, Default)]
struct FailOnceFlushSink {
    buffered: Arc<Mutex<Vec<u32>>>,
    fail_next: Arc<AtomicBool>,
    pending_flush: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
}

impl Sink<Task<u32>> for FailOnceFlushSink {
    type Error = BoxDynError;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, item: Task<u32>) -> Result<(), Self::Error> {
        self.buffered.lock().unwrap().push(item.args);
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.pending_flush.load(Ordering::SeqCst) {
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Poll::Ready(Err(io::Error::other("flush failed").into()));
        }
        self.buffered.lock().unwrap().clear();
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }
}

#[test]
fn pipe_source_error_defers_synchronous_flush_failure_to_next_poll_or_close() {
    let sink = FailOnceFlushSink::default();
    sink.fail_next.store(true, Ordering::SeqCst);
    let destination: CustomBackend<
        u32,
        FailOnceFlushSink,
        stream::Pending<Result<Option<Task<u32>>, BoxDynError>>,
        FailOnceFlushSink,
    > = BackendBuilder::new()
        .database(sink)
        .fetcher(|_, _, _| stream::pending())
        .sink(|sink, _| sink.clone())
        .build()
        .unwrap();
    let source = stream::iter([
        Ok::<_, io::Error>(1_u32),
        Err(io::Error::other("source failed")),
    ]);

    let mut piped = source.pipe_to(destination);
    let worker = WorkerContext::new("pipe-defer-err");
    let mut cx = Context::from_waker(noop_waker_ref());
    assert!(Backend::poll_ready(&mut piped, &mut cx, &worker).is_ready());
    let first = Backend::poll_next(&mut piped, &mut cx, &worker);
    assert!(
        matches!(first, Poll::Ready(Some(Err(ref e))) if e.to_string().contains("source failed")),
        "expected source error first, got {first:?}"
    );
    let close = Backend::poll_close(&mut piped, &mut cx, &worker);
    assert!(
        matches!(close, Poll::Ready(Err(ref e)) if e.to_string().contains("flush failed")),
        "expected deferred flush failure on close, got {close:?}"
    );
    // Retrying poll_close after failure succeeds once the sink stops failing.
    let retry = Backend::poll_close(&mut piped, &mut cx, &worker);
    assert!(matches!(retry, Poll::Ready(Ok(()))));
}

#[derive(Debug, Default)]
struct PersistState {
    tasks: Vec<Task<u32>>,
    events: Vec<TaskEvent<u32>>,
    heartbeats: usize,
}

#[derive(Clone, Default)]
struct RecordingPersist {
    state: Arc<Mutex<PersistState>>,
    hold_fetch: Arc<AtomicBool>,
    fetch_waker: Arc<Mutex<Option<Waker>>>,
}

impl Persistence for RecordingPersist {
    type Compact = u32;
    type Response = u32;
    type Error = io::Error;

    async fn register(&mut self, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }

    async fn heartbeat(&mut self, _: &WorkerContext) -> io::Result<()> {
        self.state.lock().unwrap().heartbeats += 1;
        Ok(())
    }

    async fn fetch_next(&mut self, _: &WorkerContext) -> io::Result<Vec<Task<u32>>> {
        if self.hold_fetch.load(Ordering::SeqCst) {
            let waker = self.fetch_waker.clone();
            std::future::poll_fn(move |cx| {
                *waker.lock().unwrap() = Some(cx.waker().clone());
                Poll::<()>::Pending
            })
            .await;
        }
        Ok(std::mem::take(&mut self.state.lock().unwrap().tasks))
    }

    async fn reenqueue_abandoned(
        &mut self,
        tasks: Vec<Task<u32>>,
        _: &WorkerContext,
    ) -> io::Result<u64> {
        let len = tasks.len() as u64;
        self.state.lock().unwrap().tasks.extend(tasks);
        Ok(len)
    }

    async fn handle_events(
        &mut self,
        events: Vec<TaskEvent<u32>>,
        _: &WorkerContext,
    ) -> io::Result<()> {
        self.state.lock().unwrap().events.extend(events);
        Ok(())
    }

    async fn push_tasks(&mut self, tasks: Vec<Task<u32>>) -> io::Result<()> {
        self.state.lock().unwrap().tasks.extend(tasks);
        Ok(())
    }
}

#[derive(Clone)]
struct DummyCodec;

impl miju_core::backend::codec::Codec<u32> for DummyCodec {
    type Compact = u32;
    type Error = io::Error;

    fn encode(&self, v: &u32) -> io::Result<u32> {
        Ok(*v)
    }

    fn decode(&self, v: &u32) -> io::Result<u32> {
        Ok(*v)
    }
}

#[derive(Clone)]
struct RecordingBackend(Persisted<RecordingPersist>, Duration);

impl Backend for RecordingBackend {
    type Task = Task<u32>;
    type Error = io::Error;

    fn poll_ready(&mut self, cx: &mut Context<'_>, worker: &WorkerContext) -> Poll<io::Result<()>> {
        self.0.poll_ready(cx, worker, self.1)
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

impl BackendConfig for RecordingBackend {
    type Args = u32;
    type Id = miju_core::task::task_id::RandomId;
    type Kind = Durable;
    type Config = ();
    type Layer = TaskPersistLayer<DummyCodec, u32>;

    fn config(&self) -> &Self::Config {
        &()
    }

    fn middleware(&mut self, _: &mut WorkerContext) -> Self::Layer {
        self.0
            .shared_layer(DummyCodec, 16)
            .persist_results(true)
            .reschedule_retries(true)
    }
}

impl miju_core::backend::WireFormatBackend for RecordingBackend {
    type Codec = DummyCodec;
    type Compact = u32;

    fn codec(&self) -> &Self::Codec {
        &DummyCodec
    }
}

#[tokio::test]
async fn persisted_sets_maintenance_without_layer_and_emits_reschedule_event() {
    // 1. Even with no event layer attached, heartbeat fires during worker shutdown drain.
    let provider = RecordingPersist::default();
    let state_no_layer = provider.state.clone();
    state_no_layer
        .lock()
        .unwrap()
        .tasks
        .push(TaskBuilder::new(1_u32).task_id(1_u64.into()).build());
    let backend_no_layer = RecordingBackend(Persisted::new(provider), Duration::from_millis(10));
    let worker = WorkerBuilder::new("no-layer")
        .backend(backend_no_layer)
        .build(|_: u32, ctx: WorkerContext| async move {
            let _ = ctx.stop();
            tokio::time::sleep(Duration::from_millis(40)).await;
            0_u32
        });
    tokio::time::timeout(Duration::from_secs(2), worker.run())
        .await
        .unwrap()
        .unwrap();
    assert!(
        state_no_layer.lock().unwrap().heartbeats >= 1,
        "expected heartbeat to run during shutdown without event layer"
    );

    // 2. With reschedule_retries(true), RetryAfterError emits TaskEvent::Reschedule.
    let provider = RecordingPersist::default();
    let state = provider.state.clone();
    let mut backend = RecordingBackend(Persisted::new(provider), Duration::from_secs(3600));
    let mut worker_ctx = WorkerContext::new("reschedule-worker");
    let layer = backend.middleware(&mut worker_ctx);
    let task = TaskBuilder::new(5_u32).task_id(42_u64.into()).build();
    let service = layer.layer(service_fn(|_: Task<u32>| async {
        Err::<u32, BoxDynError>(
            RetryAfterError::new(io::Error::other("later"), Duration::from_secs(12)).into(),
        )
    }));
    let err = service.oneshot(task).await.unwrap_err();
    assert!(err.is::<RetryAfterError>());

    let mut cx = Context::from_waker(noop_waker_ref());
    assert!(Backend::poll_ready(&mut backend, &mut cx, &worker_ctx).is_ready());
    let events = state.lock().unwrap().events.clone();
    assert!(
        events.iter().any(|ev| matches!(
            ev,
            TaskEvent::Reschedule { result, delay }
                if result.status == Status::Pending && *delay == Duration::from_secs(12)
        )),
        "expected TaskEvent::Reschedule, got {events:?}"
    );
}

#[cfg(feature = "shared")]
#[test]
fn persisted_poll_close_wakes_sibling_after_dropping_inflight_fetch() {
    struct NotifyFlag(Arc<AtomicBool>);
    impl std::task::Wake for NotifyFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let provider = RecordingPersist::default();
    provider.hold_fetch.store(true, Ordering::SeqCst);
    let shared = Shared::new(RecordingBackend(
        Persisted::new(provider),
        Duration::from_secs(3600),
    ));
    let mut closer = shared.clone();
    let mut sibling = shared;

    let woke = Arc::new(AtomicBool::new(false));
    let waker = Waker::from(Arc::new(NotifyFlag(woke.clone())));
    let mut cx = Context::from_waker(&waker);
    let w1 = WorkerContext::new("w1");
    let w2 = WorkerContext::new("w2");

    assert!(Backend::poll_ready(&mut closer, &mut cx, &w1).is_ready());
    assert!(Backend::poll_next(&mut closer, &mut cx, &w1).is_pending());
    assert!(Backend::poll_next(&mut sibling, &mut cx, &w2).is_pending());
    let _ = Backend::poll_close(&mut closer, &mut cx, &w1);
    assert!(woke.load(Ordering::SeqCst));
}

#[cfg(feature = "sleep")]
#[test]
fn backoff_strategy_resets_on_activity_handles_full_jitter_and_non_timer_wakeups() {
    use miju_core::backend::ext::poll_strategy::{
        BackoffConfig, BackoffStrategy, PollSnapshot, PollStrategy, Strategy,
    };

    // 1. Back off past default (80ms -> 160ms -> 320ms -> 640ms), then confirm
    // non-timer wakeups do not jump directly to max (2s) and activity resets to 80ms.
    let cfg = BackoffConfig::new(Duration::from_secs(2)).with_jitter(0.0);
    let mut strategy = BackoffStrategy::new(Duration::from_millis(80), cfg);
    let (tx, rx) = std::sync::mpsc::channel();
    struct SendWaker(std::sync::mpsc::Sender<()>);
    impl std::task::Wake for SendWaker {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }
    let waker = Waker::from(Arc::new(SendWaker(tx)));
    let mut cx = Context::from_waker(&waker);
    let idle = PollSnapshot::new();
    let active = PollSnapshot {
        consecutive_ready: 1,
        total_ready: 1,
        total_pending: 0,
        idle_for: Duration::ZERO,
    };

    // Wait for initial tick (80ms) while spamming non-timer polls: must wake well before 2s.
    assert!(strategy.poll_drive(&mut cx, &idle).is_pending());
    strategy.on_poll(&idle);
    for _ in 0..8 {
        assert!(strategy.poll_drive(&mut cx, &idle).is_pending());
        strategy.on_poll(&idle);
    }
    rx.recv_timeout(Duration::from_millis(500)).unwrap();
    // Advance two real idle ticks so the armed delay is clearly >= 640ms.
    for _ in 0..2 {
        assert!(strategy.poll_drive(&mut cx, &idle).is_ready());
        strategy.on_poll(&idle);
        rx.recv_timeout(Duration::from_secs(2)).unwrap();
    }
    // Activity resets the backed-off delay back to 80 ms instead of waiting >= 640 ms.
    let start = std::time::Instant::now();
    assert!(strategy.poll_drive(&mut cx, &active).is_pending());
    strategy.on_poll(&active);
    rx.recv_timeout(Duration::from_millis(400)).unwrap();
    assert!(start.elapsed() < Duration::from_millis(350));

    // 2. Full jitter (1.0) must not collapse permanently to zero.
    let cfg = BackoffConfig::new(Duration::from_millis(80)).with_jitter(1.0);
    let mut strategy = BackoffStrategy::new(Duration::from_millis(20), cfg);
    for _ in 0..10 {
        let _ = strategy.poll_drive(&mut cx, &idle);
        strategy.on_poll(&idle);
    }
    let mut non_zero = false;
    for _ in 0..20 {
        let start = std::time::Instant::now();
        let _ = strategy.poll_drive(&mut cx, &idle);
        let _ = rx.recv_timeout(Duration::from_millis(300));
        if start.elapsed() >= Duration::from_millis(5) {
            non_zero = true;
            break;
        }
    }
    assert!(non_zero, "with_jitter(1.0) stayed stuck at zero");

    // 3. Combining strategy without on_poll still steps backoff inside poll_drive.
    let cfg = BackoffConfig::new(Duration::from_millis(200)).with_jitter(0.0);
    let mut combined = Strategy::new().apply(BackoffStrategy::new(Duration::from_millis(25), cfg));
    let _ = combined.poll_drive(&mut cx, &idle);
    rx.recv_timeout(Duration::from_millis(500)).unwrap();
    let _ = combined.poll_drive(&mut cx, &idle);
    rx.recv_timeout(Duration::from_millis(500)).unwrap();
    let start = std::time::Instant::now();
    let _ = combined.poll_drive(&mut cx, &idle);
    rx.recv_timeout(Duration::from_millis(500)).unwrap();
    assert!(start.elapsed() >= Duration::from_millis(35));
}

#[test]
fn pipe_assist_isolates_stalling_leftover_flush_error() {
    #[derive(Clone)]
    struct LeftoverSink {
        fail_flush: Arc<AtomicBool>,
        hold_flush: Arc<AtomicBool>,
    }

    impl Sink<Task<u32>> for LeftoverSink {
        type Error = BoxDynError;

        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn start_send(self: Pin<&mut Self>, _: Task<u32>) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            if self.hold_flush.load(Ordering::SeqCst) {
                return Poll::Pending;
            }
            if self.fail_flush.swap(false, Ordering::SeqCst) {
                return Poll::Ready(Err(io::Error::other("leftover flush failed").into()));
            }
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.poll_flush(cx)
        }
    }

    let fail_flush = Arc::new(AtomicBool::new(false));
    let hold_flush = Arc::new(AtomicBool::new(false));
    let sink = LeftoverSink {
        fail_flush: fail_flush.clone(),
        hold_flush: hold_flush.clone(),
    };
    let destination: CustomBackend<
        u32,
        LeftoverSink,
        stream::Pending<Result<Option<Task<u32>>, BoxDynError>>,
        LeftoverSink,
    > = BackendBuilder::new()
        .database(sink)
        .fetcher(|_, _, _| stream::pending())
        .sink(|sink, _| sink.clone())
        .build()
        .unwrap();
    let mut pipe = MemoryStorage::<u32>::new().pipe_to(destination);
    let mut cx = Context::from_waker(noop_waker_ref());
    let worker = WorkerContext::new("assist-worker");
    // Exercise Sink::poll_flush failure on a pending producer flush, then retry cleanly.
    assert!(pipe.poll_ready_unpin(&mut cx).is_ready());
    pipe.start_send_unpin(Task::new(1_u32)).unwrap();
    hold_flush.store(true, Ordering::SeqCst);
    assert!(pipe.poll_flush_unpin(&mut cx).is_pending());
    hold_flush.store(false, Ordering::SeqCst);
    fail_flush.store(true, Ordering::SeqCst);
    assert!(matches!(
        pipe.poll_flush_unpin(&mut cx),
        Poll::Ready(Err(_))
    ));
    assert!(matches!(
        Backend::poll_close(&mut pipe, &mut cx, &worker),
        Poll::Ready(Ok(()))
    ));
}
