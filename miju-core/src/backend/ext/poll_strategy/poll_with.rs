//! A backend wrapper that drives a polling strategy and records poll statistics.
//!
//! Each `poll_next` drives the strategy, then polls the backend regardless of
//! whether the strategy returns `Pending`, a wakeup, or exhaustion. Strategies
//! provide wakeups; they do not gate calls to the backend. Every ready result,
//! including an error or exhaustion, counts as ready in the polling metrics.
use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_sink::Sink;
use futures_util::SinkExt;

use crate::{
    backend::{
        ext::poll_strategy::{PollMetrics, PollStrategy},
        *,
    },
    task::Task,
    worker::context::WorkerContext,
};

/// A backend that uses a polling strategy to wake the worker.
#[derive(Debug, Clone)]
pub struct PollWith<B, S> {
    backend: B,
    strategy: S,
    poll_metrics: PollMetrics,
}

impl<B, S> PollWith<B, S> {
    /// Create a new `PollWith` wrapping the given backend and strategy.
    pub fn new(backend: B, strategy: S) -> Self {
        Self {
            backend,
            strategy,
            poll_metrics: PollMetrics::default(),
        }
    }
}

impl<B, S> Backend for PollWith<B, S>
where
    B: Backend,
    S: PollStrategy,
{
    type Task = B::Task;
    type Error = B::Error;

    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        self.backend.poll_ready(cx, worker)
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        let snapshot = self.poll_metrics.snapshot();

        if self.strategy.poll_drive(cx, &snapshot) == Poll::Ready(Some(())) {
            // The backend may be busy with a fetch that started before this event.
            worker.request_poll();
        }

        match self.backend.poll_next(cx, worker) {
            Poll::Ready(task) => {
                self.poll_metrics.on_ready();
                self.strategy.on_poll(&self.poll_metrics.snapshot());
                Poll::Ready(task)
            }

            Poll::Pending => {
                self.poll_metrics.on_pending();
                self.strategy.on_poll(&self.poll_metrics.snapshot());
                Poll::Pending
            }
        }
    }
    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        self.backend.poll_close(cx, worker)
    }
}

delegate_sink!(PollWith<B, S>, backend);

delegate_codec!(PollWith<B, S>, backend);

delegate_deref!(PollWith<B, S>, backend);

delegate_config!(PollWith<B, S>, backend);

delegate_expose!(
    impl<B, S> for PollWith<B, S>
    where {
        B: Send + Sync,
        S: PollStrategy + Send + Sync,
        B::Task: Send
    }
    => backend
);

#[cfg(all(test, feature = "sleep"))]
mod tests {
    use std::{
        sync::{Arc, mpsc},
        task::{Context, Poll, Wake, Waker},
        time::Duration,
    };

    use futures_channel::mpsc::unbounded;
    use futures_util::{SinkExt, StreamExt, stream};

    use crate::{
        backend::{
            Backend,
            ext::poll_strategy::{
                FutureStrategy, IntervalStrategy, PollStrategy, PollWith, Strategy, StreamStrategy,
            },
            memory::MemoryStorage,
        },
        task::Task,
        timer::sleep,
        worker::context::WorkerContext,
    };

    struct Notify(mpsc::Sender<()>);

    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    fn assert_idle_backend_keeps_waking(strategy: impl PollStrategy) {
        let mut backend = PollWith::new(MemoryStorage::<u32>::new(), strategy);
        let worker = WorkerContext::new("idle-polling");
        let (tx, rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(Notify(tx)));
        let mut cx = Context::from_waker(&waker);
        assert!(backend.poll_ready(&mut cx, &worker).is_ready());

        for tick in 1..=3 {
            assert!(backend.poll_next(&mut cx, &worker).is_pending());
            assert!(
                rx.recv_timeout(Duration::from_secs(2)).is_ok(),
                "idle backend did not receive wake {tick}"
            );
        }

        assert!(backend.poll_ready_unpin(&mut cx).is_ready());
        backend.start_send_unpin(Task::new(42)).unwrap();
        let Poll::Ready(Some(Ok(task))) = backend.poll_next(&mut cx, &worker) else {
            panic!("queued task was not returned");
        };
        assert_eq!(task.args, 42);
    }

    #[test]
    fn interval_keeps_waking_an_idle_backend() {
        let interval = Duration::from_millis(10);
        assert_idle_backend_keeps_waking(IntervalStrategy::new(interval));
    }

    #[test]
    fn zero_interval_keeps_waking_an_idle_backend() {
        assert_idle_backend_keeps_waking(IntervalStrategy::new(Duration::ZERO));
    }

    #[test]
    fn future_keeps_waking_an_idle_backend() {
        let interval = Duration::from_millis(10);
        assert_idle_backend_keeps_waking(FutureStrategy::new(move |_| sleep(interval)));
    }

    #[test]
    fn combined_future_keeps_waking_an_idle_backend() {
        let interval = Duration::from_millis(10);
        let strategy = FutureStrategy::new(move |_| sleep(interval));
        assert_idle_backend_keeps_waking(Strategy::new().apply(strategy));
    }

    #[test]
    fn interval_keeps_waking_after_a_combined_stream_ends() {
        let strategy = Strategy::new()
            .stream(stream::empty::<()>())
            .interval(Duration::from_millis(10));
        assert_idle_backend_keeps_waking(strategy);
    }

    #[test]
    fn interval_starts_when_a_combined_stream_is_ready_first() {
        // One notification is queued before the first poll and none follows it.
        let notifications = stream::iter([()]).chain(stream::pending());
        let strategy = Strategy::new()
            .stream(notifications)
            .interval(Duration::from_millis(10));
        assert_idle_backend_keeps_waking(strategy);
    }

    #[test]
    fn combined_strategy_keeps_waking_every_clone() {
        let interval = Strategy::new().interval(Duration::from_millis(10));
        let dropped = interval.clone();
        let mut first = PollWith::new(MemoryStorage::<u32>::new(), interval.clone());
        let mut second = PollWith::new(MemoryStorage::<u32>::new(), interval);
        let worker = WorkerContext::new("cloned-polling");
        let (first_tx, first_rx) = mpsc::channel();
        let (second_tx, second_rx) = mpsc::channel();
        let first_waker = Waker::from(Arc::new(Notify(first_tx)));
        let second_waker = Waker::from(Arc::new(Notify(second_tx)));
        drop(dropped);

        for tick in 1..=3 {
            let mut cx = Context::from_waker(&first_waker);
            assert!(first.poll_next(&mut cx, &worker).is_pending());
            let mut cx = Context::from_waker(&second_waker);
            assert!(second.poll_next(&mut cx, &worker).is_pending());
            for (name, wakes) in [("first", &first_rx), ("second", &second_rx)] {
                assert!(
                    wakes.recv_timeout(Duration::from_secs(2)).is_ok(),
                    "{name} did not receive wake {tick}"
                );
            }
        }
    }

    #[test]
    fn dropping_a_combined_strategy_clone_releases_its_waker() {
        let mut strategy = Strategy::new().interval(Duration::from_secs(3600));
        let mut clone = strategy.clone();
        let notify = Arc::new(Notify(mpsc::channel().0));
        let waker = Waker::from(notify.clone());
        let mut cx = Context::from_waker(&waker);
        let snapshot = Default::default();
        assert!(clone.poll_drive(&mut cx, &snapshot).is_pending());
        assert!(strategy.poll_drive(&mut cx, &snapshot).is_pending());
        // Held here, by `waker`, and once for each clone.
        assert_eq!(Arc::strong_count(&notify), 4);
        drop(clone);
        assert_eq!(Arc::strong_count(&notify), 3);
    }

    #[test]
    fn ready_future_keeps_waking_an_idle_backend() {
        assert_idle_backend_keeps_waking(FutureStrategy::new(|_| std::future::ready(())));
    }

    #[test]
    fn always_ready_stream_keeps_waking_without_draining_it() {
        assert_idle_backend_keeps_waking(StreamStrategy::new(stream::repeat(())));
    }

    #[test]
    fn stream_keeps_waking_after_notifications_find_no_task() {
        let (notify, notifications) = unbounded();
        let strategy = StreamStrategy::new(notifications);
        let mut backend = PollWith::new(MemoryStorage::<u32>::new(), strategy);
        let worker = WorkerContext::new("stream-polling");
        let (tx, rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(Notify(tx)));
        let mut cx = Context::from_waker(&waker);
        assert!(backend.poll_ready(&mut cx, &worker).is_ready());
        assert!(backend.poll_next(&mut cx, &worker).is_pending());

        // Each announced task was claimed elsewhere before this worker polled.
        for notification in 1..=3 {
            notify.unbounded_send(()).unwrap();
            assert!(
                rx.recv_timeout(Duration::from_secs(2)).is_ok(),
                "notification {notification} did not wake the worker"
            );
            assert!(backend.poll_next(&mut cx, &worker).is_pending());
        }
    }

    #[test]
    fn queued_notifications_keep_the_stream_registered() {
        let (notify, notifications) = unbounded();
        let strategy = StreamStrategy::new(notifications);
        let mut backend = PollWith::new(MemoryStorage::<u32>::new(), strategy);
        let worker = WorkerContext::new("queued-notifications");
        let (tx, rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(Notify(tx)));
        let mut cx = Context::from_waker(&waker);
        assert!(backend.poll_ready(&mut cx, &worker).is_ready());
        for _ in 0..3 {
            notify.unbounded_send(()).unwrap();
        }

        // Poll whenever woken, as a worker does, until the burst is consumed.
        assert!(backend.poll_next(&mut cx, &worker).is_pending());
        while rx.recv_timeout(Duration::from_millis(100)).is_ok() {
            assert!(backend.poll_next(&mut cx, &worker).is_pending());
        }

        notify.unbounded_send(()).unwrap();
        assert!(
            rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            "a notification after the burst did not wake the worker"
        );
    }
}
