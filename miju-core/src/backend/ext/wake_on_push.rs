use std::{
    pin::Pin,
    task::{Context, Poll, Waker},
};

use futures_sink::Sink;
use futures_util::SinkExt;

use crate::{
    backend::{turn::with_error, *},
    task::Task,
    worker::context::WorkerContext,
};

/// A backend wrapper that wakes the worker when a task is pushed.
///
/// `WakeOnPush` stores the most recent worker waker received through
/// [`Backend::poll_next`] and wakes it whenever a task is successfully sent
/// through the backend's [`Sink`] implementation.
///
/// This is useful for backends where pushing a task should immediately cause
/// a worker that is waiting for work to poll the backend again.
///
/// # Clones and notification timing
///
/// The stored waker belongs to each instance, and cloning copies the waker held
/// at that moment. A clone made before the worker first polls holds no waker,
/// so pushes through it do not wake the worker; a clone also does not follow
/// later waker changes recorded by the instance the worker polls. In the common
/// setup where producers keep clones taken before the worker is built, their
/// pushes rely on the wrapped backend's own notification.
///
/// The wake fires when the wrapped sink accepts the task in `start_send`, and
/// again when the flush of that task ends, because some sinks, such as that of a
/// [`Shared`](crate::backend::ext::shared::Shared) handle, make it visible only
/// then. For a sink that makes tasks visible even later, the worker can poll
/// before the task is visible and wait again without a further wake. A backend
/// that must reliably wake waiting workers should notify them from its own
/// source once a task becomes visible.
///
/// # Examples
///
/// ```rust
/// # use miju_core::backend::{dequeue::VecDequeBackend, ext::BackendExt};
/// # let backend = VecDequeBackend::<u32>::new();
/// let backend = backend.wake_on_push();
/// ```
#[derive(Debug, Clone)]
pub struct WakeOnPush<B> {
    pub(super) backend: B,
    pub(super) waker: Option<Waker>,
    /// Tasks were sent since the last flush.
    unflushed: bool,
}

impl<B> WakeOnPush<B> {
    /// Creates a new `WakeOnPush` wrapper around the given backend.
    ///
    /// The worker waker is captured when [`Backend::poll_next`] is first
    /// called.
    pub fn new(backend: B) -> Self {
        Self {
            backend,
            waker: None,
            unflushed: false,
        }
    }

    fn wake(&self) {
        if let Some(waker) = &self.waker {
            waker.wake_by_ref();
        }
    }

    fn flushed<R>(&mut self, result: Poll<R>) -> Poll<R> {
        if result.is_ready() && std::mem::take(&mut self.unflushed) {
            self.wake();
        }
        result
    }
}

impl<B> Backend for WakeOnPush<B>
where
    B: Backend,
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
        if self.waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
            self.waker = Some(cx.waker().clone());
        }
        self.backend.poll_next(cx, worker)
    }

    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        self.backend.poll_close(cx, worker)
    }
}

impl<B, T, Err> Sink<T> for WakeOnPush<B>
where
    B: Sink<T, Error = Err> + Unpin,
{
    type Error = Err;
    /// Sends a task to the backend and wakes the worker if the task was
    /// pushed successfully.
    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        let this = self.get_mut();
        this.backend.start_send_unpin(item)?;
        this.unflushed = true;
        with_error(|| this.wake());
        Ok(())
    }
    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().backend.poll_ready_unpin(cx)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        let result = this.backend.poll_flush_unpin(cx);
        with_error(|| this.flushed(result))
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        let result = this.backend.poll_close_unpin(cx);
        with_error(|| this.flushed(result))
    }
}

delegate_config!(WakeOnPush<B>, backend);

delegate_codec!(WakeOnPush<B>, backend);

delegate_deref!(WakeOnPush<B>, backend);

delegate_expose!(
    impl<B> for WakeOnPush<B>
    where {
        B: Send + Sync,
    }
    => backend
);
