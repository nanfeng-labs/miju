use core::fmt;
use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
};

use crate::backend::ext::poll_strategy::{PollSnapshot, PollStrategy};
type Factory<F> = Arc<Mutex<dyn Fn(&PollSnapshot) -> F + Send + 'static>>;

/// A polling strategy that uses a future factory to create futures for polling
///
/// Each completed future wakes the worker. The next future is created and
/// polled as soon as the previous one completes, from the snapshot passed to
/// that poll, so the worker keeps being woken while the backend stays empty.
#[derive(Clone)]
pub struct FutureStrategy<F> {
    future_factory: Factory<F>,
    current: Option<Pin<Box<F>>>,
}

impl<F> fmt::Debug for FutureStrategy<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FutureStrategy")
            .field("future_factory", &"FnMut(WorkerContext, usize) -> F")
            .finish()
    }
}

impl<F> FutureStrategy<F>
where
    F: Future<Output = ()> + Send + 'static,
{
    /// Create a new FutureStrategy from a future factory
    pub fn new<Factory>(factory: Factory) -> Self
    where
        Factory: Fn(&PollSnapshot) -> F + Send + 'static,
    {
        Self {
            future_factory: Arc::new(Mutex::new(factory)),
            current: None,
        }
    }
}

impl<F> FutureStrategy<F>
where
    F: Future<Output = ()>,
{
    fn poll_future(&mut self, cx: &mut Context<'_>, snapshot: &PollSnapshot) -> Poll<()> {
        if self.current.is_none() {
            let Ok(factory) = (self.future_factory).try_lock() else {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            };
            let fut = (factory)(snapshot);
            self.current = Some(Box::pin(fut));
        }

        let fut = self.current.as_mut().unwrap();
        let poll = fut.as_mut().poll(cx);
        if poll.is_ready() {
            self.current = None;
        }
        poll
    }
}

impl<F> PollStrategy for FutureStrategy<F>
where
    F: Future<Output = ()> + Send + Sync + 'static,
{
    fn poll_drive(&mut self, cx: &mut Context<'_>, snapshot: &PollSnapshot) -> Poll<Option<()>> {
        ready!(self.poll_future(cx, snapshot));
        // PollWith does not drive again after Ready, so start the next future now.
        if self.poll_future(cx, snapshot).is_ready() {
            cx.waker().wake_by_ref();
        }
        Poll::Ready(Some(()))
    }
}
