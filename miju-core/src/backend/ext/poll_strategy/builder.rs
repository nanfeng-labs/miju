use std::{
    sync::Arc,
    task::{Context, Poll},
};

#[cfg(feature = "sleep")]
use std::time::Duration;

use futures_core::Stream;

#[cfg(feature = "sleep")]
use crate::backend::ext::poll_strategy::{BackoffConfig, IntervalStrategy};
use crate::backend::ext::poll_strategy::{
    BoxedPollStrategy, PollSnapshot, PollStrategy, StreamStrategy,
};

/// A polling strategy that combines multiple strategies
///
/// Every poll drives all strategies, in the order they were added to the builder,
/// so each of them keeps waking the worker whichever one is ready or exhausted.
/// It has an event when any strategy has one, and is exhausted when all of them are.
/// Poll notifications are not forwarded to the child strategies. Clones share the
/// same strategy state.
#[derive(Clone, Default)]
pub struct Strategy {
    strategies: Arc<std::sync::Mutex<Vec<BoxedPollStrategy>>>,
}

impl Strategy {
    /// Generate a builder for combining strategies
    #[must_use]
    pub fn new() -> Self {
        Self {
            strategies: Default::default(),
        }
    }

    /// Apply a polling strategy to the builder
    /// Strategies are driven in the order they are added
    #[must_use]
    pub fn apply<S>(self, strategy: S) -> Self
    where
        S: PollStrategy + Send + Sync + 'static,
    {
        self.strategies.lock().unwrap().push(Box::new(strategy));
        self
    }

    /// Apply a stream strategy
    #[must_use]
    pub fn stream<S>(self, stream: S) -> Self
    where
        S: Stream + Unpin + Send + Sync + 'static,
    {
        self.apply(StreamStrategy::new(stream))
    }

    /// Apply an interval strategy
    #[must_use]
    #[cfg(feature = "sleep")]
    pub fn interval(self, period: Duration) -> Self {
        self.apply(IntervalStrategy::new(period))
    }

    /// Apply an interval with backoff
    #[must_use]
    #[cfg(feature = "sleep")]
    pub fn interval_with_backoff(self, period: Duration, backoff: BackoffConfig) -> Self {
        self.apply(IntervalStrategy::new(period).with_backoff(backoff))
    }
}

impl std::fmt::Debug for Strategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiStrategy")
            .field("strategies", &self.strategies.lock().unwrap().len())
            .finish()
    }
}

impl PollStrategy for Strategy {
    fn poll_drive(&mut self, cx: &mut Context<'_>, worker: &PollSnapshot) -> Poll<Option<()>> {
        // A strategy only arranges its next wakeup when it is driven, so a ready
        // or exhausted one must not keep the others from being driven.
        let (mut event, mut waiting) = (false, false);
        for strategy in self.strategies.lock().unwrap().iter_mut() {
            match strategy.poll_drive(cx, worker) {
                Poll::Ready(Some(())) => event = true,
                Poll::Ready(None) => {}
                Poll::Pending => waiting = true,
            }
        }
        if event {
            Poll::Ready(Some(()))
        } else if waiting {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }
}
