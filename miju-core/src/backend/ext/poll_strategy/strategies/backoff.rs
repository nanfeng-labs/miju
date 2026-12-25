use std::{
    task::{Context, Poll},
    time::Duration,
};

use futures_timer::Delay;
use futures_util::FutureExt;
use rand::RngExt;

use crate::backend::ext::poll_strategy::{PollSnapshot, PollStrategy};

/// The longest single wait, about 30 years. Timers cannot represent a deadline
/// that is much further away.
const MAX_WAIT: Duration = Duration::from_secs(86400 * 365 * 30);

/// A polling strategy that applies exponential backoff to an inner interval strategy
#[derive(Debug)]
pub struct BackoffStrategy {
    default_delay: Duration,
    current_delay: Duration,
    backoff_config: BackoffConfig,
    delay: Option<Delay>,
    reset_delay: bool,
}

impl Clone for BackoffStrategy {
    fn clone(&self) -> Self {
        Self {
            default_delay: self.default_delay,
            current_delay: self.current_delay,
            backoff_config: self.backoff_config.clone(),
            delay: None,
            reset_delay: false,
        }
    }
}

impl BackoffStrategy {
    /// Create a new BackoffStrategy with the given BackoffConfig
    #[must_use]
    pub fn new(default_delay: Duration, config: BackoffConfig) -> Self {
        Self {
            default_delay,
            current_delay: default_delay,
            backoff_config: config,
            delay: None,
            reset_delay: false,
        }
    }
}

impl PollStrategy for BackoffStrategy {
    fn poll_drive(&mut self, cx: &mut Context<'_>, _: &PollSnapshot) -> Poll<Option<()>> {
        self.reset_delay = false;
        let delay = self
            .delay
            .get_or_insert_with(|| Delay::new(self.current_delay));
        match delay.poll_unpin(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(_) => {
                // Keep waking even when a combining strategy does not forward on_poll.
                *delay = Delay::new(self.current_delay);
                if delay.poll_unpin(cx).is_ready() {
                    cx.waker().wake_by_ref();
                }
                self.reset_delay = true;
                Poll::Ready(Some(()))
            }
        }
    }

    fn on_poll(&mut self, ctx: &PollSnapshot) {
        self.current_delay = if ctx.is_idle() {
            self.backoff_config
                .next_delay(self.default_delay, self.current_delay, true)
        } else {
            self.default_delay
        };
        if std::mem::take(&mut self.reset_delay) {
            // Apply this poll's backoff to the successor already registered by poll_drive.
            if let Some(delay) = &mut self.delay {
                delay.reset(self.current_delay);
            }
        }
    }
}

/// Backoff configuration for strategies
#[derive(Debug, Clone)]
pub struct BackoffConfig {
    max_delay: Duration,
    multiplier: f64,
    jitter_factor: f64, // 0.0 to 1.0
}

impl Default for BackoffConfig {
    fn default() -> Self {
        Self {
            max_delay: Duration::from_secs(60),
            multiplier: 2.0,
            jitter_factor: 0.1,
        }
    }
}

impl BackoffConfig {
    /// Create a new BackoffConfig with the specified maximum delay
    #[must_use]
    pub fn new(max: Duration) -> Self {
        Self {
            max_delay: max,
            ..Default::default()
        }
    }

    /// Set the multiplier for exponential backoff
    ///
    /// When the multiplied delay is not a valid duration, for example because it
    /// is too long, negative or not a number, the maximum delay is used instead.
    #[must_use]
    pub fn with_multiplier(mut self, multiplier: f64) -> Self {
        self.multiplier = multiplier;
        self
    }

    /// Set the jitter factor (0.0 to 1.0) for randomizing delays
    #[must_use]
    pub fn with_jitter(mut self, jitter_factor: f64) -> Self {
        self.jitter_factor = jitter_factor.clamp(0.0, 1.0);
        self
    }

    /// Calculate the next delay with backoff and jitter
    fn next_delay(&self, default_delay: Duration, current_delay: Duration, idle: bool) -> Duration {
        let base_delay = if idle {
            Duration::try_from_secs_f64(current_delay.as_secs_f64() * self.multiplier)
                .map_or(self.max_delay, |next| next.min(self.max_delay))
        } else {
            default_delay
        }
        .min(MAX_WAIT);

        if self.jitter_factor > 0.0 {
            let jitter_range = base_delay.as_secs_f64() * self.jitter_factor;
            let jitter = rand::rng().random_range(-jitter_range..=jitter_range);
            let jittered = base_delay.as_secs_f64() + jitter;
            Duration::from_secs_f64(jittered.max(0.0))
        } else {
            base_delay
        }
    }
}
