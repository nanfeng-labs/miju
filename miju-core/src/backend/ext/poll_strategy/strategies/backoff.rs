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
    /// Unjittered current delay so jitter never compounds or absorbs at zero.
    base_delay: Duration,
    backoff_config: BackoffConfig,
    delay: Option<Delay>,
    /// True after a timer armed or fired and is waiting for the resulting poll outcome.
    awaiting_poll: bool,
    /// True when the active timer is a newly created successor that `on_poll` may reset.
    can_reset: bool,
    /// True when the current timer was armed with a delay above `default_delay`.
    backed_off: bool,
}

impl Clone for BackoffStrategy {
    fn clone(&self) -> Self {
        Self {
            default_delay: self.default_delay,
            base_delay: self.base_delay,
            backoff_config: self.backoff_config.clone(),
            delay: None,
            awaiting_poll: false,
            can_reset: false,
            backed_off: false,
        }
    }
}

impl BackoffStrategy {
    /// Create a new BackoffStrategy with the given BackoffConfig
    #[must_use]
    pub fn new(default_delay: Duration, config: BackoffConfig) -> Self {
        Self {
            default_delay,
            base_delay: default_delay,
            backoff_config: config,
            delay: None,
            awaiting_poll: false,
            can_reset: false,
            backed_off: false,
        }
    }

    fn reset_to_default(&mut self) {
        let was_backed_off = self.backed_off || self.base_delay > self.default_delay;
        self.base_delay = self.default_delay;
        self.awaiting_poll = false;
        self.can_reset = false;
        self.backed_off = false;
        if was_backed_off {
            if let Some(delay) = &mut self.delay {
                let wait = self.backoff_config.jitter(self.default_delay);
                delay.reset(wait);
            }
        }
    }
}

impl PollStrategy for BackoffStrategy {
    fn poll_drive(&mut self, cx: &mut Context<'_>, snapshot: &PollSnapshot) -> Poll<Option<()>> {
        if !snapshot.is_idle() {
            self.reset_to_default();
        }
        let default_delay = self.default_delay;
        let config = &self.backoff_config;
        let is_new = self.delay.is_none();
        let delay = self
            .delay
            .get_or_insert_with(|| Delay::new(config.jitter(self.base_delay)));
        match delay.poll_unpin(cx) {
            Poll::Pending => {
                if is_new {
                    self.backed_off = self.base_delay > default_delay;
                    self.awaiting_poll = true;
                    self.can_reset = false;
                }
                Poll::Pending
            }
            Poll::Ready(_) => {
                // Advance here too so combining strategies without on_poll still back off.
                if self.awaiting_poll {
                    self.base_delay = if snapshot.is_idle() {
                        self.backoff_config
                            .step_delay(self.default_delay, self.base_delay)
                    } else {
                        default_delay
                    };
                }
                self.backed_off = self.base_delay > default_delay;
                self.awaiting_poll = true;
                self.can_reset = true;
                let next = self.backoff_config.jitter(self.base_delay);
                let delay = self.delay.as_mut().unwrap();
                *delay = Delay::new(next);
                if delay.poll_unpin(cx).is_ready() {
                    cx.waker().wake_by_ref();
                }
                Poll::Ready(Some(()))
            }
        }
    }

    fn on_poll(&mut self, ctx: &PollSnapshot) {
        if !ctx.is_idle() {
            self.reset_to_default();
            return;
        }
        if std::mem::take(&mut self.awaiting_poll) {
            let can_reset = std::mem::take(&mut self.can_reset);
            self.base_delay = self
                .backoff_config
                .step_delay(self.default_delay, self.base_delay);
            if can_reset {
                self.backed_off = self.base_delay > self.default_delay;
                if let Some(delay) = &mut self.delay {
                    delay.reset(self.backoff_config.jitter(self.base_delay));
                }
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

    /// Advance the unjittered backoff base delay.
    fn step_delay(&self, default_delay: Duration, current_delay: Duration) -> Duration {
        let base = current_delay.max(default_delay);
        Duration::try_from_secs_f64(base.as_secs_f64() * self.multiplier)
            .map_or(self.max_delay, |next| next.min(self.max_delay))
            .min(MAX_WAIT)
    }

    /// Apply configured jitter to an unjittered base delay.
    fn jitter(&self, base_delay: Duration) -> Duration {
        let base_delay = base_delay.min(MAX_WAIT);
        if self.jitter_factor > 0.0 {
            let jitter_range = base_delay.as_secs_f64() * self.jitter_factor;
            let jitter = rand::rng().random_range(-jitter_range..=jitter_range);
            let jittered = base_delay.as_secs_f64() + jitter;
            Duration::from_secs_f64(jittered.max(0.0)).min(MAX_WAIT)
        } else {
            base_delay
        }
    }
}
