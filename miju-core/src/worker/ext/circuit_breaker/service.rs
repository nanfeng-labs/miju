use std::future::Future;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::RwLock;
use std::task::{Context, Poll};
use std::time::Instant;

use futures_timer::Delay;
use tower_layer::Layer;
use tower_service::Service;

use crate::error::BoxDynError;
use crate::worker::ext::circuit_breaker::CircuitBreakerConfig;
use crate::worker::lifecycle::TaskLifecycleError;

#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum CircuitState {
    Closed,   // Normal operation
    Open,     // Circuit is open, rejecting requests
    HalfOpen, // Testing if service has recovered
}

#[derive(Debug, Clone)]
pub struct CircuitBreakerStats {
    pub failure_count: u32,
    pub success_count: u32,
    pub state: CircuitState,
    pub last_failure_time: Option<Instant>,
    pub half_open_calls: u32,
}

impl Default for CircuitBreakerStats {
    fn default() -> Self {
        Self {
            failure_count: 0,
            success_count: 0,
            state: CircuitState::Closed,
            last_failure_time: None,
            half_open_calls: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CircuitBreakerLayer {
    config: CircuitBreakerConfig,
}

impl CircuitBreakerLayer {
    pub fn new(config: CircuitBreakerConfig) -> Self {
        Self { config }
    }
}

impl<S> Layer<S> for CircuitBreakerLayer {
    type Service = CircuitBreakerService<S>;

    fn layer(&self, service: S) -> Self::Service {
        CircuitBreakerService::new(service, self.config.clone())
    }
}

#[derive(Debug, Default)]
struct SharedState {
    stats: CircuitBreakerStats,
    // Exhausted probe batches cool down without altering real failure history.
    exhausted_since: Option<Instant>,
}

#[derive(Debug)]
/// Retains the circuit's admission until dispatch and admits the call it was ready
/// for, even if a peer has opened the shared circuit since; the call still updates
/// the shared recovery state. The inner service can still withdraw its readiness,
/// for example when the worker is paused, which gives up the admission. A call made
/// without readiness is rejected while the circuit is open.
pub struct CircuitBreakerService<S> {
    inner: S,
    config: CircuitBreakerConfig,
    stats: Arc<RwLock<SharedState>>,
    recovery_delay: Option<Delay>,
    inner_ready: bool,
}

impl<S: Clone> Clone for CircuitBreakerService<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            config: self.config.clone(),
            stats: self.stats.clone(),
            // Each service clone can wait with a different waker.
            recovery_delay: None,
            inner_ready: false,
        }
    }
}

// The private timer is only accessed through &mut self and is not shared by clones.
// Shared access retains the existing lock-protected statistics and inner-service bounds.
impl<S: UnwindSafe> UnwindSafe for CircuitBreakerService<S> {}
impl<S: RefUnwindSafe> RefUnwindSafe for CircuitBreakerService<S> {}

impl<S> CircuitBreakerService<S> {
    pub fn new(service: S, config: CircuitBreakerConfig) -> Self {
        Self {
            inner: service,
            config,
            stats: Arc::new(RwLock::new(SharedState::default())),
            recovery_delay: None,
            inner_ready: false,
        }
    }

    /// Return a consistent snapshot, waiting for concurrent statistics updates.
    ///
    /// # Panics
    /// Panics if the statistics lock is poisoned.
    pub fn get_stats(&self) -> CircuitBreakerStats {
        self.stats.read().unwrap().stats.clone()
    }

    fn should_allow_request(&self) -> bool {
        let Ok(mut shared) = self.stats.write() else {
            return false; // If poisoned, reject request
        };

        let SharedState {
            stats,
            exhausted_since,
        } = &mut *shared;

        match stats.state {
            CircuitState::Closed => true,
            CircuitState::Open => {
                if let Some(last_failure) = stats.last_failure_time {
                    if last_failure.elapsed() >= self.config.recovery_timeout {
                        stats.state = CircuitState::HalfOpen;
                        *exhausted_since = None;
                        stats.half_open_calls = 0;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            CircuitState::HalfOpen => {
                if stats.half_open_calls < self.config.half_open_max_calls {
                    stats.half_open_calls = stats.half_open_calls.saturating_add(1);
                    true
                } else if exhausted_since.get_or_insert_with(Instant::now).elapsed()
                    >= self.config.recovery_timeout
                {
                    stats.half_open_calls = 0;
                    *exhausted_since = None;
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Record a successful request
    pub fn record_success(&self) {
        let Ok(mut shared) = self.stats.write() else {
            return; // If poisoned, skip recording
        };
        let SharedState {
            stats,
            exhausted_since,
        } = &mut *shared;
        stats.success_count = stats.success_count.saturating_add(1);

        if stats.state == CircuitState::Closed {
            stats.failure_count = 0;
        }
        if stats.state == CircuitState::HalfOpen {
            let total_calls = stats.success_count.saturating_add(stats.failure_count);
            let success_rate = stats.success_count as f32 / total_calls as f32;

            if success_rate >= self.config.success_threshold {
                *exhausted_since = None;
                stats.state = CircuitState::Closed;
                stats.failure_count = 0;
                stats.success_count = 0;
                stats.half_open_calls = 0;
            }
        }
    }

    /// Record a failure and potentially open the circuit
    pub fn record_failure(&self) {
        let Ok(mut shared) = self.stats.write() else {
            return; // If poisoned, skip recording
        };

        let SharedState {
            stats,
            exhausted_since,
        } = &mut *shared;
        *exhausted_since = None;
        stats.failure_count = stats.failure_count.saturating_add(1);
        stats.last_failure_time = Some(Instant::now());

        match stats.state {
            CircuitState::Closed => {
                if stats.failure_count >= self.config.failure_threshold {
                    stats.state = CircuitState::Open;
                }
            }
            CircuitState::HalfOpen => {
                stats.state = CircuitState::Open;
                stats.half_open_calls = 0;
            }
            CircuitState::Open => {}
        }
    }

    fn can_make_request(&mut self, cx: &mut Context<'_>) -> bool {
        // Closed circuits do not need to mutate the shared recovery state. Keep
        // readiness polling on the read side so stats readers can proceed.
        if let Ok(shared) = self.stats.read() {
            if shared.stats.state == CircuitState::Closed {
                return true;
            }
        }

        let Ok(mut shared) = self.stats.write() else {
            return false; // If poisoned, reject request
        };
        let SharedState {
            stats,
            exhausted_since,
        } = &mut *shared;
        let since = match stats.state {
            CircuitState::Closed => return true,
            CircuitState::Open => stats.last_failure_time,
            CircuitState::HalfOpen => {
                if stats.half_open_calls < self.config.half_open_max_calls {
                    return true;
                }
                Some(*exhausted_since.get_or_insert_with(Instant::now))
            }
        };
        let Some(since) = since else {
            return false;
        };
        let elapsed = since.elapsed();
        if elapsed >= self.config.recovery_timeout {
            return true;
        }
        let remaining = self.config.recovery_timeout - elapsed;
        // Registering a waker can reenter the service through user callbacks.
        drop(shared);
        if let Some(delay) = &mut self.recovery_delay {
            delay.reset(remaining);
        }
        let delay = self
            .recovery_delay
            .get_or_insert_with(|| Delay::new(remaining));
        if Pin::new(delay).poll(cx).is_ready() {
            cx.waker().wake_by_ref();
        }
        false
    }
}

#[derive(Debug)]
pub(super) enum CircuitBreakerError {
    CircuitOpen,
}

impl std::fmt::Display for CircuitBreakerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CircuitOpen => write!(f, "Circuit breaker is open"),
        }
    }
}

impl std::error::Error for CircuitBreakerError {}

impl<S, Request> Service<Request> for CircuitBreakerService<S>
where
    S: Service<Request>,
    S::Future: Send + 'static,
    S::Error: Send + Sync + 'static + Into<BoxDynError>,
    Request: Send + 'static,
{
    type Response = S::Response;
    type Error = BoxDynError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // Check if circuit allows requests, unless it already admitted the next one
        if !self.inner_ready && !self.can_make_request(cx) {
            return Poll::Pending;
        }

        self.recovery_delay = None;
        // Check inner service readiness
        let readiness = self.inner.poll_ready(cx).map_err(|e| e.into());
        self.inner_ready = matches!(readiness, Poll::Ready(Ok(())));
        readiness
    }

    fn call(&mut self, req: Request) -> Self::Future {
        // A worker takes a task from its queue only after readiness, so rejecting the
        // call here would fail a task that never ran.
        let admitted = std::mem::take(&mut self.inner_ready);
        // Evaluate the policy first so its state transitions and probe counts still apply.
        if !self.should_allow_request() && !admitted {
            return Box::pin(
                async move { Err(BoxDynError::from(CircuitBreakerError::CircuitOpen)) },
            );
        }

        let future = self.inner.call(req);
        let stats = self.stats.clone();
        let failure_threshold = self.config.failure_threshold;
        let success_threshold = self.config.success_threshold;

        Box::pin(async move {
            match crate::contain::Contained::new(future).await {
                Ok(response) => {
                    // Record success
                    if let Ok(mut shared) = stats.write() {
                        let SharedState {
                            stats: s,
                            exhausted_since,
                        } = &mut *shared;
                        s.success_count = s.success_count.saturating_add(1);
                        if s.state == CircuitState::Closed {
                            s.failure_count = 0;
                        }
                        if s.state == CircuitState::HalfOpen {
                            let total_calls = s.success_count.saturating_add(s.failure_count);
                            let success_rate = s.success_count as f32 / total_calls as f32;

                            if success_rate >= success_threshold {
                                *exhausted_since = None;
                                s.state = CircuitState::Closed;
                                s.failure_count = 0;
                                s.success_count = 0;
                                s.half_open_calls = 0;
                            }
                        }
                    }
                    Ok(response)
                }
                Err(e) => {
                    let e = e.into();
                    // A rejected duplicate never ran, so it says nothing about the
                    // service. Return the probe it may have used.
                    if TaskLifecycleError::is_duplicate(&e) {
                        if let Ok(mut shared) = stats.write() {
                            let calls = &mut shared.stats.half_open_calls;
                            *calls = calls.saturating_sub(1);
                        }
                        return Err(e);
                    }
                    // Record failure
                    if let Ok(mut shared) = stats.write() {
                        let SharedState {
                            stats: s,
                            exhausted_since,
                        } = &mut *shared;
                        *exhausted_since = None;
                        s.failure_count = s.failure_count.saturating_add(1);
                        s.last_failure_time = Some(Instant::now());

                        match s.state {
                            CircuitState::Closed => {
                                if s.failure_count >= failure_threshold {
                                    s.state = CircuitState::Open;
                                }
                            }
                            CircuitState::HalfOpen => {
                                s.state = CircuitState::Open;
                                s.half_open_calls = 0;
                            }
                            CircuitState::Open => {}
                        }
                    }
                    Err(e)
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    #[derive(Clone)]
    struct MockService {
        should_fail: bool,
    }

    impl Service<()> for MockService {
        type Response = String;
        type Error = &'static str;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: ()) -> Self::Future {
            let should_fail = self.should_fail;
            Box::pin(async move {
                if should_fail {
                    Err("Service error")
                } else {
                    Ok("success".to_owned())
                }
            })
        }
    }

    #[test]
    fn test_circuit_breaker_config() {
        let config = CircuitBreakerConfig::default()
            .failure_threshold(10)
            .recovery_timeout(Duration::from_secs(30))
            .success_threshold(0.8)
            .half_open_max_calls(5);

        assert_eq!(config.failure_threshold, 10);
        assert_eq!(config.recovery_timeout, Duration::from_secs(30));
        assert_eq!(config.success_threshold, 0.8);
        assert_eq!(config.half_open_max_calls, 5);
    }

    #[test]
    fn test_circuit_states() {
        let config = CircuitBreakerConfig::default();
        let service = MockService { should_fail: false };
        let circuit_service = CircuitBreakerService::new(service, config);

        let stats = circuit_service.get_stats();
        assert_eq!(stats.state, CircuitState::Closed);
        assert_eq!(stats.failure_count, 0);
        assert_eq!(stats.success_count, 0);
    }
}
