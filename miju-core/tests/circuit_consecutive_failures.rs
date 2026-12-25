//! The circuit breaker opens after consecutive failures, not after the lifetime total.

use futures_util::{FutureExt, StreamExt};
use miju_core::{
    backend::{TaskSink, memory::MemoryStorage},
    worker::{
        builder::WorkerBuilder,
        event::Event,
        ext::circuit_breaker::{CircuitBreaker, config::CircuitBreakerConfig},
    },
};
use std::time::Duration;

/// Runs one task per outcome through a breaker with a threshold of three and
/// returns how many ran before the circuit opened or the queue was empty.
fn finished_tasks(outcomes: &[bool]) -> usize {
    let mut backend = MemoryStorage::new();
    for succeeds in outcomes {
        backend.push(*succeeds).now_or_never().unwrap().unwrap();
    }
    let config = CircuitBreakerConfig::default()
        .failure_threshold(3)
        .recovery_timeout(Duration::from_secs(60));
    let mut events = WorkerBuilder::new("consecutive-failures")
        .backend(backend)
        .break_circuit_with(config)
        .build(|succeeds: bool| async move { succeeds.then_some(()).ok_or("expected failure") })
        .stream();
    let mut finished = 0;
    while let Some(event) = events.next().now_or_never() {
        if matches!(event.unwrap().unwrap(), Event::Success(_) | Event::Error(_)) {
            finished += 1;
        }
    }
    finished
}

#[test]
fn scattered_failures_do_not_open_the_circuit() {
    let outcomes: Vec<_> = (0..200).map(|index| index % 3 == 2).collect();
    assert_eq!(finished_tasks(&outcomes), outcomes.len());
}

#[test]
fn consecutive_failures_after_a_success_open_the_circuit() {
    let outcomes = [false, false, true, false, false, false, true];
    assert_eq!(finished_tasks(&outcomes), 6);
}
