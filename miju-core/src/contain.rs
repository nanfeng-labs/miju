//! Containment of destructor panics for futures that are dropped together.

use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    task::{Context, Poll},
};

/// A future whose destructor may panic without harm to its neighbours.
///
/// `FuturesUnordered` drops all its futures together, and a panic in one would
/// leak the others with everything they hold.
#[pin_project::pin_project(PinnedDrop)]
pub(crate) struct Contained<F>(#[pin] Option<F>);

impl<F> Contained<F> {
    pub(crate) fn new(future: F) -> Self {
        Self(Some(future))
    }

    pub(crate) fn get_ref(&self) -> Option<&F> {
        self.0.as_ref()
    }

    pub(crate) fn get_mut(&mut self) -> Option<&mut F>
    where
        F: Unpin,
    {
        self.0.as_mut()
    }
}

/// Drops `value`, catching any panic from its destructor so a caller's finished
/// result or sibling destructors are never lost.
pub(crate) fn drop_contained<T>(value: T) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
        error!("the destructor of a value panicked");
        if let Err(nested) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            // Dropping this one could panic again, so leak it.
            let _leaked = std::mem::ManuallyDrop::new(nested);
        }
    }
}

#[pin_project::pinned_drop]
impl<F> PinnedDrop for Contained<F> {
    fn drop(self: Pin<&mut Self>) {
        let mut future = self.project().0;
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| future.set(None))) {
            error!("the destructor of a future panicked");
            if let Err(nested) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                // Dropping this one could panic again, so leak it.
                let _leaked = std::mem::ManuallyDrop::new(nested);
            }
        }
    }
}

impl<F: Future> Future for Contained<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let future = self.project().0.as_pin_mut();
        future.expect("dropped only with the wrapper").poll(cx)
    }
}
