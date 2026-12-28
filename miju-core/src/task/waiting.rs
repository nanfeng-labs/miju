//! Counts the tasks of a pipe that wait in memory.

use std::{
    panic::RefUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use futures_util::task::AtomicWaker;

/// The tasks that one pipe moved into its destination and that still wait.
#[derive(Debug, Default)]
pub(crate) struct Waiting {
    count: AtomicUsize,
    /// A place was left, also one that an earlier count of the same pipe gave out.
    left: Arc<AtomicBool>,
    /// Wakes the pipe while it waits for the count to fall.
    pipe: AtomicWaker,
}

// A waker that panics leaves the count right. At worst the pipe is not woken again.
impl RefUnwindSafe for Waiting {}

impl Waiting {
    /// Counts from zero, without the tasks that wait now.
    pub(crate) fn restarted(&self) -> Self {
        Self {
            left: self.left.clone(),
            ..Self::default()
        }
    }

    /// Whether a place was left since the last call.
    pub(crate) fn place_was_left(&self) -> bool {
        self.left.swap(false, Ordering::Relaxed)
    }

    /// Counts one more task until its place is left.
    pub(crate) fn enter(self: &Arc<Self>) -> Place {
        self.count.fetch_add(1, Ordering::Relaxed);
        Place(Arc::new(Seat {
            waiting: self.clone(),
            left: AtomicBool::new(false),
        }))
    }

    /// Waits until fewer than `limit` tasks wait.
    pub(crate) fn poll_below(&self, limit: usize, cx: &Context<'_>) -> Poll<()> {
        if self.count.load(Ordering::Acquire) < limit {
            return Poll::Ready(());
        }
        self.pipe.register(cx.waker());
        // A place may have been left before the waker was registered.
        if self.count.load(Ordering::Acquire) < limit {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// The place of a task among the [`Waiting`] ones, which copies of the task share.
///
/// It is left when a worker takes the task, or else when the last copy is dropped,
/// for example because a database has stored the task.
#[derive(Clone, Debug)]
pub(crate) struct Place(Arc<Seat>);

impl Place {
    pub(crate) fn leave(&self) {
        self.0.leave();
    }
}

#[derive(Debug)]
struct Seat {
    waiting: Arc<Waiting>,
    left: AtomicBool,
}

impl Seat {
    fn leave(&self) {
        if !self.left.swap(true, Ordering::Relaxed) {
            self.waiting.left.store(true, Ordering::Relaxed);
            self.waiting.count.fetch_sub(1, Ordering::Release);
            self.waiting.pipe.wake();
        }
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        self.leave();
    }
}
