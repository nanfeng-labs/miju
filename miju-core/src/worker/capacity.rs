//! Task capacity shared between workers.
//!
//! Give several workers the same [`SharedCapacity`] to bound how many tasks
//! they run together, for example across queues that call one rate-limited
//! service.
use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A number of task slots that several workers share.
///
/// Pass it to each worker with
/// [`WorkerBuilder::share_capacity`](crate::worker::builder::WorkerBuilder::share_capacity).
/// A worker takes one slot before it fetches a task and keeps it with that
/// task's service future, the future the worker polls for the task's result.
/// The slot returns when that future completes or is dropped, so the workers
/// together hold at most `slots` task futures.
///
/// A worker takes a slot only once its own middleware is ready, and gives it
/// back at once when its backend has no task. A worker that is idle, paused,
/// or saturated by its own limits therefore holds no slot, and it never takes
/// a task from its queue while it waits for one. A durable backend can still
/// be fetching when it reports no task; tasks that such a fetch returns wait
/// until the worker gets a slot again.
///
/// The slot follows that future, not work the future hands off. Middleware
/// that drops the future early returns the slot early. For example, a timeout
/// outside `parallelize` drops the future that waits for the spawned handler:
/// the slot returns while the handler keeps running on the executor, so more
/// handlers than slots can run. Dropping or cancelling a worker drops its
/// in-flight futures and returns their slots in the same way, even if their
/// spawned handlers continue. To bound the handlers themselves, keep them
/// inside the future the worker holds rather than detaching them.
///
/// Clones share the same slots.
///
/// Use this rather than one tower limiter (for example a
/// `GlobalConcurrencyLimitLayer`) applied to several workers: readiness that
/// middleware reserves stays reserved while a worker waits for its next task,
/// which can starve the other workers.
#[derive(Clone)]
pub struct SharedCapacity {
    slots: Arc<Semaphore>,
}

impl SharedCapacity {
    /// Creates capacity with the given number of slots.
    ///
    /// With zero slots, no worker that shares it runs a task.
    ///
    /// # Panics
    ///
    /// Panics if `slots` exceeds `usize::MAX >> 3`.
    #[must_use]
    pub fn new(slots: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(slots)),
        }
    }

    /// Returns how many slots no worker holds right now.
    #[must_use]
    pub fn available(&self) -> usize {
        self.slots.available_permits()
    }
}

impl fmt::Debug for SharedCapacity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedCapacity")
            .field("available", &self.available())
            .finish()
    }
}

/// A slot taken from [`SharedCapacity`], returned when dropped.
pub(crate) type Slot = OwnedSemaphorePermit;

// `Sync` keeps worker streams `Sync`, as they are without shared capacity.
type Waiting = Pin<Box<dyn Future<Output = Slot> + Send + Sync>>;

/// One worker's use of a [`SharedCapacity`].
pub(crate) struct CapacitySlot {
    capacity: SharedCapacity,
    // The semaphore hands a released slot to a queued waiter even if nobody
    // polls it again, so this is dropped whenever the worker stops waiting.
    waiting: Option<Waiting>,
    slot: Option<Slot>,
}

impl CapacitySlot {
    pub(crate) const fn new(capacity: SharedCapacity) -> Self {
        Self {
            capacity,
            waiting: None,
            slot: None,
        }
    }

    /// Takes a slot unless one is already held.
    pub(crate) fn poll_take(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.slot.is_some() {
            return Poll::Ready(());
        }
        if self.waiting.is_none() {
            if let Ok(slot) = self.capacity.slots.clone().try_acquire_owned() {
                self.slot = Some(slot);
                return Poll::Ready(());
            }
        }
        let slots = &self.capacity.slots;
        let waiting = self.waiting.get_or_insert_with(|| {
            let slots = slots.clone();
            Box::pin(async move {
                slots
                    .acquire_owned()
                    .await
                    .expect("SharedCapacity never closes its semaphore")
            })
        });
        let slot = ready!(waiting.as_mut().poll(cx));
        self.waiting = None;
        self.slot = Some(slot);
        Poll::Ready(())
    }

    /// Moves the held slot out, to be kept by the task it was taken for.
    pub(crate) fn take(&mut self) -> Option<Slot> {
        self.slot.take()
    }

    /// Returns the held slot, if any.
    pub(crate) fn release(&mut self) {
        self.slot = None;
    }

    /// Leaves the wait queue without taking a slot.
    pub(crate) fn stop_waiting(&mut self) {
        self.waiting = None;
    }
}
