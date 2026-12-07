//! Shared capacity support must not change the auto traits of a worker's
//! stream for workers that do not use it.

use miju_core::{backend::dequeue::VecDequeBackend, worker::builder::WorkerBuilder};

#[test]
fn a_worker_stream_without_shared_capacity_is_still_sync() {
    fn assert_sync<T: Sync>(_: &T) {}
    let worker = WorkerBuilder::new("sync")
        .backend(VecDequeBackend::<u32>::new())
        .build(|_: u32| async {});
    assert_sync(&worker.stream());
}
