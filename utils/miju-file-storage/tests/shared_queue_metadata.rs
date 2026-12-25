//! `SharedJsonStore` handles keep the queue metadata an application sets.

use futures_util::{FutureExt, task::noop_waker_ref};
use miju_core::{
    backend::{Backend, TaskSink, factory::BackendFactory, memory::MemoryStorage, queue::Queue},
    task::{Task, builder::TaskBuilder},
    worker::context::WorkerContext,
};
use miju_file_storage::SharedJsonStore;
use std::task::{Context, Poll};

fn receive<Args: Send + 'static>(handle: &mut MemoryStorage<Args>) -> Vec<Task<Args>> {
    let worker = WorkerContext::new("reader");
    let mut cx = Context::from_waker(noop_waker_ref());
    let mut tasks = Vec::new();
    while let Poll::Ready(Some(Ok(task))) = Backend::poll_next(handle, &mut cx, &worker) {
        tasks.push(task);
    }
    tasks
}

fn push<Args: Send + 'static>(handle: &mut MemoryStorage<Args>, task: Task<Args>) {
    handle.push_task(task).now_or_never().unwrap().unwrap();
}

#[test]
fn a_task_with_its_own_queue_is_stored_and_delivered_with_it() {
    let mut factory = SharedJsonStore::new();
    let mut numbers: MemoryStorage<u32> = factory.create().unwrap();
    let mut words: MemoryStorage<String> = factory.create().unwrap();
    push(
        &mut numbers,
        TaskBuilder::new(7_u32)
            .metadata(&Queue::from("emails"))
            .build(),
    );
    // Another handle's type name is an ordinary queue name.
    push(
        &mut words,
        TaskBuilder::new("seven".to_owned())
            .metadata(&Queue::from("u32"))
            .build(),
    );
    push(&mut numbers, Task::new(8));

    let received = receive(&mut numbers);
    let seen: Vec<_> = received
        .iter()
        .map(|task| (task.args, task.metadata().get("queue")))
        .collect();
    assert_eq!(seen, [(7, Some("emails")), (8, Some("u32"))]);
    // The stored route is not part of the application's metadata.
    assert!(received.iter().all(|task| task.metadata().len() == 1));

    let received = receive(&mut words);
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].args, "seven");
    assert_eq!(received[0].metadata().get("queue"), Some("u32"));
}

#[test]
fn a_delivered_task_can_be_submitted_again() {
    let mut factory = SharedJsonStore::new();
    let mut handle: MemoryStorage<u32> = factory.create().unwrap();
    push(&mut handle, Task::new(7));
    let delivered = receive(&mut handle).pop().unwrap();
    push(&mut handle, delivered);
    let again = receive(&mut handle);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].args, 7);
}
