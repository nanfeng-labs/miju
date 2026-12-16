//! A worker shares its storage with clones that push from other threads: its
//! reads and acknowledgements wait for those clones instead of failing.

use futures_util::FutureExt;
use miju_core::{
    backend::{Backend, TaskSink, WaitForCompletion},
    task::{builder::TaskBuilder, status::Status, task_id::TaskId},
    worker::{
        builder::WorkerBuilder, context::WorkerContext, event::Event,
        ext::event_listener::EventListenerExt,
    },
};
use miju_file_storage::{Adapter, FileStorage, JsonAdapter, JsonStorage, RawTask};
use serde_json::Value;
use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    task::Context,
    thread::{self, JoinHandle},
    time::Duration,
};

thread_local! {
    /// Pauses the next write on this thread while the storage guards are held.
    static PAUSE: RefCell<Option<(Sender<()>, Receiver<()>)>> = const { RefCell::new(None) };
}

#[derive(Clone, Default)]
struct PausingAdapter;

impl Adapter for PausingAdapter {
    type Line = Value;
    type Error = serde_json::Error;

    fn serialize(&self, line: &Value) -> Result<Vec<u8>, Self::Error> {
        if let Some((entered, release)) = PAUSE.with(|pause| pause.borrow_mut().take()) {
            entered.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        JsonAdapter.serialize(line)
    }

    fn deserialize(&self, raw: &[u8]) -> Result<Value, Self::Error> {
        JsonAdapter.deserialize(raw)
    }

    fn to_entry(&self, line: Value) -> Result<RawTask, Self::Error> {
        JsonAdapter.to_entry(line)
    }

    fn from_entry(entry: &RawTask) -> Result<Value, Self::Error> {
        JsonAdapter::from_entry(entry)
    }
}

type Storage = FileStorage<u32, PausingAdapter>;

/// Starts a push of `value` on another thread and returns once that push holds
/// the storage's locks. It keeps them for 200 ms.
fn push_holding_locks(mut producer: Storage, value: u32) -> JoinHandle<()> {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let producer = thread::spawn(move || {
        PAUSE.with(|pause| *pause.borrow_mut() = Some((entered_tx, release_rx)));
        producer.push(value).now_or_never().unwrap().unwrap();
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(200));
        release_tx.send(()).unwrap();
        producer.join().unwrap();
    })
}

fn error_events(
    errors: Arc<Mutex<Vec<String>>>,
) -> impl Fn(&WorkerContext, &Event) + Send + Sync + 'static {
    move |_, event| {
        if let Event::Error(error) = event {
            errors.lock().unwrap().push(error.to_string());
        }
    }
}

#[tokio::test]
async fn worker_waits_for_a_clone_that_is_pushing_while_it_reads() {
    let mut store = Storage::new_temp().unwrap();
    store.push(1).await.unwrap();
    let producer = store.clone();
    let finished = Arc::new(AtomicUsize::new(0));
    let finished_in_handler = Arc::clone(&finished);
    let (started, mut running) = tokio::sync::mpsc::unbounded_channel();
    let resume = Arc::new(tokio::sync::Notify::new());
    let resume_in_handler = Arc::clone(&resume);
    let worker = WorkerBuilder::new("reader").backend(store).build(
        move |value: u32, worker: WorkerContext| {
            let finished = Arc::clone(&finished_in_handler);
            let started = started.clone();
            let resume = Arc::clone(&resume_in_handler);
            async move {
                if value == 1 {
                    started.send(()).unwrap();
                    resume.notified().await;
                    // The worker polls for its next task while this one runs.
                    tokio::time::sleep(Duration::from_millis(10)).await;
                } else {
                    worker.stop().unwrap();
                }
                finished.fetch_add(1, Ordering::SeqCst);
            }
        },
    );
    let push_while_first_runs = async {
        running.recv().await.unwrap();
        let pusher = push_holding_locks(producer, 2);
        resume.notify_one();
        pusher
    };

    let (run, pusher) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(worker.run(), push_while_first_runs)
    })
    .await
    .expect("the worker processes the pushed task and stops");
    pusher.join().unwrap();
    assert!(
        run.is_ok(),
        "a clone's push must not stop the worker: {run:?}"
    );
    assert_eq!(finished.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn acknowledgement_waits_for_a_clone_that_is_pushing() {
    let mut store = Storage::new_temp().unwrap();
    let first = TaskId::from_int(1);
    store
        .push_task(TaskBuilder::new(1_u32).task_id(first.clone()).build())
        .await
        .unwrap();
    let mut status = store.clone();
    let producer = store.clone();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let (started, mut running) = tokio::sync::mpsc::unbounded_channel();
    let finish = Arc::new(tokio::sync::Notify::new());
    let finish_in_handler = Arc::clone(&finish);
    let worker = WorkerBuilder::new("acknowledger")
        .backend(store)
        .on_event(error_events(Arc::clone(&errors)))
        .build(move |value: u32, worker: WorkerContext| {
            let started = started.clone();
            let finish = Arc::clone(&finish_in_handler);
            async move {
                if value == 1 {
                    started.send(()).unwrap();
                    finish.notified().await;
                } else {
                    worker.stop().unwrap();
                }
                value * 10
            }
        });
    let push_while_first_finishes = async {
        running.recv().await.unwrap();
        let pusher = push_holding_locks(producer, 2);
        // Task 1 returns and its result is stored while the push holds the locks.
        finish.notify_one();
        pusher
    };

    let (run, pusher) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(worker.run(), push_while_first_finishes)
    })
    .await
    .expect("the worker processes the pushed task and stops");
    pusher.join().unwrap();
    let results = <Storage as WaitForCompletion<u32>>::check_status(&mut status, [first])
        .await
        .unwrap();
    assert_eq!(
        (results[0].status.clone(), results[0].result.clone()),
        (Status::Done, Ok(10)),
        "the result must be stored; worker errors: {:?}",
        errors.lock().unwrap()
    );
    assert!(errors.lock().unwrap().is_empty());
    assert!(run.is_ok(), "{run:?}");
}

/// The usual setup: a producer task spawned on the multi-thread runtime pushes
/// through a clone while the worker runs, without any paused writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_and_spawned_producer_share_storage_without_lock_errors() {
    const TASKS: u32 = 200;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.json");
    let store = JsonStorage::<u32>::new(&path).unwrap();
    let mut producer = store.clone();
    let producer = tokio::spawn(async move {
        for value in 0..TASKS {
            // A push that meets a clone's lock fails before staging its task.
            while producer.push(value).await.is_err() {
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    let processed = Arc::new(AtomicUsize::new(0));
    let processed_in_handler = Arc::clone(&processed);
    let errors = Arc::new(Mutex::new(Vec::new()));
    let worker = WorkerBuilder::new("consumer")
        .backend(store)
        .on_event(error_events(Arc::clone(&errors)))
        .build(move |_: u32, worker: WorkerContext| {
            if processed_in_handler.fetch_add(1, Ordering::SeqCst) + 1 == TASKS as usize {
                worker.stop().unwrap();
            }
            async {}
        });

    let run = tokio::time::timeout(Duration::from_secs(60), worker.run())
        .await
        .expect("the worker processes every task and stops");
    producer.await.unwrap();
    assert!(run.is_ok(), "lock contention stopped the worker: {run:?}");
    assert!(
        errors.lock().unwrap().is_empty(),
        "acknowledgements failed: {:?}",
        errors.lock().unwrap()
    );
    // Reopening delivers only tasks without a stored result.
    let mut reopened = JsonStorage::<u32>::new(&path).unwrap();
    let worker = WorkerContext::new("reader");
    let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(
        Backend::poll_next(&mut reopened, &mut cx, &worker).is_pending(),
        "every processed task must keep its result"
    );
}
