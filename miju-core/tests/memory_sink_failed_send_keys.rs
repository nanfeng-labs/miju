//! A sink can answer a send with the error of a task that it accepted before. The key of
//! that task must not stay behind, or a retry is taken for a duplicate and never stored.
#![cfg(feature = "shared")]

use std::{
    convert::Infallible,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake},
};

use futures_util::{
    FutureExt, Sink, SinkExt, future::poll_fn, lock::Mutex as AsyncMutex, stream,
    task::noop_waker_ref,
};
use miju_core::{
    backend::{
        codec::Codec,
        custom::BackendBuilder,
        ext::{BackendExt, pipe::PipeExt},
        memory::{MemorySink, MemoryStorageError},
    },
    task::{Task, builder::TaskBuilder, extensions::Extensions},
};

#[derive(Clone, Debug)]
struct Identity;

impl Codec<u32> for Identity {
    type Compact = u32;
    type Error = Infallible;

    fn encode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }

    fn decode(&self, value: &u32) -> Result<u32, Infallible> {
        Ok(*value)
    }
}

#[derive(Debug, Default)]
struct State {
    buffer: Vec<u32>,
    stored: Vec<u32>,
    /// A write with this task fails, and all its tasks are lost.
    bad: Option<u32>,
    /// Writes stay pending.
    shut: bool,
    /// The next send writes what is there first, and accepts nothing if that fails.
    writes_first: bool,
    /// It does not accept this task.
    refused: Option<u32>,
    /// It fails the next time that it is asked for room.
    unready: bool,
    /// Whenever it accepts or writes something, it also uses another sink, which fails.
    uses_another: bool,
}

/// Writes what it was sent as one batch.
#[derive(Clone, Debug, Default)]
struct Store(Arc<Mutex<State>>);

impl Store {
    fn set(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.0.lock().unwrap());
    }

    fn stored(&self) -> Vec<u32> {
        self.0.lock().unwrap().stored.clone()
    }
}

fn error<T>(message: &'static str) -> Result<T, MemoryStorageError> {
    Err(MemoryStorageError::Other(message.into()))
}

impl State {
    fn write(&mut self) -> Result<(), MemoryStorageError> {
        let mut batch = std::mem::take(&mut self.buffer);
        if self.bad.is_some_and(|bad| batch.contains(&bad)) {
            return error("write failed");
        }
        self.stored.append(&mut batch);
        self.use_another();
        Ok(())
    }

    fn use_another(&self) {
        if self.uses_another {
            another_sink_fails().now_or_never().unwrap();
        }
    }
}

impl Sink<Task<u32>> for Store {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if std::mem::take(&mut self.0.lock().unwrap().unready) {
            return Poll::Ready(error("not ready"));
        }
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        let mut state = self.0.lock().unwrap();
        if std::mem::take(&mut state.writes_first) {
            state.write()?;
        }
        if state.refused == Some(task.args) {
            return error("refused");
        }
        state.buffer.push(task.args);
        state.use_another();
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let mut state = self.0.lock().unwrap();
        if state.shut && !state.buffer.is_empty() {
            return Poll::Pending;
        }
        Poll::Ready(state.write())
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }
}

macro_rules! shared {
    ($sink:expr) => {
        BackendBuilder::new()
            .database($sink)
            .fetcher(|_: &mut _, _, _| {
                stream::pending::<Result<Option<Task<u32>>, MemoryStorageError>>()
            })
            .sink(|sink: &mut _, _| Clone::clone(sink))
            .build()
            .unwrap()
            .with_codec(Identity)
            .shared()
    };
}

/// The last error of a sink on this thread is about one other task.
async fn another_sink_fails() {
    let store = Store::default();
    let mut other = shared!(store.clone());
    let mut sink = other.clone();
    store.set(|state| state.bad = Some(1));
    sink.feed(Task::new(1)).await.unwrap();
    other.send(Task::new(10)).await.unwrap();
    assert!(sink.start_send_unpin(Task::new(2)).is_err());
}

/// `SinkMapErr` can map only one error.
struct Mapped<S>(S);

impl<S> Sink<Task<u32>> for Mapped<S>
where
    S: Sink<Task<u32>, Error: ToString> + Unpin,
{
    type Error = MemoryStorageError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready_unpin(cx).map_err(|error| other(&error))
    }

    fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
        self.0.start_send_unpin(task).map_err(|error| other(&error))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_flush_unpin(cx).map_err(|error| other(&error))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_close_unpin(cx).map_err(|error| other(&error))
    }
}

fn other(error: &impl ToString) -> MemoryStorageError {
    MemoryStorageError::Other(error.to_string().into())
}

fn memory_sink<S>(sink: S) -> MemorySink<u32>
where
    S: Sink<Task<u32>, Error: ToString> + Send + Sync + Unpin + 'static,
{
    MemorySink::new(Arc::new(AsyncMutex::new(Box::new(Mapped(sink)) as _)))
}

fn keyed(value: u32, key: &str) -> Task<u32> {
    TaskBuilder::new(value).idempotency_key(key).build()
}

fn noop() -> Context<'static> {
    Context::from_waker(noop_waker_ref())
}

/// `sink` has sent tasks 1 and 2 through a handle that shares the store with `other`, which
/// then completes the write. It fails, and only the next send tells `sink`.
async fn write_fails_for_another_handle<O>(store: &Store, sink: &mut MemorySink<u32>, other: &mut O)
where
    O: Sink<Task<u32>, Error: std::fmt::Debug> + Unpin,
{
    store.set(|state| state.bad = Some(1));
    sink.feed(keyed(1, "one")).await.unwrap();
    sink.feed(keyed(2, "two")).await.unwrap();
    other.send(Task::new(10)).await.unwrap();
    assert!(sink.start_send_unpin(keyed(3, "three")).is_err());
    store.set(|state| state.bad = None);
}

/// Sends the lost tasks again with the same keys, twice.
async fn is_stored_once(store: &Store, sink: &mut MemorySink<u32>, before: &[u32]) {
    assert_eq!(store.stored(), before);
    for _ in 0..2 {
        for (task, key) in [(1, "one"), (2, "two"), (3, "three")] {
            sink.feed(keyed(task, key)).await.unwrap();
        }
        sink.flush().await.unwrap();
        assert_eq!(store.stored(), [before, &[1, 2, 3]].concat());
    }
}

/// Sends through this sink, while `$other` shares the store with it.
macro_rules! lost_tasks_can_be_sent_again {
    ($($test:ident: |$store:ident| $handle:expr, |$other:ident| $sink:expr;)*) => {
        $(
            #[tokio::test]
            async fn $test() {
                let $store = Store::default();
                let mut $other = $handle;
                let mut sink = memory_sink($sink);
                write_fails_for_another_handle(&$store, &mut sink, &mut $other).await;
                is_stored_once(&$store, &mut sink, &[10]).await;
            }
        )*
    };
}

lost_tasks_can_be_sent_again! {
    a_shared_handle_tells: |store| shared!(store.clone()), |other| other.clone();
    a_shared_layer_tells: |store| shared!(store.clone()), |other| other.clone().shared();
    a_pipe_tells: |store| shared!(store.clone()), |other| {
        stream::pending::<std::io::Result<u32>>().pipe_to(other.clone()).shared()
    };
    a_memory_sink_over_a_shared_handle_tells: |store| shared!(store.clone()),
        |other| memory_sink(other.clone());
    a_memory_sink_tells: |store| memory_sink(store.clone()), |other| other.clone();
    a_memory_sink_below_a_shared_handle_tells: |store| memory_sink(store.clone()),
        |other| shared!(other.clone());
    a_memory_sink_between_shared_handles_tells: |store| shared!(store.clone()),
        |other| shared!(memory_sink(other.clone()));
}

/// The handle keeps what it is sent while another one waits for its write. Those tasks are
/// not lost if that write fails.
#[tokio::test]
async fn tasks_that_a_shared_handle_still_holds_keep_their_keys() {
    // With 1,024 tasks, the handle completes the write itself when it is asked for room.
    for (layers, unkeyed) in [(1, 0), (1, 1), (2, 0), (2, 1), (2, 1023)] {
        let store = Store::default();
        let mut other = shared!(store.clone());
        let mut sink = match layers {
            1 => memory_sink(other.clone()),
            _ => memory_sink(other.clone().shared()),
        };
        store.set(|state| (state.bad, state.shut) = (Some(1), true));
        sink.feed(keyed(1, "one")).await.unwrap();
        let mut write = other.send(Task::new(10));
        assert!(write.poll_unpin(&mut noop()).is_pending());
        sink.feed(keyed(2, "two")).await.unwrap();
        for _ in 0..unkeyed {
            sink.feed(Task::new(3)).await.unwrap();
        }
        store.set(|state| state.shut = false);
        if unkeyed < 1023 {
            write.await.unwrap();
        }
        assert!(sink.start_send_unpin(Task::new(4)).is_err());
        store.set(|state| state.bad = None);

        sink.feed(keyed(2, "two")).await.unwrap();
        sink.feed(keyed(1, "one")).await.unwrap();
        sink.flush().await.unwrap();
        let mut stored = store.stored();
        stored.retain(|task| ![3, 10].contains(task));
        assert_eq!(stored, [2, 1], "{layers} {unkeyed}");
    }
}

/// The tasks that are left after a failed write are counted again for the next one.
#[tokio::test]
async fn a_task_can_be_lost_after_an_earlier_one() {
    for sends_more in [false, true] {
        let store = Store::default();
        let mut other = shared!(store.clone());
        let mut sink = memory_sink(other.clone());
        store.set(|state| (state.bad, state.shut) = (Some(1), true));
        sink.feed(keyed(1, "one")).await.unwrap();
        let mut write = other.send(Task::new(10));
        assert!(write.poll_unpin(&mut noop()).is_pending());
        sink.feed(keyed(2, "two")).await.unwrap();
        store.set(|state| state.shut = false);
        write.await.unwrap();
        assert!(sink.start_send_unpin(Task::new(4)).is_err());

        assert!(sink.poll_ready_unpin(&mut noop()).is_ready());
        store.set(|state| state.bad = Some(2));
        if sends_more {
            sink.start_send_unpin(keyed(3, "three")).unwrap();
        }
        other.send(Task::new(11)).await.unwrap();
        assert!(sink.start_send_unpin(Task::new(4)).is_err());
        store.set(|state| state.bad = None);
        is_stored_once(&store, &mut sink, &[10, 11]).await;
    }
}

/// Another handle has written the first task, which nobody has told the sink.
#[tokio::test]
async fn tasks_that_were_stored_before_the_failed_write_keep_their_keys() {
    for layers in [1, 2] {
        let store = Store::default();
        let mut other = shared!(store.clone());
        let mut layer = other.clone().shared();
        let mut sink = match layers {
            1 => memory_sink(other.clone()),
            _ => memory_sink(layer.clone()),
        };
        sink.feed(keyed(5, "five")).await.unwrap();
        other.send(Task::new(11)).await.unwrap();
        match layers {
            1 => write_fails_for_another_handle(&store, &mut sink, &mut other).await,
            _ => write_fails_for_another_handle(&store, &mut sink, &mut layer).await,
        }
        sink.feed(keyed(5, "five")).await.unwrap();
        is_stored_once(&store, &mut sink, &[5, 11, 10]).await;
    }
}

/// Another handle of the upper layer gets an error, while the lower layer still holds some
/// tasks. It writes them later, and nobody can tell the sink.
#[tokio::test]
async fn tasks_that_a_lower_layer_still_held_are_in_doubt() {
    enum Fails {
        Write,
        Send,
        Ready,
    }
    for (fails, expected) in [
        (Fails::Write, &[10, 2, 11, 1][..]),
        (Fails::Send, &[1, 10, 11]),
        (Fails::Ready, &[1, 10, 2, 11]),
    ] {
        let store = Store::default();
        let mut lower = shared!(store.clone());
        let mut upper = lower.clone().shared();
        let mut sink = memory_sink(upper.clone());
        store.set(|state| state.shut = true);
        sink.feed(keyed(1, "one")).await.unwrap();
        let mut write = lower.send(Task::new(10));
        assert!(write.poll_unpin(&mut noop()).is_pending());
        sink.feed(keyed(2, "two")).await.unwrap();
        store.set(|state| {
            state.shut = false;
            state.bad = matches!(fails, Fails::Write).then_some(1);
        });
        write.await.unwrap();
        store.set(|state| {
            state.refused = matches!(fails, Fails::Send).then_some(2);
            state.unready = matches!(fails, Fails::Ready);
        });
        upper.send(Task::new(11)).await.unwrap();
        assert!(sink.start_send_unpin(Task::new(4)).is_err());
        store.set(|state| (state.bad, state.refused) = (None, None));

        if matches!(fails, Fails::Write) {
            // Exact per-task reporting knows task 1 was lost, while task 2 became leftover.
            sink.feed(keyed(1, "one")).await.unwrap();
            assert!(sink.feed(keyed(2, "two")).await.is_err());
        } else {
            for (task, key) in [(1, "one"), (2, "two")] {
                assert!(sink.feed(keyed(task, key)).await.is_err());
            }
        }
        sink.flush().await.unwrap();
        assert_eq!(store.stored(), expected);
    }
}

/// The sink below drops duplicates, so it counts fewer tasks than it was sent.
#[tokio::test]
async fn a_memory_sink_below_finds_the_duplicates_itself() {
    let store = Store::default();
    let mut other = shared!(store.clone());
    let below = memory_sink(other.clone());
    let mut sink = memory_sink(below.clone());
    below.clone().send(keyed(5, "five")).await.unwrap();
    store.set(|state| state.bad = Some(1));
    sink.feed(keyed(1, "one")).await.unwrap();
    sink.feed(keyed(5, "five")).await.unwrap();
    other.send(Task::new(10)).await.unwrap();
    assert!(sink.start_send_unpin(Task::new(2)).is_err());
    store.set(|state| state.bad = None);
    sink.feed(keyed(5, "five")).await.unwrap();
    sink.send(keyed(1, "one")).await.unwrap();
    assert_eq!(store.stored(), [5, 10, 1]);
}

/// Such a sink may have lost what it accepted before, or have refused only the last task.
/// Nobody can tell, so neither is a retry a duplicate, nor is it sent a second time.
#[tokio::test]
async fn a_sink_that_does_not_say_what_it_has_lost_leaves_the_keys_open() {
    for lost in [true, false] {
        for layers in 0..2 {
            let store = Store::default();
            let mut sink = match layers {
                0 => memory_sink(store.clone()),
                _ => memory_sink(shared!(store.clone())),
            };
            let mut peer = sink.clone();
            sink.send(keyed(10, "stored")).await.unwrap();
            sink.feed(keyed(1, "one")).await.unwrap();
            store.set(|state| {
                state.bad = lost.then_some(1);
                state.writes_first = lost;
                state.refused = Some(2);
            });
            assert!(sink.feed(keyed(2, "two")).await.is_err());
            store.set(|state| (state.bad, state.refused) = (None, None));

            for _ in 0..2 {
                assert!(sink.feed(keyed(1, "one")).await.is_err());
                assert!(peer.start_send_unpin(keyed(1, "one")).is_err());
                sink.flush().await.unwrap();
                peer.flush().await.unwrap();
            }
            // Nothing else is in doubt.
            sink.feed(keyed(10, "stored")).await.unwrap();
            sink.send(keyed(2, "two")).await.unwrap();
            peer.send(keyed(3, "three")).await.unwrap();
            let expected: &[_] = if lost { &[10, 2, 3] } else { &[10, 1, 2, 3] };
            assert_eq!(store.stored(), expected);
        }
    }
}

#[tokio::test]
async fn a_failed_flush_ends_the_doubt() {
    let store = Store::default();
    let mut sink = memory_sink(store.clone());
    store.set(|state| (state.bad, state.refused) = (Some(1), Some(3)));
    for (task, key) in [(1, "one"), (2, "two")] {
        sink.feed(keyed(task, key)).await.unwrap();
        assert!(sink.feed(keyed(3, "three")).await.is_err());
        assert!(sink.feed(keyed(task, key)).await.is_err());
    }
    assert!(sink.flush().await.is_err());
    store.set(|state| (state.bad, state.refused) = (None, None));
    is_stored_once(&store, &mut sink, &[]).await;
}

struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn whoever_waits_for_a_task_that_may_be_lost_gets_an_error() {
    for shared in [false, true] {
        let store = Store::default();
        let mut other = shared!(store.clone());
        let mut sink = if shared {
            memory_sink(other.clone())
        } else {
            memory_sink(store.clone())
        };
        let mut peer = sink.clone();
        sink.feed(keyed(1, "one")).await.unwrap();
        peer.start_send_unpin(keyed(1, "one")).unwrap();
        // Otherwise it would have to wait for the flush of the peer.
        assert!(sink.poll_ready_unpin(&mut noop()).is_ready());
        store.set(|state| (state.bad, state.shut) = (Some(1), true));
        let woken = Arc::new(Woken(AtomicBool::new(false)));
        let waker = woken.clone().into();
        let mut cx = Context::from_waker(&waker);
        assert!(peer.poll_flush_unpin(&mut cx).is_pending());

        store.set(|state| state.shut = false);
        if shared {
            other.send(Task::new(10)).await.unwrap();
        } else {
            store.set(|state| state.writes_first = true);
        }
        assert!(sink.start_send_unpin(Task::new(2)).is_err());
        assert!(woken.0.load(Ordering::Relaxed));
        assert!(poll_fn(|cx| peer.poll_flush_unpin(cx)).await.is_err());
    }
}

/// The task never reached the store, which says nothing about those before it.
#[tokio::test]
async fn a_busy_sink_loses_no_keys() {
    let store = Store::default();
    let inner = Arc::new(AsyncMutex::new(Box::new(Mapped(store.clone())) as _));
    let mut sink = memory_sink(MemorySink::new(inner.clone()));
    let mut peer = sink.clone();
    sink.feed(keyed(1, "one")).await.unwrap();
    peer.start_send_unpin(keyed(1, "one")).unwrap();
    let guard = inner.lock().await;
    assert!(sink.start_send_unpin(keyed(2, "two")).is_err());
    drop(guard);
    sink.feed(keyed(1, "one")).await.unwrap();
    sink.send(keyed(2, "two")).await.unwrap();
    peer.flush().await.unwrap();
    assert_eq!(store.stored(), [1, 2]);
}

/// Another handle of the sink below may send first.
#[tokio::test]
async fn a_sink_that_is_promised_to_another_handle_loses_no_keys() {
    let store = Store::default();
    let mut below = memory_sink(store.clone());
    let mut sink = memory_sink(below.clone());
    sink.feed(keyed(1, "one")).await.unwrap();
    below.feed(Task::new(10)).await.unwrap();
    assert!(below.poll_ready_unpin(&mut noop()).is_ready());
    assert!(sink.start_send_unpin(keyed(2, "two")).is_err());
    below.flush().await.unwrap();
    sink.feed(keyed(1, "one")).await.unwrap();
    sink.send(keyed(2, "two")).await.unwrap();
    assert_eq!(store.stored(), [1, 10, 2]);
}

/// The sink below refuses only the task whose key is in doubt.
#[tokio::test]
async fn a_key_in_doubt_loses_no_other_keys() {
    for shared in [false, true] {
        let store = Store::default();
        let mut below = memory_sink(store.clone());
        store.set(|state| state.refused = Some(2));
        below.feed(keyed(1, "one")).await.unwrap();
        assert!(below.feed(Task::new(2)).await.is_err());
        below.flush().await.unwrap();

        let mut sink = if shared {
            memory_sink(shared!(below))
        } else {
            memory_sink(below)
        };
        sink.feed(keyed(3, "three")).await.unwrap();
        assert!(sink.feed(keyed(1, "one")).await.is_err());
        sink.feed(keyed(3, "three")).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(store.stored(), [1, 3]);
    }
}

struct OnDrop(Box<dyn Fn() + Send + Sync>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// The task that is not sent is dropped at the end, and may use another sink then.
#[tokio::test]
async fn another_sink_that_is_busy_at_the_same_time_does_not_matter() {
    let inner = Arc::new(AsyncMutex::new(Box::new(Mapped(Store::default())) as _));
    let busy = MemorySink::<u32>::new(inner.clone());
    let _guard = inner.lock().await;
    let on_drop = move || assert!(busy.clone().start_send_unpin(Task::new(1)).is_err());
    for (layers, key) in [(1, None), (2, None), (2, Some("three"))] {
        let mut data = Extensions::default();
        data.insert(Arc::new(OnDrop(Box::new(on_drop.clone()))));
        let mut uses_it = TaskBuilder::new(3).with_data(data);
        if let Some(key) = key {
            uses_it = uses_it.idempotency_key(key);
        }

        let store = Store::default();
        let mut other = shared!(store.clone());
        let mut below = memory_sink(other.clone());
        let mut sink = match layers {
            1 => below.clone(),
            _ => memory_sink(below.clone()),
        };
        store.set(|state| state.bad = Some(1));
        sink.feed(keyed(1, "one")).await.unwrap();
        match layers {
            1 => other.send(Task::new(10)).await.unwrap(),
            _ => below.send(Task::new(10)).await.unwrap(),
        }
        assert!(sink.start_send_unpin(uses_it.build()).is_err());
        store.set(|state| state.bad = None);
        sink.send(keyed(1, "one")).await.unwrap();
        assert_eq!(store.stored(), [10, 1], "{layers} {key:?}");
    }
}

#[tokio::test]
async fn an_earlier_error_of_another_sink_does_not_matter() {
    let store = Store::default();
    let mut sink = memory_sink(store.clone());
    sink.feed(keyed(1, "one")).await.unwrap();
    sink.feed(keyed(2, "two")).await.unwrap();
    assert!(sink.poll_ready_unpin(&mut noop()).is_ready());
    store.set(|state| state.refused = Some(3));
    another_sink_fails().await;
    assert!(sink.start_send_unpin(Task::new(3)).is_err());
    for (task, key) in [(1, "one"), (2, "two")] {
        assert!(sink.feed(keyed(task, key)).await.is_err());
    }

    let store = Store::default();
    let mut other = shared!(store.clone());
    let mut sink = memory_sink(other.clone());
    store.set(|state| state.bad = Some(1));
    sink.feed(keyed(1, "one")).await.unwrap();
    sink.feed(keyed(2, "two")).await.unwrap();
    other.feed(Task::new(10)).await.unwrap();
    another_sink_fails().await;
    other.flush().await.unwrap();
    assert!(sink.start_send_unpin(Task::new(4)).is_err());
    store.set(|state| state.bad = None);
    is_stored_once(&store, &mut sink, &[10]).await;
}

/// The store has handled the error of another sink, so it does not belong to the next error
/// of the store.
#[tokio::test]
async fn another_sink_that_the_store_uses_does_not_matter() {
    // With 1,024 tasks, the handle needs room when the sink sends another one.
    for unkeyed in [0, 1022] {
        let store = Store::default();
        let mut lower = shared!(store.clone());
        let mut upper = lower.clone().shared();
        let mut sink = memory_sink(upper.clone());
        store.set(|state| state.shut = true);
        sink.feed(keyed(1, "one")).await.unwrap();
        let mut write = lower.send(Task::new(10));
        assert!(write.poll_unpin(&mut noop()).is_pending());
        sink.feed(keyed(2, "two")).await.unwrap();
        sink.feed(keyed(3, "three")).await.unwrap();
        for _ in 0..unkeyed {
            sink.feed(Task::new(4)).await.unwrap();
        }
        store.set(|state| (state.shut, state.uses_another) = (false, true));
        write.await.unwrap();
        if unkeyed == 0 {
            store.set(|state| state.bad = Some(2));
            upper.send(Task::new(11)).await.unwrap();
            assert!(sink.start_send_unpin(Task::new(5)).is_err());
            store.set(|state| state.bad = None);
            for (task, key) in [(1, "one"), (2, "two"), (3, "three")] {
                sink.feed(keyed(task, key)).await.unwrap();
            }
            sink.flush().await.unwrap();
            assert_eq!(store.stored(), [1, 10, 11, 2, 3]);
        } else {
            lower.feed(Task::new(11)).await.unwrap();
            store.set(|state| state.unready = true);
            assert!(sink.start_send_unpin(Task::new(5)).is_err());
            assert_eq!(store.stored(), [1, 10, 11]);
            assert!(sink.feed(keyed(1, "one")).await.is_err());
        }
    }
}

/// It can be in the way before the sink learns about the error.
#[tokio::test]
async fn whoever_sees_the_error_first_can_use_another_sink() {
    let inner = Arc::new(AsyncMutex::new(Box::new(Mapped(Store::default())) as _));
    let busy = MemorySink::<u32>::new(inner.clone());
    let _guard = inner.lock().await;
    let use_it = move || assert!(busy.clone().start_send_unpin(Task::new(1)).is_err());

    macro_rules! check {
        (|$other:ident, $use_it:ident| $seen:expr) => {
            for operation in ["send", "ready", "flush"] {
                let $use_it = use_it.clone();
                let store = Store::default();
                let mut $other = shared!(store.clone());
                let seen = $seen;
                let mut upper = seen.clone().shared();
                let mut sink = match operation {
                    "send" => memory_sink(seen),
                    _ => memory_sink(upper.clone()),
                };
                sink.feed(keyed(5, "five")).await.unwrap();
                $other.send(Task::new(11)).await.unwrap();
                match operation {
                    "flush" => write_fails_for_another_handle(&store, &mut sink, &mut upper).await,
                    _ => write_fails_for_another_handle(&store, &mut sink, &mut $other).await,
                }
                sink.feed(keyed(5, "five")).await.unwrap();
                is_stored_once(&store, &mut sink, &[5, 11, 10]).await;
            }
        };
    }
    check!(|other, use_it| other.clone().inspect_err(move |_| use_it()));
    check!(|other, use_it| other.clone().map_err(move |error| {
        use_it();
        error
    }));
}

/// A lower `MemorySink` releases keys on failure, but an outer `MemorySink` must not release
/// keys of tasks that were already stored before the failed task.
#[tokio::test]
async fn a_lower_memory_sink_does_not_cause_stored_tasks_to_repeat() {
    for path in ["flush of a peer", "ready"] {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        let mut below = memory_sink(peer.clone());
        let upper = shared!(below.clone());
        let mut sink = match path {
            "ready" => memory_sink(upper.clone()),
            _ => memory_sink(below.clone()),
        };
        sink.feed(keyed(5, "five")).await.unwrap();
        peer.send(Task::new(50)).await.unwrap();
        store.set(|state| state.bad = Some(1));
        sink.feed(keyed(1, "one")).await.unwrap();
        peer.send(Task::new(51)).await.unwrap();
        if path != "ready" {
            let _ = below.send(Task::new(52)).await;
        }
        assert!(sink.start_send_unpin(Task::new(2)).is_err());
        store.set(|state| state.bad = None);
        let ok5 = sink.feed(keyed(5, "five")).await.is_ok() && sink.flush().await.is_ok();
        let ok1 = sink.feed(keyed(1, "one")).await.is_ok() && sink.flush().await.is_ok();
        let stored = store.stored();
        assert!(
            !ok1 || stored.contains(&1),
            "{path}: false Ok for lost 1: {stored:?}"
        );
        assert_eq!(
            stored.iter().filter(|task| **task == 5).count(),
            1,
            "{path}: ok5={ok5}, stored={stored:?}"
        );
    }
}

/// User adapters that drop, buffer, split, clone, or flat-map tasks between two layers must
/// not cause false `Ok` or duplicate storage.
#[tokio::test]
async fn user_adapters_between_two_layers_do_not_misassign_keys() {
    struct Filter<S>(S);
    impl<S: Sink<Task<u32>, Error: ToString> + Unpin> Sink<Task<u32>> for Filter<S> {
        type Error = MemoryStorageError;
        fn poll_ready(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.0.poll_ready_unpin(cx).map_err(|e| other(&e))
        }
        fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
            if task.args >= 100 {
                Ok(())
            } else {
                self.0.start_send_unpin(task).map_err(|e| other(&e))
            }
        }
        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.0.poll_flush_unpin(cx).map_err(|e| other(&e))
        }
        fn poll_close(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.0.poll_close_unpin(cx).map_err(|e| other(&e))
        }
    }

    struct OneSlot<S> {
        sink: S,
        slot: Option<Task<u32>>,
    }
    impl<S: Sink<Task<u32>, Error: ToString> + Unpin> Sink<Task<u32>> for OneSlot<S> {
        type Error = MemoryStorageError;
        fn poll_ready(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.sink.poll_ready_unpin(cx).map_err(|e| other(&e))
        }
        fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
            let this = self.get_mut();
            match this.slot.replace(task) {
                Some(last) => this.sink.start_send_unpin(last).map_err(|e| other(&e)),
                None => Ok(()),
            }
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            let this = self.get_mut();
            if let Some(last) = this.slot.take() {
                this.sink.start_send_unpin(last).map_err(|e| other(&e))?;
            }
            this.sink.poll_flush_unpin(cx).map_err(|e| other(&e))
        }
        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.poll_flush(cx)
        }
    }

    struct Split<S> {
        sink: S,
        clone_task: bool,
    }
    impl<S: Sink<Task<u32>, Error: ToString> + Unpin> Sink<Task<u32>> for Split<S> {
        type Error = MemoryStorageError;
        fn poll_ready(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.sink.poll_ready_unpin(cx).map_err(|e| other(&e))
        }
        fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
            let part = if self.clone_task {
                let mut dup = task.clone();
                dup.args += 1000;
                dup
            } else {
                Task::new(task.args + 1000)
            };
            self.sink.start_send_unpin(part).map_err(|e| other(&e))?;
            self.sink.start_send_unpin(task).map_err(|e| other(&e))
        }
        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.sink.poll_flush_unpin(cx).map_err(|e| other(&e))
        }
        fn poll_close(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.sink.poll_close_unpin(cx).map_err(|e| other(&e))
        }
    }

    // Filter
    {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        let mut sink = memory_sink(Filter(peer.clone()));
        store.set(|s| s.bad = Some(1));
        sink.feed(keyed(1, "1")).await.unwrap();
        sink.feed(keyed(100, "100")).await.unwrap();
        peer.send(Task::new(50)).await.unwrap();
        assert!(sink.start_send_unpin(keyed(2, "2")).is_err());
        store.set(|s| s.bad = None);
        let ok = sink.feed(keyed(1, "1")).await.is_ok() && sink.flush().await.is_ok();
        assert!(
            !ok || store.stored().contains(&1),
            "filter false Ok: {:?}",
            store.stored()
        );
    }

    // OneSlot
    {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        let mut sink = memory_sink(OneSlot {
            sink: peer.clone(),
            slot: None,
        });
        store.set(|s| s.bad = Some(1));
        sink.feed(keyed(1, "1")).await.unwrap();
        sink.feed(keyed(2, "2")).await.unwrap();
        peer.send(Task::new(50)).await.unwrap();
        assert!(sink.start_send_unpin(keyed(3, "3")).is_err());
        store.set(|s| s.bad = None);
        let ok = sink.feed(keyed(1, "1")).await.is_ok() && sink.flush().await.is_ok();
        assert!(
            !ok || store.stored().contains(&1),
            "one-slot false Ok: {:?}",
            store.stored()
        );
    }

    // Split & SplitClone
    for clone_task in [false, true] {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        let mut sink = memory_sink(Split {
            sink: peer.clone(),
            clone_task,
        });
        sink.feed(keyed(5, "5")).await.unwrap();
        peer.send(Task::new(50)).await.unwrap();
        store.set(|s| s.bad = Some(1));
        sink.feed(keyed(1, "1")).await.unwrap();
        peer.send(Task::new(51)).await.unwrap();
        assert!(sink.start_send_unpin(keyed(2, "2")).is_err());
        store.set(|s| s.bad = None);
        let _ = sink.feed(keyed(5, "5")).await;
        let _ = sink.flush().await;
        let stored = store.stored();
        assert_eq!(
            stored.iter().filter(|t| **t == 5).count(),
            1,
            "split(clone={clone_task}): stored={stored:?}"
        );
    }

    // WithFlatMap
    {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        #[derive(Clone)]
        struct Make<S>(S);
        let backend = BackendBuilder::new()
            .database(Make(peer.clone()))
            .fetcher(|_: &mut _, _, _| {
                stream::pending::<Result<Option<Task<u32>>, MemoryStorageError>>()
            })
            .sink(|make: &mut Make<_>, _| {
                Box::pin(
                    Filter(Clone::clone(&make.0))
                        .with_flat_map(|task: Task<u32>| stream::iter([Ok(task)])),
                )
            })
            .build()
            .unwrap()
            .with_codec(Identity)
            .shared();
        let mut sink = memory_sink(backend.clone());
        let mut upper_peer = backend;
        store.set(|s| s.bad = Some(1));
        sink.feed(keyed(1, "1")).await.unwrap();
        sink.feed(keyed(2, "2")).await.unwrap();
        peer.send(Task::new(50)).await.unwrap();
        let _ = upper_peer.send(Task::new(51)).await;
        assert!(sink.start_send_unpin(keyed(3, "3")).is_err());
        store.set(|s| s.bad = None);
        let ok = sink.feed(keyed(1, "1")).await.is_ok() && sink.flush().await.is_ok();
        assert!(
            !ok || store.stored().contains(&1),
            "flat_map false Ok: {:?}",
            store.stored()
        );
    }
}

/// A `Pipe` whose destination is held by the worker refuses a `start_send` without leaving
/// earlier keys in doubt.
#[tokio::test]
async fn a_busy_pipe_refuses_only_the_new_task() {
    use miju_core::{backend::Backend, worker::context::WorkerContext};
    struct Both<P>(Arc<Mutex<P>>);
    impl<P: Sink<Task<u32>, Error: ToString> + Unpin> Sink<Task<u32>> for Both<P> {
        type Error = MemoryStorageError;
        fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.0
                .lock()
                .unwrap()
                .poll_ready_unpin(cx)
                .map_err(|e| other(&e))
        }
        fn start_send(self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
            self.0
                .lock()
                .unwrap()
                .start_send_unpin(task)
                .map_err(|e| other(&e))
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.0
                .lock()
                .unwrap()
                .poll_flush_unpin(cx)
                .map_err(|e| other(&e))
        }
        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.0
                .lock()
                .unwrap()
                .poll_close_unpin(cx)
                .map_err(|e| other(&e))
        }
    }

    let store = Store::default();
    let source = Arc::new(Mutex::new(Vec::<u32>::new()));
    let tasks = source.clone();
    let stream = stream::poll_fn(move |_| match tasks.lock().unwrap().pop() {
        Some(task) => Poll::Ready(Some(Ok::<_, std::io::Error>(task))),
        None => Poll::Pending,
    });
    let pipe = Arc::new(Mutex::new(stream.pipe_to(shared!(store.clone()))));
    let mut sink = memory_sink(Both(pipe.clone()));
    let worker = WorkerContext::new("w");
    sink.feed(keyed(1, "one")).await.unwrap();
    assert!(sink.poll_ready_unpin(&mut noop()).is_ready());
    source.lock().unwrap().push(9);
    let mut written = false;
    for _ in 0..50 {
        let mut need_push = false;
        let done = {
            let mut p = pipe.lock().unwrap();
            let _ = Backend::poll_ready(&mut *p, &mut noop(), &worker);
            let _ = Backend::poll_next(&mut *p, &mut noop(), &worker);
            let s = store.0.lock().unwrap();
            written |= s.stored.contains(&1);
            if s.buffer.contains(&9) {
                true
            } else {
                if !written {
                    need_push = true;
                }
                false
            }
        };
        if done {
            break;
        }
        if need_push {
            store.set(|s| s.shut = true);
            source.lock().unwrap().push(9);
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    store.set(|s| s.shut = true);
    if !store.0.lock().unwrap().buffer.contains(&9) {
        // Send 9 directly through the worker path while the store is shut.
        source.lock().unwrap().push(9);
        let mut p = pipe.lock().unwrap();
        let _ = Backend::poll_ready(&mut *p, &mut noop(), &worker);
        let _ = Backend::poll_next(&mut *p, &mut noop(), &worker);
    }
    assert!(
        store.0.lock().unwrap().buffer.contains(&9),
        "expected worker task 9 in store buffer: {:?}",
        store.0.lock().unwrap()
    );
    assert!(sink.start_send_unpin(keyed(2, "two")).is_err());
    store.set(|s| s.shut = false);
    assert!(sink.feed(keyed(1, "one")).await.is_ok());
}

/// `WakeOnPush` fires a waker right after `start_send` / `poll_flush`, which may use another
/// sink and must not overwrite the error note or send probe of the outer layer.
#[tokio::test]
async fn wake_on_push_does_not_overwrite_error_notes() {
    use miju_core::backend::Backend;
    use miju_core::worker::context::WorkerContext;
    struct FailOther(Arc<AtomicBool>);
    impl Wake for FailOther {
        fn wake(self: Arc<Self>) {
            if self.0.swap(false, Ordering::Relaxed) {
                let inner = Arc::new(AsyncMutex::new(Box::new(Mapped(Store::default())) as _));
                let mut busy = MemorySink::<u32>::new(inner.clone());
                let _guard = inner.try_lock().unwrap();
                assert!(busy.start_send_unpin(Task::new(1)).is_err());
            }
        }
    }

    let store = Store::default();
    let mut peer = shared!(store.clone());
    let mut woke = peer.clone().wake_on_push();
    let arm = Arc::new(AtomicBool::new(true));
    let waker = Arc::new(FailOther(arm.clone())).into();
    let _ = Backend::poll_next(
        &mut woke,
        &mut Context::from_waker(&waker),
        &WorkerContext::new("w"),
    );
    let mut sink = memory_sink(woke);
    sink.feed(keyed(5, "five")).await.unwrap();
    peer.send(Task::new(11)).await.unwrap();
    arm.store(true, Ordering::Relaxed);
    write_fails_for_another_handle(&store, &mut sink, &mut peer).await;
    sink.feed(keyed(5, "five")).await.unwrap();
    is_stored_once(&store, &mut sink, &[5, 11, 10]).await;
}

/// Repeated refusals on a long unflushed batch stay fast (not quadratic).
#[tokio::test]
async fn repeated_refusals_on_a_long_batch_stay_fast() {
    let store = Store::default();
    let mut sink = memory_sink(store.clone());
    let n = 5_000u32;
    let start = std::time::Instant::now();
    for value in 1..=n {
        store.set(|s| s.refused = (value % 2 == 0).then_some(value));
        let _ = sink.feed(keyed(value, &value.to_string())).await;
    }
    assert!(
        start.elapsed() < std::time::Duration::from_secs(5),
        "too slow: {:?}",
        start.elapsed()
    );
}

/// If a lower `MemorySink` keeps a key open under an earlier send id and an outer
/// `MemorySink` submits the same key under a new send id, a failure of the earlier task
/// must not turn into a false `Ok` on the outer sink.
#[tokio::test]
async fn retry_hitting_an_open_key_below_does_not_cause_false_ok() {
    let store = Store::default();
    let mut peer = shared!(store.clone());
    let mut lower = memory_sink(peer.clone());
    let mut sink = memory_sink(lower.clone());

    store.set(|s| s.shut = true);
    // `lower` holds `k1` open under its own send id.
    lower.feed(keyed(1, "k1")).await.unwrap();
    // `sink` submits `k1` under a new send id, hitting the open key in `lower` as a duplicate.
    sink.start_send_unpin(keyed(1, "k1")).unwrap();

    // Now the underlying write of task 1 fails.
    store.set(|s| {
        s.shut = false;
        s.bad = Some(1);
    });
    peer.send(Task::new(10)).await.unwrap();
    let _ = lower.flush().await;
    let _ = sink.flush().await;
    store.set(|s| s.bad = None);

    match sink.feed(keyed(1, "k1")).await {
        Ok(()) => {
            sink.flush().await.unwrap();
            assert!(
                store.stored().contains(&1),
                "false Ok for k1: stored={:?}",
                store.stored()
            );
        }
        Err(e) => {
            assert!(
                e.to_string().contains("not certain") || !store.stored().contains(&1),
                "unexpected error: {e}"
            );
        }
    }
}

/// Repeated `poll_ready` errors on a `Shared` backend below `MemorySink` must stay linear.
#[test]
fn repeated_poll_ready_errors_on_shared_stay_linear() {
    let store = Store::default();
    let sh = shared!(store.clone());
    let mut sink = memory_sink(sh);
    let start = std::time::Instant::now();
    for v in 1..=8_000u32 {
        assert!(sink.poll_ready_unpin(&mut noop()).is_ready());
        if v % 2 == 0 {
            store.set(|s| s.unready = true);
            assert!(sink.start_send_unpin(keyed(v, &v.to_string())).is_err());
        } else {
            sink.start_send_unpin(keyed(v, &v.to_string())).unwrap();
        }
    }
    assert!(
        start.elapsed() < std::time::Duration::from_secs(2),
        "quadratic slowdown: {:?}",
        start.elapsed()
    );
}

/// A `Pipe` below `MemorySink` preserves `already_stored` for tasks already stored by an
/// inner `MemorySink`, so retries and duplicate followers still succeed when an earlier task
/// fails.
#[tokio::test]
async fn pipe_preserves_already_stored_keys() {
    let store = Store::default();
    let mut inner_peer = shared!(store.clone());
    let mut inner = memory_sink(inner_peer.clone());
    inner.send(keyed(5, "stored")).await.unwrap();

    let pipe = stream::pending::<std::io::Result<u32>>()
        .pipe_to(shared!(inner.clone()))
        .shared();
    let mut sink = memory_sink(pipe);
    let mut peer = sink.clone();

    store.set(|s| s.bad = Some(1));
    sink.feed(keyed(1, "lost")).await.unwrap();
    sink.feed(keyed(5, "stored")).await.unwrap();
    peer.start_send_unpin(keyed(5, "stored")).unwrap();
    assert!(sink.poll_ready_unpin(&mut noop()).is_ready());

    inner_peer.send(Task::new(99)).await.unwrap();
    assert!(sink.start_send_unpin(keyed(2, "two")).is_err());
    store.set(|s| s.bad = None);

    sink.feed(keyed(5, "stored")).await.unwrap();
    peer.flush().await.unwrap();
    assert_eq!(store.stored().iter().filter(|&&x| x == 5).count(), 1);
}

/// When another handle completes the owner's flush and the lower `Shared` fails sending an
/// earlier task while keeping a later task in its buffer, the kept task's key stays in doubt
/// so the leftover retry does not cause duplicate storage. A failing leftover flush releases it.
#[tokio::test]
async fn flushed_keeps_keys_still_in_lower_shared_buffer_in_doubt() {
    // Case 1: leftover flush succeeds and stores k7 -> k7 must stay in doubt (no duplicate).
    {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        let mut h0 = memory_sink(peer.clone());
        let mut h2 = h0.clone();

        peer.start_send_unpin(Task::new(10)).unwrap();
        store.set(|s| s.refused = Some(2));
        h0.start_send_unpin(keyed(2, "k2")).unwrap();
        h0.start_send_unpin(keyed(7, "k7")).unwrap();

        assert!(h2.poll_ready_unpin(&mut noop()).is_ready());
        drop(h2);
        assert!(store.stored().contains(&7));

        assert!(h0.start_send_unpin(keyed(3, "k3")).is_err());
        assert!(h0.feed(keyed(7, "k7")).await.is_err());
        assert_eq!(store.stored().iter().filter(|&&x| x == 7).count(), 1);
    }

    // Case 2: leftover flush also fails -> k7 is released and can be stored once on retry.
    {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        let mut h0 = memory_sink(peer.clone());
        let mut h2 = h0.clone();

        peer.start_send_unpin(Task::new(10)).unwrap();
        store.set(|s| {
            s.refused = Some(2);
            s.bad = Some(7);
        });
        h0.start_send_unpin(keyed(2, "k2")).unwrap();
        h0.start_send_unpin(keyed(7, "k7")).unwrap();

        assert!(h2.poll_ready_unpin(&mut noop()).is_ready());
        drop(h2);
        assert!(!store.stored().contains(&7));

        store.set(|s| {
            s.refused = None;
            s.bad = None;
        });
        assert!(h0.start_send_unpin(keyed(3, "k3")).is_err());
        h0.feed(keyed(7, "k7")).await.unwrap();
        h0.flush().await.unwrap();
        assert_eq!(store.stored().iter().filter(|&&x| x == 7).count(), 1);
    }
}

/// When an error from a lower layer arrives during `feed` (`poll_ready`) or `flush`
/// (`poll_flush`), tasks already stored before the failed write must keep their keys so
/// retries do not store them a second time.
#[tokio::test]
async fn tasks_stored_before_failed_write_keep_keys_on_feed_and_flush() {
    for via_flush in [false, true] {
        for layers in [1, 2] {
            let store = Store::default();
            let mut other = shared!(store.clone());
            let mut layer = other.clone().shared();
            let mut sink = match layers {
                1 => memory_sink(other.clone()),
                _ => memory_sink(layer.clone()),
            };
            sink.feed(keyed(5, "five")).await.unwrap();
            other.send(Task::new(11)).await.unwrap();
            store.set(|state| state.bad = Some(1));
            sink.feed(keyed(1, "one")).await.unwrap();
            sink.feed(keyed(2, "two")).await.unwrap();
            if layers == 1 {
                other.send(Task::new(10)).await.unwrap();
            } else {
                layer.send(Task::new(10)).await.unwrap();
            }
            if via_flush {
                assert!(sink.flush().await.is_err());
            } else {
                assert!(sink.feed(keyed(3, "three")).await.is_err());
            }
            store.set(|state| state.bad = None);
            sink.feed(keyed(5, "five")).await.unwrap();
            is_stored_once(&store, &mut sink, &[5, 11, 10]).await;
        }
    }
}

/// When a lower layer reports tasks as in doubt on `poll_flush` or `poll_ready`, the outer
/// `MemorySink` must keep those keys in doubt instead of releasing them for duplicate retry.
#[tokio::test]
async fn tasks_in_doubt_below_stay_in_doubt_on_feed_and_flush() {
    for via_flush in [false, true] {
        let store = Store::default();
        let mut lower = shared!(store.clone());
        let mut upper = lower.clone().shared();
        let mut sink = memory_sink(upper.clone());
        store.set(|state| state.shut = true);
        sink.feed(keyed(1, "one")).await.unwrap();
        let mut write = lower.send(Task::new(10));
        assert!(write.poll_unpin(&mut noop()).is_pending());
        sink.feed(keyed(2, "two")).await.unwrap();
        store.set(|state| state.shut = false);
        write.await.unwrap();
        store.set(|state| state.unready = true);
        upper.send(Task::new(11)).await.unwrap();

        if via_flush {
            assert!(sink.flush().await.is_err());
        } else {
            assert!(sink.feed(Task::new(4)).await.is_err());
        }

        for (task, key) in [(1, "one"), (2, "two")] {
            assert!(
                sink.feed(keyed(task, key)).await.is_err(),
                "via_flush={via_flush}: key {key} was wrongly released"
            );
        }
        sink.flush().await.unwrap();
        assert_eq!(store.stored(), [1, 10, 2, 11]);
    }
}

/// When `MemorySink::poll_ready` encounters a lower `Shared` error that kept a later task
/// in its buffer — whether directly from `Shared::poll_ready` or via `flush_for_room` —
/// that kept key must never be released so a retry cannot store it a second time.
#[tokio::test]
async fn poll_ready_flush_for_room_error_preserves_kept_keys_in_doubt() {
    // Case 1: `Shared::poll_ready` drains its full buffer and returns `Err` with `kept: [k7]`.
    {
        let store = Store::default();
        let mut peer = shared!(store.clone());
        let mut sink = memory_sink(peer.clone());
        let mut waiter = sink.clone();

        peer.start_send_unpin(Task::new(10)).unwrap();
        store.set(|s| {
            s.shut = true;
            s.refused = Some(2);
        });
        sink.feed(keyed(2, "k2")).await.unwrap();
        sink.feed(keyed(7, "k7")).await.unwrap();
        for i in 100..1122 {
            sink.feed(Task::new(i)).await.unwrap();
        }
        store.set(|s| s.shut = false);
        assert!(sink.feed(keyed(3, "k3")).await.is_err());

        // Another handle drains the leftover (storing `k7`).
        store.set(|s| s.refused = None);
        assert!(waiter.poll_ready_unpin(&mut noop()).is_ready());
        drop(waiter);
        assert!(store.stored().contains(&7));

        // Retrying `k7` must either deduplicate as stored or report in-doubt — never store twice.
        if sink.feed(keyed(7, "k7")).await.is_ok() {
            sink.flush().await.unwrap();
        }
        assert_eq!(store.stored().iter().filter(|&&x| x == 7).count(), 1);
    }

    // Case 2: `MemorySink::poll_ready` itself runs `flush_for_room` when the inner sink's
    // `poll_ready` stays pending, and `flush_for_room` fails while keeping `k7` in `Shared`.
    {
        struct PendingReady<S> {
            inner: S,
            hold_ready: Arc<AtomicBool>,
        }
        impl<S: Sink<Task<u32>, Error: ToString> + Unpin> Sink<Task<u32>> for PendingReady<S> {
            type Error = MemoryStorageError;
            fn poll_ready(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                if self.hold_ready.load(Ordering::Acquire) {
                    return Poll::Pending;
                }
                self.inner.poll_ready_unpin(cx).map_err(|e| other(&e))
            }
            fn start_send(mut self: Pin<&mut Self>, task: Task<u32>) -> Result<(), Self::Error> {
                self.inner.start_send_unpin(task).map_err(|e| other(&e))
            }
            fn poll_flush(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                self.inner.poll_flush_unpin(cx).map_err(|e| other(&e))
            }
            fn poll_close(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                self.inner.poll_close_unpin(cx).map_err(|e| other(&e))
            }
        }

        let store = Store::default();
        let mut peer = shared!(store.clone());
        let hold_ready = Arc::new(AtomicBool::new(false));
        let mut sink = memory_sink(PendingReady {
            inner: peer.clone(),
            hold_ready: hold_ready.clone(),
        });
        let mut waiter = sink.clone();

        peer.start_send_unpin(Task::new(10)).unwrap();
        store.set(|s| s.refused = Some(2));
        sink.feed(keyed(2, "k2")).await.unwrap();
        sink.feed(keyed(7, "k7")).await.unwrap();

        // Force `MemorySink::poll_ready` into `flush_for_room`.
        hold_ready.store(true, Ordering::Release);
        assert!(sink.feed(keyed(3, "k3")).await.is_err());

        hold_ready.store(false, Ordering::Release);
        store.set(|s| s.refused = None);
        assert!(waiter.poll_ready_unpin(&mut noop()).is_ready());
        drop(waiter);
        assert!(store.stored().contains(&7));

        // `k7` must remain in doubt on `sink` so a retry does not store it twice.
        assert!(sink.feed(keyed(7, "k7")).await.is_err());
        assert_eq!(store.stored().iter().filter(|&&x| x == 7).count(), 1);
    }
}

/// When an inner `MemorySink` settles a key as `InDoubt`, an outer `MemorySink` that had
/// submitted a duplicate of that open key must mark its own key `InDoubt`, not `lost`.
#[tokio::test]
async fn duplicate_of_in_doubt_key_below_stays_in_doubt_in_outer_sink() {
    let store = Store::default();
    let mut inner = memory_sink(store.clone());
    let mut outer = memory_sink(inner.clone());

    inner.feed(keyed(1, "k1")).await.unwrap();
    // `outer` submits a duplicate while `k1` is still `Open` in `inner` (without polling
    // `inner` ready, which would flush `k1` first).
    outer.start_send_unpin(keyed(1, "k1")).unwrap();

    // `inner` refuses task 2 without saying whether task 1 was lost -> `k1` becomes `InDoubt`.
    store.set(|s| s.refused = Some(2));
    assert!(inner.feed(keyed(2, "k2")).await.is_err());
    store.set(|s| s.refused = None);

    // Flushing `inner` stores task 1.
    inner.flush().await.unwrap();
    assert_eq!(store.stored(), [1]);

    // `outer` observes the duplicate failure when flushing.
    assert!(outer.flush().await.is_err());

    // Lock `outer` out of readiness (just call `start_send_unpin` while `outer` has no permit
    // because `flush` dropped it): if `outer` marked `k1` as `InDoubt`, `reserve_key` fails
    // immediately with the in-doubt error rather than `sink is not ready`.
    let err = outer
        .start_send_unpin(keyed(1, "k1"))
        .expect_err("outer must reject k1 as in doubt");
    assert!(
        err.to_string().contains("not certain"),
        "outer released k1 instead of keeping it in doubt: {err}"
    );
}
