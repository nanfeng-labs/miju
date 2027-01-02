use futures_core::stream::BoxStream;
use futures_sink::Sink;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    convert::Infallible,
    fmt::Debug,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use miju_core::{
    backend::{
        factory::BackendFactory,
        memory::{MemorySink, MemoryStorage, MemoryStorageError},
    },
    task::{
        Task,
        builder::TaskBuilder,
        metadata::{Metadata, MetadataStore},
    },
};

use crate::{FileStorageError, JsonAdapter, JsonStorage};

/// Names the task type whose handles receive a stored task.
///
/// It has its own metadata key because `queue` may already hold the queue the
/// application chose. The receiving handle removes it.
struct Route(&'static str);

impl Route {
    const KEY: &'static str = "miju_file_storage.route";
}

impl Metadata for Route {
    type Error = Infallible;

    fn extract(_: &MetadataStore) -> Result<Self, Self::Error> {
        unreachable!("the receiving handle reads the key directly")
    }

    fn inject(&self, store: &mut MetadataStore) -> Result<(), Self::Error> {
        store.replace(Self::KEY, self.0);
        store.insert_if_absent("queue", self.0);
        Ok(())
    }
}

/// Sharable JSON based backend.
///
/// The [`SharedJsonStore`] allows multiple task types to be stored
/// and processed concurrently using a single temporary JSON file.
/// It is useful for testing, prototyping,
/// or sharing state between workers in a single process.
///
/// Polling a receiver waits synchronously if a writer holds the shared entry
/// lock. This can block the polling thread and has no fixed time limit.
///
/// # Example
///
/// ```rust,no_run
/// # use miju_core::backend::factory::BackendFactory;
/// # use miju_core::task::Task;
/// # use miju_core::worker::context::WorkerContext;
/// # use miju_core::worker::builder::WorkerBuilder;
/// # use miju_file_storage::SharedJsonStore;
/// # use miju_core::error::BoxDynError;
/// # use std::time::Duration;
/// # use miju_core::backend::TaskSink;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() {
///     let mut store = SharedJsonStore::new();
///     let mut int_store = store.create().unwrap();
///     int_store.push(42).await.unwrap();
///
///     async fn task(
///         task: u32,
///         worker: WorkerContext,
///     ) -> Result<(), BoxDynError> {
///         tokio::time::sleep(Duration::from_millis(2)).await;
///         worker.stop()?;
///         Ok(())
///     }
///
///     let int_worker = WorkerBuilder::new("int-worker")
///         .backend(int_store)
///         .build(task)
///         .run();
///
///     int_worker.await.unwrap();
/// }
/// ```
///
/// Streams are filtered by task type; handles use the memory backend contract.
/// See the crate-level limitations before using this store with concurrent writers.
#[derive(Debug, Clone)]
pub struct SharedJsonStore {
    inner: JsonStorage<Value>,
}

impl Default for SharedJsonStore {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedJsonStore {
    /// Create a new instance of the shared JSON store.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: JsonStorage::new_temp().unwrap(),
        }
    }
}

impl<Args: Send + Serialize + for<'de> Deserialize<'de> + Unpin + 'static + Clone>
    BackendFactory<Args> for SharedJsonStore
{
    type Backend = MemoryStorage<Args>;

    type Error = MemoryStorageError;

    fn create(&mut self) -> Result<Self::Backend, Self::Error> {
        self.create_with_config(())
    }

    fn create_with_config(&mut self, _: ()) -> Result<Self::Backend, Self::Error> {
        let (sender, receiver) = self.create_channel::<Args>();
        let sender = MemorySink::new(Arc::new(futures_util::lock::Mutex::new(sender)));
        Ok(MemoryStorage::new_with(sender, receiver))
    }
}

/// Converts every storage error. `SinkMapErr` consumes its mapper on the first
/// error and panics on the next, which concurrent writers reach through
/// `WouldBlockLock`.
struct TypedStorageSink<Args> {
    inner: JsonStorage<Value>,
    route: &'static str,
    _marker: std::marker::PhantomData<fn(Args)>,
}

impl<Args> TypedStorageSink<Args> {
    fn convert(error: FileStorageError<JsonAdapter>) -> MemoryStorageError {
        MemoryStorageError::Other(error.into())
    }
}

impl<Args: Serialize + Unpin> Sink<Task<Args>> for TypedStorageSink<Args> {
    type Error = MemoryStorageError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut()
            .inner
            .poll_ready_unpin(cx)
            .map_err(Self::convert)
    }

    fn start_send(self: Pin<&mut Self>, mut item: Task<Args>) -> Result<(), Self::Error> {
        let Ok(()) = item.inject_metadata(&Route(self.route));
        let mapped = item.try_map_args(|s| {
            serde_json::to_value(s).map_err(|e| MemoryStorageError::Other(e.into()))
        })?;
        self.get_mut()
            .inner
            .start_send_unpin(mapped)
            .map_err(Self::convert)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut()
            .inner
            .poll_flush_unpin(cx)
            .map_err(Self::convert)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut()
            .inner
            .poll_close_unpin(cx)
            .map_err(Self::convert)
    }
}

type BoxSink<Args> =
    Box<dyn Sink<Task<Args>, Error = MemoryStorageError> + Send + Sync + Unpin + 'static>;

impl SharedJsonStore {
    fn create_channel<Args: 'static + for<'de> Deserialize<'de> + Serialize + Send + Unpin>(
        &self,
    ) -> (BoxSink<Args>, BoxStream<'static, Task<Args>>) {
        // Create a channel for communication
        let sender = self.inner.clone();

        let route = std::any::type_name::<Args>();

        // Create a wrapped sender that inserts synchronously so transient lock
        // errors never consume and drop an already-accepted item.
        let wrapped_sender = TypedStorageSink {
            inner: sender.clone(),
            route,
            _marker: std::marker::PhantomData,
        };

        // Create a stream that filters by type T
        let filtered_stream = {
            let mut sender = sender;
            futures_util::stream::poll_fn(move |cx| match sender.poll_next_inner(cx, true) {
                Poll::Ready(Some(Ok(entry))) => Poll::Ready(Some(entry)),
                Poll::Ready(Some(Err(_)) | None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            })
            .filter_map(move |(_, mut job)| async move {
                if job.ctx.remove(Route::KEY).as_deref() == Some(route) {
                    let args = Args::deserialize(&job.args).ok()?;
                    let mut builder = TaskBuilder::new(args)
                        .with_metadata(job.ctx)
                        .task_id(job.task_id);
                    if let Some(key) = job.idempotency_key {
                        builder = builder.idempotency_key(key);
                    }
                    Some(builder.build())
                } else {
                    None
                }
            })
        };

        // Combine the sender and receiver
        let sender = Box::new(wrapped_sender)
            as Box<dyn Sink<Task<Args>, Error = MemoryStorageError> + Send + Sync + Unpin>;
        let receiver = filtered_stream.boxed();

        (sender, receiver)
    }
}
#[cfg(test)]
mod tests {
    use std::time::Duration;

    use miju_core::error::BoxDynError;

    use miju_core::worker::context::WorkerContext;
    use miju_core::{
        backend::{TaskSink, factory::BackendFactory},
        worker::{builder::WorkerBuilder, ext::event_listener::EventListenerExt},
    };

    use super::*;

    #[test]
    fn submission_callbacks_run_outside_the_entry_lock() {
        use futures_util::FutureExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone)]
        struct Args(Option<Arc<dyn Fn() + Send + Sync>>);
        impl Serialize for Args {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if let Some(check) = &self.0 {
                    check();
                }
                serializer.serialize_u32(42)
            }
        }
        impl<'de> Deserialize<'de> for Args {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let _ = u32::deserialize(deserializer)?;
                Ok(Self(None))
            }
        }
        struct Extension {
            on_clone: Arc<dyn Fn() + Send + Sync>,
            on_drop: Arc<dyn Fn() + Send + Sync>,
        }
        impl Clone for Extension {
            fn clone(&self) -> Self {
                (self.on_clone)();
                Self {
                    on_clone: Arc::clone(&self.on_clone),
                    on_drop: Arc::clone(&self.on_drop),
                }
            }
        }
        impl Drop for Extension {
            fn drop(&mut self) {
                (self.on_drop)();
            }
        }
        let mut factory = SharedJsonStore::new();
        let mut producer: MemoryStorage<Args> = factory.create().unwrap();
        let serialized = Arc::new(AtomicUsize::new(0));
        let cloned = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let locked = Arc::new(AtomicUsize::new(0));
        let observe = |count: &Arc<AtomicUsize>| -> Arc<dyn Fn() + Send + Sync> {
            let count = Arc::clone(count);
            let locked = Arc::clone(&locked);
            let entries = Arc::clone(&factory.inner.entries);
            Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                if entries.try_write().is_err() {
                    locked.fetch_add(1, Ordering::SeqCst);
                }
            })
        };
        // Missing task ID exercises raw start_send's into_builder, including
        // extension cloning and destruction through the real public send path.
        let task = TaskBuilder::new(Args(Some(observe(&serialized))))
            .data(Extension {
                on_clone: observe(&cloned),
                on_drop: observe(&dropped),
            })
            .build();
        assert!(task.task_id().is_none());
        // Keep a shared context so into_builder cannot simply unwrap its Arc.
        let retained = task.clone();
        producer.push_task(task).now_or_never().unwrap().unwrap();
        assert!(dropped.load(Ordering::SeqCst) > 0);
        drop(retained);
        assert!(serialized.load(Ordering::SeqCst) > 0);
        assert!(cloned.load(Ordering::SeqCst) > 0);
        assert!(dropped.load(Ordering::SeqCst) > 0);
        assert_eq!(locked.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn sends_keep_returning_errors_while_the_entry_lock_is_held() {
        use futures_util::FutureExt;
        use miju_core::backend::TaskSinkError;

        let mut factory = SharedJsonStore::new();
        let mut producer: MemoryStorage<u32> = factory.create().unwrap();
        let entries = Arc::clone(&factory.inner.entries);
        // A concurrent flush or receiver holds this lock; every send must fail
        // with an error. The previous error mapper panicked on the second one.
        let reader = entries.read().unwrap();
        for value in 0..3 {
            assert!(matches!(
                producer.push(value).now_or_never(),
                Some(Err(TaskSinkError::PushError(MemoryStorageError::Other(_))))
            ));
        }
        drop(reader);
        producer.push(3).now_or_never().unwrap().unwrap();
        assert_eq!(entries.read().unwrap().len(), 1);
    }

    #[test]
    fn keyed_retries_after_failed_sends_store_each_task_once() {
        use futures_util::FutureExt;

        let keyed = |value: u32, key: &str| TaskBuilder::new(value).idempotency_key(key).build();
        let mut factory = SharedJsonStore::new();
        let mut producer: MemoryStorage<u32> = factory.create().unwrap();
        let entries = Arc::clone(&factory.inner.entries);

        // The entry lock is held, so the task is never staged.
        let reader = entries.read().unwrap();
        assert!(matches!(
            producer.push_task(keyed(1, "a")).now_or_never(),
            Some(Err(_))
        ));
        drop(reader);
        producer
            .push_task(keyed(1, "a"))
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_eq!(entries.read().unwrap().len(), 1);

        // The file lock is held, so the task is staged but flushing fails.
        let file = std::fs::File::open(&factory.inner.path).unwrap();
        let mut file_lock = fd_lock::RwLock::new(file);
        let held = file_lock.write().unwrap();
        assert!(matches!(
            producer.push_task(keyed(2, "b")).now_or_never(),
            Some(Err(_))
        ));
        drop(held);
        producer
            .push_task(keyed(2, "b"))
            .now_or_never()
            .unwrap()
            .unwrap();

        let stored: Vec<_> = entries
            .read()
            .unwrap()
            .iter()
            .map(|entry| entry.args.clone())
            .collect();
        assert_eq!(stored, vec![serde_json::json!(1), serde_json::json!(2)]);
    }

    const ITEMS: u32 = 10;

    #[tokio::test]
    async fn basic_shared() {
        let mut store = SharedJsonStore::new();
        let mut string_store = store.create().unwrap();
        let mut int_store = store.create_with_config(()).unwrap();
        for i in 0..ITEMS {
            string_store.push(format!("ITEM: {i}")).await.unwrap();
            int_store.push(i).await.unwrap();
        }

        async fn task(task: u32, worker: WorkerContext) -> Result<(), BoxDynError> {
            tokio::time::sleep(Duration::from_millis(2)).await;
            if task == ITEMS - 1 {
                worker.stop()?;
                Err("Worker stopped!")?;
            }
            Ok(())
        }

        let string_worker = WorkerBuilder::new("rango-tango-string")
            .backend(string_store)
            .on_event(|worker, ev| {
                println!("CTX {:?}, On Event = {ev:?}", worker.name());
            })
            .build(|req: String, worker: WorkerContext| async move {
                tokio::time::sleep(Duration::from_millis(2)).await;
                println!("{req}");
                if req.ends_with(&(ITEMS - 1).to_string()) {
                    worker.stop().unwrap();
                }
            })
            .run();

        let int_worker = WorkerBuilder::new("rango-tango-int")
            .backend(int_store)
            .on_event(|worker, ev| {
                println!("CTX {:?}, On Event = {ev:?}", worker.name());
            })
            .build(task)
            .run();

        let _ = futures_util::future::join(int_worker, string_worker).await;
    }
}
