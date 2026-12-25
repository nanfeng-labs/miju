//! Utilities for building and running workers.
//!
//! A `Worker` polls tasks from a backend, executes them using
//! a service, emits lifecycle events, and handles graceful shutdowns. A worker is typically
//! constructed using a [`WorkerBuilder`](crate::worker::builder).
//!
//! # Features
//! - Pluggable backends for task queues (e.g., in-memory, Redis).
//! - Middleware support for task processing.
//! - Stream or future-based worker execution modes.
//! - Built-in event system for logging or metrics.
//! - Task tracking and controlled worker readiness.
//!
//! # Lifecycle
//!
//! ```mermaid
//! graph TD
//!     A[Start Worker] --> B[Initialize Context & Heartbeat]
//!     B --> C[Poll Backend for Tasks]
//!     C --> D{Task Available?}
//!     D -- Yes --> E[Execute Task via Service Stack]
//!     E --> F[Emit Events]
//!     F --> C
//!     D -- No --> F
//!     F --> G{Shutdown Signal?}
//!     G -- Yes --> H[Graceful Shutdown]
//!     G -- No --> C
//! ```
//! Worker lifecycle is composed of several stages:
//! - Initialize context and heartbeat
//! - Poll backend for tasks
//! - Execute tasks via service stack
//! - Emit events (Start, Success, Error, HeartBeat, Stop, Exit)
//! - Graceful shutdown on signal or stop
//!
//! # Examples
//!
//! ## Run as a future
//! ```rust,no_run
//! # use miju_core::{worker::builder::WorkerBuilder, backend::memory::MemoryStorage};
//! # use miju_core::error::BoxDynError;
//! # use miju_core::backend::TaskSink;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), BoxDynError> {
//!     let mut storage = MemoryStorage::new();
//!     for i in 0..5 {
//!         storage.push(i).await?;
//!     }
//!
//!     async fn handler(task: u32) {
//!         println!("Processing task: {task}");
//!     }
//!
//!     let worker = WorkerBuilder::new("worker-1")
//!         .backend(storage)
//!         .build(handler);
//!
//!     worker.run().await?;
//!     Ok(())
//! }
//! ```
//!
//! ## Runner as a stream
//! The `stream` interface yields worker events (e.g., `Success`, `Error`) while running:
//! ```rust,no_run
//! # use miju_core::worker::builder::WorkerBuilder;
//! # use miju_core::backend::memory::MemoryStorage;
//! # use futures_util::StreamExt;
//! # #[tokio::main]
//! # async fn main() {
//! #   let mut storage = MemoryStorage::new();
//! #   async fn handler(task: u32) {
//! #        println!("Processing task: {task}");
//! #    }
//! #   let worker = WorkerBuilder::new("worker-1")
//! #        .backend(storage)
//! #        .build(handler);
//! let mut stream = worker.stream();
//! while let Some(evt) = stream.next().await {
//!     println!("Event: {:?}", evt);
//! }
//! # }
//! ```
use crate::backend::{Backend, BackendConfig};
use crate::error::{BoxDynError, WorkerError};
use crate::monitor::shutdown::Shutdown;
use crate::task::Task;
use crate::task::data::Data;
use crate::worker::call_all::CallAllUnordered;
use crate::worker::capacity::SharedCapacity;
use crate::worker::context::WorkerContext;
use crate::worker::event::{Event, RawEventListener};
use crate::worker::lifecycle::{LifecycleLayer, LifecycleService};
use crate::worker::stream::WorkerStream;
use futures_util::{Future, FutureExt, Stream, StreamExt, TryFutureExt};
use std::fmt::{self};
use std::marker::PhantomData;
use tower_layer::{Layer, Stack};
use tower_service::Service;

pub mod builder;
pub mod call_all;
pub mod capacity;
pub mod context;
pub mod event;
pub mod ext;
pub(crate) mod handle;
pub mod lifecycle;
pub mod service;
mod state;
mod stream;

/// A worker polls a backend and processes tasks using a service.
///
/// Its the core component responsible for task polling, execution, and lifecycle management.
///
/// # Example
/// Basic example:
/// ```rust,no_run
/// # use miju_core::error::BoxDynError;
/// # use miju_core::backend::memory::MemoryStorage;
/// # use miju_core::worker::builder::WorkerBuilder;
/// # use miju_core::backend::TaskSink;
///
/// #[tokio::main]
/// async fn main() -> Result<(), BoxDynError> {
///     let mut storage = MemoryStorage::new();
///     for i in 0..5 {
///         storage.push(i).await?;
///     }
///
///     async fn handler(task: u32) {
///         println!("Processing task: {task}");
///     }
///
///     let worker = WorkerBuilder::new("worker-1")
///         .backend(storage)
///         .build(handler);
///
///     worker.run().await?;
///     Ok(())
/// }
/// ```
/// See [module level documentation](self) for more details.
#[must_use = "Workers must be run or streamed to execute tasks"]
pub struct Worker<Args, Backend, Svc, Middleware> {
    pub(crate) context: WorkerContext,
    pub(crate) backend: Backend,
    pub(crate) service: Svc,
    pub(crate) middleware: Middleware,
    pub(crate) task_marker: PhantomData<Args>,
    pub(crate) shutdown: Option<Shutdown>,
    pub(crate) event_handler: RawEventListener,
    pub(crate) capacity: Option<SharedCapacity>,
}

impl<Args, B, Svc, Middleware> fmt::Debug for Worker<Args, B, Svc, Middleware>
where
    Svc: fmt::Debug,
    B: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Worker")
            .field("service", &self.service)
            .field("backend", &self.backend)
            .finish()
    }
}

impl<Args, B, Svc, M> Worker<Args, B, Svc, M> {
    /// Build a worker that is ready for execution
    pub fn new(context: WorkerContext, backend: B, service: Svc, layers: M) -> Self {
        Self {
            context,
            backend,
            service,
            middleware: layers,
            task_marker: PhantomData,
            shutdown: None,
            event_handler: Box::new(|_, _| {}),
            capacity: None,
        }
    }
}

impl<Args, S, M, FB> Worker<Args, FB, S, M>
where
    FB: BackendConfig + Backend<Task = Task<FB::Args>> + Send + Unpin,
    S: Service<Task<FB::Args>> + Send + 'static,
    FB::Args: Send + 'static,
    Args: Send + 'static,
    FB::Error: Into<BoxDynError> + Send + 'static,
    M: Layer<LifecycleService<S>>,
    FB::Layer: Layer<<M as Layer<LifecycleService<S>>>::Service>,
    <FB::Layer as Layer<<M as Layer<LifecycleService<S>>>::Service>>::Service:
        Service<Task<FB::Args>>,
    <FB::Layer as Layer<<M as Layer<LifecycleService<S>>>::Service>>::Service: Send + 'static,
    <<FB::Layer as Layer<<M as Layer<LifecycleService<S>>>::Service>>::Service as Service<
        Task<<FB as BackendConfig>::Args>,
    >>::Future: Send,
    <<FB::Layer as Layer<<M as Layer<LifecycleService<S>>>::Service>>::Service as Service<
        Task<<FB as BackendConfig>::Args>,
    >>::Error: Into<BoxDynError> + Send + Sync + 'static,
    <<FB::Layer as Layer<<M as Layer<LifecycleService<S>>>::Service>>::Service as Service<
        Task<<FB as BackendConfig>::Args>,
    >>::Response: Send + Sync + 'static,
{
    /// Run the worker until completion
    ///
    /// Backend errors return immediately, dropping owned in-flight futures and
    /// marking a started worker's context terminated. After an error there is
    /// no further task draining or backend-close polling; pending
    /// acknowledgements may be cancelled. Separately spawned work can outlive
    /// the worker.
    ///
    /// For graceful shutdown, request [`WorkerContext::stop`] and keep driving
    /// the worker so its tasks can finish and its backend can close.
    ///
    /// # Example
    /// ```no_run
    /// # use miju_core::error::BoxDynError;
    /// # use miju_core::backend::memory::MemoryStorage;
    /// # use miju_core::backend::TaskSink;
    /// # use miju_core::worker::builder::WorkerBuilder;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), BoxDynError> {
    ///     let mut storage = MemoryStorage::new();
    ///     for i in 0..5 {
    ///         storage.push(i).await?;
    ///     }
    ///
    ///     async fn handler(task: u32) {
    ///         println!("Processing task: {task}");
    ///     }
    ///
    ///     let worker = WorkerBuilder::new("worker-1")
    ///         .backend(storage)
    ///         .build(handler);
    ///
    ///     worker.run().await?;
    ///     Ok(())
    /// }
    /// ```
    pub async fn run(self) -> Result<(), WorkerError> {
        let mut stream = self.stream();
        while let Some(res) = stream.next().await {
            match res {
                Ok(_) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Run the worker until a shutdown signal future is complete.
    ///
    /// A successful signal requests graceful shutdown. A failed signal returns
    /// its error and drops the worker through the fail-fast teardown described
    /// by [`run`](Self::run). Dropping the returned future also drops owned work
    /// without driving backend close.
    pub async fn run_until<Fut, Err>(mut self, signal: Fut) -> Result<(), WorkerError>
    where
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        FB: Send,
        M: Send,
        Err: Into<WorkerError> + Send + 'static,
    {
        let shutdown = self.shutdown.take().unwrap_or_default();
        let terminator = shutdown.shutdown_after(signal);
        let c = self.context.clone();
        let worker = self.run();
        futures_util::try_join!(
            worker,
            terminator
                .map_ok(|_| if c.is_terminated() { Ok(()) } else { c.stop() })
                .map_err(|e| e.into()),
        )
        .map(|_| ())
    }

    /// Run the worker alongside a context-aware control future.
    ///
    /// *Note*: Using this function requires you to call `ctx.stop()` in the future to completely stop the worker.
    ///
    /// A control-future error is preserved and drops the worker through the
    /// fail-fast teardown described by [`run`](Self::run). Dropping the returned
    /// future also drops owned work without driving backend close.
    ///
    /// This can also be very powerful with pausing and resuming the worker using the context.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    ///
    /// # use miju_core::{worker::builder::WorkerBuilder, backend::memory::MemoryStorage};
    /// # use miju_core::error::BoxDynError;
    /// # use miju_core::backend::TaskSink;
    /// # use std::time::Duration;
    /// # use tokio::time::sleep;
    /// # use miju_core::error::WorkerError;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), BoxDynError> {
    ///     let mut storage = MemoryStorage::new();
    ///     for i in 0..5 {
    ///         storage.push(i).await?;
    ///     }
    ///     async fn handler(task: u32) {
    ///         println!("Processing task: {task}");
    ///     }
    ///     let worker = WorkerBuilder::new("worker-1")
    ///         .backend(storage)
    ///         .build(handler);
    ///     worker.run_with_ctx(|ctx| async move {
    ///         sleep(Duration::from_secs(1)).await;
    ///         ctx.stop()?;
    ///         Ok(())
    ///     }).await?;
    ///     Ok(())
    /// }
    /// ```
    pub async fn run_with_ctx<F, Fut>(mut self, mut fut: F) -> Result<(), WorkerError>
    where
        F: FnMut(WorkerContext) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), WorkerError>> + Send,
        FB: Send,
        M: Send,
    {
        let shutdown = self.shutdown.take().unwrap_or_default();
        let terminator = shutdown.shutdown_after(fut(self.context.clone()));
        let worker = self.run().boxed();
        futures_util::try_join!(terminator.map_ok(|_| ()), worker).map(|_| ())
    }

    /// Returns a stream that will yield events as they occur within the worker's lifecycle
    ///
    /// The stream owns the execution after it successfully starts the context.
    /// Dropping it drops owned in-flight futures and marks that context
    /// terminated, without further backend-close polling. Teardown itself emits
    /// no Stop/Exit events. Unpolled streams and failed starts do not terminate
    /// an existing execution that shares the context. A failed start yields its
    /// error once and ends the stream. Separately spawned work may continue.
    ///
    /// Backend errors are yielded as `Err` items. Keeping the stream alive
    /// retains execution ownership; [`run`](Self::run) instead returns on the
    /// first such error and drops the stream. Normal shutdown requires driving
    /// the stream after requesting [`WorkerContext::stop`].
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use miju_core::error::BoxDynError;
    /// # use miju_core::backend::memory::MemoryStorage;
    /// # use miju_core::worker::builder::WorkerBuilder;
    /// # use miju_core::backend::TaskSink;
    /// # use futures_util::StreamExt;
    /// #[tokio::main]
    /// async fn main() -> Result<(), BoxDynError> {
    ///     let mut storage = MemoryStorage::new();
    ///     for i in 0..5 {
    ///         storage.push(i).await?;
    ///     }
    ///     async fn handler(task: u32) {
    ///         println!("Processing task: {task}");
    ///     }
    ///     let worker = WorkerBuilder::new("worker-1")
    ///         .backend(storage)
    ///         .build(handler);
    ///     let mut stream = worker.stream();
    ///     while let Some(evt) = stream.next().await {
    ///         println!("Event: {:?}", evt);
    ///     }
    ///     Ok(())
    /// }
    /// ```
    pub fn stream(
        mut self,
    ) -> impl Stream<Item = Result<Event, WorkerError>> + use<Args, S, M, FB> {
        let ctx = &mut self.context;
        // Each run opts in independently, even when a monitor reuses its context.
        ctx.backend_maintenance = Default::default();
        ctx.bind_service::<M::Service>();
        let mut backend = self.backend;
        let event_handler = self.event_handler;
        ctx.add_listener(event_handler);
        let backend_middleware = backend.middleware(ctx);

        struct ServiceBuilder<L> {
            layer: L,
        }

        impl<L> ServiceBuilder<L> {
            fn layer<T>(self, layer: T) -> ServiceBuilder<Stack<T, L>> {
                ServiceBuilder {
                    layer: Stack::new(layer, self.layer),
                }
            }
            fn service<S>(&self, service: S) -> L::Service
            where
                L: Layer<S>,
            {
                self.layer.layer(service)
            }
        }

        let svc = ServiceBuilder {
            layer: Data::new(ctx.clone()),
        };
        let service = svc
            // backend middleware should be the next layer so it can observe all requests released by user middleware
            .layer(backend_middleware)
            // pass the user defined middleware
            .layer(self.middleware)
            // A lifecycle service that
            // - when all layers are ready, inform the worker its ready to accept tasks
            // - Track all tasks to allow graceful shutdowns
            // - increment the attempt count on the first poll
            // - Generate a task token
            .layer(LifecycleLayer::new(ctx.clone()))
            .service(self.service);
        let w = ctx.clone();
        StreamExt::inspect(
            WorkerStream::new(service, backend, ctx, self.capacity),
            move |res| match &res {
                Ok(e) => {
                    w.emit_event(e);
                }
                Err(_e) => {
                    error!("WorkerError: {_e}");
                }
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::ready,
        ops::Deref,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        task::Poll,
        time::Duration,
    };

    use super::*;
    use crate::{
        backend::{TaskSink, ext::BackendExt, memory::MemoryStorage},
        task::ExecutionContext,
        worker::{
            builder::WorkerBuilder,
            ext::{
                ack::{Acknowledge, AcknowledgementExt},
                circuit_breaker::CircuitBreaker,
                event_listener::EventListenerExt,
                long_running::LongRunningExt,
            },
        },
    };
    use futures_channel::mpsc::SendError;
    use futures_core::future::BoxFuture;
    use tokio::sync::{Notify, oneshot};

    #[cfg(feature = "task-context")]
    use crate::task::context::TaskContext;

    const ITEMS: u32 = 100;

    #[tokio::test]
    async fn basic_worker_run() {
        let mut in_memory = MemoryStorage::new();
        for i in 0..ITEMS {
            in_memory.push(i).await.unwrap();
        }

        #[derive(Clone, Debug, Default)]
        struct Count(Arc<AtomicUsize>);

        impl Deref for Count {
            type Target = Arc<AtomicUsize>;
            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        async fn task(
            task: u32,
            worker: WorkerContext,
            count: Data<Count>,
            #[cfg(feature = "task-context")] ctx: TaskContext,
        ) -> Result<(), BoxDynError> {
            #[cfg(feature = "task-context")]
            tokio::spawn(ctx.run_until_executed(async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                // Because the task stops after 2 seconds
                println!("This is never called");
            }));
            tokio::time::sleep(Duration::from_secs(2)).await;
            count.fetch_add(1, Ordering::Relaxed);
            if task == ITEMS - 1 {
                worker.stop().unwrap();
                Err("Worker stopped!")?;
            }

            #[cfg(feature = "task-context")]

            println!("Elapsed: {:?}", ctx.elapsed());
            Ok(())
        }

        #[derive(Debug, Clone)]
        struct MyAcknowledger;

        impl Acknowledge<()> for MyAcknowledger {
            type Error = SendError;
            type Future = BoxFuture<'static, Result<(), SendError>>;
            fn ack(
                &mut self,
                res: &Result<(), BoxDynError>,
                ctx: &ExecutionContext,
            ) -> Self::Future {
                println!("{res:?}, {ctx:?}");
                // Call webhook with the result and ctx?
                ready(Ok(())).boxed()
            }
        }

        let worker = WorkerBuilder::new("rango-tango")
            .backend(in_memory)
            .data(Count::default())
            .break_circuit()
            .long_running()
            .ack_with(MyAcknowledger)
            .on_event(|wrk, ev| {
                println!("On Event = {ev:?} from {}", wrk.name());
            })
            .build(task);
        worker.run().await.unwrap();
    }

    #[tokio::test]
    async fn basic_worker_stream() {
        let mut in_memory = MemoryStorage::new();

        for i in 0..ITEMS {
            in_memory.push(i).await.unwrap();
        }

        #[derive(Clone, Debug, Default)]
        struct Count(Arc<AtomicUsize>);

        impl Deref for Count {
            type Target = Arc<AtomicUsize>;
            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        async fn task(task: u32, count: Data<Count>, worker: WorkerContext) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            count.fetch_add(1, Ordering::Relaxed);
            if task == ITEMS - 1 {
                worker.stop().unwrap();
            }
        }
        let worker = WorkerBuilder::new("rango-tango")
            .backend(in_memory)
            .data(Count::default())
            .break_circuit()
            .long_running()
            .on_event(|wrk, ev| {
                println!("CTX {:?}, On Event = {ev:?}", wrk.name());
            })
            .build(task);
        let mut event_stream = worker.stream();
        while let Some(Ok(ev)) = event_stream.next().await {
            println!("On Event = {ev:?}");
        }
    }

    #[tokio::test]
    async fn with_shutdown_signal() {
        let mut in_memory = MemoryStorage::new();
        for i in 0..ITEMS {
            in_memory.push(i).await.unwrap();
        }

        async fn task(_: u32) -> Result<(), BoxDynError> {
            Ok(())
        }

        let worker = WorkerBuilder::new("rango-tango")
            .backend(in_memory)
            .on_event(|wrk, ev| {
                println!("On Event = {ev:?} from {}", wrk.name());
            })
            .build(task);
        let signal = async {
            let ctrl_c = tokio::signal::ctrl_c().map_err(|e| e.into());
            let timeout = tokio::time::sleep(Duration::from_secs(5)).map(|_| {
                Err::<(), WorkerError>(WorkerError::IoError(std::io::Error::other("Timeout")))
            });
            let _ = futures_util::try_join!(ctrl_c, timeout)?;
            Ok::<(), WorkerError>(())
        };
        let res = worker.run_until(signal).await;
        match res {
            Err(WorkerError::IoError(_)) => {
                println!("Worker exited gracefully");
            }
            _ => panic!("Expected graceful exit error"),
        }
    }

    #[tokio::test]
    async fn run_until_preserves_termination_after_eof_and_late_signal() {
        let ctx = WorkerContext::new("eof-and-late-signal");
        let (send, receive) = oneshot::channel::<()>();
        let worker = WorkerBuilder::new(&ctx)
            .backend(futures_util::stream::empty::<Result<u32, std::io::Error>>().boxed())
            .build(|_: u32| async {});
        let run = worker.run_until(async move {
            receive.await.unwrap();
            Ok::<(), WorkerError>(())
        });
        tokio::pin!(run);

        assert!(run.as_mut().now_or_never().is_none());
        assert!(ctx.is_terminated());
        send.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), run)
            .await
            .unwrap()
            .unwrap();
        assert!(ctx.is_terminated());
    }

    #[tokio::test]
    async fn handler_errors_are_events_and_eof_completes_shutdown() {
        let backend = futures_util::stream::iter([Ok::<_, std::io::Error>(7u32)]).boxed();
        let ctx = WorkerContext::new("events-and-eof");
        let worker = WorkerBuilder::new(&ctx)
            .backend(backend)
            .build(|_: u32| async { Err::<(), _>(std::io::Error::other("handler")) });
        let mut events = worker.stream();
        assert!(matches!(events.next().await, Some(Ok(Event::Start))));
        let Some(Ok(Event::Error(error))) = events.next().await else {
            panic!("handler error must be emitted as an event");
        };
        assert_eq!(error.to_string(), "handler");
        assert_eq!(ctx.task_count(), 0);
        assert!(matches!(
            events.next().now_or_never(),
            Some(Some(Ok(Event::Exit)))
        ));
        assert!(events.next().await.is_none());
        assert!(ctx.is_terminated());
    }

    #[tokio::test]
    async fn eof_waits_for_inflight_tasks_and_backend_close_before_stopping() {
        let task_gate = Arc::new(Notify::new());
        let close_gate = Arc::new(Notify::new());
        let eof_seen = Arc::new(AtomicBool::new(false));
        let close_started = Arc::new(AtomicBool::new(false));
        let stops = Arc::new(AtomicUsize::new(0));
        let observed_eof = eof_seen.clone();
        let mut next_task = Some(7u32);
        let backend = futures_util::stream::poll_fn(move |_| {
            let task = next_task.take();
            if task.is_none() {
                observed_eof.store(true, Ordering::SeqCst);
            }
            Poll::Ready(task.map(Ok::<_, std::io::Error>))
        })
        .boxed()
        .before_stop({
            let gate = close_gate.clone();
            let started = close_started.clone();
            move |_| {
                started.store(true, Ordering::SeqCst);
                let gate = gate.clone();
                async move {
                    gate.notified().await;
                    Ok(())
                }
            }
        });
        let ctx = WorkerContext::new("eof-drains-before-stop");
        let worker = WorkerBuilder::new(&ctx)
            .backend(backend)
            .on_event({
                let stops = stops.clone();
                move |_, event| {
                    if matches!(event, Event::Stop) {
                        stops.fetch_add(1, Ordering::SeqCst);
                    }
                }
            })
            .build({
                let gate = task_gate.clone();
                move |_: u32| {
                    let gate = gate.clone();
                    async move { gate.notified().await }
                }
            });
        let mut events = worker.stream();
        assert!(matches!(events.next().await, Some(Ok(Event::Start))));
        assert!(events.next().now_or_never().is_none());
        assert!(eof_seen.load(Ordering::SeqCst));
        assert_eq!(ctx.task_count(), 1);
        assert!(!close_started.load(Ordering::SeqCst));
        assert!(ctx.is_running());

        task_gate.notify_one();
        assert!(matches!(events.next().await, Some(Ok(Event::Success(_)))));
        assert_eq!(ctx.task_count(), 0);
        assert!(events.next().now_or_never().is_none());
        assert!(close_started.load(Ordering::SeqCst));
        assert!(ctx.is_running());
        assert_eq!(stops.load(Ordering::SeqCst), 0);

        close_gate.notify_one();
        assert!(matches!(
            events.next().now_or_never(),
            Some(Some(Ok(Event::Exit)))
        ));
        assert_eq!(stops.load(Ordering::SeqCst), 1);
        assert!(ctx.is_terminated());
        assert!(events.next().await.is_none());
    }

    #[tokio::test]
    async fn stopping_closed_memory_storage_drains_a_handler_before_eof() {
        use crate::backend::memory::MemorySink;
        use futures_util::SinkExt;
        let gate = Arc::new(Notify::new());
        let (sender, receiver) = futures_channel::mpsc::unbounded::<Task<u32>>();
        let mut producer = MemorySink::new(Arc::new(futures_util::lock::Mutex::new(Box::new(
            sender.sink_map_err(Into::into),
        ))));
        let mut backend = MemoryStorage::new_with(producer.clone(), receiver.boxed());
        backend.push(7u32).await.unwrap();
        let ctx = WorkerContext::new("stop-closed-memory");
        ctx.backend_maintenance.store(true, Ordering::SeqCst);
        let worker = WorkerBuilder::new(&ctx).backend(backend).build({
            let gate = gate.clone();
            move |_: u32| {
                let gate = gate.clone();
                async move { gate.notified().await }
            }
        });
        let mut events = Box::pin(worker.stream());
        assert!(matches!(events.next().await, Some(Ok(Event::Start))));
        assert!(events.next().now_or_never().is_none());
        assert_eq!(ctx.task_count(), 1);
        producer.close().await.unwrap();
        ctx.stop().unwrap();
        let waiting = events.next().now_or_never();
        assert!(
            waiting.is_none(),
            "stopping must not recheck a closed producer: {waiting:?}"
        );
        assert_eq!(ctx.task_count(), 1);
        gate.notify_one();
        assert!(matches!(events.next().await, Some(Ok(Event::Success(_)))));
        assert!(matches!(events.next().await, Some(Ok(Event::Exit))));
        assert!(ctx.is_terminated());
    }

    #[tokio::test]
    async fn backend_errors_escape_run_as_worker_errors() {
        let backend =
            futures_util::stream::iter([Err::<u32, _>(std::io::Error::other("backend"))]).boxed();
        let error = WorkerBuilder::new("backend-error")
            .backend(backend)
            .build(|_: u32| async {})
            .run()
            .await
            .unwrap_err();
        assert!(matches!(error, WorkerError::BackendError(_)));
        assert_eq!(error.to_string(), "Failed to poll backend: backend");
    }

    #[tokio::test]
    async fn middleware_runs_in_insertion_order_before_lifecycle_polling() {
        use crate::task::attempt::Attempt;
        use std::sync::Mutex;
        use tower::util::MapRequestLayer;
        let calls = Arc::new(Mutex::new(Vec::new()));
        let first = calls.clone();
        let second = calls.clone();
        let handler = calls.clone();
        let mut backend = MemoryStorage::new();
        backend.push(7u32).await.unwrap();
        WorkerBuilder::new("layer-order")
            .backend(backend)
            .layer(MapRequestLayer::new(move |task: Task<u32>| {
                first.lock().unwrap().push(("first", task.attempt()));
                task
            }))
            .layer(MapRequestLayer::new(move |task: Task<u32>| {
                second.lock().unwrap().push(("second", task.attempt()));
                task
            }))
            .build(move |_: u32, attempt: Attempt, worker: WorkerContext| {
                let handler = handler.clone();
                async move {
                    handler.lock().unwrap().push(("handler", attempt.current()));
                    worker.stop().unwrap();
                }
            })
            .run()
            .await
            .unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            [("first", 0), ("second", 0), ("handler", 1)]
        );
    }
}
