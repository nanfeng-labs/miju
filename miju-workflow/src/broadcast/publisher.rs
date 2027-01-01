use std::{any::Any, fmt, future::poll_fn, marker::PhantomData, panic::AssertUnwindSafe};

use futures_sink::Sink;
use futures_util::{FutureExt, SinkExt};
use miju_core::{
    backend::{
        BackendConfig, WireFormatBackend,
        codec::Codec,
        finalize::{DurableBackend, FinalizeBackend},
    },
    error::BoxDynError,
    task::{
        Task,
        builder::TaskBuilder,
        task_id::{GenerateId, TaskId},
    },
};

/// Sends each publication to every subscriber of a broadcast.
///
/// Created by [`Broadcast::publisher`](super::Broadcast::publisher). It owns its
/// own clones of the subscriber backends, so publishers on different threads do
/// not contend for a lock in this layer.
pub struct Publisher<Args, B> {
    members: Vec<Member<B>>,
    _marker: PhantomData<fn(Args)>,
}

#[derive(Clone)]
struct Member<B> {
    subscriber: String,
    /// Never sent through directly: each send uses a clone of it.
    backend: B,
    /// Set once a send to this subscriber panicked. The backend's state is
    /// then unknown, so this publisher does not send to it again.
    panicked: bool,
}

impl<Args, B> Publisher<Args, B> {
    pub(super) fn new(members: Vec<(String, B)>) -> Self {
        let members = members
            .into_iter()
            .map(|(subscriber, backend)| Member {
                subscriber,
                backend,
                panicked: false,
            })
            .collect();
        Self {
            members,
            _marker: PhantomData,
        }
    }
}

impl<Args, B, Compact> Publisher<Args, B>
where
    B: Sink<Task<Compact>>
        + WireFormatBackend<Compact = Compact>
        + BackendConfig<Args = Args>
        + Clone
        + Unpin,
    B::Error: Into<BoxDynError>,
    B::Codec: Codec<Args, Compact = Compact>,
    <B::Codec as Codec<Args>>::Error: Into<BoxDynError>,
    B::Kind: FinalizeBackend<B, Args, Backend = DurableBackend<B, Args>>,
    B::Id: GenerateId,
    Compact: Clone,
{
    /// Publishes `args` once: encodes it once and sends one task, with a fresh
    /// task ID, to every subscriber in declaration order.
    ///
    /// Each send has the same guarantees as sending a task to that backend
    /// directly, for example with `TaskSink::push`. It goes through a fresh
    /// clone of the subscriber's handle, which is dropped when the send ends,
    /// panics or is cancelled, so the backend releases anything the handle
    /// held, such as a lock or its turn on a shared sink. Success means each
    /// listed delivery was accepted by its backend, not that any handler ran. A
    /// subscriber whose send fails is recorded in [`PublishReceipt::failures`],
    /// with the task ID and a [`FailureKind`] saying whether the backend may
    /// still hold the task. A failure does not stop delivery to the others, and
    /// there is no rollback. The next publication sends to that subscriber
    /// again.
    ///
    /// A panic while sending to one subscriber is caught, so the other
    /// subscribers still receive the task. This publisher then stops sending to
    /// that subscriber and reports later publications to it as
    /// [`FailureKind::Disabled`]; a new publisher from
    /// [`Broadcast::publisher`](super::Broadcast::publisher) tries it again.
    /// Catching requires the default `panic = "unwind"` strategy.
    ///
    /// Sends are awaited one at a time, so a backend that applies backpressure
    /// delays the subscribers after it. Dropping the future before it completes
    /// can leave the task with some subscribers and not others, and the receipt
    /// is lost. A broadcast without subscribers returns an empty receipt.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError::Codec`] if encoding fails. Nothing is sent in
    /// that case.
    pub async fn publish(&mut self, args: Args) -> Result<PublishReceipt, PublishError> {
        let publication_id = B::Id::generate();
        let mut receipt = PublishReceipt {
            publication_id,
            deliveries: Vec::with_capacity(self.members.len()),
            failures: Vec::new(),
        };
        let Some(first) = self.members.first() else {
            return Ok(receipt);
        };
        let compact = first
            .backend
            .codec()
            .encode(&args)
            .map_err(|error| PublishError::Codec(error.into()))?;
        drop(args);
        for member in &mut self.members {
            let subscriber = member.subscriber.clone();
            let task_id = B::Id::generate();
            if member.panicked {
                receipt.failures.push(DeliveryFailure {
                    subscriber,
                    task_id,
                    kind: FailureKind::Disabled,
                    error: "sending to this subscriber panicked during an earlier publication"
                        .into(),
                });
                continue;
            }
            let task = TaskBuilder::new(compact.clone())
                .task_id(task_id.clone())
                .build();
            // `handed_over` records how far the send got if it panics.
            let mut handed_over = false;
            let template = &member.backend;
            let sent = AssertUnwindSafe(async {
                // Each send uses its own clone, dropped when the send ends,
                // panics or is cancelled, so the backend releases whatever it
                // held. Cloning is part of the send, so a panic there is
                // contained like any other.
                let mut backend = template.clone();
                poll_fn(|cx| backend.poll_ready_unpin(cx))
                    .await
                    .map_err(|error| (FailureKind::NotSent, error.into()))?;
                // The `Sink` contract does not say whether a failed
                // `start_send` kept the task, so it counts as unconfirmed.
                handed_over = true;
                backend
                    .start_send_unpin(task)
                    .map_err(|error| (FailureKind::Unconfirmed, error.into()))?;
                backend
                    .flush()
                    .await
                    .map_err(|error| (FailureKind::Unconfirmed, error.into()))
            })
            .catch_unwind()
            .await;
            let (kind, error) = match sent {
                Ok(Ok(())) => {
                    receipt.deliveries.push(Delivery {
                        subscriber,
                        task_id,
                    });
                    continue;
                }
                Ok(Err(failure)) => failure,
                Err(panic) => {
                    member.panicked = true;
                    let kind = if handed_over {
                        FailureKind::Unconfirmed
                    } else {
                        FailureKind::NotSent
                    };
                    let error = panic_error(panic.as_ref());
                    if let Err(nested) = std::panic::catch_unwind(AssertUnwindSafe(|| drop(panic)))
                    {
                        // Dropping this one could panic again, so leak it.
                        let _leaked = std::mem::ManuallyDrop::new(nested);
                    }
                    (kind, error)
                }
            };
            receipt.failures.push(DeliveryFailure {
                subscriber,
                task_id,
                kind,
                error,
            });
        }
        Ok(receipt)
    }
}

fn panic_error(panic: &(dyn Any + Send)) -> BoxDynError {
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("a non-string payload");
    format!("sending to this subscriber panicked: {message}").into()
}

impl<Args, B: Clone> Clone for Publisher<Args, B> {
    fn clone(&self) -> Self {
        Self {
            members: self.members.clone(),
            _marker: PhantomData,
        }
    }
}

impl<Args, B> fmt::Debug for Publisher<Args, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let subscribers: Vec<_> = self.members.iter().map(|m| &m.subscriber).collect();
        f.debug_struct("Publisher")
            .field("subscribers", &subscribers)
            .finish_non_exhaustive()
    }
}

/// The result of one [`Publisher::publish`] call.
#[derive(Debug)]
pub struct PublishReceipt {
    /// Identity of the publication. Deliveries have their own task IDs.
    pub publication_id: TaskId,
    /// Subscribers whose backend accepted the task, in declaration order.
    pub deliveries: Vec<Delivery>,
    /// Subscribers whose delivery failed, in declaration order.
    pub failures: Vec<DeliveryFailure>,
}

/// One task sent to one subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    /// The subscriber's name.
    pub subscriber: String,
    /// The task ID of this delivery, for example to wait for its result.
    pub task_id: TaskId,
}

/// A subscriber whose delivery failed.
#[derive(Debug)]
pub struct DeliveryFailure {
    /// The subscriber's name.
    pub subscriber: String,
    /// The task ID this delivery was given. Only an
    /// [`Unconfirmed`](FailureKind::Unconfirmed) task can exist under it.
    pub task_id: TaskId,
    /// How far the send got.
    pub kind: FailureKind,
    /// The backend's error, the panic message, or a description for
    /// [`Disabled`](FailureKind::Disabled).
    pub error: BoxDynError,
}

/// How far a failed delivery got, which decides whether it is safe to send
/// the task again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FailureKind {
    /// The backend reported an error, or panicked, before taking the task, so
    /// nothing was enqueued. Sending it again cannot create a duplicate.
    NotSent,
    /// The backend took the task and then reported an error or panicked, so
    /// the task may still be delivered. Look it up by
    /// [`DeliveryFailure::task_id`] before sending it again.
    Unconfirmed,
    /// Sending to this subscriber panicked during an earlier publication by
    /// this publisher, so it did not try again. Nothing was enqueued.
    Disabled,
}

/// Errors returned by [`Publisher::publish`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PublishError {
    /// Encoding the arguments failed; nothing was sent.
    #[error("failed to encode the publication: {0}")]
    Codec(#[source] BoxDynError),
}
