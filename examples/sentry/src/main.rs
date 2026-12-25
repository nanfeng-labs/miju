//! Report simulated failures with per-task hubs, breadcrumbs, and performance spans.

use std::{fmt, time::Duration};

use email_service::{Email, example_good_email};
use miju::{layers::sentry::SentryLayer, prelude::*};
use sentry_tower::NewSentryLayer;
use tracing_subscriber::{filter::LevelFilter, prelude::*};

#[derive(Debug)]
struct DeliveryRejected(String);

impl fmt::Display for DeliveryRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "simulated delivery rejected for {}", self.0)
    }
}

impl std::error::Error for DeliveryRejected {}

macro_rules! progress {
    ($message:literal, $percent:expr) => {
        tracing::info!(progress = $percent, $message);
    };
}

async fn deliver(email: Email) -> Result<(), DeliveryRejected> {
    let parent = sentry::configure_scope(|scope| scope.get_span());
    let transaction = sentry::start_transaction(sentry::TransactionContext::continue_from_span(
        "email.send",
        "miju.job",
        parent.clone(),
    ));
    sentry::configure_scope(|scope| scope.set_span(Some(transaction.clone().into())));
    tracing::info!(recipient = email.to, "Starting simulated delivery");

    let dns = transaction.start_child("dns", "Look up mail configuration");
    progress!("Checking mail configuration", 10);
    tokio::time::sleep(Duration::from_millis(1_008)).await;
    progress!("Mail configuration found", 20);
    dns.finish();

    let provider = transaction.start_child("provider", "Read delivery provider settings");
    tokio::time::sleep(Duration::from_millis(712)).await;
    progress!("Provider settings loaded", 30);
    provider.finish();

    let user = transaction.start_child("user", "Load recipient details");
    tokio::time::sleep(Duration::from_millis(100)).await;
    progress!("Recipient found", 50);
    // These spans are children of the user lookup, not siblings on the transaction.
    let database = user.start_child("user.database", "Read recipient database");
    tracing::warn!("Inspecting additional recipient records");
    tokio::time::sleep(Duration::from_millis(209)).await;
    database.finish();
    let lookup = user.start_child("user.by_id", "Resolve recipient identifier");
    tokio::time::sleep(Duration::from_millis(120)).await;
    lookup.finish();
    user.finish();

    tracing::warn!("Simulated delivery rejected");
    transaction.set_status(sentry::protocol::SpanStatus::InvalidArgument);
    transaction.finish();
    // Restore the outer task transaction before SentryLayer captures the error.
    sentry::configure_scope(|scope| scope.set_span(parent));
    Err(DeliveryRejected(email.to))
}

async fn run_worker(
    signal: impl Future<Output = std::io::Result<()>> + Send + 'static,
) -> Result<(), BoxDynError> {
    let mut backend = MemoryStorage::new();
    for recipient in ["first@example.com", "second@example.com"] {
        backend
            .push(Email {
                to: recipient.to_owned(),
                ..example_good_email()
            })
            .await?;
    }
    WorkerBuilder::new("email-errors")
        // Consume the very backend populated above.
        .backend(backend)
        // A separate hub for every task prevents concurrent breadcrumbs and
        // task metadata from leaking into each other's events.
        .layer(NewSentryLayer::new_from_top())
        .layer(SentryLayer::new())
        .enable_tracing()
        .concurrency(2)
        .build(deliver)
        .run_until(signal)
        .await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), BoxDynError> {
    let dsn: sentry::types::Dsn = std::env::var("SENTRY_DSN")
        .map_err(|_| "Set SENTRY_DSN before running this example")?
        .parse()?;
    // Sample every event and transaction so both demonstration tasks are visible.
    // Keep the guard until after worker shutdown so the transport can drain.
    let _guard = sentry::init((
        dsn,
        sentry::ClientOptions::new()
            .sample_rate(1.0)
            .traces_sample_rate(1.0)
            .maybe_release(sentry::release_name!()),
    ));
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_target(false))
        // SentryLayer reports handler errors; tracing adds breadcrumbs, avoiding
        // a duplicate event for the same failure logged by the tracing middleware.
        .with(sentry_tracing::SpanLayer::new().with_filter(LevelFilter::INFO))
        .with(sentry_tracing::BreadcrumbLayer::new())
        .init();
    tracing::info!("Two simulated tasks will fail; press Ctrl+C after their progress logs");
    run_worker(tokio::signal::ctrl_c()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use sentry::{
        SentryFutureExt,
        protocol::{Context as SentryContext, EnvelopeItem},
        test::with_captured_events,
    };
    use std::{future::poll_fn, io, sync::Arc};
    use tracing::instrument::WithSubscriber;

    #[tokio::test]
    async fn errors_breadcrumbs_and_nested_spans_are_captured_without_network() {
        let transport = sentry::test::TestTransport::new();
        let options = sentry::ClientOptions::new()
            .dsn("https://public@example.invalid/1")
            .transport(transport.clone())
            .sample_rate(1.0)
            .traces_sample_rate(1.0);
        let hub = Arc::new(sentry::Hub::new(
            Some(Arc::new(options.into())),
            Arc::new(Default::default()),
        ));
        let subscriber = tracing_subscriber::registry()
            .with(sentry_tracing::SpanLayer::new().with_filter(LevelFilter::INFO))
            .with(sentry_tracing::BreadcrumbLayer::new());
        let signal = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(())
        };
        run_worker(signal)
            .bind_hub(hub)
            .with_subscriber(subscriber)
            .await
            .unwrap();
        let items: Vec<_> = transport
            .fetch_and_clear_envelopes()
            .into_iter()
            .flat_map(sentry::Envelope::into_items)
            .collect();
        let events: Vec<_> = items
            .iter()
            .filter_map(|item| match item {
                EnvelopeItem::Event(event) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(events.len(), 2);
        assert_ne!(events[0].event_id, events[1].event_id);
        for event in events {
            assert!(event.contexts.contains_key("task"));
            assert!(event.tags.contains_key("queue"));
            let recipients: Vec<_> = event
                .breadcrumbs
                .iter()
                .filter_map(|crumb| crumb.data.get("recipient"))
                .collect();
            assert_eq!(
                recipients.len(),
                1,
                "each task must have only its own recipient breadcrumb"
            );
            assert!(
                event
                    .breadcrumbs
                    .iter()
                    .any(|crumb| crumb.data.contains_key("progress"))
            );
        }
        let transactions: Vec<_> = items
            .iter()
            .filter_map(|item| match item {
                EnvelopeItem::Transaction(transaction) => Some(transaction),
                _ => None,
            })
            .collect();
        assert_eq!(transactions.len(), 4);
        let deliveries: Vec<_> = transactions
            .iter()
            .filter(|tx| tx.name.as_deref() == Some("email.send"))
            .collect();
        assert_eq!(deliveries.len(), 2);
        for transaction in deliveries {
            assert_eq!(transaction.spans.len(), 5);
            let user = transaction
                .spans
                .iter()
                .find(|span| span.op.as_deref() == Some("user"))
                .unwrap();
            let nested: Vec<_> = transaction
                .spans
                .iter()
                .filter(|span| span.parent_span_id == Some(user.span_id))
                .collect();
            assert_eq!(nested.len(), 2);
        }
    }

    #[test]
    fn task_that_moves_to_another_thread_reports_to_the_hub_it_started_on() {
        let transport = sentry::test::TestTransport::new();
        let options = sentry::ClientOptions::new()
            .dsn("https://public@example.invalid/1")
            .transport(transport.clone())
            .traces_sample_rate(1.0);
        // Without a bound hub, each runtime thread polls the task on its own one.
        let [first, second] = ["first", "second"].map(|thread| {
            let client = Arc::new(options.clone().into());
            let hub = Arc::new(sentry::Hub::new(Some(client), Arc::default()));
            let outer: sentry::TransactionOrSpan = sentry::Hub::run(hub.clone(), || {
                let context = sentry::TransactionContext::new(thread, "outer");
                sentry::start_transaction(context).into()
            });
            hub.configure_scope(|scope| {
                scope.set_span(Some(outer.clone()));
                scope.set_tag("thread", thread);
            });
            (hub, outer.get_trace_context().span_id)
        });
        let task_id = TaskId::from(7u64);
        let mut service = SentryLayer::new().layer(task_fn(|_: ()| async {
            tokio::task::yield_now().await;
            Err::<(), BoxDynError>(io::Error::other("task failed").into())
        }));
        let task = TaskBuilder::new(()).task_id(task_id.clone()).build();
        let mut future = Box::pin(service.call(task));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut poll_on = |hub: &Arc<sentry::Hub>| {
            sentry::Hub::run(hub.clone(), || future.as_mut().poll(&mut cx))
        };
        assert!(poll_on(&first.0).is_pending());
        assert!(poll_on(&second.0).is_ready());

        for (hub, outer) in [&first, &second] {
            let span = hub.configure_scope(|scope| scope.get_span()).unwrap();
            assert_eq!(span.get_trace_context().span_id, *outer);
        }
        let mut reports = 0;
        for item in transport
            .fetch_and_clear_envelopes()
            .into_iter()
            .flat_map(sentry::Envelope::into_items)
        {
            let (contexts, tags) = match item {
                EnvelopeItem::Event(event) => {
                    assert_eq!(event.event_id, task_id.to_uuid());
                    (event.contexts, event.tags)
                }
                EnvelopeItem::Transaction(transaction) => (transaction.contexts, transaction.tags),
                _ => continue,
            };
            let Some(SentryContext::Other(details)) = contexts.get("task") else {
                panic!("missing task context");
            };
            assert_eq!(details["task_id"], task_id.to_uuid().to_string());
            assert_eq!(tags["thread"], "first");
            reports += 1;
        }
        assert_eq!(reports, 2, "one error and one transaction");
    }

    #[test]
    fn emitted_attempt_count_preserves_the_full_task_count() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for attempt in [
            0,
            1,
            i32::MAX as usize,
            i32::MAX as usize + 1,
            u32::MAX as usize,
            usize::MAX,
        ] {
            let events = with_captured_events(|| {
                runtime.block_on(async {
                    let mut service = SentryLayer::new().layer(task_fn(|_: ()| async {
                        Err::<(), BoxDynError>(io::Error::other("task failed").into())
                    }));
                    let task = TaskBuilder::new(())
                        .task_id(7u64.into())
                        .attempt(attempt)
                        .build();
                    poll_fn(|cx| service.poll_ready(cx)).await.unwrap();
                    assert!(service.call(task).await.is_err());
                });
            });
            assert_eq!(events.len(), 1);
            let SentryContext::Other(details) = events[0].contexts.get("task").unwrap() else {
                panic!("missing task context");
            };
            assert_eq!(
                details["current_attempt"].as_u64(),
                Some(attempt as u64),
                "the reported count must match task attempt {attempt}"
            );
        }
    }
}
