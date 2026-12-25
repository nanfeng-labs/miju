//! A delay that is too long to schedule fails its task, not the worker.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{FutureExt, StreamExt};
use miju_core::{
    backend::TaskSink,
    task::Task,
    worker::{
        builder::WorkerBuilder, context::WorkerContext, event::Event,
        ext::event_listener::EventListenerExt,
    },
};
use miju_file_storage::JsonStorage;
use miju_workflow::{
    SteppedFlow,
    in_memory::InMemoryWorkflow,
    sequential::{GoTo, StepContext, service::handle_step_result},
};

type Errors = Arc<Mutex<Vec<String>>>;

fn record_errors(errors: &Errors) -> impl Fn(&WorkerContext, &Event) + Send + Sync + use<> {
    let errors = errors.clone();
    move |_, event| {
        if let Event::Error(error) = event {
            errors.lock().unwrap().push(error.to_string());
        }
    }
}

#[tokio::test]
async fn overflowing_delay_steps_fail_their_task_and_keep_the_worker_running() {
    let backend = InMemoryWorkflow::create();
    let mut producer = backend.clone();
    // The first delay cannot be represented, so only the second task continues.
    producer.push(u64::MAX).await.unwrap();
    producer.push(0_u64).await.unwrap();
    let flow = SteppedFlow::new("computed-delay")
        .delay_with(|task: Task<u64>| Duration::from_secs(task.args))
        .and_then(async |value: u64, worker: WorkerContext| {
            assert_eq!(value, 0);
            worker.stop().unwrap();
        });
    let errors = Errors::default();
    let worker = WorkerBuilder::new("computed-delay")
        .backend(backend)
        .on_event(record_errors(&errors))
        .build(flow);
    tokio::time::timeout(Duration::from_secs(5), worker.run())
        .await
        .expect("the second task must reach the last step")
        .unwrap();
    let errors = errors.lock().unwrap();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("too long to schedule"), "{errors:?}");
}

#[tokio::test]
async fn an_overflowing_delay_transition_is_an_error_and_schedules_nothing() {
    let mut context = StepContext::new(JsonStorage::<u32>::new_temp().unwrap(), 0, true);
    let mut reader = context.backend.clone();
    let error = handle_step_result(&mut context, GoTo::DelayFor(Duration::MAX, 7_u32))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("too long to schedule"),
        "{error}"
    );
    assert!(reader.next().now_or_never().is_none());
}
