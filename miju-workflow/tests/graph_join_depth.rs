//! A join runs once however long the branches that lead to it are.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::SinkExt;
use miju_core::{
    backend::ext::shared::Shared,
    error::WorkerError,
    task::{builder::TaskBuilder, task_id::TaskId},
    worker::{builder::WorkerBuilder, event::Event, ext::event_listener::EventListenerExt},
};
use miju_workflow::{GraphFlow, in_memory::InMemoryWorkflow};

type Backend = Shared<InMemoryWorkflow<Vec<u8>>>;

/// Run `graph` from input 7 for a while and return its join inputs and worker errors.
async fn run(
    graph: GraphFlow<Backend>,
    joined: Arc<Mutex<Vec<(u32, u32)>>>,
) -> (Vec<(u32, u32)>, Vec<String>) {
    let backend = InMemoryWorkflow::<Vec<u8>>::create();
    let mut producer = backend.clone();
    producer
        .send(
            TaskBuilder::new(b"7".to_vec())
                .task_id(TaskId::from_string("root"))
                .build(),
        )
        .await
        .unwrap();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = errors.clone();
    let worker = WorkerBuilder::new("graph")
        .backend(backend)
        .on_event(move |_, event| {
            if let Event::Error(error) = event {
                seen.lock().unwrap().push(error.to_string());
            }
        })
        .build(graph);
    worker
        .run_until(async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok::<(), WorkerError>(())
        })
        .await
        .unwrap();
    let joined = joined.lock().unwrap().clone();
    let errors = errors.lock().unwrap().clone();
    (joined, errors)
}

#[tokio::test]
async fn join_across_unequal_branches_runs_once_for_any_node_order() {
    for short_branch_last in [false, true] {
        let graph = GraphFlow::<Backend>::new("unequal");
        let entry = graph.add_task(|value: u32| async move { value });
        let add_long = |graph: &GraphFlow<Backend>| {
            let first = graph
                .add_task(|value: u32| async move { value + 1 })
                .depends_on(&entry);
            let second = graph
                .add_task(|value: u32| async move { value + 1 })
                .depends_on(&first);
            graph
                .add_task(|value: u32| async move { value + 1 })
                .depends_on(&second)
        };
        let add_short = |graph: &GraphFlow<Backend>| {
            graph
                .add_task(|value: u32| async move { value * 2 })
                .depends_on(&entry)
        };
        // Node indices follow insertion order, so this decides which predecessor
        // has the higher index.
        let (short, long) = if short_branch_last {
            let long = add_long(&graph);
            (add_short(&graph), long)
        } else {
            let short = add_short(&graph);
            (short, add_long(&graph))
        };
        let joined = Arc::new(Mutex::new(Vec::new()));
        let record = joined.clone();
        let _join = graph
            .add_task(move |(short, long): (u32, u32)| {
                record.lock().unwrap().push((short, long));
                async move { short + long }
            })
            .depends_on((&short, &long));

        let (joined, errors) = run(graph, joined).await;
        assert_eq!(
            joined,
            vec![(14, 10)],
            "short_branch_last={short_branch_last}"
        );
        assert!(errors.is_empty(), "{errors:?}");
    }
}

#[tokio::test]
async fn join_reached_directly_and_through_a_descendant_runs_once() {
    // `a -> mid -> join` and `a -> join`.
    for below_entry in [false, true] {
        let graph = GraphFlow::<Backend>::new("transitive");
        // Both join dependencies stay builders, so connect edges on clones.
        let a = graph.add_task(|value: u32| async move { value });
        if below_entry {
            let entry = graph.add_task(|value: u32| async move { value });
            a.clone().depends_on(&entry);
        }
        let mid = graph.add_task(|value: u32| async move { value + 1 });
        mid.clone().depends_on(&a);
        let joined = Arc::new(Mutex::new(Vec::new()));
        let record = joined.clone();
        let _join = graph
            .add_task(move |(a, mid): (u32, u32)| {
                record.lock().unwrap().push((a, mid));
                async move { a + mid }
            })
            .depends_on((&a, &mid));

        let (joined, errors) = run(graph, joined).await;
        assert_eq!(joined, vec![(7, 8)], "below_entry={below_entry}");
        assert!(errors.is_empty(), "{errors:?}");
    }
}

#[tokio::test]
async fn join_below_two_long_branches_runs_once() {
    // `c` and `z` are enqueued in different branches, which must agree on their
    // task IDs beforehand.
    let graph = GraphFlow::<Backend>::new("long-branches");
    let entry = graph.add_task(|value: u32| async move { value });
    let b = graph
        .add_task(|value: u32| async move { value })
        .depends_on(&entry);
    let x = graph
        .add_task(|value: u32| async move { value })
        .depends_on(&entry);
    let c = graph
        .add_task(|value: u32| async move { value })
        .depends_on(&b);
    let y = graph
        .add_task(|value: u32| async move { value })
        .depends_on(&x);
    let z = graph
        .add_task(|value: u32| async move { value })
        .depends_on(&y);
    let joined = Arc::new(Mutex::new(Vec::new()));
    let record = joined.clone();
    let _join = graph
        .add_task(move |(c, z): (u32, u32)| {
            record.lock().unwrap().push((c, z));
            async move { c + z }
        })
        .depends_on((&c, &z));

    let (joined, errors) = run(graph, joined).await;
    assert_eq!(joined, vec![(7, 7)]);
    assert!(errors.is_empty(), "{errors:?}");
}

#[tokio::test]
async fn a_failed_branch_is_reported_and_keeps_its_join_from_running() {
    for failing in [0, 1] {
        let graph = GraphFlow::<Backend>::new("failed-branch");
        let entry = graph.add_task(|value: u32| async move { value });
        let branch = |index: usize| {
            graph
                .add_task(move |value: u32| async move {
                    if index == failing {
                        Err("branch failed".to_owned())
                    } else {
                        Ok(value)
                    }
                })
                .depends_on(&entry)
        };
        let (left, right) = (branch(0), branch(1));
        let joined = Arc::new(Mutex::new(Vec::new()));
        let record = joined.clone();
        let _join = graph
            .add_task(move |(left, right): (u32, u32)| {
                record.lock().unwrap().push((left, right));
                async move { left + right }
            })
            .depends_on((&left, &right));

        let (joined, errors) = run(graph, joined).await;
        assert!(joined.is_empty(), "failing={failing}");
        // The branch itself, and the check that found it failed.
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert!(errors[0].contains("branch failed"), "{errors:?}");
        assert!(errors[1].contains("adjacent node failed"), "{errors:?}");
    }
}
