use pgsim_core::{coordinator, error, ids, lock_graph};

fn ne(workers: impl IntoIterator<Item = ids::WorkerId>) -> coordinator::NonEmptyWorkers {
    coordinator::NonEmptyWorkers::new(workers).unwrap()
}

#[test]
fn wait_cycle_rejects_empty_and_serde() {
    assert_eq!(
        lock_graph::WaitCycle::new(vec![]),
        Err(error::CoreError::EmptyWaitCycle)
    );
    assert!(serde_json::from_str::<lock_graph::WaitCycle>("[]").is_err());

    let cycle = lock_graph::WaitCycle::new(vec![ids::WorkerId(2), ids::WorkerId(1)]).unwrap();
    let json = serde_json::to_string(&cycle).unwrap();
    let decoded: lock_graph::WaitCycle = serde_json::from_str(&json).unwrap();

    assert_eq!(decoded, cycle);
    assert!(!decoded.is_empty());
    assert_eq!(decoded.len(), 2);
}

#[test]
fn lock_graph_detects_cycles_and_releases_holders() {
    let mut graph = lock_graph::LockGraph::new();
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);

    graph.record_wait(lock_graph::BlockerObservation {
        waiter: w2,
        blockers: ne([w1]),
    });
    graph.record_wait(lock_graph::BlockerObservation {
        waiter: w3,
        blockers: ne([w1, w2]),
    });

    assert!(graph.is_blocked(w2));
    assert_eq!(graph.blockers_of(w3), vec![w1, w2]);
    assert_eq!(graph.find_cycle(), None);

    let released = graph.release_holder(w1);

    assert_eq!(released, vec![w2]);
    assert!(!graph.is_blocked(w2));
    assert_eq!(graph.blockers_of(w3), vec![w2]);

    graph.record_wait(lock_graph::BlockerObservation {
        waiter: w2,
        blockers: ne([w3]),
    });

    let cycle = graph.find_cycle().expect("cycle expected");

    assert_eq!(cycle.as_slice(), &[w2, w3]);
}

#[test]
fn cascade_drain_deduplicates_and_tracks_wakeup_order() {
    let mut drain = lock_graph::CascadeDrain::new();
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);

    drain.enqueue(w2);
    drain.enqueue(w2);
    drain.enqueue(w1);

    assert_eq!(drain.next_to_poll(), Some(w2));
    drain.record_reblocked(w2);
    assert_eq!(drain.next_to_poll(), Some(w1));
    drain.record_ready(ids::WorkerId(99));
    assert_eq!(drain.wakeup_order(), &[]);
    drain.record_ready(w1);
    drain.record_ready(w1);
    assert!(drain.is_empty());
    assert_eq!(drain.wakeup_order(), &[w1]);
}
