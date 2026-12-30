use pgsim_core::{ids, lock_graph};

#[kani::proof]
#[kani::unwind(8)]
fn verify_lock_graph_cycle_edges_and_release() {
    let w0 = ids::WorkerId(0);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let workers = [w0, w1, w2];

    let mut graph = lock_graph::LockGraph::new();
    let mut reach = [[false; 3]; 3];

    for (from_idx, &waiter) in workers.iter().enumerate() {
        let mut blockers = Vec::new();
        for (to_idx, &target) in workers.iter().enumerate() {
            if kani::any() {
                blockers.push(target);
                reach[from_idx][to_idx] = true;
            }
        }

        if let Ok(non_empty) = pgsim_core::coordinator::NonEmptyWorkers::new(blockers) {
            graph.record_wait(lock_graph::BlockerObservation {
                waiter,
                blockers: non_empty,
            });
        }
    }

    for mid in 0..3 {
        for from in 0..3 {
            for to in 0..3 {
                if reach[from][mid] && reach[mid][to] {
                    reach[from][to] = true;
                }
            }
        }
    }

    let has_cycle = reach[0][0] || reach[1][1] || reach[2][2];
    let found = graph.find_cycle();
    assert_eq!(found.is_some(), has_cycle);

    if let Some(cycle) = found {
        let slice = cycle.as_slice();
        assert!(!slice.is_empty());

        for idx in 0..slice.len() {
            let from = slice[idx];
            let to = slice[(idx + 1) % slice.len()];
            assert!(graph.blockers_of(from).contains(&to));

            for other in (idx + 1)..slice.len() {
                assert_ne!(from, slice[other]);
            }
        }
    }

    let released = graph.release_holder(w0);

    for pair in released.windows(2) {
        assert!(pair[0] < pair[1]);
    }

    for &waiter in &released {
        assert!(!graph.is_blocked(waiter));
    }
}
