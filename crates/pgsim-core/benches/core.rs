//! `divan` microbenchmarks covering `DporExplorer`, `Ddmin`, and `LockGraph`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{collections::BTreeSet, num::NonZeroUsize};

use pgsim_core::{coordinator, ids, lock_graph, policy, shrink};

fn main() {
    divan::main();
}

#[divan::bench]
fn dpor_disjoint_three_workers(bencher: divan::Bencher) {
    let config = policy::dpor::DporConfig::new(NonZeroUsize::new(128).unwrap());
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;

    bencher.bench_local(|| {
        let mut explorer = policy::dpor::DporExplorer::new(config);
        let mut runs = 0usize;

        while let Some(mut pol) = explorer.next_run() {
            runs += 1;
            let mut remaining =
                BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1), ids::WorkerId(2)]);
            let mut step = ids::StepIndex::ZERO;
            let mut last_worker = None;
            let mut accesses = Vec::new();

            while let Ok(runnable) = coordinator::NonEmptyWorkers::new(remaining.iter().copied()) {
                let worker = policy::Policy::pick(&mut pol, step, &runnable, last_worker).unwrap();
                let mut access = policy::dpor::dependence::AccessFootprint::empty();
                access.record_lock(policy::dpor::dependence::RelationOid(worker.0 + 1), re);
                pol.record_step_access(step, worker, access.clone());
                accesses.push(policy::dpor::dependence::StepAccessRecord {
                    step,
                    worker,
                    access,
                });
                remaining.remove(&worker);
                last_worker = Some(worker);
                step = step.next().unwrap();
            }

            explorer.finish_run(pol.build_trace(&accesses));
        }

        divan::black_box(runs)
    });
}

#[divan::bench]
fn ddmin_minimize_subset(bencher: divan::Bencher) {
    let items: Vec<u32> = (0..64).collect();

    bencher.bench_local(|| {
        let mut dd = shrink::ddmin::Ddmin::new(items.clone());

        loop {
            match dd.next_step() {
                shrink::ddmin::DdminStep::Evaluate(candidate) => {
                    let reproduces = candidate.contains(&7) && candidate.contains(&42);
                    dd.record_outcome(if reproduces {
                        shrink::TestOutcome::ReproducesFailure
                    } else {
                        shrink::TestOutcome::PassedOrIrrelevant
                    });
                }
                shrink::ddmin::DdminStep::Done(min) => return divan::black_box(min),
                other => panic!("unexpected ddmin step: {other:?}"),
            }
        }
    });
}

#[divan::bench]
fn lock_graph_cycle_and_release(bencher: divan::Bencher) {
    let chain_len = 16u32;

    bencher.bench_local(|| {
        let mut graph = lock_graph::LockGraph::new();

        for i in 0..chain_len {
            let next = (i + 1) % chain_len;
            graph.record_wait(lock_graph::BlockerObservation {
                waiter: ids::WorkerId(i),
                blockers: coordinator::NonEmptyWorkers::new([ids::WorkerId(next)]).unwrap(),
            });
        }

        let cycle = graph.find_cycle();
        let released = graph.release_holder(ids::WorkerId(0));

        divan::black_box((cycle, released))
    });
}
