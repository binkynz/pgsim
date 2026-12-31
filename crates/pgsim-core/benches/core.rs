//! `divan` microbenchmarks covering `DporExplorer`, `Ddmin`, `LockGraph`, `FaultSet`,
//! `SweepGenerator`, `Trace::render_timeline`, and `Trace::diff`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{collections::BTreeSet, num::NonZeroUsize};

use pgsim_core::{choice, coordinator, fault, ids, lock_graph, observer, policy, shrink, trace};
use pgwire_core::{backend, sqlstate};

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

#[divan::bench]
fn fault_set_operations(bencher: divan::Bencher) {
    let raw = [
        fault::FaultKind::Disconnect,
        fault::FaultKind::SerializationFailure,
        fault::FaultKind::DeadlockDetected,
        fault::FaultKind::Disconnect,
        fault::FaultKind::AmbiguousCommit,
        fault::FaultKind::StatementTimeout,
    ];

    bencher.bench_local(|| {
        let union = divan::black_box(fault::FaultKind::AmbiguousCommit)
            | divan::black_box(fault::FaultKind::SerializationFailure)
            | divan::black_box(fault::FaultKind::DeadlockDetected)
            | divan::black_box(fault::FaultKind::Disconnect);
        let parsed = fault::FaultSet::try_from_iter(divan::black_box(raw)).unwrap();
        let combined = union | parsed;
        let hits = fault::FaultKind::ALL
            .iter()
            .filter(|&&k| combined.contains(k))
            .count();
        let canonical: usize = combined.iter().map(|k| k.as_str().len()).sum();

        divan::black_box((combined, hits, canonical, parsed.len()))
    });
}

fn bench_baseline_sites() -> Vec<fault::FaultSite> {
    let sql_select = trace::SqlFingerprint::from_sql("SELECT balance FROM accounts WHERE id = $1");
    let sql_update =
        trace::SqlFingerprint::from_sql("UPDATE accounts SET balance = $1 WHERE id = $2");
    let sql_insert = trace::SqlFingerprint::from_sql("INSERT INTO audit (id, msg) VALUES ($1, $2)");
    let mut sites = Vec::with_capacity(96);

    for worker_id in 1..=4_u32 {
        for site_idx in 0..24_u32 {
            let (kind, fp, tx_control) = match site_idx % 4 {
                0 => (
                    fault::SiteKind::ExecutableQuery,
                    None,
                    fault::TxControlSite::TxControl,
                ),
                1 => (
                    fault::SiteKind::ExecutableQuery,
                    Some(sql_select),
                    fault::TxControlSite::Regular,
                ),
                2 => (
                    fault::SiteKind::AutocommitDml,
                    Some(sql_insert),
                    fault::TxControlSite::Regular,
                ),
                _ => (
                    fault::SiteKind::CommitBoundary,
                    Some(sql_update),
                    fault::TxControlSite::Regular,
                ),
            };
            let site =
                fault::FaultSite::new(ids::WorkerId(worker_id), ids::SiteIndex(site_idx), kind)
                    .with_fingerprint(fp)
                    .with_tx_control(tx_control);
            sites.push(site);
        }
    }

    sites
}

#[divan::bench]
fn sweep_generator_filtered_and_limited(bencher: divan::Bencher) {
    let sites = bench_baseline_sites();
    let site_filter_skip = fault::SiteFilter::all()
        .workers([1_u32, 2_u32, 3_u32])
        .site_kinds([
            fault::SiteKind::ExecutableQuery,
            fault::SiteKind::AutocommitDml,
            fault::SiteKind::CommitBoundary,
        ])
        .sql_list([
            "SELECT balance FROM accounts WHERE id = $1",
            "UPDATE accounts SET balance = $1 WHERE id = $2",
            "INSERT INTO audit (id, msg) VALUES ($1, $2)",
        ])
        .skip_tx_control();
    let site_filter_include = fault::SiteFilter::all()
        .workers([1_u32, 2_u32])
        .include_tx_control();

    let exhaustive = fault::SweepFilter::new()
        .with_site(site_filter_skip.clone())
        .with_limit(fault::SweepLimit::Exhaustive);
    let uniform = fault::SweepFilter::new()
        .with_site(site_filter_skip)
        .with_limit(fault::SweepLimit::uniform(NonZeroUsize::new(16).unwrap()));
    let prefix = fault::SweepFilter::new()
        .with_site(site_filter_include)
        .with_limit(fault::SweepLimit::prefix(NonZeroUsize::new(12).unwrap()));

    let policy = fault::FaultPolicy::permissive();
    let isolation = fault::IsolationLevel::ReadCommitted;

    bencher.bench_local(|| {
        let sites = divan::black_box(&sites);
        let faults = divan::black_box(fault::FaultSet::ALL);
        let policy = divan::black_box(policy);
        let isolation = divan::black_box(isolation);
        let g_ex = fault::SweepGenerator::from_baseline_filtered(
            sites,
            faults,
            policy,
            isolation,
            divan::black_box(&exhaustive),
        );
        let g_un = fault::SweepGenerator::from_baseline_filtered(
            sites,
            faults,
            policy,
            isolation,
            divan::black_box(&uniform),
        );
        let g_pr = fault::SweepGenerator::from_baseline_filtered(
            sites,
            faults,
            policy,
            isolation,
            divan::black_box(&prefix),
        );

        divan::black_box((g_ex.plans(), g_un.plans(), g_pr.plans()))
    });
}

fn bench_mixed_trace(event_groups: usize) -> trace::Trace {
    let workers = vec![ids::WorkerId(1), ids::WorkerId(2), ids::WorkerId(3)];
    let fp = trace::SqlFingerprint::from_sql("UPDATE accounts SET balance = $1 WHERE id = $2");
    let escaped_label = trace::CheckpointLabel::new("before \"commit\" \\ line1\nline2").unwrap();
    let domain = choice::ChoiceDomain::new(4).unwrap();
    let cycle = lock_graph::WaitCycle::new(vec![ids::WorkerId(1), ids::WorkerId(2)]).unwrap();
    let mut events = Vec::with_capacity(event_groups * 7);
    let mut step = ids::StepIndex::ZERO;

    for group in 0..event_groups {
        let worker = workers[group % workers.len()];
        let mut meta = trace::StepMetadata::default();
        meta.commands.push(observer::CommandBucket::Update(
            observer::RowCountBucket::One,
        ));
        meta.tx_status = Some(backend::TransactionStatus::InTransaction);
        meta.sqlstate = (group % 5 == 0).then_some(sqlstate::SqlState::SERIALIZATION_FAILURE);
        meta.sql_fingerprint = Some(fp);
        if group % 4 == 0 {
            meta.blocked_by.push(ids::WorkerId(2));
        }
        events.push(trace::TraceEvent::Step {
            step,
            worker,
            meta: Some(meta),
        });
        step = step.next().unwrap();

        events.push(trace::TraceEvent::Checkpoint {
            step,
            worker,
            label: escaped_label.clone(),
        });
        step = step.next().unwrap();

        events.push(trace::TraceEvent::FaultInjected {
            step,
            worker,
            site_index: ids::SiteIndex(u32::try_from(group).unwrap()),
            kind: fault::FaultKind::SerializationFailure,
        });
        step = step.next().unwrap();

        events.push(trace::TraceEvent::WakeupObserved { step, worker });
        step = step.next().unwrap();

        events.push(trace::TraceEvent::DeadlockObserved {
            step,
            cycle: cycle.clone(),
        });
        step = step.next().unwrap();

        let decision = choice::ChoiceDecision::new(
            choice::ChoiceIndex(u32::try_from(group).unwrap()),
            worker,
            domain,
            choice::ChoiceValue(group % 4),
        )
        .unwrap();
        events.push(trace::TraceEvent::ChoiceMade { step, decision });
        step = step.next().unwrap();

        events.push(trace::TraceEvent::TeardownCompleted { step, worker });
        step = step.next().unwrap();
    }

    trace::Trace::new(
        ids::Seed(42),
        policy::ExplorationMode::Pct,
        workers,
        vec![fault::ScheduledFault {
            worker: ids::WorkerId(1),
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::SerializationFailure,
        }],
        events,
    )
    .unwrap()
}

#[divan::bench]
fn trace_render_timeline_mixed(bencher: divan::Bencher) {
    let recorded = bench_mixed_trace(32);

    bencher.bench_local(|| {
        let recorded = divan::black_box(&recorded);
        let full = recorded.render_timeline();
        let preview = recorded.render_timeline_preview(25);

        divan::black_box((full, preview))
    });
}

#[divan::bench]
fn trace_diff_identical_and_diverging(bencher: divan::Bencher) {
    let base = bench_mixed_trace(64);
    let identical = base.clone();

    let mut early_events = base.events().to_vec();
    early_events[1] = trace::TraceEvent::Checkpoint {
        step: ids::StepIndex(1),
        worker: ids::WorkerId(1),
        label: trace::CheckpointLabel::new("diverged-early").unwrap(),
    };
    let early = trace::Trace::new(
        base.seed(),
        base.mode(),
        base.workers().to_vec(),
        base.faults().to_vec(),
        early_events,
    )
    .unwrap();

    let mut late_events = base.events().to_vec();
    let last_idx = late_events.len() - 1;
    late_events[last_idx] = trace::TraceEvent::TeardownCompleted {
        step: ids::StepIndex(last_idx as u64),
        worker: ids::WorkerId(3),
    };
    let late = trace::Trace::new(
        base.seed(),
        base.mode(),
        base.workers().to_vec(),
        base.faults().to_vec(),
        late_events,
    )
    .unwrap();

    let mut shorter_events = base.events().to_vec();
    shorter_events.truncate(shorter_events.len() - 5);
    let shorter = trace::Trace::new(
        base.seed(),
        base.mode(),
        base.workers().to_vec(),
        base.faults().to_vec(),
        shorter_events,
    )
    .unwrap();

    bencher.bench_local(|| {
        let base = divan::black_box(&base);
        let d_eq = base.diff(divan::black_box(&identical));
        let d_early = base.diff(divan::black_box(&early));
        let d_late = base.diff(divan::black_box(&late));
        let d_len = base.diff(divan::black_box(&shorter));

        divan::black_box((d_eq, d_early, d_late, d_len))
    });
}
