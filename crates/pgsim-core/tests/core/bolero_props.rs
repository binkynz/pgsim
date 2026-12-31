//! Bolero property tests covering:
//! - `Ddmin` / `ScenarioShrinker` termination and causal validity
//! - `ShrinkScheduleMode::from_trace`, `build_policy`, and `ShrinkSchedulePolicy::Sticky`
//! - `FaultSet` algebra, iteration, and serde validation
//! - `SweepGenerator` filtering, downsampling, and `SweepLimit`/`SweepFilter` serde
//! - `Trace` round-trips, `Trace::diff` symmetry, and negative `TraceDiff` wire invariants
//! - `CommandBucket` and `RowCountBucket` serde round-trips and unknown-field rejection
//! - `CoverageExplorer` / `Corpus` / `Mutator` / `FuzzFaults` invariants
//! - `AccessFootprint` and `PgLockMode` algebra

use std::{collections::BTreeMap, num::NonZeroUsize};

use bolero::TypeGenerator;
use pgsim_core::{
    choice, coordinator, fault, ids, lock_graph, observer,
    policy::{self, Policy as _},
    shrink, trace,
};
use pgwire_core::{backend, sqlstate};

#[derive(Debug, Clone, Copy, TypeGenerator)]
enum FaultKindGen {
    AmbiguousCommit,
    SerializationFailure,
    DeadlockDetected,
    LockNotAvailable,
    StatementTimeout,
    ReadOnlyTransaction,
    Disconnect,
}

impl FaultKindGen {
    const fn into_kind(self) -> fault::FaultKind {
        match self {
            Self::AmbiguousCommit => fault::FaultKind::AmbiguousCommit,
            Self::SerializationFailure => fault::FaultKind::SerializationFailure,
            Self::DeadlockDetected => fault::FaultKind::DeadlockDetected,
            Self::LockNotAvailable => fault::FaultKind::LockNotAvailable,
            Self::StatementTimeout => fault::FaultKind::StatementTimeout,
            Self::ReadOnlyTransaction => fault::FaultKind::ReadOnlyTransaction,
            Self::Disconnect => fault::FaultKind::Disconnect,
        }
    }
}

#[derive(Debug, Clone, Copy, TypeGenerator)]
enum ModeGen {
    ExhaustiveFaults,
    BoundedExhaustive,
    Pct,
    CoverageGuided,
    Scripted,
}

impl ModeGen {
    const fn into_mode(self) -> policy::ExplorationMode {
        match self {
            Self::ExhaustiveFaults => policy::ExplorationMode::ExhaustiveFaults,
            Self::BoundedExhaustive => policy::ExplorationMode::BoundedExhaustive,
            Self::Pct => policy::ExplorationMode::Pct,
            Self::CoverageGuided => policy::ExplorationMode::CoverageGuided,
            Self::Scripted => policy::ExplorationMode::Scripted,
        }
    }
}

#[derive(Debug, Clone, Copy, TypeGenerator)]
enum FeatureGen {
    Begin,
    SelectOne,
    Deadlock,
    Serialization,
}

impl FeatureGen {
    const fn into_feature(self) -> observer::CoverageFeature {
        match self {
            Self::Begin => observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Begin,
            },
            Self::SelectOne => observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Select(observer::RowCountBucket::One),
            },
            Self::Deadlock => observer::CoverageFeature::SqlError {
                sqlstate: sqlstate::SqlState::DEADLOCK_DETECTED,
            },
            Self::Serialization => observer::CoverageFeature::SqlError {
                sqlstate: sqlstate::SqlState::SERIALIZATION_FAILURE,
            },
        }
    }
}

#[derive(Debug, TypeGenerator)]
struct FaultSpecGen {
    worker_idx: u8,
    site_idx: u8,
    kind: FaultKindGen,
}

#[derive(Debug, TypeGenerator)]
struct PreemptSpecGen {
    next_worker_idx: u8,
}

#[derive(Debug, TypeGenerator)]
struct ChoiceSpecGen {
    worker_idx: u8,
    domain_raw: u8,
    value_raw: u8,
}

#[derive(Debug, TypeGenerator)]
struct DdminShrinkInput {
    item_len_raw: u8,
    oracle_mask: u8,
    worker_count_raw: u8,
    faults: Vec<FaultSpecGen>,
    preempts: Vec<PreemptSpecGen>,
    choices: Vec<ChoiceSpecGen>,
    oracle_bits: Vec<u8>,
}

#[derive(Debug, TypeGenerator)]
enum TraceEventGen {
    Step {
        worker_idx: u8,
        meta_mode: u8,
    },
    Checkpoint {
        worker_idx: u8,
        label_idx: u8,
    },
    FaultInjected {
        worker_idx: u8,
        site_idx: u8,
        kind: FaultKindGen,
    },
    WakeupObserved {
        worker_idx: u8,
    },
    DeadlockObserved {
        worker_idx: u8,
        cycle_len_raw: u8,
    },
    ChoiceMade {
        worker_idx: u8,
        domain_raw: u8,
        value_raw: u8,
    },
    TeardownCompleted {
        worker_idx: u8,
    },
}

#[derive(Debug, TypeGenerator)]
struct TraceGenInput {
    seed: u8,
    alt_seed: u8,
    mode: ModeGen,
    alt_mode: ModeGen,
    worker_count_raw: u8,
    alt_worker_count_raw: u8,
    faults: Vec<FaultSpecGen>,
    alt_faults: Vec<FaultSpecGen>,
    events: Vec<TraceEventGen>,
    mutate_mode: u8,
}

#[derive(Debug, TypeGenerator)]
struct CoverageGenInput {
    seed: u64,
    max_bound: u32,
    cur_mode: u8,
    cur_raw: u32,
    novel_a: usize,
    novel_b: usize,
    iters_raw: u8,
    features: Vec<FeatureGen>,
    fault_kind: FaultKindGen,
    fuzz_faults_enabled: bool,
    fuzz_max_per_run_raw: u8,
    fuzz_kinds: Vec<FaultKindGen>,
    default_iso_raw: u8,
    site_iso_raw: u8,
}

#[derive(Debug, TypeGenerator)]
struct FaultSetInput {
    a: Vec<FaultKindGen>,
    b: Vec<FaultKindGen>,
    c: Vec<FaultKindGen>,
    k1: FaultKindGen,
    k2: FaultKindGen,
}

#[derive(Debug, TypeGenerator)]
struct SweepSiteGen {
    worker_idx: u8,
    site_kind_raw: u8,
    tx_control: bool,
    iso_raw: u8,
}

#[derive(Debug, TypeGenerator)]
struct SweepGenInput {
    sites: Vec<SweepSiteGen>,
    kinds: Vec<FaultKindGen>,
    default_iso_raw: u8,
    permissive_policy: bool,
    skip_tx_control: bool,
    limit_mode: u8,
    max_runs_raw: u8,
}

#[derive(Debug, TypeGenerator)]
struct StickyInput {
    mode: ModeGen,
    leading_non_steps: u8,
    step_workers: Vec<u8>,
    override_step_raw: u8,
    override_worker_raw: u8,
    runnable_mask: u8,
    last_worker_raw: u8,
    query_step_raw: u8,
    seed: u64,
}

#[derive(Debug, Clone, Copy, TypeGenerator)]
enum RowBucketGen {
    Zero,
    One,
    Many,
}

impl RowBucketGen {
    const fn into_bucket(self) -> observer::RowCountBucket {
        match self {
            Self::Zero => observer::RowCountBucket::Zero,
            Self::One => observer::RowCountBucket::One,
            Self::Many => observer::RowCountBucket::Many,
        }
    }
}

#[derive(Debug, Clone, Copy, TypeGenerator)]
enum CommandBucketGen {
    Begin,
    Commit,
    Rollback,
    Savepoint,
    Release,
    Insert(RowBucketGen),
    Update(RowBucketGen),
    Delete(RowBucketGen),
    Merge(RowBucketGen),
    Select(RowBucketGen),
    Copy(RowBucketGen),
    Other,
}

impl CommandBucketGen {
    const fn into_bucket(self) -> observer::CommandBucket {
        match self {
            Self::Begin => observer::CommandBucket::Begin,
            Self::Commit => observer::CommandBucket::Commit,
            Self::Rollback => observer::CommandBucket::Rollback,
            Self::Savepoint => observer::CommandBucket::Savepoint,
            Self::Release => observer::CommandBucket::Release,
            Self::Insert(r) => observer::CommandBucket::Insert(r.into_bucket()),
            Self::Update(r) => observer::CommandBucket::Update(r.into_bucket()),
            Self::Delete(r) => observer::CommandBucket::Delete(r.into_bucket()),
            Self::Merge(r) => observer::CommandBucket::Merge(r.into_bucket()),
            Self::Select(r) => observer::CommandBucket::Select(r.into_bucket()),
            Self::Copy(r) => observer::CommandBucket::Copy(r.into_bucket()),
            Self::Other => observer::CommandBucket::Other,
        }
    }
}

#[derive(Debug, TypeGenerator)]
struct CommandBucketInput {
    bucket: CommandBucketGen,
    raw_rows: u64,
}

#[test]
fn bolero_ddmin_and_scenario_shrinker_terminate_and_preserve_causal_validity() {
    bolero::check!()
        .with_type::<DdminShrinkInput>()
        .with_iterations(256)
        .for_each(|input| {
            let len = usize::from(input.item_len_raw % 7);
            let items: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let mut dd = shrink::ddmin::Ddmin::new(items);
            let mut steps = 0usize;

            let min = loop {
                assert!(steps <= 256);
                match dd.next_step() {
                    shrink::ddmin::DdminStep::Evaluate(candidate) => {
                        let bit = input
                            .oracle_bits
                            .get(steps)
                            .copied()
                            .unwrap_or(input.oracle_mask);
                        let hash = candidate.iter().fold(bit, |acc, &v| acc.rotate_left(1) ^ v);
                        let outcome = if hash & 1 == 1 {
                            shrink::TestOutcome::ReproducesFailure
                        } else {
                            shrink::TestOutcome::PassedOrIrrelevant
                        };
                        dd.record_outcome(outcome);
                        steps += 1;
                    }
                    shrink::ddmin::DdminStep::Done(res) => break res,
                    other => panic!("unexpected ddmin step: {other:?}"),
                }
            };

            assert!(min.len() <= len);

            let worker_count = 1 + usize::from(input.worker_count_raw % 4);
            let workers: Vec<_> = (0..worker_count)
                .map(|i| ids::WorkerId(i as u32 + 1))
                .collect();
            let faults = input
                .faults
                .iter()
                .take(4)
                .map(|f| fault::ScheduledFault {
                    worker: workers[usize::from(f.worker_idx) % worker_count],
                    site_index: ids::SiteIndex(u32::from(f.site_idx % 4)),
                    kind: f.kind.into_kind(),
                })
                .collect();
            let preempts = input
                .preempts
                .iter()
                .take(4)
                .enumerate()
                .map(|(i, p)| shrink::PreemptionPoint {
                    step: ids::StepIndex(i as u64),
                    next_worker: workers[usize::from(p.next_worker_idx) % worker_count],
                })
                .collect();
            let choices = input
                .choices
                .iter()
                .take(4)
                .enumerate()
                .map(|(i, c)| {
                    let dom_len = 1 + usize::from(c.domain_raw % 4);
                    let domain = choice::ChoiceDomain::new(dom_len).unwrap();
                    let val = choice::ChoiceValue(usize::from(c.value_raw) % dom_len);
                    choice::ChoiceDecision::new(
                        choice::ChoiceIndex(i as u32),
                        workers[usize::from(c.worker_idx) % worker_count],
                        domain,
                        val,
                    )
                    .unwrap()
                })
                .collect();

            let initial =
                shrink::ShrinkCandidate::new(workers.into_iter().collect(), faults, preempts)
                    .unwrap()
                    .with_choices(choices);

            let mut oracle_idx = 0usize;
            let report = shrink::ScenarioShrinker::run(initial, |candidate| {
                for f in candidate.faults() {
                    assert!(candidate.workers().contains(&f.worker));
                }
                for p in candidate.preemptions() {
                    assert!(candidate.workers().contains(&p.next_worker));
                }
                for c in candidate.choices() {
                    assert!(candidate.workers().contains(&c.worker()));
                    assert!(c.value().get() < c.domain().len());
                }

                let b = input
                    .oracle_bits
                    .get(oracle_idx % input.oracle_bits.len().max(1))
                    .copied()
                    .unwrap_or(input.oracle_mask);
                oracle_idx = oracle_idx.wrapping_add(1);
                if (b.wrapping_add(candidate.size() as u8)) & 1 == 1 {
                    shrink::TestOutcome::ReproducesFailure
                } else {
                    shrink::TestOutcome::PassedOrIrrelevant
                }
            });

            assert!(report.final_size <= report.initial_size);
        });
}

fn build_trace_events(input: &TraceGenInput, workers: &[ids::WorkerId]) -> Vec<trace::TraceEvent> {
    const LABELS: [&str; 3] = ["begin", "after_lock", "retry_commit"];

    let worker_count = workers.len();
    let mut events = Vec::new();
    let mut choice_idx = 0_u32;

    for (idx, ev) in input.events.iter().take(6).enumerate() {
        let step = ids::StepIndex(idx as u64);
        match ev {
            TraceEventGen::Step {
                worker_idx,
                meta_mode,
            } => {
                let meta = match meta_mode % 3 {
                    0 => None,
                    1 => Some(trace::StepMetadata::new()),
                    _ => {
                        let mut m = trace::StepMetadata::new();
                        m.tx_status = Some(backend::TransactionStatus::InTransaction);
                        m.commands.push(observer::CommandBucket::Begin);
                        Some(m)
                    }
                };
                events.push(trace::TraceEvent::Step {
                    step,
                    worker: workers[usize::from(*worker_idx) % worker_count],
                    meta,
                });
            }
            TraceEventGen::Checkpoint {
                worker_idx,
                label_idx,
            } => {
                let label =
                    trace::CheckpointLabel::new(LABELS[usize::from(*label_idx) % LABELS.len()])
                        .unwrap();
                events.push(trace::TraceEvent::Checkpoint {
                    step,
                    worker: workers[usize::from(*worker_idx) % worker_count],
                    label,
                });
            }
            TraceEventGen::FaultInjected {
                worker_idx,
                site_idx,
                kind,
            } => events.push(trace::TraceEvent::FaultInjected {
                step,
                worker: workers[usize::from(*worker_idx) % worker_count],
                site_index: ids::SiteIndex(u32::from(site_idx % 3)),
                kind: kind.into_kind(),
            }),
            TraceEventGen::WakeupObserved { worker_idx } => {
                events.push(trace::TraceEvent::WakeupObserved {
                    step,
                    worker: workers[usize::from(*worker_idx) % worker_count],
                });
            }
            TraceEventGen::DeadlockObserved {
                worker_idx,
                cycle_len_raw,
            } => {
                if worker_count < 2 {
                    continue;
                }
                let start = usize::from(*worker_idx) % worker_count;
                let desired = (2 + usize::from(*cycle_len_raw % 2)).min(worker_count);
                let members: Vec<_> = (0..desired)
                    .map(|off| workers[(start + off) % worker_count])
                    .collect();
                let cycle = lock_graph::WaitCycle::new(members).unwrap();
                events.push(trace::TraceEvent::DeadlockObserved { step, cycle });
            }
            TraceEventGen::ChoiceMade {
                worker_idx,
                domain_raw,
                value_raw,
            } => {
                let domain = choice::ChoiceDomain::new(2 + usize::from(domain_raw % 2)).unwrap();
                let decision = choice::ChoiceDecision::new(
                    choice::ChoiceIndex(choice_idx),
                    workers[usize::from(*worker_idx) % worker_count],
                    domain,
                    choice::ChoiceValue(usize::from(*value_raw) % domain.len()),
                )
                .unwrap();
                choice_idx += 1;
                events.push(trace::TraceEvent::ChoiceMade { step, decision });
            }
            TraceEventGen::TeardownCompleted { worker_idx } => {
                events.push(trace::TraceEvent::TeardownCompleted {
                    step,
                    worker: workers[usize::from(*worker_idx) % worker_count],
                });
            }
        }
    }

    events
}

fn assert_pair_swapped<T: PartialEq + std::fmt::Debug>(
    fwd: Option<&trace::DistinctPair<T>>,
    rev: Option<&trace::DistinctPair<T>>,
) {
    match (fwd, rev) {
        (None, None) => {}
        (Some(f), Some(r)) => {
            assert_eq!(f.left(), r.right());
            assert_eq!(f.right(), r.left());
        }
        (a, b) => panic!("asymmetric DistinctPair diff: fwd={a:?}, rev={b:?}"),
    }
}

fn assert_diff_symmetry(a: &trace::Trace, b: &trace::Trace) {
    let fwd = trace::Trace::diff(a, b);
    let rev = trace::Trace::diff(b, a);

    let fwd_json = serde_json::to_string(&fwd).unwrap();
    let rev_json = serde_json::to_string(&rev).unwrap();
    assert_eq!(
        serde_json::from_str::<trace::TraceDiff>(&fwd_json).unwrap(),
        fwd
    );
    assert_eq!(
        serde_json::from_str::<trace::TraceDiff>(&rev_json).unwrap(),
        rev
    );

    match (&fwd, &rev) {
        (
            trace::TraceDiff::Identical { event_count: lc },
            trace::TraceDiff::Identical { event_count: rc },
        ) => assert_eq!(lc, rc),
        (trace::TraceDiff::Different(fd), trace::TraceDiff::Different(rd)) => {
            assert_pair_swapped(fd.seed_diff(), rd.seed_diff());
            assert_pair_swapped(fd.mode_diff(), rd.mode_diff());
            assert_pair_swapped(fd.workers_diff(), rd.workers_diff());
            assert_pair_swapped(fd.faults_diff(), rd.faults_diff());

            assert_eq!(fd.events().left_count(), rd.events().right_count());
            assert_eq!(fd.events().right_count(), rd.events().left_count());

            match (fd.events().first(), rd.events().first()) {
                (None, None) => {}
                (
                    Some(trace::EventDivergence::Modified(fm)),
                    Some(trace::EventDivergence::Modified(rm)),
                ) => {
                    assert_eq!(fm.index(), rm.index());
                    assert_eq!(fm.left(), rm.right());
                    assert_eq!(fm.right(), rm.left());
                }
                (
                    Some(trace::EventDivergence::LeftExtra {
                        index: fi,
                        event: fe,
                    }),
                    Some(trace::EventDivergence::RightExtra {
                        index: ri,
                        event: re,
                    }),
                )
                | (
                    Some(trace::EventDivergence::RightExtra {
                        index: fi,
                        event: fe,
                    }),
                    Some(trace::EventDivergence::LeftExtra {
                        index: ri,
                        event: re,
                    }),
                ) => {
                    assert_eq!(fi, ri);
                    assert_eq!(fe, re);
                }
                (fe, re) => panic!("asymmetric EventDivergence: fwd={fe:?}, rev={re:?}"),
            }
        }
        (f, r) => panic!("asymmetric TraceDiff variants: fwd={f:?}, rev={r:?}"),
    }
}

#[test]
fn bolero_trace_round_trip_and_diff_symmetry() {
    bolero::check!()
        .with_type::<TraceGenInput>()
        .with_iterations(256)
        .for_each(|input| {
            let seed = ids::Seed(u64::from(input.seed));
            let mode = input.mode.into_mode();
            let worker_count = 1 + usize::from(input.worker_count_raw % 3);
            let workers: Vec<_> = (0..worker_count).map(|i| ids::WorkerId(i as u32)).collect();
            let faults: Vec<_> = input
                .faults
                .iter()
                .take(3)
                .map(|f| fault::ScheduledFault {
                    worker: workers[usize::from(f.worker_idx) % worker_count],
                    site_index: ids::SiteIndex(u32::from(f.site_idx % 3)),
                    kind: f.kind.into_kind(),
                })
                .collect();

            let events = build_trace_events(input, &workers);
            let tr = trace::Trace::new(seed, mode, workers.clone(), faults.clone(), events.clone())
                .unwrap();

            assert!(trace::Trace::diff(&tr, &tr).is_identical());

            let json = tr.to_json().unwrap();
            let decoded = trace::Trace::from_json(&json).unwrap();
            let has_empty_meta = tr.events().iter().any(|e| {
                matches!(
                    e,
                    trace::TraceEvent::Step { meta: Some(m), .. } if m.is_empty()
                )
            });
            if !has_empty_meta {
                assert!(trace::Trace::diff(&tr, &decoded).is_identical());
            }
            let reencoded = trace::Trace::from_json(&decoded.to_json().unwrap()).unwrap();
            assert!(trace::Trace::diff(&decoded, &reencoded).is_identical());

            // Empty StepMetadata must omit "meta" on wire and normalize to None.
            for (orig, dec) in tr.events().iter().zip(decoded.events().iter()) {
                if let (
                    trace::TraceEvent::Step {
                        meta: Some(orig_meta),
                        ..
                    },
                    trace::TraceEvent::Step { meta: dec_meta, .. },
                ) = (orig, dec)
                {
                    if orig_meta.is_empty() {
                        assert!(dec_meta.is_none());
                    } else {
                        assert_eq!(dec_meta.as_ref(), Some(orig_meta));
                    }
                }
            }
            if tr.events().iter().all(|e| match e {
                trace::TraceEvent::Step { meta, .. } => meta.as_ref().is_some_and(|m| m.is_empty()),
                _ => true,
            }) {
                assert!(!json.contains("\"meta\""));
            }

            // Genuinely diverging pairs exercising seed, mode, workers, faults, Modified, and
            // LeftExtra/RightExtra duality.
            let alt_seed = ids::Seed(u64::from(input.alt_seed));
            let alt_mode = input.alt_mode.into_mode();
            let alt_worker_count = 1 + usize::from(input.alt_worker_count_raw % 3);
            let alt_workers: Vec<_> = (0..alt_worker_count)
                .map(|i| ids::WorkerId(i as u32))
                .collect();
            let alt_faults: Vec<_> = input
                .alt_faults
                .iter()
                .take(3)
                .map(|f| fault::ScheduledFault {
                    worker: alt_workers[usize::from(f.worker_idx) % alt_worker_count],
                    site_index: ids::SiteIndex(u32::from(f.site_idx % 3)),
                    kind: f.kind.into_kind(),
                })
                .collect();
            let mut alt_events = build_trace_events(input, &alt_workers);

            match input.mutate_mode % 3 {
                0 => {
                    // Append an extra event (LeftExtra / RightExtra).
                    alt_events.push(trace::TraceEvent::WakeupObserved {
                        step: ids::StepIndex(alt_events.len() as u64),
                        worker: alt_workers[0],
                    });
                }
                1 if !alt_events.is_empty() => {
                    // Mutate event 0 (Modified) while preserving sequential ChoiceIndex ordering.
                    let label = trace::CheckpointLabel::new("mutated").unwrap();
                    let replaced_choice =
                        matches!(alt_events[0], trace::TraceEvent::ChoiceMade { .. });
                    alt_events[0] = trace::TraceEvent::Checkpoint {
                        step: ids::StepIndex(0),
                        worker: alt_workers[0],
                        label,
                    };
                    if replaced_choice {
                        let mut next_idx = 0u32;
                        for ev in &mut alt_events {
                            if let trace::TraceEvent::ChoiceMade { decision, .. } = ev {
                                *decision = choice::ChoiceDecision::from_draw(
                                    choice::ChoiceIndex(next_idx),
                                    decision.worker(),
                                    decision.draw(),
                                );
                                next_idx += 1;
                            }
                        }
                    }
                }
                _ => {
                    if !alt_events.is_empty() {
                        alt_events.pop();
                    }
                }
            }

            let tr_other =
                trace::Trace::new(alt_seed, alt_mode, alt_workers, alt_faults, alt_events).unwrap();
            let tr_other_decoded = trace::Trace::from_json(&tr_other.to_json().unwrap()).unwrap();
            assert_diff_symmetry(&decoded, &tr_other_decoded);

            // Negative TraceDiff wire invariants.
            assert!(trace::DistinctPair::new(seed, seed).is_err());
            let equal_stream = trace::EventStreamDiff::new(0, 0, None).unwrap();
            assert!(trace::TraceDifferences::new(None, None, None, None, equal_stream).is_err());
            assert!(trace::EventStreamDiff::new(2, 1, None).is_err());
            assert!(
                trace::EventStreamDiff::new(
                    1,
                    1,
                    Some(trace::EventDivergence::Modified(
                        trace::ModifiedEvent::new(
                            trace::EventIndex(1),
                            trace::TraceEvent::Step {
                                step: ids::StepIndex(0),
                                worker: ids::WorkerId(0),
                                meta: None,
                            },
                            trace::TraceEvent::WakeupObserved {
                                step: ids::StepIndex(0),
                                worker: ids::WorkerId(0),
                            },
                        )
                        .unwrap()
                    ))
                )
                .is_err()
            );
            assert!(
                trace::EventStreamDiff::new(
                    1,
                    1,
                    Some(trace::EventDivergence::LeftExtra {
                        index: trace::EventIndex(1),
                        event: trace::TraceEvent::WakeupObserved {
                            step: ids::StepIndex(1),
                            worker: ids::WorkerId(0),
                        },
                    })
                )
                .is_err()
            );
            assert!(
                trace::EventStreamDiff::new(
                    1,
                    2,
                    Some(trace::EventDivergence::RightExtra {
                        index: trace::EventIndex(0),
                        event: trace::TraceEvent::WakeupObserved {
                            step: ids::StepIndex(0),
                            worker: ids::WorkerId(0),
                        },
                    })
                )
                .is_err()
            );
        });
}

fn isolation_from_raw(raw: u8) -> fault::IsolationLevel {
    match raw % 3 {
        0 => fault::IsolationLevel::ReadCommitted,
        1 => fault::IsolationLevel::RepeatableRead,
        _ => fault::IsolationLevel::Serializable,
    }
}

fn site_kind_from_raw(raw: u8) -> fault::SiteKind {
    match raw % 3 {
        0 => fault::SiteKind::ExecutableQuery,
        1 => fault::SiteKind::CommitBoundary,
        _ => fault::SiteKind::AutocommitDml,
    }
}

#[test]
fn bolero_fault_set_algebra_and_serde() {
    bolero::check!()
        .with_type::<FaultSetInput>()
        .with_iterations(256)
        .for_each(|input| {
            let a_kinds: Vec<_> = input.a.iter().map(|k| k.into_kind()).collect();
            let b_kinds: Vec<_> = input.b.iter().map(|k| k.into_kind()).collect();
            let c_kinds: Vec<_> = input.c.iter().map(|k| k.into_kind()).collect();
            let k1 = input.k1.into_kind();
            let k2 = input.k2.into_kind();

            let a_res = fault::FaultSet::try_from_iter(a_kinds.clone());
            assert_eq!(a_res.is_ok(), !a_kinds.is_empty());

            // Empty JSON array must fail deserialization.
            assert!(serde_json::from_str::<fault::FaultSet>("[]").is_err());

            let Ok(a) = a_res else {
                return;
            };
            assert!(!a.is_empty());

            // Exact, fused, canonical ordering.
            let mut iter = a.iter();
            let mut collected = Vec::new();
            let mut remaining = a.len();
            while let Some(k) = iter.next() {
                remaining -= 1;
                assert_eq!(iter.len(), remaining);
                assert!(a.contains(k));
                collected.push(k);
            }
            assert_eq!(iter.next(), None);
            assert_eq!(iter.next(), None);
            let canonical: Vec<_> = fault::FaultKind::ALL
                .iter()
                .copied()
                .filter(|k| a.contains(*k))
                .collect();
            assert_eq!(collected, canonical);

            // JSON round-trip.
            let json = serde_json::to_string(&a).unwrap();
            assert_eq!(serde_json::from_str::<fault::FaultSet>(&json).unwrap(), a);

            // All 4 BitOr impls: commutativity, idempotence, associativity, ALL absorption.
            assert_eq!(a | a, a);
            assert_eq!(a | fault::FaultSet::ALL, fault::FaultSet::ALL);
            assert_eq!(fault::FaultSet::ALL | a, fault::FaultSet::ALL);
            assert_eq!(k1 | k2, k2 | k1);
            assert_eq!(k1 | a, a | k1);

            if let Ok(b) = fault::FaultSet::try_from_iter(b_kinds) {
                assert_eq!(a | b, b | a);
                assert_eq!((a | k1) | b, a | (k1 | b));
                if let Ok(c) = fault::FaultSet::try_from_iter(c_kinds) {
                    assert_eq!((a | b) | c, a | (b | c));
                }
            }
        });
}

#[test]
fn bolero_sweep_generator_and_limit_invariants() {
    bolero::check!()
        .with_type::<SweepGenInput>()
        .with_iterations(256)
        .for_each(|input| {
            let sites: Vec<_> = input
                .sites
                .iter()
                .take(6)
                .enumerate()
                .map(|(i, s)| {
                    let worker = ids::WorkerId(1 + u32::from(s.worker_idx % 2));
                    let tx = if s.tx_control {
                        fault::TxControlSite::TxControl
                    } else {
                        fault::TxControlSite::Regular
                    };
                    let iso = match s.iso_raw % 4 {
                        0 => None,
                        n => Some(isolation_from_raw(n - 1)),
                    };
                    fault::FaultSite::new(
                        worker,
                        ids::SiteIndex(i as u32),
                        site_kind_from_raw(s.site_kind_raw),
                    )
                    .with_tx_control(tx)
                    .with_isolation(iso)
                })
                .collect();
            let fault_kinds =
                fault::FaultSet::try_from_iter(input.kinds.iter().map(|k| k.into_kind()))
                    .unwrap_or(fault::FaultSet::ALL);
            let default_iso = isolation_from_raw(input.default_iso_raw);
            let policy = if input.permissive_policy {
                fault::FaultPolicy::permissive()
            } else {
                fault::FaultPolicy::strict()
            };
            let site_filter = if input.skip_tx_control {
                fault::SiteFilter::all().skip_tx_control()
            } else {
                fault::SiteFilter::all().include_tx_control()
            };
            let max_runs = NonZeroUsize::new(1 + usize::from(input.max_runs_raw % 8)).unwrap();
            let limit = match input.limit_mode % 3 {
                0 => fault::SweepLimit::Exhaustive,
                1 => fault::SweepLimit::uniform(max_runs),
                _ => fault::SweepLimit::prefix(max_runs),
            };

            let exhaustive = fault::SweepGenerator::from_baseline_filtered(
                &sites,
                fault_kinds,
                policy,
                default_iso,
                &fault::SweepFilter::new()
                    .with_site(site_filter.clone())
                    .with_limit(fault::SweepLimit::Exhaustive),
            );
            let filter = fault::SweepFilter::new()
                .with_site(site_filter)
                .with_limit(limit);
            let got = fault::SweepGenerator::from_baseline_filtered(
                &sites,
                fault_kinds,
                policy,
                default_iso,
                &filter,
            );

            // Policy, site kind, and isolation override adherence.
            for scheduled in got.scheduled_faults() {
                let site = &sites[scheduled.site_index.get() as usize];
                let eff_iso = site.isolation.unwrap_or(default_iso);
                assert!(site.kind.allows(scheduled.kind));
                assert_eq!(
                    policy.permits(scheduled.kind, eff_iso),
                    fault::FaultPermission::Allowed
                );
            }

            // Limit & sampling checks.
            match limit {
                fault::SweepLimit::Exhaustive => {
                    assert_eq!(got.scheduled_faults(), exhaustive.scheduled_faults());
                }
                fault::SweepLimit::Sample {
                    max_runs: lim,
                    strategy: fault::SamplingStrategy::Prefix,
                } => {
                    let expected_len = exhaustive.len().min(lim.get());
                    assert_eq!(got.len(), expected_len);
                    assert!(got.len() <= lim.get());
                    assert_eq!(
                        got.scheduled_faults(),
                        &exhaustive.scheduled_faults()[..expected_len]
                    );
                }
                fault::SweepLimit::Sample {
                    max_runs: lim,
                    strategy: fault::SamplingStrategy::Uniform,
                } => {
                    let expected_len = exhaustive.len().min(lim.get());
                    assert_eq!(got.len(), expected_len);
                    assert!(got.len() <= lim.get());
                    if expected_len >= 1 {
                        assert_eq!(got.scheduled_faults()[0], exhaustive.scheduled_faults()[0]);
                    }
                    if expected_len >= 2 && exhaustive.len() > lim.get() {
                        assert_eq!(
                            got.scheduled_faults()[expected_len - 1],
                            exhaustive.scheduled_faults()[exhaustive.len() - 1]
                        );
                        let mut prev = None;
                        for f in got.scheduled_faults() {
                            let idx = exhaustive
                                .scheduled_faults()
                                .iter()
                                .position(|e| e == f)
                                .unwrap();
                            if let Some(p) = prev {
                                assert!(p < idx);
                            }
                            prev = Some(idx);
                        }
                    }
                }
                _ => panic!("unexpected SweepLimit variant"),
            }

            // Serde round-trip and max_runs: 0 rejection.
            let lim_json = serde_json::to_string(&limit).unwrap();
            assert_eq!(
                serde_json::from_str::<fault::SweepLimit>(&lim_json).unwrap(),
                limit
            );
            let filt_json = serde_json::to_string(&filter).unwrap();
            assert_eq!(
                serde_json::from_str::<fault::SweepFilter>(&filt_json).unwrap(),
                filter
            );
            assert!(
                serde_json::from_str::<fault::SweepLimit>(
                    r#"{"kind":"sample","max_runs":0,"strategy":"uniform"}"#
                )
                .is_err()
            );
        });
}

#[test]
fn bolero_shrink_schedule_mode_and_sticky_policy() {
    bolero::check!()
        .with_type::<StickyInput>()
        .with_iterations(256)
        .for_each(|input| {
            let mode = input.mode.into_mode();
            let workers = vec![ids::WorkerId(1), ids::WorkerId(2), ids::WorkerId(3)];
            let mut events = Vec::new();
            let leading = usize::from(input.leading_non_steps % 3);

            for i in 0..leading {
                let label = trace::CheckpointLabel::new("pre").unwrap();
                events.push(trace::TraceEvent::Checkpoint {
                    step: ids::StepIndex(i as u64),
                    worker: workers[0],
                    label,
                });
            }

            let mut expected_first: Option<ids::WorkerId> = None;
            for (offset, w_raw) in input.step_workers.iter().take(4).enumerate() {
                let worker = workers[usize::from(*w_raw) % workers.len()];
                if expected_first.is_none() {
                    expected_first = Some(worker);
                }
                events.push(trace::TraceEvent::Step {
                    step: ids::StepIndex((leading + offset) as u64),
                    worker,
                    meta: None,
                });
            }

            let tr = trace::Trace::new(
                ids::Seed(input.seed),
                mode,
                workers.clone(),
                Vec::new(),
                events,
            )
            .unwrap();
            let shrink_mode = shrink::ShrinkScheduleMode::from_trace(&tr);

            if mode == policy::ExplorationMode::BoundedExhaustive {
                assert_eq!(
                    shrink_mode,
                    shrink::ShrinkScheduleMode::StickyFromFirstWorker(expected_first)
                );
            } else {
                assert_eq!(shrink_mode, shrink::ShrinkScheduleMode::CoveragePct);
            }

            let ov_step = ids::StepIndex(u64::from(input.override_step_raw % 4));
            let ov_worker = workers[usize::from(input.override_worker_raw) % workers.len()];
            let candidate = shrink::ShrinkCandidate::new(
                workers.iter().copied().collect(),
                Vec::new(),
                vec![shrink::PreemptionPoint {
                    step: ov_step,
                    next_worker: ov_worker,
                }],
            )
            .unwrap();
            let sticky_mode = shrink::ShrinkScheduleMode::StickyFromFirstWorker(expected_first);
            let (mut pol_a, recorded_mode) = sticky_mode.build_policy(
                ids::Seed(input.seed),
                ids::YieldBudget::DEFAULT,
                ids::EstimatedSteps::DEFAULT,
                &candidate,
            );
            assert_eq!(recorded_mode, policy::ExplorationMode::Scripted);
            assert_eq!(pol_a.exploration_mode(), policy::ExplorationMode::Scripted);

            let mut pol_b = pol_a.clone();
            pol_a.on_worker_registered(ids::WorkerId(1));
            pol_a.on_step_completed(ids::StepIndex(0), ids::WorkerId(2));

            let mask = (input.runnable_mask & 0b111).max(1);
            let runnable_vec: Vec<_> = (0u8..3u8)
                .filter(|i| (mask & (1u8 << i)) != 0)
                .map(|i| workers[usize::from(i)])
                .collect();
            let runnable = coordinator::NonEmptyWorkers::new(runnable_vec).unwrap();
            let last_worker = match input.last_worker_raw % 4 {
                0 => None,
                n => Some(workers[usize::from(n - 1)]),
            };
            let query_step = ids::StepIndex(u64::from(input.query_step_raw % 4));

            let picked_a = pol_a.pick(query_step, &runnable, last_worker).unwrap();
            let picked_b = pol_b.pick(query_step, &runnable, last_worker).unwrap();
            assert_eq!(picked_a, picked_b);
            assert!(runnable.contains(picked_a));

            if query_step == ov_step && runnable.contains(ov_worker) {
                assert_eq!(picked_a, ov_worker);
            } else if let Some(last) = last_worker
                && runnable.contains(last)
            {
                assert_eq!(picked_a, last);
            } else if query_step == ids::StepIndex(0)
                && let Some(first) = expected_first
                && runnable.contains(first)
            {
                assert_eq!(picked_a, first);
            } else {
                assert_eq!(picked_a, runnable.first());
            }
        });
}

#[test]
fn bolero_command_bucket_serde_round_trip() {
    bolero::check!()
        .with_type::<CommandBucketInput>()
        .with_iterations(256)
        .for_each(|input| {
            let expected_rows = match input.raw_rows {
                0 => observer::RowCountBucket::Zero,
                1 => observer::RowCountBucket::One,
                _ => observer::RowCountBucket::Many,
            };
            assert_eq!(
                observer::RowCountBucket::from_rows(input.raw_rows),
                expected_rows
            );

            let bucket = input.bucket.into_bucket();
            let json = serde_json::to_string(&bucket).unwrap();
            let decoded: observer::CommandBucket = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, bucket);

            // `#[serde(deny_unknown_fields)]` rejects unknown fields on struct variants; serde
            // currently ignores unknown fields on unit variants inside internally tagged enums.
            assert!(
                serde_json::from_str::<observer::CommandBucket>(
                    r#"{"kind":"select","rows":"one","extra":true}"#
                )
                .is_err()
            );
        });
}

#[test]
fn bolero_coverage_explorer_corpus_and_mutator_no_overflow() {
    bolero::check!()
        .with_type::<CoverageGenInput>()
        .with_iterations(256)
        .for_each(|input| {
            let max_iters = 1 + usize::from(input.iters_raw % 4);
            let default_iso = isolation_from_raw(input.default_iso_raw);
            let site_iso = isolation_from_raw(input.site_iso_raw);
            let strictest_iso = default_iso.min(site_iso);
            let fuzz_kinds =
                fault::FaultSet::try_from_iter(input.fuzz_kinds.iter().map(|k| k.into_kind()))
                    .unwrap_or(fault::FaultSet::ALL);
            let max_per_run =
                NonZeroUsize::new(1 + usize::from(input.fuzz_max_per_run_raw % 3)).unwrap();
            let fuzz_faults = if input.fuzz_faults_enabled {
                policy::coverage::FuzzFaults::up_to_per_run(max_per_run, fuzz_kinds)
            } else {
                policy::coverage::FuzzFaults::Disabled
            };

            // Verify FuzzFaults JSON round-trip and negative rejection.
            let ff_json = serde_json::to_string(&fuzz_faults).unwrap();
            assert_eq!(
                serde_json::from_str::<policy::coverage::FuzzFaults>(&ff_json).unwrap(),
                fuzz_faults
            );
            assert!(
                serde_json::from_str::<policy::coverage::FuzzFaults>(
                    r#"{"kind":"enabled","kinds":[],"max_per_run":1}"#
                )
                .is_err()
            );
            assert!(
                serde_json::from_str::<policy::coverage::FuzzFaults>(
                    r#"{"kind":"enabled","kinds":["disconnect"],"max_per_run":0}"#
                )
                .is_err()
            );

            let fault_cfg = policy::coverage::FaultMutationConfig::new()
                .with_faults(fuzz_faults)
                .with_fault_policy(fault::FaultPolicy::strict());
            let mut cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(input.seed))
                .with_fault(fault_cfg);
            cfg.max_iterations = NonZeroUsize::new(max_iters).unwrap();
            cfg.initial_seeds = 1;

            let w1 = ids::WorkerId(1);
            let w2 = ids::WorkerId(2);
            let observed_sites = vec![
                fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
                    .with_isolation(Some(site_iso)),
                fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::CommitBoundary),
            ];
            let d2 = choice::ChoiceDomain::new(2).unwrap();
            let observed_choices = vec![
                choice::ChoiceDecision::new(choice::ChoiceIndex(0), w1, d2, choice::ChoiceValue(0))
                    .unwrap(),
            ];
            let observed_workers = vec![w1, w2];

            let mut explorer = policy::coverage::CoverageExplorer::new(cfg.clone());
            let mut executed = 0usize;

            while let Some(cov_input) = explorer.next_input() {
                executed += 1;
                assert!(executed <= max_iters);

                if !input.fuzz_faults_enabled {
                    assert!(cov_input.faults.is_empty());
                } else {
                    assert!(cov_input.faults.len() <= max_per_run.get());
                }

                let feat = input
                    .features
                    .get(executed - 1)
                    .copied()
                    .unwrap_or(FeatureGen::Begin)
                    .into_feature();
                let mut snap = observer::CoverageSnapshot::new();
                let _ = snap.insert(feat);
                let _ = explorer.record_run(
                    cov_input,
                    policy::coverage::RunFeedback::new(
                        snap,
                        observed_sites.clone(),
                        observed_choices.clone(),
                        observed_workers.clone(),
                        ids::StepIndex(3),
                        if executed == 1 {
                            default_iso
                        } else {
                            strictest_iso
                        },
                    ),
                );
            }

            assert_eq!(executed, max_iters);
            assert_eq!(explorer.iterations_completed(), max_iters);

            let current = match input.cur_mode % 4 {
                0 => input.max_bound,
                1 => input.max_bound.saturating_add(1),
                _ => input.cur_raw,
            };
            let mut mut_cfg = cfg;
            mut_cfg.schedule.max_preemption_bound = ids::PreemptionBound(input.max_bound);
            let mut mutator = policy::coverage::Mutator::new(&mut_cfg);
            mutator.observe_feedback(&policy::coverage::RunFeedback::new(
                observer::CoverageSnapshot::new(),
                observed_sites.clone(),
                observed_choices,
                observed_workers,
                ids::StepIndex(3),
                strictest_iso,
            ));
            let base = policy::coverage::EvolutionInput::new(
                ids::Seed(input.seed),
                ids::PreemptionBound(current),
                ids::YieldBudget::DEFAULT,
                Vec::new(),
                Vec::new(),
                BTreeMap::new(),
            );
            let alt_faults = if input.fuzz_faults_enabled {
                let candidate = input.fault_kind.into_kind();
                observed_sites
                    .iter()
                    .find(|s| {
                        fuzz_kinds.contains(candidate)
                            && s.kind.allows(candidate)
                            && fault_cfg.fault_policy.permits(candidate, strictest_iso)
                                == fault::FaultPermission::Allowed
                    })
                    .map(|s| fault::ScheduledFault {
                        worker: s.worker,
                        site_index: s.index,
                        kind: candidate,
                    })
                    .into_iter()
                    .collect()
            } else {
                Vec::new()
            };
            let alt = policy::coverage::EvolutionInput::new(
                ids::Seed(input.seed.wrapping_add(1)),
                ids::PreemptionBound(input.max_bound),
                ids::YieldBudget::DEFAULT,
                alt_faults,
                Vec::new(),
                BTreeMap::new(),
            );
            let mut rng = ids::Seed(input.seed).into_rng();

            let all_kinds = [
                policy::coverage::MutationKind::ReseedSchedule,
                policy::coverage::MutationKind::PerturbPreemptionBound,
                policy::coverage::MutationKind::PerturbYieldBudget,
                policy::coverage::MutationKind::AddFault,
                policy::coverage::MutationKind::RemoveFault,
                policy::coverage::MutationKind::MutateFaultKind,
                policy::coverage::MutationKind::MutateChoicePrefix,
                policy::coverage::MutationKind::MutatePreemptionOverride,
                policy::coverage::MutationKind::SpliceInputs,
            ];

            for kind in all_kinds {
                let target = if matches!(
                    kind,
                    policy::coverage::MutationKind::RemoveFault
                        | policy::coverage::MutationKind::MutateFaultKind
                ) && !alt.faults.is_empty()
                {
                    &alt
                } else {
                    &base
                };
                let op = match kind {
                    policy::coverage::MutationKind::ReseedSchedule => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::ReseedSchedule,
                        )
                    }
                    policy::coverage::MutationKind::PerturbPreemptionBound => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::PerturbPreemptionBound,
                        )
                    }
                    policy::coverage::MutationKind::PerturbYieldBudget => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::PerturbYieldBudget,
                        )
                    }
                    policy::coverage::MutationKind::AddFault => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::AddFault,
                        )
                    }
                    policy::coverage::MutationKind::RemoveFault => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::RemoveFault,
                        )
                    }
                    policy::coverage::MutationKind::MutateFaultKind => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::MutateFaultKind,
                        )
                    }
                    policy::coverage::MutationKind::MutateChoicePrefix => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::MutateChoicePrefix,
                        )
                    }
                    policy::coverage::MutationKind::MutatePreemptionOverride => {
                        policy::coverage::MutationOp::Single(
                            policy::coverage::SingleMutationKind::MutatePreemptionOverride,
                        )
                    }
                    policy::coverage::MutationKind::SpliceInputs => {
                        policy::coverage::MutationOp::Splice(&alt)
                    }
                    other => panic!("unexpected mutation kind {other:?}"),
                };
                let child = mutator.apply_mutation(&mut rng, op, target);

                if matches!(kind, policy::coverage::MutationKind::PerturbPreemptionBound) {
                    assert!(child.max_preemptions.get() <= input.max_bound);
                    if input.max_bound > 0 {
                        assert_ne!(child.max_preemptions.get(), current);
                    }
                }

                if matches!(kind, policy::coverage::MutationKind::RemoveFault)
                    && input.fuzz_faults_enabled
                    && !alt.faults.is_empty()
                {
                    assert_eq!(child.faults.len(), alt.faults.len() - 1);
                }

                if matches!(kind, policy::coverage::MutationKind::MutateFaultKind)
                    && input.fuzz_faults_enabled
                    && !alt.faults.is_empty()
                {
                    assert_eq!(child.faults.len(), alt.faults.len());
                    let orig = &alt.faults[0];
                    let site = observed_sites
                        .iter()
                        .find(|s| s.worker == orig.worker && s.index == orig.site_index)
                        .unwrap();
                    let eff_iso = site.isolation.unwrap_or(strictest_iso);
                    let has_alt_kind = fault::FaultKind::ALL.iter().copied().any(|k| {
                        k != orig.kind
                            && fuzz_kinds.contains(k)
                            && site.kind.allows(k)
                            && fault_cfg.fault_policy.permits(k, eff_iso)
                                == fault::FaultPermission::Allowed
                    });
                    if has_alt_kind {
                        assert_ne!(child.faults[0].kind, orig.kind);
                    } else {
                        assert_eq!(child.faults[0].kind, orig.kind);
                    }
                }

                if !input.fuzz_faults_enabled {
                    assert!(child.faults.is_empty());
                } else {
                    assert!(child.faults.len() <= max_per_run.get());
                    let mut seen_sites = std::collections::BTreeSet::new();
                    for f in &child.faults {
                        assert!(fuzz_kinds.contains(f.kind));
                        assert!(seen_sites.insert((f.worker, f.site_index)));
                        let site = observed_sites
                            .iter()
                            .find(|s| s.worker == f.worker && s.index == f.site_index)
                            .unwrap();
                        assert!(site.kind.allows(f.kind));
                        let eff_iso = site.isolation.unwrap_or(strictest_iso);
                        assert_eq!(
                            fault_cfg.fault_policy.permits(f.kind, eff_iso),
                            fault::FaultPermission::Allowed
                        );
                    }
                }
            }

            let mut corpus = policy::coverage::Corpus::new();
            let mut feat_snap = observer::CoverageSnapshot::new();
            let _ = feat_snap.insert(observer::CoverageFeature::SqlError {
                sqlstate: sqlstate::SqlState::DEADLOCK_DETECTED,
            });
            let _ = corpus.insert(base, observer::CoverageSnapshot::new(), input.novel_a);
            let _ = corpus.insert(alt, feat_snap, input.novel_b);
            assert!(corpus.select_parent(&mut rng).is_some());
            assert_eq!(corpus.len(), 2);
            assert_eq!(corpus.global_coverage().len(), 1);
        });
}

#[derive(Debug, Clone, Copy, TypeGenerator)]
enum LockModeGen {
    AccessShare,
    RowShare,
    RowExclusive,
    ShareUpdateExclusive,
    Share,
    ShareRowExclusive,
    Exclusive,
    AccessExclusive,
}

impl LockModeGen {
    const fn into_mode(self) -> policy::dpor::dependence::PgLockMode {
        match self {
            Self::AccessShare => policy::dpor::dependence::PgLockMode::AccessShare,
            Self::RowShare => policy::dpor::dependence::PgLockMode::RowShare,
            Self::RowExclusive => policy::dpor::dependence::PgLockMode::RowExclusive,
            Self::ShareUpdateExclusive => {
                policy::dpor::dependence::PgLockMode::ShareUpdateExclusive
            }
            Self::Share => policy::dpor::dependence::PgLockMode::Share,
            Self::ShareRowExclusive => policy::dpor::dependence::PgLockMode::ShareRowExclusive,
            Self::Exclusive => policy::dpor::dependence::PgLockMode::Exclusive,
            Self::AccessExclusive => policy::dpor::dependence::PgLockMode::AccessExclusive,
        }
    }
}

#[derive(Debug, Clone, Copy, TypeGenerator)]
struct AdvisoryKeyGen {
    classid: u8,
    objid: u8,
    objsubid_bit: u8,
}

impl AdvisoryKeyGen {
    fn into_key(self) -> policy::dpor::dependence::AdvisoryLockKey {
        policy::dpor::dependence::AdvisoryLockKey::from_pg_locks(
            u32::from(self.classid % 2),
            u32::from(self.objid % 2),
            i16::from(1 + (self.objsubid_bit % 2)),
        )
        .unwrap()
    }
}

#[derive(Debug, TypeGenerator)]
struct FootprintInput {
    modes: [LockModeGen; 3],
    relations: [u8; 3],
    advisory: [AdvisoryKeyGen; 2],
}

#[test]
fn bolero_access_footprint_algebra() {
    use policy::dpor::dependence;

    bolero::check!()
        .with_type::<FootprintInput>()
        .with_iterations(512)
        .for_each(|input| {
            let [m1, m2, m3] = input.modes.map(LockModeGen::into_mode);
            let adv_m2 = if matches!(m2, dependence::PgLockMode::Share) {
                dependence::AdvisoryLockMode::Share
            } else {
                dependence::AdvisoryLockMode::Exclusive
            };
            let adv_m3 = if matches!(m3, dependence::PgLockMode::Share) {
                dependence::AdvisoryLockMode::Share
            } else {
                dependence::AdvisoryLockMode::Exclusive
            };
            let [r1, r2, r3] = input
                .relations
                .map(|r| dependence::RelationOid(u32::from(r % 4)));
            let [adv1, adv2] = input.advisory.map(AdvisoryKeyGen::into_key);

            assert_eq!(m1.table_lock_conflicts(m2), m2.table_lock_conflicts(m1));
            assert_eq!(m1.data_conflicts(m2), m2.data_conflicts(m1));
            assert_eq!(adv_m2.conflicts(adv_m3), adv_m3.conflicts(adv_m2));

            if m1.is_pure_read() && m2.is_pure_read() {
                assert!(!m1.data_conflicts(m2));
                assert!(!m1.table_lock_conflicts(m2));
            } else {
                assert!(m1.data_conflicts(m2));
            }

            if m1.table_lock_conflicts(m2) {
                assert!(m1.data_conflicts(m2));
            }

            let mut a = dependence::AccessFootprint::empty();
            let mut b = dependence::AccessFootprint::empty();
            let mut c = dependence::AccessFootprint::empty();

            a.record_lock(r1, m1);
            a.record_advisory_lock(adv1, adv_m2);
            b.record_lock(r2, m2);
            b.record_advisory_lock(adv2, adv_m3);
            c.record_lock(r3, m3);

            let ab = a.conflicts_with(&b);
            assert_eq!(ab, b.conflicts_with(&a));

            let mut merged = a.clone();
            merged.merge(&c);
            assert_eq!(merged.conflicts_with(&b), b.conflicts_with(&merged));
            if ab || c.conflicts_with(&b) {
                assert!(merged.conflicts_with(&b));
            }

            let empty = dependence::AccessFootprint::empty();
            let opaque = dependence::AccessFootprint::opaque();
            assert!(opaque.conflicts_with(&empty));
            assert!(opaque.conflicts_with(&a));
            assert!(a.conflicts_with(&opaque));

            merged.merge(&opaque);
            assert!(merged.is_opaque());
            assert!(merged.conflicts_with(&empty));
        });
}

#[derive(Debug, TypeGenerator)]
struct TimelinePropInput {
    seed: u64,
    mode: ModeGen,
    worker_count_raw: u8,
    faults: Vec<FaultSpecGen>,
    events: Vec<TraceEventGen>,
    preview_limit_raw: u8,
}

#[test]
fn bolero_trace_summary_and_timeline_are_deterministic_and_accurate() {
    bolero::check!()
        .with_type::<TimelinePropInput>()
        .with_iterations(256)
        .for_each(|input| {
            let seed = ids::Seed(input.seed);
            let mode = input.mode.into_mode();
            let worker_count = usize::from(input.worker_count_raw % 4);
            let workers: Vec<_> = (0..worker_count)
                .map(|i| ids::WorkerId(i as u32 + 1))
                .collect();
            let faults = if workers.is_empty() {
                Vec::new()
            } else {
                input
                    .faults
                    .iter()
                    .take(4)
                    .map(|f| fault::ScheduledFault {
                        worker: workers[usize::from(f.worker_idx) % worker_count],
                        site_index: ids::SiteIndex(u32::from(f.site_idx % 4)),
                        kind: f.kind.into_kind(),
                    })
                    .collect()
            };
            let events = if workers.is_empty() {
                Vec::new()
            } else {
                let gen_input = TraceGenInput {
                    seed: 0,
                    alt_seed: 0,
                    mode: input.mode,
                    alt_mode: input.mode,
                    worker_count_raw: worker_count as u8,
                    alt_worker_count_raw: worker_count as u8,
                    faults: Vec::new(),
                    alt_faults: Vec::new(),
                    events: input.events.iter().take(6).map(clone_event_gen).collect(),
                    mutate_mode: 0,
                };
                build_trace_events(&gen_input, &workers)
            };

            let recorded = trace::Trace::new(seed, mode, workers.clone(), faults, events).unwrap();
            let summary = recorded.summary();

            assert_eq!(summary.seed, seed);
            assert_eq!(summary.mode, mode);
            assert_eq!(summary.workers, workers);

            let expected_steps = recorded
                .events()
                .iter()
                .filter(|ev| matches!(ev, trace::TraceEvent::Step { .. }))
                .count();
            let expected_faults = recorded
                .events()
                .iter()
                .filter(|ev| matches!(ev, trace::TraceEvent::FaultInjected { .. }))
                .count();
            let expected_checkpoints = recorded
                .events()
                .iter()
                .filter(|ev| matches!(ev, trace::TraceEvent::Checkpoint { .. }))
                .count();
            let expected_wakeups = recorded
                .events()
                .iter()
                .filter(|ev| matches!(ev, trace::TraceEvent::WakeupObserved { .. }))
                .count();
            let expected_deadlocks = recorded
                .events()
                .iter()
                .filter(|ev| matches!(ev, trace::TraceEvent::DeadlockObserved { .. }))
                .count();
            let expected_choices = recorded
                .events()
                .iter()
                .filter(|ev| matches!(ev, trace::TraceEvent::ChoiceMade { .. }))
                .count();
            let expected_teardowns = recorded
                .events()
                .iter()
                .filter(|ev| matches!(ev, trace::TraceEvent::TeardownCompleted { .. }))
                .count();
            let expected_preemptions = shrink::ShrinkCandidate::from_trace(&recorded)
                .preemptions()
                .len();

            assert_eq!(summary.step_count, expected_steps);
            assert_eq!(summary.preemption_count, expected_preemptions);
            assert_eq!(summary.fault_count, expected_faults);
            assert_eq!(summary.checkpoint_count, expected_checkpoints);
            assert_eq!(summary.wakeup_count, expected_wakeups);
            assert_eq!(summary.deadlock_count, expected_deadlocks);
            assert_eq!(summary.choice_count, expected_choices);
            assert_eq!(summary.teardown_count, expected_teardowns);
            assert_eq!(
                summary.step_count
                    + summary.fault_count
                    + summary.checkpoint_count
                    + summary.wakeup_count
                    + summary.deadlock_count
                    + summary.choice_count
                    + summary.teardown_count,
                recorded.events().len()
            );

            let full = recorded.render_timeline();
            assert_eq!(full, recorded.render_timeline());
            assert!(full.ends_with('\n'));
            let expected_lines = 2 + recorded.events().len().max(1);
            assert_eq!(full.lines().count(), expected_lines);

            let limit = usize::from(input.preview_limit_raw % 9);
            let preview = recorded.render_timeline_preview(limit);
            assert_eq!(preview, recorded.render_timeline_preview(limit));
            assert!(preview.ends_with('\n'));

            if recorded.events().is_empty() {
                assert_eq!(preview, full);
            } else if limit >= recorded.events().len() {
                assert_eq!(preview, full);
                assert!(!preview.contains("... ("));
            } else {
                let omitted = recorded.events().len() - limit;
                assert_eq!(preview.lines().count(), 2 + limit + 1);
                assert!(preview.contains(&format!("... ({omitted} more event")));
            }
        });
}

fn clone_event_gen(ev: &TraceEventGen) -> TraceEventGen {
    match ev {
        TraceEventGen::Step {
            worker_idx,
            meta_mode,
        } => TraceEventGen::Step {
            worker_idx: *worker_idx,
            meta_mode: *meta_mode,
        },
        TraceEventGen::Checkpoint {
            worker_idx,
            label_idx,
        } => TraceEventGen::Checkpoint {
            worker_idx: *worker_idx,
            label_idx: *label_idx,
        },
        TraceEventGen::FaultInjected {
            worker_idx,
            site_idx,
            kind,
        } => TraceEventGen::FaultInjected {
            worker_idx: *worker_idx,
            site_idx: *site_idx,
            kind: *kind,
        },
        TraceEventGen::WakeupObserved { worker_idx } => TraceEventGen::WakeupObserved {
            worker_idx: *worker_idx,
        },
        TraceEventGen::DeadlockObserved {
            worker_idx,
            cycle_len_raw,
        } => TraceEventGen::DeadlockObserved {
            worker_idx: *worker_idx,
            cycle_len_raw: *cycle_len_raw,
        },
        TraceEventGen::ChoiceMade {
            worker_idx,
            domain_raw,
            value_raw,
        } => TraceEventGen::ChoiceMade {
            worker_idx: *worker_idx,
            domain_raw: *domain_raw,
            value_raw: *value_raw,
        },
        TraceEventGen::TeardownCompleted { worker_idx } => TraceEventGen::TeardownCompleted {
            worker_idx: *worker_idx,
        },
    }
}
