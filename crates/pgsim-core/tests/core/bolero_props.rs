//! Bolero property tests covering `Ddmin` / `ScenarioShrinker`, `Trace` / `TraceDiff`,
//! and `CoverageExplorer` / `Corpus` / `Mutator` invariants using typed generators.

use std::{collections::BTreeMap, num::NonZeroUsize};

use bolero::TypeGenerator;
use pgsim_core::{choice, fault, ids, lock_graph, observer, policy, shrink, trace};
use pgwire_core::sqlstate;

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
    mode: ModeGen,
    worker_count_raw: u8,
    faults: Vec<FaultSpecGen>,
    events: Vec<TraceEventGen>,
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
    let worker_count = workers.len();
    let mut events = Vec::new();
    let mut choice_idx = 0_u32;

    for (idx, ev) in input.events.iter().take(6).enumerate() {
        let step = ids::StepIndex(idx as u64);
        match ev {
            TraceEventGen::Step { worker_idx } => events.push(trace::TraceEvent::Step {
                step,
                worker: workers[usize::from(*worker_idx) % worker_count],
                meta: None,
            }),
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
            TraceEventGen::DeadlockObserved { worker_idx } => {
                let cycle = lock_graph::WaitCycle::new(vec![
                    workers[usize::from(*worker_idx) % worker_count],
                ])
                .unwrap();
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

            let step_count = events.len();
            let tr =
                trace::Trace::new(seed, mode, workers.clone(), faults, events.clone()).unwrap();

            let diff = trace::Trace::diff(&tr, &tr);
            assert!(diff.is_identical());

            let diff_json = serde_json::to_string(&diff).unwrap();
            let decoded_diff: trace::TraceDiff = serde_json::from_str(&diff_json).unwrap();
            assert_eq!(decoded_diff, diff);

            let json = tr.to_json().unwrap();
            let decoded = trace::Trace::from_json(&json).unwrap();
            assert_eq!(decoded, tr);
            assert!(trace::Trace::diff(&tr, &decoded).is_identical());

            let mut extra_events = events;
            extra_events.push(trace::TraceEvent::Step {
                step: ids::StepIndex(step_count as u64),
                worker: workers[0],
                meta: None,
            });
            let tr_other =
                trace::Trace::new(seed, mode, workers, Vec::new(), extra_events).unwrap();
            let fwd = trace::Trace::diff(&tr, &tr_other);
            let rev = trace::Trace::diff(&tr_other, &tr);
            assert!(!fwd.is_identical());
            assert!(!rev.is_identical());
            let fwd_json = serde_json::to_string(&fwd).unwrap();
            assert_eq!(
                serde_json::from_str::<trace::TraceDiff>(&fwd_json).unwrap(),
                fwd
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
            let mut cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(input.seed));
            cfg.max_iterations = NonZeroUsize::new(max_iters).unwrap();
            cfg.initial_seeds = 1;

            let mut explorer = policy::coverage::CoverageExplorer::new(cfg);
            let mut executed = 0usize;

            while let Some(cov_input) = explorer.next_input() {
                executed += 1;
                assert!(executed <= max_iters);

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
                        Vec::<fault::FaultSite>::new(),
                        Vec::<choice::ChoiceDecision>::new(),
                        Vec::<ids::WorkerId>::new(),
                        ids::StepIndex::ZERO,
                        fault::IsolationLevel::ReadCommitted,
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
            let mut mut_cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(input.seed));
            mut_cfg.schedule.max_preemption_bound = ids::PreemptionBound(input.max_bound);
            let mutator = policy::coverage::Mutator::new(&mut_cfg);
            let base = policy::coverage::EvolutionInput::new(
                ids::Seed(input.seed),
                ids::PreemptionBound(current),
                ids::YieldBudget::DEFAULT,
                Vec::new(),
                Vec::new(),
                BTreeMap::new(),
            );
            let alt = policy::coverage::EvolutionInput::new(
                ids::Seed(input.seed.wrapping_add(1)),
                ids::PreemptionBound(input.max_bound),
                ids::YieldBudget::DEFAULT,
                vec![fault::ScheduledFault {
                    worker: ids::WorkerId(1),
                    site_index: ids::SiteIndex(0),
                    kind: input.fault_kind.into_kind(),
                }],
                Vec::new(),
                BTreeMap::new(),
            );
            let mut rng = ids::Seed(input.seed).into_rng();
            let child = mutator.apply_mutation(
                &mut rng,
                policy::coverage::MutationKind::PerturbPreemptionBound,
                &base,
                None,
            );
            assert!(child.max_preemptions.get() <= input.max_bound);
            if input.max_bound > 0 {
                assert_ne!(child.max_preemptions.get(), current);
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
        policy::dpor::dependence::AdvisoryLockKey {
            classid: u32::from(self.classid % 2),
            objid: u32::from(self.objid % 2),
            objsubid: i16::from(1 + (self.objsubid_bit % 2)),
        }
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
            let [r1, r2, r3] = input
                .relations
                .map(|r| dependence::RelationOid(u32::from(r % 4)));
            let [adv1, adv2] = input.advisory.map(AdvisoryKeyGen::into_key);

            assert_eq!(m1.table_lock_conflicts(m2), m2.table_lock_conflicts(m1));
            assert_eq!(m1.data_conflicts(m2), m2.data_conflicts(m1));
            assert_eq!(m1.advisory_conflicts(m2), m2.advisory_conflicts(m1));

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
            a.record_advisory_lock(adv1, m2);
            b.record_lock(r2, m2);
            b.record_advisory_lock(adv2, m3);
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
