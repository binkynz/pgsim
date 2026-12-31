use std::collections::BTreeMap;

use pgsim_core::{
    choice, fault, ids, lock_graph,
    observer::{self, Observer as _},
    policy::{self, Policy as _},
    trace,
};
use pgwire_core::{backend, command_tag, sqlstate};

fn clean_input(seed: u64) -> policy::coverage::EvolutionInput {
    policy::coverage::EvolutionInput::new(
        ids::Seed(seed),
        ids::PreemptionBound::ZERO,
        ids::YieldBudget::DEFAULT,
        Vec::new(),
        Vec::new(),
        BTreeMap::new(),
    )
}

#[test]
fn row_count_bucket_boundaries() {
    assert_eq!(
        observer::RowCountBucket::from_rows(0),
        observer::RowCountBucket::Zero
    );
    assert_eq!(
        observer::RowCountBucket::from_rows(1),
        observer::RowCountBucket::One
    );
    assert_eq!(
        observer::RowCountBucket::from_rows(2),
        observer::RowCountBucket::Many
    );
    assert_eq!(
        observer::RowCountBucket::from_rows(u64::MAX),
        observer::RowCountBucket::Many
    );
}

#[test]
fn command_bucket_maps_all_command_kinds() {
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Begin),
        observer::CommandBucket::Begin
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::StartTransaction),
        observer::CommandBucket::Begin
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Commit),
        observer::CommandBucket::Commit
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::PrepareTransaction),
        observer::CommandBucket::Commit
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::CommitPrepared),
        observer::CommandBucket::Commit
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Rollback),
        observer::CommandBucket::Rollback
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::RollbackPrepared),
        observer::CommandBucket::Rollback
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Savepoint),
        observer::CommandBucket::Savepoint
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Release),
        observer::CommandBucket::Release
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Insert {
            oid: 0,
            rows: 0
        }),
        observer::CommandBucket::Insert(observer::RowCountBucket::Zero)
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Update { rows: 1 }),
        observer::CommandBucket::Update(observer::RowCountBucket::One)
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Delete { rows: 5 }),
        observer::CommandBucket::Delete(observer::RowCountBucket::Many)
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Merge { rows: 1 }),
        observer::CommandBucket::Merge(observer::RowCountBucket::One)
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Select { rows: 3 }),
        observer::CommandBucket::Select(observer::RowCountBucket::Many)
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Copy { rows: 0 }),
        observer::CommandBucket::Copy(observer::RowCountBucket::Zero)
    );
    assert_eq!(
        observer::CommandBucket::from_command_kind(command_tag::CommandKind::Other),
        observer::CommandBucket::Other
    );
}

#[test]
fn collector_captures_trace_and_wire_signals_with_serde_roundtrip() {
    let mut collector = observer::CoverageCollector::new();
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let cycle = lock_graph::WaitCycle::new(vec![w1, w2, w3]).unwrap();

    collector.record_sqlstate(sqlstate::SqlState::DEADLOCK_DETECTED);
    collector.record_command(command_tag::CommandKind::Insert { oid: 0, rows: 1 });
    collector.record_tx_transition(
        backend::TransactionStatus::Idle,
        backend::TransactionStatus::InTransaction,
    );
    collector.record_wait_edge(w1, w3);

    collector.on_event(&trace::TraceEvent::FaultInjected {
        step: ids::StepIndex(0),
        worker: w1,
        site_index: ids::SiteIndex(0),
        kind: fault::FaultKind::AmbiguousCommit,
    });
    collector.on_event(&trace::TraceEvent::DeadlockObserved {
        step: ids::StepIndex(1),
        cycle: cycle.clone(),
    });
    collector.on_event(&trace::TraceEvent::ChoiceMade {
        step: ids::StepIndex(2),
        decision: choice::ChoiceDecision::new(
            choice::ChoiceIndex(0),
            w1,
            choice::ChoiceDomain::new(2).unwrap(),
            choice::ChoiceValue(1),
        )
        .unwrap(),
    });

    let snap = collector.into_snapshot();

    assert!(snap.contains(&observer::CoverageFeature::SqlError {
        sqlstate: sqlstate::SqlState::DEADLOCK_DETECTED,
    }));
    assert!(snap.contains(&observer::CoverageFeature::CommandCompleted {
        bucket: observer::CommandBucket::Insert(observer::RowCountBucket::One),
    }));
    assert!(snap.contains(&observer::CoverageFeature::TxTransition(
        observer::TxStatusTransition {
            from: backend::TransactionStatus::Idle,
            to: backend::TransactionStatus::InTransaction,
        }
    )));
    assert!(snap.contains(&observer::CoverageFeature::WaitEdge(
        observer::LockWaitEdge {
            waiter: w1,
            blocker: w3,
        }
    )));
    assert!(snap.contains(&observer::CoverageFeature::WaitEdge(
        observer::LockWaitEdge {
            waiter: w1,
            blocker: w2,
        }
    )));
    assert!(snap.contains(&observer::CoverageFeature::WaitEdge(
        observer::LockWaitEdge {
            waiter: w2,
            blocker: w3,
        }
    )));
    assert!(snap.contains(&observer::CoverageFeature::WaitEdge(
        observer::LockWaitEdge {
            waiter: w3,
            blocker: w1,
        }
    )));
    assert!(snap.contains(&observer::CoverageFeature::DeadlockCycle(cycle)));
    assert!(snap.contains(&observer::CoverageFeature::FaultFired {
        kind: fault::FaultKind::AmbiguousCommit,
    }));
    assert!(
        snap.contains(&observer::CoverageFeature::ChoiceTaken {
            index: choice::ChoiceIndex(0),
            draw: choice::ChoiceDraw::new(
                choice::ChoiceDomain::new(2).unwrap(),
                choice::ChoiceValue(1)
            )
            .unwrap(),
        })
    );

    let json = serde_json::to_string(&snap).unwrap();
    let decoded: observer::CoverageSnapshot = serde_json::from_str(&json).unwrap();

    assert_eq!(decoded, snap);

    let bad_sqlstate = r#"[{"sql_error":{"sqlstate":"40p01"}}]"#;
    assert!(serde_json::from_str::<observer::CoverageSnapshot>(bad_sqlstate).is_err());

    let bad_tx = r#"[{"tx_transition":{"from":"idle","to":"Bogus"}}]"#;
    assert!(serde_json::from_str::<observer::CoverageSnapshot>(bad_tx).is_err());

    let bad_choice = r#"[{"choice_taken":{"index":0,"domain":2,"value":999999999}}]"#;
    assert!(serde_json::from_str::<observer::CoverageSnapshot>(bad_choice).is_err());

    let valid_tx = r#"[{"tx_transition":{"from":"in_transaction","to":"failed"}}]"#;
    let parsed_tx: observer::CoverageSnapshot = serde_json::from_str(valid_tx).unwrap();
    assert!(parsed_tx.contains(&observer::CoverageFeature::TxTransition(
        observer::TxStatusTransition {
            from: backend::TransactionStatus::InTransaction,
            to: backend::TransactionStatus::Failed,
        }
    )));
}

#[test]
fn corpus_energy_prioritizes_rare_features_over_stale_common_entries() {
    let mut corpus = policy::coverage::Corpus::new();
    let common = observer::CoverageFeature::CommandCompleted {
        bucket: observer::CommandBucket::Begin,
    };
    let rare = observer::CoverageFeature::SqlError {
        sqlstate: sqlstate::SqlState::DEADLOCK_DETECTED,
    };

    let mut common_snap = observer::CoverageSnapshot::new();
    let _ = common_snap.insert(common.clone());

    let mut rare_snap = observer::CoverageSnapshot::new();
    let _ = rare_snap.insert(common.clone());
    let _ = rare_snap.insert(rare.clone());

    let mut ids_common = Vec::new();
    for i in 0..8 {
        ids_common.push(corpus.insert(clean_input(i), common_snap.clone(), 0));
    }

    let rare_id = corpus.insert(clean_input(99), rare_snap, 1);

    assert_eq!(corpus.feature_frequency(&common), 9);
    assert_eq!(corpus.feature_frequency(&rare), 1);

    // Pre-age the common entries to simulate staleness while keeping the rare entry fresh.
    let mut rng = ids::Seed(1234).into_rng();
    let mut counts: BTreeMap<policy::coverage::CorpusId, usize> = BTreeMap::new();

    for _ in 0..200 {
        let picked = corpus.select_parent(&mut rng).unwrap();
        *counts.entry(picked).or_insert(0) += 1;
    }

    let rare_picks = counts.get(&rare_id).copied().unwrap_or(0);
    let max_common_picks = ids_common
        .iter()
        .map(|id| counts.get(id).copied().unwrap_or(0))
        .max()
        .unwrap_or(0);

    assert!(
        rare_picks > max_common_picks,
        "expected rare entry ({rare_picks}) to be selected more than any common entry ({max_common_picks})"
    );
}

#[test]
fn mutator_is_deterministic_and_enforces_fault_policy_and_site_compatibility() {
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(7));
    let mut mutator = policy::coverage::Mutator::new(&cfg);
    let w1 = ids::WorkerId(1);
    let exec_site = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery);
    let commit_site = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::CommitBoundary);

    mutator.observe_feedback(&policy::coverage::RunFeedback::new(
        observer::CoverageSnapshot::new(),
        vec![exec_site.clone(), commit_site.clone()],
        vec![
            choice::ChoiceDecision::new(
                choice::ChoiceIndex(0),
                w1,
                choice::ChoiceDomain::new(3).unwrap(),
                choice::ChoiceValue(0),
            )
            .unwrap(),
        ],
        [w1, ids::WorkerId(2)],
        ids::StepIndex(8),
        fault::IsolationLevel::ReadCommitted,
    ));

    // Strict policy under ReadCommitted must exclude SerializationFailure everywhere.
    let exec_allowed = mutator.permitted_fault_kinds_for_site(&exec_site);
    assert!(!exec_allowed.contains(&fault::FaultKind::SerializationFailure));
    assert!(!exec_allowed.contains(&fault::FaultKind::AmbiguousCommit));
    assert!(exec_allowed.contains(&fault::FaultKind::DeadlockDetected));

    let commit_allowed = mutator.permitted_fault_kinds_for_site(&commit_site);
    assert!(commit_allowed.contains(&fault::FaultKind::AmbiguousCommit));
    assert!(commit_allowed.contains(&fault::FaultKind::Disconnect));
    assert!(!commit_allowed.contains(&fault::FaultKind::DeadlockDetected));

    // Verify determinism across two RNG streams starting from the same seed.
    let base = clean_input(10);
    let mut rng_a = ids::Seed(42).into_rng();
    let mut rng_b = ids::Seed(42).into_rng();

    for _ in 0..50 {
        let (child_a, kind_a) = mutator.mutate(&mut rng_a, &base, None);
        let (child_b, kind_b) = mutator.mutate(&mut rng_b, &base, None);

        assert_eq!(kind_a, kind_b);
        assert_eq!(child_a, child_b);

        for scheduled in &child_a.faults {
            let site = if scheduled.site_index == ids::SiteIndex(0) {
                &exec_site
            } else {
                &commit_site
            };

            assert!(site.kind.allows(scheduled.kind));
            assert_eq!(
                cfg.fault
                    .fault_policy
                    .permits(scheduled.kind, fault::IsolationLevel::ReadCommitted),
                fault::FaultPermission::Allowed
            );
        }

        for val in &child_a.choice_prefix {
            assert!(val.get() < 3);
        }
    }
}

#[test]
fn coverage_policy_honors_runnable_override_and_falls_back_to_pct() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let mut overrides = BTreeMap::new();

    overrides.insert(ids::StepIndex(0), w2);
    overrides.insert(ids::StepIndex(1), w3);

    let input = policy::coverage::EvolutionInput::new(
        ids::Seed(55),
        ids::PreemptionBound(1),
        ids::YieldBudget::new(2).unwrap(),
        Vec::new(),
        Vec::new(),
        overrides,
    );

    let mut cov_policy =
        policy::coverage::CoveragePolicy::new(&input, ids::EstimatedSteps::new(16).unwrap());
    let mut ref_pct = policy::pct::Pct::new(policy::pct::PctConfig::with_params(
        input.seed,
        input.max_preemptions,
        ids::EstimatedSteps::new(16).unwrap(),
        input.yield_budget,
    ));

    for w in [w1, w2] {
        cov_policy.on_worker_registered(w);
        ref_pct.on_worker_registered(w);
    }

    let runnable = pgsim_core::coordinator::NonEmptyWorkers::new([w1, w2]).unwrap();

    // Step 0 override targets runnable w2.
    assert_eq!(cov_policy.pick(ids::StepIndex(0), &runnable, None), Ok(w2));
    cov_policy.on_step_completed(ids::StepIndex(0), w2);
    assert_eq!(cov_policy.pct().consecutive_worker(), Some(w2));
    assert_eq!(cov_policy.pct().consecutive_steps(), 1);

    // Step 1 override targets unavailable w3, so pick must fall back to Pct deterministically.
    let expected = ref_pct
        .pick(ids::StepIndex(1), &runnable, Some(w2))
        .unwrap();
    let actual = cov_policy
        .pick(ids::StepIndex(1), &runnable, Some(w2))
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn coverage_explorer_discovers_multi_stage_synthetic_bug() {
    let fault_cfg = policy::coverage::FaultMutationConfig::new()
        .with_faults(policy::coverage::FuzzFaults::up_to_per_run(
            std::num::NonZeroUsize::new(2).unwrap(),
            fault::FaultKind::DeadlockDetected,
        ))
        .with_fault_policy(fault::FaultPolicy::strict());
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(13))
        .with_max_iterations(std::num::NonZeroUsize::new(80).unwrap())
        .with_initial_seeds(2)
        .with_fault(fault_cfg);

    let mut explorer = policy::coverage::CoverageExplorer::new(cfg);
    let w1 = ids::WorkerId(1);
    let site0 = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery);
    let d2 = choice::ChoiceDomain::new(2).unwrap();
    let mut found_bug = false;
    let mut saw_clean_iter0 = false;
    let mut runs = 0usize;

    while let Some(input) = explorer.next_input() {
        if runs == 0 {
            assert!(input.faults.is_empty());
            assert!(input.choice_prefix.is_empty());
            saw_clean_iter0 = true;
        }

        runs += 1;

        let c0 = input
            .choice_prefix
            .first()
            .copied()
            .unwrap_or(choice::ChoiceValue(0));
        let has_deadlock_fault = input.faults.iter().any(|f| {
            f.site_index == ids::SiteIndex(0) && f.kind == fault::FaultKind::DeadlockDetected
        });

        let mut collector = observer::CoverageCollector::new();
        collector.record_command(command_tag::CommandKind::Begin);
        collector.record_feature(observer::CoverageFeature::ChoiceTaken {
            index: choice::ChoiceIndex(0),
            draw: choice::ChoiceDraw::new(d2, c0).unwrap(),
        });

        if c0 == choice::ChoiceValue(1) {
            collector.record_command(command_tag::CommandKind::Update { rows: 1 });
        }

        if has_deadlock_fault {
            collector.record_feature(observer::CoverageFeature::FaultFired {
                kind: fault::FaultKind::DeadlockDetected,
            });
            collector.record_sqlstate(sqlstate::SqlState::DEADLOCK_DETECTED);
        }

        if c0 == choice::ChoiceValue(1) && has_deadlock_fault {
            collector.record_tx_transition(
                backend::TransactionStatus::InTransaction,
                backend::TransactionStatus::Failed,
            );
            found_bug = true;
        }

        let _ = explorer.record_run(
            input,
            policy::coverage::RunFeedback::new(
                collector.into_snapshot(),
                vec![site0.clone()],
                vec![choice::ChoiceDecision::new(choice::ChoiceIndex(0), w1, d2, c0).unwrap()],
                [w1],
                ids::StepIndex(4),
                fault::IsolationLevel::ReadCommitted,
            ),
        );

        if found_bug {
            break;
        }
    }

    assert!(saw_clean_iter0);
    assert!(found_bug, "expected explorer to reach multi-stage bug");
    assert_eq!(explorer.iterations_completed(), runs);
    assert!(explorer.interesting_runs() >= 2);
    assert!(explorer.global_coverage().len() >= 5);
}

#[test]
fn mutator_tracks_minimum_choice_domain_and_ignores_sparse_indices() {
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(3));
    let mut mutator = policy::coverage::Mutator::new(&cfg);
    let w1 = ids::WorkerId(1);

    // Observe wide domain (4) first, then narrow domain (2) on another branch, plus sparse index.
    mutator.observe_feedback(&policy::coverage::RunFeedback::new(
        observer::CoverageSnapshot::new(),
        Vec::new(),
        vec![
            choice::ChoiceDecision::new(
                choice::ChoiceIndex(0),
                w1,
                choice::ChoiceDomain::new(4).unwrap(),
                choice::ChoiceValue(3),
            )
            .unwrap(),
            choice::ChoiceDecision::new(
                choice::ChoiceIndex(1_000_000_000),
                w1,
                choice::ChoiceDomain::new(2).unwrap(),
                choice::ChoiceValue(0),
            )
            .unwrap(),
        ],
        [w1],
        ids::StepIndex(4),
        fault::IsolationLevel::ReadCommitted,
    ));
    mutator.observe_feedback(&policy::coverage::RunFeedback::new(
        observer::CoverageSnapshot::new(),
        Vec::new(),
        vec![
            choice::ChoiceDecision::new(
                choice::ChoiceIndex(0),
                w1,
                choice::ChoiceDomain::new(2).unwrap(),
                choice::ChoiceValue(1),
            )
            .unwrap(),
        ],
        [w1],
        ids::StepIndex(4),
        fault::IsolationLevel::ReadCommitted,
    ));

    assert_eq!(
        mutator.choice_domains().get(&choice::ChoiceIndex(0)),
        Some(&choice::ChoiceDomain::new(2).unwrap())
    );

    let mut rng = ids::Seed(9).into_rng();
    let base = clean_input(1);

    for _ in 0..32 {
        let child = mutator.apply_mutation(
            &mut rng,
            policy::coverage::MutationOp::Single(
                policy::coverage::SingleMutationKind::MutateChoicePrefix,
            ),
            &base,
        );

        assert_eq!(child.choice_prefix.len(), 1);
        assert!(child.choice_prefix[0].get() < 2);
    }
}

#[test]
fn mutator_splice_preserves_choice_index_alignment() {
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(11));
    let mutator = policy::coverage::Mutator::new(&cfg);
    let mut primary = clean_input(1);
    let mut secondary = clean_input(2);

    // Encode each value with a unique marker identifying its original ChoiceIndex.
    primary.choice_prefix = vec![choice::ChoiceValue(10)];
    secondary.choice_prefix = vec![
        choice::ChoiceValue(20),
        choice::ChoiceValue(21),
        choice::ChoiceValue(22),
        choice::ChoiceValue(23),
        choice::ChoiceValue(24),
    ];

    let mut rng = ids::Seed(29).into_rng();

    for _ in 0..64 {
        let child = mutator.apply_mutation(
            &mut rng,
            policy::coverage::MutationOp::Splice(&secondary),
            &primary,
        );

        for (idx, val) in child.choice_prefix.iter().enumerate() {
            assert_eq!(
                val.get() % 10,
                idx,
                "choice index shifted during splice: {:?}",
                child.choice_prefix
            );
        }
    }
}

#[test]
fn mutator_deduplicates_faults_and_tracks_all_site_kinds_per_key() {
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(5));
    let mut mutator = policy::coverage::Mutator::new(&cfg);
    let w1 = ids::WorkerId(1);

    mutator.observe_feedback(&policy::coverage::RunFeedback::new(
        observer::CoverageSnapshot::new(),
        vec![
            fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery),
            fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::CommitBoundary),
        ],
        Vec::new(),
        [w1],
        ids::StepIndex(4),
        fault::IsolationLevel::ReadCommitted,
    ));

    let mut base = clean_input(1);

    base.faults = vec![
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::AmbiguousCommit,
        },
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::DeadlockDetected,
        },
    ];

    let mut rng = ids::Seed(7).into_rng();
    let child = mutator.apply_mutation(
        &mut rng,
        policy::coverage::MutationOp::Single(policy::coverage::SingleMutationKind::ReseedSchedule),
        &base,
    );

    // First entry (AmbiguousCommit) survives because CommitBoundary was observed for (w1, 0),
    // and the duplicate (w1, 0) entry is removed.
    assert_eq!(child.faults.len(), 1);
    assert_eq!(child.faults[0].kind, fault::FaultKind::AmbiguousCommit);
}

#[test]
fn mutator_deduplicates_observed_sites_ignoring_sql_fingerprint() {
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(9));
    let mut mutator = policy::coverage::Mutator::new(&cfg);
    let w1 = ids::WorkerId(1);
    let fp1 = trace::SqlFingerprint::from_sql("SELECT 1");
    let fp2 = trace::SqlFingerprint::from_sql("SELECT 2");

    mutator.observe_feedback(&policy::coverage::RunFeedback::new(
        observer::CoverageSnapshot::new(),
        vec![
            fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery),
            fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
                .with_fingerprint(Some(fp1)),
            fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
                .with_fingerprint(Some(fp2)),
            fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::CommitBoundary)
                .with_fingerprint(Some(fp1)),
        ],
        Vec::new(),
        [w1],
        ids::StepIndex(3),
        fault::IsolationLevel::ReadCommitted,
    ));

    assert_eq!(mutator.observed_sites().len(), 2);
    assert_eq!(
        mutator.observed_sites()[0].kind,
        fault::SiteKind::ExecutableQuery
    );
    assert_eq!(
        mutator.observed_sites()[1].kind,
        fault::SiteKind::CommitBoundary
    );
}

#[test]
fn mutator_handles_u32_max_preemption_bound_without_overflow() {
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(17)).with_schedule(
        policy::coverage::ScheduleMutationConfig::new()
            .with_max_preemption_bound(ids::PreemptionBound(u32::MAX)),
    );

    let mutator = policy::coverage::Mutator::new(&cfg);
    let mut base = clean_input(1);

    base.max_preemptions = ids::PreemptionBound(u32::MAX);

    let mut rng = ids::Seed(23).into_rng();
    let child = mutator.apply_mutation(
        &mut rng,
        policy::coverage::MutationOp::Single(
            policy::coverage::SingleMutationKind::PerturbPreemptionBound,
        ),
        &base,
    );

    assert_ne!(child.max_preemptions, base.max_preemptions);
}

#[test]
fn corpus_empty_entry_has_lower_energy_than_common_feature_entries() {
    let mut corpus = policy::coverage::Corpus::new();
    let common = observer::CoverageFeature::CommandCompleted {
        bucket: observer::CommandBucket::Begin,
    };
    let mut snap = observer::CoverageSnapshot::new();
    let _ = snap.insert(common);

    let empty_id = corpus.insert(clean_input(0), observer::CoverageSnapshot::new(), 0);
    for i in 1..=15 {
        let _ = corpus.insert(clean_input(i), snap.clone(), 0);
    }

    let mut rng = ids::Seed(77).into_rng();
    let mut empty_picks = 0usize;

    for _ in 0..200 {
        if corpus.select_parent(&mut rng) == Some(empty_id) {
            empty_picks += 1;
        }
    }

    assert_eq!(
        empty_picks, 0,
        "empty baseline should not outrank 15 common-feature entries"
    );
}

#[test]
fn mutator_honors_per_site_isolation_override() {
    let fault_cfg = policy::coverage::FaultMutationConfig::new()
        .with_faults(policy::coverage::FuzzFaults::up_to_per_run(
            std::num::NonZeroUsize::new(2).unwrap(),
            fault::FaultKind::SerializationFailure,
        ))
        .with_fault_policy(fault::FaultPolicy::strict());
    let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(31)).with_fault(fault_cfg);
    let mut mutator = policy::coverage::Mutator::new(&cfg);
    let w1 = ids::WorkerId(1);
    let ser_site = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
        .with_isolation(Some(fault::IsolationLevel::Serializable));
    let rc_site = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::ExecutableQuery);

    mutator.observe_feedback(&policy::coverage::RunFeedback::new(
        observer::CoverageSnapshot::new(),
        vec![ser_site.clone(), rc_site.clone()],
        Vec::new(),
        [w1],
        ids::StepIndex(4),
        fault::IsolationLevel::ReadCommitted,
    ));

    assert_eq!(
        mutator.permitted_fault_kinds_for_site(&ser_site),
        vec![fault::FaultKind::SerializationFailure]
    );
    assert!(mutator.permitted_fault_kinds_for_site(&rc_site).is_empty());

    let mut base = clean_input(1);
    base.faults = vec![
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::SerializationFailure,
        },
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(1),
            kind: fault::FaultKind::SerializationFailure,
        },
    ];
    let mut rng = ids::Seed(37).into_rng();
    let child = mutator.apply_mutation(
        &mut rng,
        policy::coverage::MutationOp::Single(policy::coverage::SingleMutationKind::ReseedSchedule),
        &base,
    );

    assert_eq!(child.faults.len(), 1);
    assert_eq!(child.faults[0].site_index, ids::SiteIndex(0));
}
