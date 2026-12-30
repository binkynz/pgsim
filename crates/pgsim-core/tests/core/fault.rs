use pgsim_core::{error, fault, ids, observer, trace};
use pgwire_core::{backend, command_tag, sqlstate};

#[test]
fn site_kind_classifies_command_complete_boundaries() {
    assert_eq!(
        fault::SiteKind::from_command_complete(
            command_tag::CommandTag::parse("COMMIT"),
            backend::TransactionStatus::Idle,
        ),
        Some(fault::SiteKind::CommitBoundary)
    );
    assert_eq!(
        fault::SiteKind::from_command_complete(
            command_tag::CommandTag::parse("UPDATE 1"),
            backend::TransactionStatus::Idle,
        ),
        Some(fault::SiteKind::AutocommitDml)
    );
    assert_eq!(
        fault::SiteKind::from_command_complete(
            command_tag::CommandTag::parse("UPDATE 1"),
            backend::TransactionStatus::InTransaction,
        ),
        None
    );
    assert_eq!(
        fault::SiteKind::from_command_complete(
            command_tag::CommandTag::parse("SELECT 1"),
            backend::TransactionStatus::Idle,
        ),
        None
    );
}

#[test]
fn fault_plan_fires_once_and_respects_isolation_and_site_kind() {
    let w1 = ids::WorkerId(1);
    let exec_site = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery);
    let commit_site = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::CommitBoundary);

    let mut ser_plan = fault::FaultPlan::single(
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::SerializationFailure,
        },
        fault::FaultPolicy::strict(),
    );

    assert_eq!(
        fault::FaultInjector::evaluate(
            &mut ser_plan,
            &exec_site,
            fault::IsolationLevel::ReadCommitted
        ),
        fault::FaultAction::PassThrough
    );
    assert_eq!(ser_plan.fired_count(), 1);

    ser_plan.reset();
    assert_eq!(
        fault::FaultInjector::evaluate(
            &mut ser_plan,
            &exec_site,
            fault::IsolationLevel::Serializable
        ),
        fault::FaultAction::InjectSqlState(fault::SqlStateFault::SerializationFailure)
    );
    assert_eq!(
        fault::FaultInjector::evaluate(
            &mut ser_plan,
            &exec_site,
            fault::IsolationLevel::Serializable
        ),
        fault::FaultAction::PassThrough
    );

    let mut bad_ambiguous = fault::FaultPlan::single(
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::AmbiguousCommit,
        },
        fault::FaultPolicy::permissive(),
    );

    assert_eq!(
        fault::FaultInjector::evaluate(
            &mut bad_ambiguous,
            &exec_site,
            fault::IsolationLevel::Serializable,
        ),
        fault::FaultAction::PassThrough
    );

    let mut good_ambiguous = fault::FaultPlan::single(
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(1),
            kind: fault::FaultKind::AmbiguousCommit,
        },
        fault::FaultPolicy::strict(),
    );

    assert_eq!(
        fault::FaultInjector::evaluate(
            &mut good_ambiguous,
            &commit_site,
            fault::IsolationLevel::ReadCommitted,
        ),
        fault::FaultAction::RstAfterCommandComplete
    );

    let mut noop = fault::NoFaults;

    assert_eq!(
        fault::FaultInjector::evaluate(
            &mut noop,
            &commit_site,
            fault::IsolationLevel::Serializable
        ),
        fault::FaultAction::PassThrough
    );
}

#[test]
fn sweep_generator_expands_baseline_sites() {
    let mut collector = observer::BaselineSiteCollector::new();
    let w1 = ids::WorkerId(1);

    let _ = collector
        .record_site(w1, fault::SiteKind::ExecutableQuery)
        .unwrap();
    let _ = collector
        .record_site(w1, fault::SiteKind::CommitBoundary)
        .unwrap();

    let kinds = [
        fault::FaultKind::SerializationFailure,
        fault::FaultKind::AmbiguousCommit,
        fault::FaultKind::DeadlockDetected,
    ];

    let strict_rc = fault::SweepGenerator::from_baseline(
        collector.sites(),
        &kinds,
        fault::FaultPolicy::strict(),
        fault::IsolationLevel::ReadCommitted,
    );

    assert_eq!(strict_rc.len(), 2);
    assert_eq!(strict_rc.plans().len(), 2);

    let permissive_rc = fault::SweepGenerator::from_baseline(
        collector.sites(),
        &kinds,
        fault::FaultPolicy::permissive(),
        fault::IsolationLevel::ReadCommitted,
    );

    assert_eq!(permissive_rc.len(), 3);
    assert!(
        permissive_rc
            .scheduled_faults()
            .iter()
            .any(|f| f.kind == fault::FaultKind::SerializationFailure)
    );
}

#[test]
fn statement_timeout_and_read_only_transaction_contract() {
    let cases = [
        (
            "statement_timeout",
            fault::FaultKind::StatementTimeout,
            sqlstate::SqlState::QUERY_CANCELED,
            fault::RAISE_STATEMENT_TIMEOUT_SQL,
        ),
        (
            "read_only_transaction",
            fault::FaultKind::ReadOnlyTransaction,
            sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION,
            fault::RAISE_READ_ONLY_TRANSACTION_SQL,
        ),
    ];

    let w1 = ids::WorkerId(1);
    let exec_site = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery);
    let commit_site = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::CommitBoundary);
    let dml_site = fault::FaultSite::new(w1, ids::SiteIndex(2), fault::SiteKind::AutocommitDml);

    for (raw, kind, expected_sqlstate, expected_sql) in cases {
        assert_eq!(raw.parse::<fault::FaultKind>().unwrap(), kind);
        assert!(fault::FaultKind::ALL.contains(&kind));
        assert_eq!(kind.sqlstate(), Some(expected_sqlstate));
        assert_eq!(kind.injection_sql(), Some(expected_sql));
        assert!(kind.is_sqlstate_fault());

        assert!(fault::SiteKind::ExecutableQuery.allows(kind));
        assert!(!fault::SiteKind::CommitBoundary.allows(kind));
        assert!(!fault::SiteKind::AutocommitDml.allows(kind));

        assert_eq!(
            fault::FaultPolicy::strict().permits(kind, fault::IsolationLevel::ReadCommitted),
            fault::FaultPermission::Allowed
        );

        let mut plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(0),
                kind,
            },
            fault::FaultPolicy::strict(),
        );
        let action = fault::FaultInjector::evaluate(
            &mut plan,
            &exec_site,
            fault::IsolationLevel::ReadCommitted,
        );
        assert!(matches!(
            action,
            fault::FaultAction::InjectSqlState(sf)
                if sf.sqlstate() == expected_sqlstate && sf.sql() == expected_sql
        ));
        assert_eq!(action.fault_kind(), Some(kind));

        let sweep = fault::SweepGenerator::from_baseline(
            &[exec_site.clone(), commit_site.clone(), dml_site.clone()],
            &[kind],
            fault::FaultPolicy::strict(),
            fault::IsolationLevel::ReadCommitted,
        );
        assert_eq!(sweep.len(), 1);
        assert_eq!(sweep.scheduled_faults()[0].site_index, ids::SiteIndex(0));
        assert_eq!(sweep.scheduled_faults()[0].kind, kind);
    }
}

#[test]
fn fault_site_serde_is_backward_compatible_and_omits_none_fingerprint() {
    let legacy_json = r#"{"worker":1,"index":0,"kind":"executable_query"}"#;
    let decoded: fault::FaultSite = serde_json::from_str(legacy_json).unwrap();
    assert_eq!(decoded.worker, ids::WorkerId(1));
    assert_eq!(decoded.index, ids::SiteIndex(0));
    assert_eq!(decoded.kind, fault::SiteKind::ExecutableQuery);
    assert_eq!(decoded.sql_fingerprint, None);

    let reencoded = serde_json::to_string(&decoded).unwrap();
    assert!(!reencoded.contains("sql_fingerprint"));

    let fp = trace::SqlFingerprint::from_sql("SELECT 1");
    let attributed = decoded.with_fingerprint(Some(fp));
    let json_with_fp = serde_json::to_string(&attributed).unwrap();
    assert!(json_with_fp.contains(&format!("\"{fp}\"")));
    assert!(!json_with_fp.contains("\"isolation\""));
    let roundtrip: fault::FaultSite = serde_json::from_str(&json_with_fp).unwrap();
    assert_eq!(roundtrip.sql_fingerprint, Some(fp));
    assert_eq!(roundtrip.isolation, None);

    let with_iso = roundtrip.with_isolation(Some(fault::IsolationLevel::RepeatableRead));
    let json_with_iso = serde_json::to_string(&with_iso).unwrap();
    assert!(json_with_iso.contains("\"repeatable_read\""));
    let roundtrip_iso: fault::FaultSite = serde_json::from_str(&json_with_iso).unwrap();
    assert_eq!(
        roundtrip_iso.isolation,
        Some(fault::IsolationLevel::RepeatableRead)
    );
}

#[test]
fn fault_rule_try_with_occurrence_validates_nonzero() {
    let rule = fault::FaultRule::new(fault::FaultKind::DeadlockDetected);

    assert_eq!(
        rule.clone().try_with_occurrence(0),
        Err(error::CoreError::InvalidOccurrence { value: 0 })
    );

    let second = rule.try_with_occurrence(2).unwrap();
    assert_eq!(second.target_occurrence(), 2);
}

#[test]
fn sweep_filter_and_sampling_strategies_work_deterministically() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let fp_a = trace::SqlFingerprint::from_sql("SELECT a FROM t");
    let fp_b = trace::SqlFingerprint::from_sql("UPDATE t SET a = 1");

    let sites = vec![
        fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
            .with_fingerprint(Some(fp_a)),
        fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::ExecutableQuery)
            .with_fingerprint(Some(fp_b)),
        fault::FaultSite::new(w1, ids::SiteIndex(2), fault::SiteKind::ExecutableQuery),
        fault::FaultSite::new(w1, ids::SiteIndex(3), fault::SiteKind::CommitBoundary)
            .with_fingerprint(Some(fp_b)),
        fault::FaultSite::new(w2, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
            .with_fingerprint(Some(fp_b)),
        fault::FaultSite::new(w1, ids::SiteIndex(4), fault::SiteKind::ExecutableQuery)
            .with_fingerprint(Some(fp_b)),
    ];

    let filtered = fault::SweepGenerator::from_baseline_filtered(
        &sites,
        &[fault::FaultKind::DeadlockDetected],
        fault::FaultPolicy::strict(),
        fault::IsolationLevel::ReadCommitted,
        &fault::SweepFilter::new()
            .with_workers([w1])
            .with_site_kinds([fault::SiteKind::ExecutableQuery])
            .with_sql_fingerprints([fp_b]),
    );
    let indices: Vec<ids::SiteIndex> = filtered
        .scheduled_faults()
        .iter()
        .map(|f| f.site_index)
        .collect();
    // Excludes fp_a, None fingerprint, CommitBoundary, and w2.
    assert_eq!(indices, vec![ids::SiteIndex(1), ids::SiteIndex(4)]);

    // Sampling over 5 executable sites: [0, 1, 2, 3, 4].
    let five_sites: Vec<fault::FaultSite> = (0..5)
        .map(|i| fault::FaultSite::new(w1, ids::SiteIndex(i), fault::SiteKind::ExecutableQuery))
        .collect();
    let sample_indices = |limit, strategy| {
        fault::SweepGenerator::from_baseline_filtered(
            &five_sites,
            &[fault::FaultKind::DeadlockDetected],
            fault::FaultPolicy::strict(),
            fault::IsolationLevel::ReadCommitted,
            &fault::SweepFilter::new()
                .with_max_faults(Some(limit))
                .with_sampling(strategy),
        )
        .scheduled_faults()
        .iter()
        .map(|f| f.site_index.get())
        .collect::<Vec<_>>()
    };

    assert_eq!(
        sample_indices(0, fault::SamplingStrategy::Prefix),
        Vec::<u32>::new()
    );
    assert_eq!(
        sample_indices(2, fault::SamplingStrategy::Prefix),
        vec![0, 1]
    );
    assert_eq!(
        sample_indices(0, fault::SamplingStrategy::UniformStride),
        Vec::<u32>::new()
    );
    assert_eq!(
        sample_indices(1, fault::SamplingStrategy::UniformStride),
        vec![0]
    );
    assert_eq!(
        sample_indices(2, fault::SamplingStrategy::UniformStride),
        vec![0, 4]
    );
    assert_eq!(
        sample_indices(3, fault::SamplingStrategy::UniformStride),
        vec![0, 2, 4]
    );
    assert_eq!(
        sample_indices(5, fault::SamplingStrategy::UniformStride),
        vec![0, 1, 2, 3, 4]
    );
    assert_eq!(
        sample_indices(9, fault::SamplingStrategy::UniformStride),
        vec![0, 1, 2, 3, 4]
    );
}

#[test]
fn sweep_generator_honors_per_site_isolation_override() {
    let w1 = ids::WorkerId(1);
    let rc_site = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery);
    let rr_site = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::ExecutableQuery)
        .with_isolation(Some(fault::IsolationLevel::RepeatableRead));
    let explicit_rc_site =
        fault::FaultSite::new(w1, ids::SiteIndex(2), fault::SiteKind::ExecutableQuery)
            .with_isolation(Some(fault::IsolationLevel::ReadCommitted));

    // Server default RC: only rr_site allows 40001 under strict policy.
    let on_rc_server = fault::SweepGenerator::from_baseline(
        &[rc_site.clone(), rr_site.clone(), explicit_rc_site.clone()],
        &[fault::FaultKind::SerializationFailure],
        fault::FaultPolicy::strict(),
        fault::IsolationLevel::ReadCommitted,
    );
    assert_eq!(
        on_rc_server
            .scheduled_faults()
            .iter()
            .map(|f| f.site_index)
            .collect::<Vec<_>>(),
        vec![ids::SiteIndex(1)]
    );

    // Server default Serializable: explicit_rc_site suppresses 40001.
    let on_ser_server = fault::SweepGenerator::from_baseline(
        &[rc_site, rr_site, explicit_rc_site],
        &[fault::FaultKind::SerializationFailure],
        fault::FaultPolicy::strict(),
        fault::IsolationLevel::Serializable,
    );
    assert_eq!(
        on_ser_server
            .scheduled_faults()
            .iter()
            .map(|f| f.site_index)
            .collect::<Vec<_>>(),
        vec![ids::SiteIndex(0), ids::SiteIndex(1)]
    );
}

#[test]
fn fault_kind_isolation_and_scheduled_fault_from_str_cover_all_branches() {
    for kind in fault::FaultKind::ALL {
        assert_eq!(kind.to_string().parse::<fault::FaultKind>(), Ok(kind));
    }

    assert_eq!(
        "bogus_fault".parse::<fault::FaultKind>(),
        Err(error::CoreError::InvalidFaultKind {
            raw: "bogus_fault".to_owned(),
        })
    );

    for (raw, expected) in [
        ("read uncommitted", fault::IsolationLevel::ReadUncommitted),
        ("READ COMMITTED", fault::IsolationLevel::ReadCommitted),
        ("repeatable  read", fault::IsolationLevel::RepeatableRead),
        ("Serializable", fault::IsolationLevel::Serializable),
    ] {
        assert_eq!(raw.parse::<fault::IsolationLevel>(), Ok(expected));
        assert_eq!(
            expected.to_string().parse::<fault::IsolationLevel>(),
            Ok(expected)
        );
    }

    for bad in ["", "snapshot", "read committed extra"] {
        assert_eq!(
            bad.parse::<fault::IsolationLevel>(),
            Err(error::CoreError::InvalidIsolationLevel {
                raw: bad.to_owned(),
            })
        );
    }

    let ok_fault = "w7:3:deadlock_detected"
        .parse::<fault::ScheduledFault>()
        .unwrap();
    assert_eq!(ok_fault.worker, ids::WorkerId(7));
    assert_eq!(ok_fault.site_index, ids::SiteIndex(3));
    assert_eq!(ok_fault.kind, fault::FaultKind::DeadlockDetected);
    assert_eq!(ok_fault.to_string(), "w7:3:deadlock_detected");

    for bad in [
        "w1:0",
        "w1:0:disconnect:extra",
        "x1:0:disconnect",
        "w:0:disconnect",
        "w-1:0:disconnect",
        "w999999999999999999999:0:disconnect",
        "w1::disconnect",
        "w1:abc:disconnect",
        "w1:999999999999999999999:disconnect",
    ] {
        assert!(
            matches!(
                bad.parse::<fault::ScheduledFault>(),
                Err(error::CoreError::InvalidScheduledFault { .. })
            ),
            "expected InvalidScheduledFault for {bad:?}"
        );
    }

    assert_eq!(
        "w1:0:unknown".parse::<fault::ScheduledFault>(),
        Err(error::CoreError::InvalidFaultKind {
            raw: "unknown".to_owned(),
        })
    );
}

#[test]
fn rule_fault_injector_matches_fingerprint_occurrence_and_isolation_policy() {
    use std::num::NonZeroUsize;

    use fault::FaultInjector as _;

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let fp_a = trace::SqlFingerprint::from_sql("UPDATE a SET x = 1");
    let fp_b = trace::SqlFingerprint::from_sql("UPDATE b SET x = 1");

    let rules = vec![
        fault::FaultRule::new(fault::FaultKind::DeadlockDetected)
            .with_worker(w1)
            .with_site_kind(fault::SiteKind::ExecutableQuery)
            .with_fingerprint(fp_a)
            .with_occurrence(NonZeroUsize::new(2).unwrap()),
        fault::FaultRule::new(fault::FaultKind::SerializationFailure)
            .with_worker(w2)
            .with_site_kind(fault::SiteKind::ExecutableQuery),
    ];

    let mut inj = fault::RuleFaultInjector::new(rules, fault::FaultPolicy::strict());
    let iso_rc = fault::IsolationLevel::ReadCommitted;
    let iso_ser = fault::IsolationLevel::Serializable;

    // Non-matching fingerprint does not advance rule 0.
    let s_b = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
        .with_fingerprint(Some(fp_b));
    assert_eq!(inj.evaluate(&s_b, iso_rc), fault::FaultAction::PassThrough);

    // First matching site advances rule 0 count to 1.
    let s_a1 = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::ExecutableQuery)
        .with_fingerprint(Some(fp_a));
    assert_eq!(inj.evaluate(&s_a1, iso_rc), fault::FaultAction::PassThrough);
    assert_eq!(inj.fired_count(), 0);

    // Second matching site triggers rule 0.
    let s_a2 = fault::FaultSite::new(w1, ids::SiteIndex(2), fault::SiteKind::ExecutableQuery)
        .with_fingerprint(Some(fp_a));
    assert_eq!(
        inj.evaluate(&s_a2, iso_rc),
        fault::FaultAction::InjectSqlState(fault::SqlStateFault::DeadlockDetected)
    );
    assert_eq!(inj.fired_count(), 1);

    // Third matching site passes through (rule already fired).
    let s_a3 = fault::FaultSite::new(w1, ids::SiteIndex(3), fault::SiteKind::ExecutableQuery)
        .with_fingerprint(Some(fp_a));
    assert_eq!(inj.evaluate(&s_a3, iso_rc), fault::FaultAction::PassThrough);

    // Rule 1 is denied under READ COMMITTED by strict FaultPolicy and consumed.
    let s_w2 = fault::FaultSite::new(w2, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery);
    assert_eq!(inj.evaluate(&s_w2, iso_rc), fault::FaultAction::PassThrough);
    assert_eq!(inj.fired_count(), 2);

    // Reset allows replay; under SERIALIZABLE rule 1 fires!
    inj.reset();
    assert_eq!(inj.fired_count(), 0);
    assert_eq!(
        inj.evaluate(&s_w2, iso_ser),
        fault::FaultAction::InjectSqlState(fault::SqlStateFault::SerializationFailure)
    );
}

#[test]
fn rule_fault_injector_handles_overlapping_occurrences_without_dropping_counts() {
    use std::num::NonZeroUsize;

    use fault::FaultInjector as _;

    let w1 = ids::WorkerId(1);
    let fp = trace::SqlFingerprint::from_sql("COMMIT");
    let rules = vec![
        fault::FaultRule::new(fault::FaultKind::Disconnect)
            .with_worker(w1)
            .with_site_kind(fault::SiteKind::CommitBoundary)
            .with_fingerprint(fp)
            .with_occurrence(NonZeroUsize::new(2).unwrap()),
        fault::FaultRule::new(fault::FaultKind::AmbiguousCommit)
            .with_worker(w1)
            .with_site_kind(fault::SiteKind::CommitBoundary)
            .with_fingerprint(fp),
    ];

    let mut inj = fault::RuleFaultInjector::new(rules, fault::FaultPolicy::strict());
    let site1 = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::CommitBoundary)
        .with_fingerprint(Some(fp));
    let site2 = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::CommitBoundary)
        .with_fingerprint(Some(fp));

    // Occurrence 1 triggers rule 1 AND increments rule 0's match counter to 1.
    assert_eq!(
        inj.evaluate(&site1, fault::IsolationLevel::ReadCommitted),
        fault::FaultAction::RstAfterCommandComplete
    );
    // Occurrence 2 triggers rule 0.
    assert_eq!(
        inj.evaluate(&site2, fault::IsolationLevel::ReadCommitted),
        fault::FaultAction::DisconnectAndTerminate
    );
}

#[test]
fn rule_fault_injector_defers_colliding_target_occurrences() {
    use fault::FaultInjector as _;

    let w1 = ids::WorkerId(1);
    let rules = vec![
        fault::FaultRule::new(fault::FaultKind::Disconnect).with_worker(w1),
        fault::FaultRule::new(fault::FaultKind::AmbiguousCommit).with_worker(w1),
    ];

    let mut inj = fault::RuleFaultInjector::new(rules, fault::FaultPolicy::strict());
    let site1 = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::CommitBoundary);
    let site2 = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::CommitBoundary);

    assert_eq!(
        inj.evaluate(&site1, fault::IsolationLevel::ReadCommitted),
        fault::FaultAction::DisconnectAndTerminate
    );
    assert_eq!(inj.fired_count(), 1);
    assert_eq!(
        inj.evaluate(&site2, fault::IsolationLevel::ReadCommitted),
        fault::FaultAction::RstAfterCommandComplete
    );
    assert_eq!(inj.fired_count(), 2);
}

#[test]
fn rule_fault_injector_skips_disallowed_site_kinds_and_does_not_shadow_permitted_rules() {
    use fault::FaultInjector as _;

    let w1 = ids::WorkerId(1);
    let rules = vec![
        fault::FaultRule::new(fault::FaultKind::AmbiguousCommit).with_worker(w1),
        fault::FaultRule::new(fault::FaultKind::SerializationFailure).with_worker(w1),
        fault::FaultRule::new(fault::FaultKind::DeadlockDetected).with_worker(w1),
    ];

    let mut inj = fault::RuleFaultInjector::new(rules, fault::FaultPolicy::strict());
    let exec_site = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery);
    let commit_site = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::CommitBoundary);

    // AmbiguousCommit is skipped on ExecutableQuery without burning it;
    // SerializationFailure is denied under READ COMMITTED and consumed without shadowing
    // DeadlockDetected.
    assert_eq!(
        inj.evaluate(&exec_site, fault::IsolationLevel::ReadCommitted),
        fault::FaultAction::InjectSqlState(fault::SqlStateFault::DeadlockDetected)
    );
    assert_eq!(inj.fired_count(), 2);

    // AmbiguousCommit remains armed for the subsequent CommitBoundary.
    assert_eq!(
        inj.evaluate(&commit_site, fault::IsolationLevel::ReadCommitted),
        fault::FaultAction::RstAfterCommandComplete
    );
    assert_eq!(inj.fired_count(), 3);
}
