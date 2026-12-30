use pgsim_core::{error, fault, ids, lock_graph, policy, trace};
use serde_json::json;

use crate::common;

#[test]
fn trace_round_trips_json_and_validates_invariants() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);

    let tr = trace::Trace::new(
        ids::Seed(42),
        policy::ExplorationMode::ExhaustiveFaults,
        vec![w1, w2],
        vec![fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::AmbiguousCommit,
        }],
        vec![
            trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w1,
                meta: None,
            },
            trace::TraceEvent::DeadlockObserved {
                step: ids::StepIndex(1),
                cycle: lock_graph::WaitCycle::new(vec![w1, w2]).unwrap(),
            },
        ],
    )
    .unwrap();

    let json = tr.to_json().unwrap();
    let parsed = trace::Trace::from_json(&json).unwrap();

    assert_eq!(parsed, tr);
    assert_eq!(parsed.format_version(), trace::TRACE_FORMAT_VERSION);
    assert_eq!(parsed.to_scripted_steps(), vec![w1]);
    assert_eq!(
        parsed.to_fault_plan(fault::FaultPolicy::strict()).faults(),
        tr.faults()
    );

    let wrong_version = json.replace("\"format_version\": 1", "\"format_version\": 99");

    assert_eq!(
        trace::Trace::from_json(&wrong_version),
        Err(error::CoreError::UnsupportedTraceVersion {
            found: 99,
            expected: trace::TRACE_FORMAT_VERSION,
        })
    );

    let unknown_field = json.replace(
        "\"format_version\": 1,",
        "\"format_version\": 1,\n  \"raw_sql\": \"SELECT 1\",",
    );

    assert!(matches!(
        trace::Trace::from_json(&unknown_field),
        Err(error::CoreError::TraceCodec(_))
    ));

    assert_eq!(
        trace::Trace::new(
            ids::Seed(1),
            policy::ExplorationMode::Pct,
            vec![w1, w1],
            vec![],
            vec![],
        ),
        Err(error::CoreError::DuplicateWorker(w1))
    );

    assert_eq!(
        trace::Trace::new(
            ids::Seed(1),
            policy::ExplorationMode::Pct,
            vec![w1],
            vec![fault::ScheduledFault {
                worker: w2,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::Disconnect,
            }],
            vec![],
        ),
        Err(error::CoreError::UnknownWorker(w2))
    );
}

#[test]
fn sql_fingerprint_is_deterministic_fnv1a_and_display_from_str() {
    let a = trace::SqlFingerprint::from_sql("SELECT 1");
    let b = trace::SqlFingerprint::from_sql("SELECT 1");
    let c = trace::SqlFingerprint::from_sql("SELECT 2");

    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_eq!(a.get(), b.get());
    assert_eq!(a.to_string().len(), 16);
    assert_eq!(a.to_string().parse::<trace::SqlFingerprint>(), Ok(a));
    assert_eq!(
        "0xdeadBEEF".parse::<trace::SqlFingerprint>(),
        Ok(trace::SqlFingerprint(0xdead_beef))
    );
    assert!("".parse::<trace::SqlFingerprint>().is_err());
    assert!("+1a".parse::<trace::SqlFingerprint>().is_err());
    assert!("-1a".parse::<trace::SqlFingerprint>().is_err());
}

fn sample_trace(
    seed: ids::Seed,
    mode: policy::ExplorationMode,
    workers: Vec<ids::WorkerId>,
    faults: Vec<fault::ScheduledFault>,
    events: Vec<trace::TraceEvent>,
) -> trace::Trace {
    trace::Trace::new(seed, mode, workers, faults, events).unwrap()
}

#[test]
fn trace_diff_identical_returns_identical_variant() {
    let w1 = ids::WorkerId(1);
    let tr = sample_trace(
        ids::Seed(10),
        policy::ExplorationMode::Pct,
        vec![w1],
        vec![fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::StatementTimeout,
        }],
        vec![trace::TraceEvent::Step {
            step: ids::StepIndex(0),
            worker: w1,
            meta: None,
        }],
    );

    let diff = tr.diff(&tr);

    assert!(diff.is_identical());
    assert_eq!(diff, trace::TraceDiff::Identical { event_count: 1 });
}

#[test]
fn trace_diff_reports_metadata_workers_and_faults() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let fault_a = fault::ScheduledFault {
        worker: w1,
        site_index: ids::SiteIndex(0),
        kind: fault::FaultKind::StatementTimeout,
    };
    let fault_b = fault::ScheduledFault {
        worker: w1,
        site_index: ids::SiteIndex(1),
        kind: fault::FaultKind::ReadOnlyTransaction,
    };

    let base = sample_trace(
        ids::Seed(1),
        policy::ExplorationMode::Pct,
        vec![w1],
        vec![fault_a.clone()],
        vec![],
    );
    let other = sample_trace(
        ids::Seed(2),
        policy::ExplorationMode::ExhaustiveFaults,
        vec![w1, w2],
        vec![fault_b.clone()],
        vec![],
    );

    let diff = base.diff(&other);

    assert!(!diff.is_identical());
    match diff {
        trace::TraceDiff::Different(diffs) => {
            assert_eq!(
                diffs.seed_diff().map(|p| (*p.left(), *p.right())),
                Some((ids::Seed(1), ids::Seed(2)))
            );
            assert_eq!(
                diffs.mode_diff().map(|p| (*p.left(), *p.right())),
                Some((
                    policy::ExplorationMode::Pct,
                    policy::ExplorationMode::ExhaustiveFaults
                ))
            );
            assert_eq!(
                diffs
                    .workers_diff()
                    .map(|p| (p.left().clone(), p.right().clone())),
                Some((vec![w1], vec![w1, w2]))
            );
            assert_eq!(
                diffs
                    .faults_diff()
                    .map(|p| (p.left().clone(), p.right().clone())),
                Some((vec![fault_a], vec![fault_b]))
            );
            assert!(diffs.events().first().is_none());
        }
        other => panic!("expected Different, got {other:?}"),
    }
}

#[test]
fn trace_diff_reports_first_event_and_suffix_divergence_with_json_roundtrip() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let e0 = trace::TraceEvent::Step {
        step: ids::StepIndex(0),
        worker: w1,
        meta: None,
    };
    let e1_left = trace::TraceEvent::Step {
        step: ids::StepIndex(1),
        worker: w1,
        meta: None,
    };
    let e1_right = trace::TraceEvent::Step {
        step: ids::StepIndex(1),
        worker: w2,
        meta: None,
    };
    let e2_extra = trace::TraceEvent::WakeupObserved {
        step: ids::StepIndex(2),
        worker: w2,
    };

    let left_mismatch = sample_trace(
        ids::Seed(5),
        policy::ExplorationMode::Pct,
        vec![w1, w2],
        vec![],
        vec![e0.clone(), e1_left.clone()],
    );
    let right_mismatch = sample_trace(
        ids::Seed(5),
        policy::ExplorationMode::Pct,
        vec![w1, w2],
        vec![],
        vec![e0.clone(), e1_right.clone(), e2_extra.clone()],
    );

    let mismatch_diff = left_mismatch.diff(&right_mismatch);

    assert!(!mismatch_diff.is_identical());
    match &mismatch_diff {
        trace::TraceDiff::Different(diffs) => {
            assert_eq!(diffs.events().left_count(), 2);
            assert_eq!(diffs.events().right_count(), 3);
            assert_eq!(
                diffs.events().first(),
                Some(&trace::EventDivergence::Modified(
                    trace::ModifiedEvent::new(trace::EventIndex(1), e1_left, e1_right).unwrap()
                ))
            );
        }
        other => panic!("expected Different, got {other:?}"),
    }

    let json = serde_json::to_string_pretty(&mismatch_diff).unwrap();
    let roundtrip: trace::TraceDiff = serde_json::from_str(&json).unwrap();

    assert_eq!(roundtrip, mismatch_diff);

    // Length-only suffix divergence (left shorter than right, and vice versa).
    let shorter = sample_trace(
        ids::Seed(5),
        policy::ExplorationMode::Pct,
        vec![w1, w2],
        vec![],
        vec![e0.clone()],
    );
    let longer = sample_trace(
        ids::Seed(5),
        policy::ExplorationMode::Pct,
        vec![w1, w2],
        vec![],
        vec![e0, e2_extra.clone()],
    );

    let trace::TraceDiff::Different(short_diffs) = shorter.diff(&longer) else {
        panic!("expected Different");
    };
    assert_eq!(
        short_diffs.events().first(),
        Some(&trace::EventDivergence::RightExtra {
            index: trace::EventIndex(1),
            event: e2_extra.clone(),
        })
    );

    let trace::TraceDiff::Different(long_diffs) = longer.diff(&shorter) else {
        panic!("expected Different");
    };
    assert_eq!(
        long_diffs.events().first(),
        Some(&trace::EventDivergence::LeftExtra {
            index: trace::EventIndex(1),
            event: e2_extra,
        })
    );
}

#[test]
fn trace_diff_deserialize_rejects_unknown_fields_and_inconsistent_invariants() {
    let unknown_identical = json!({
        "Identical": {
            "event_count": 0,
            "unexpected": true
        }
    })
    .to_string();
    assert!(serde_json::from_str::<trace::TraceDiff>(&unknown_identical).is_err());

    let base_different = json!({
        "Different": {
            "seed_diff": null,
            "mode_diff": null,
            "workers_diff": null,
            "faults_diff": null,
            "left_event_count": 0,
            "right_event_count": 0,
            "first_event_divergence": null
        }
    });

    for patch in [
        Box::new(|v: &mut serde_json::Value| {
            v["Different"]["seed_diff"] = json!([1, 2]);
            v["Different"]["unexpected"] = json!(true);
        }) as Box<dyn FnOnce(&mut serde_json::Value)>,
        Box::new(|_| {}),
        Box::new(|v| {
            v["Different"]["left_event_count"] = json!(1);
            v["Different"]["right_event_count"] = json!(2);
        }),
        Box::new(|v| {
            v["Different"]["seed_diff"] = json!([7, 7]);
        }),
        Box::new(|v| {
            v["Different"]["left_event_count"] = json!(1);
            v["Different"]["right_event_count"] = json!(2);
            v["Different"]["first_event_divergence"] = json!({
                "LeftExtra": {
                    "index": 1,
                    "event": {"Step": {"step": 0, "worker": 1}}
                }
            });
        }),
        Box::new(|v| {
            v["Different"]["left_event_count"] = json!(1);
            v["Different"]["right_event_count"] = json!(3);
            v["Different"]["first_event_divergence"] = json!({
                "RightExtra": {
                    "index": 0,
                    "event": {"Step": {"step": 0, "worker": 1}}
                }
            });
        }),
    ] {
        let raw = common::json_with_patch(&base_different, patch);
        assert!(
            serde_json::from_str::<trace::TraceDiff>(&raw).is_err(),
            "expected error for {raw}"
        );
    }

    let equal_modified = json!({
        "Modified": {
            "index": 0,
            "left": {"Step": {"step": 0, "worker": 1}},
            "right": {"Step": {"step": 0, "worker": 1}}
        }
    })
    .to_string();
    assert!(serde_json::from_str::<trace::EventDivergence>(&equal_modified).is_err());
}

#[test]
fn checkpoint_label_validates_length_and_control_chars() {
    let ok = trace::CheckpointLabel::new("after_insert").unwrap();
    assert_eq!(ok.as_str(), "after_insert");
    assert_eq!(ok.to_string(), "after_insert");
    assert_eq!(ok.as_ref(), "after_insert");

    let max_ok = "a".repeat(trace::MAX_CHECKPOINT_LABEL_BYTES);
    assert!(trace::CheckpointLabel::new(max_ok).is_ok());

    let too_long = "a".repeat(trace::MAX_CHECKPOINT_LABEL_BYTES + 1);
    assert!(matches!(
        trace::CheckpointLabel::new(too_long),
        Err(error::CoreError::InvalidCheckpointLabel { .. })
    ));
    assert!(matches!(
        trace::CheckpointLabel::new(""),
        Err(error::CoreError::InvalidCheckpointLabel { .. })
    ));
    assert!(matches!(
        trace::CheckpointLabel::new("bad\nlabel"),
        Err(error::CoreError::InvalidCheckpointLabel { .. })
    ));
    assert!(matches!(
        trace::CheckpointLabel::new("bad\x7flabel"),
        Err(error::CoreError::InvalidCheckpointLabel { .. })
    ));

    let bad_json = serde_json::json!("bad\tlabel").to_string();
    assert!(serde_json::from_str::<trace::CheckpointLabel>(&bad_json).is_err());
}

#[test]
fn trace_roundtrips_step_metadata_and_checkpoints_and_omits_empty_meta() {
    use pgsim_core::observer;
    use pgwire_core::{backend, sqlstate};

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let mut meta = trace::StepMetadata::new();
    assert!(meta.is_empty());
    meta.commands.push(observer::CommandBucket::Update(
        observer::RowCountBucket::One,
    ));
    meta.tx_status = Some(backend::TransactionStatus::InTransaction);
    meta.sqlstate = Some(sqlstate::SqlState::SERIALIZATION_FAILURE);
    meta.sql_fingerprint = Some(trace::SqlFingerprint::from_sql("UPDATE t SET v = 1"));
    meta.blocked_by.push(w2);
    assert!(!meta.is_empty());

    let label = trace::CheckpointLabel::new("before_commit").unwrap();
    let tr = trace::Trace::new(
        ids::Seed(42),
        policy::ExplorationMode::Pct,
        vec![w1, w2],
        vec![],
        vec![
            trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w1,
                meta: None,
            },
            trace::TraceEvent::Checkpoint {
                step: ids::StepIndex(1),
                worker: w1,
                label: label.clone(),
            },
            trace::TraceEvent::Step {
                step: ids::StepIndex(1),
                worker: w1,
                meta: Some(meta.clone()),
            },
        ],
    )
    .unwrap();

    let json = tr.to_json().unwrap();
    assert!(json.contains("\"Checkpoint\""));
    assert!(json.contains("\"before_commit\""));
    assert!(json.contains("\"40001\""));
    assert!(json.contains("\"InTransaction\""));

    let decoded = trace::Trace::from_json(&json).unwrap();
    assert_eq!(decoded, tr);
    assert_eq!(decoded.to_scripted_steps(), vec![w1, w1]);
}

#[test]
fn trace_rejects_checkpoint_for_unknown_worker() {
    let w1 = ids::WorkerId(1);
    let w9 = ids::WorkerId(9);
    let err = trace::Trace::new(
        ids::Seed(1),
        policy::ExplorationMode::Pct,
        vec![w1],
        vec![],
        vec![trace::TraceEvent::Checkpoint {
            step: ids::StepIndex(0),
            worker: w9,
            label: trace::CheckpointLabel::new("oops").unwrap(),
        }],
    )
    .unwrap_err();
    assert_eq!(err, error::CoreError::UnknownWorker(w9));
}

#[test]
fn trace_rejects_unknown_step_metadata_fields_and_normalizes_empty_meta() {
    let w1 = ids::WorkerId(1);
    let empty_meta_json = json!({
        "format_version": trace::TRACE_FORMAT_VERSION,
        "seed": 1,
        "mode": "Pct",
        "workers": [w1],
        "faults": [],
        "events": [
            { "Step": { "step": 0, "worker": w1, "meta": {} } }
        ]
    });
    let decoded = trace::Trace::from_json(&empty_meta_json.to_string()).unwrap();
    assert_eq!(
        decoded.events(),
        &[trace::TraceEvent::Step {
            step: ids::StepIndex(0),
            worker: w1,
            meta: None,
        }]
    );

    let extra_meta_json = json!({
        "format_version": trace::TRACE_FORMAT_VERSION,
        "seed": 1,
        "mode": "Pct",
        "workers": [w1],
        "faults": [],
        "events": [
            { "Step": { "step": 0, "worker": w1, "meta": { "sql": "SELECT secret" } } }
        ]
    });
    assert!(matches!(
        trace::Trace::from_json(&extra_meta_json.to_string()),
        Err(error::CoreError::TraceCodec(_))
    ));
}
