//! Integration tests for `pgsim diff`.

use std::process::Command;

use pgsim::core::{fault, ids, policy, trace};

use crate::output;

fn make_trace(seed: u64, events: Vec<trace::TraceEvent>) -> trace::Trace {
    let w1 = ids::WorkerId(1);

    trace::Trace::new(
        ids::Seed(seed),
        policy::ExplorationMode::Pct,
        vec![w1],
        vec![fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::StatementTimeout,
        }],
        events,
    )
    .unwrap()
}

#[test]
fn diff_reports_identical_traces_with_exit_zero() {
    let w1 = ids::WorkerId(1);
    let tr = make_trace(
        11,
        vec![trace::TraceEvent::Step {
            step: ids::StepIndex(0),
            worker: w1,
            meta: None,
        }],
    );
    let json = tr.to_json().unwrap();
    let left = pgsim_testdb::TempTraceFile::write("cli_diff_same_left", &json).unwrap();
    let right = pgsim_testdb::TempTraceFile::write("cli_diff_same_right", &json).unwrap();

    let json_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "diff",
            left.path().to_str().unwrap(),
            right.path().to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();

    assert!(json_out.status.success());
    let env: output::CommandEnvelope<output::DiffOutputJson> =
        serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(env.command, "diff");
    assert_eq!(env.outcome, "identical");
    assert!(env.payload.diff.is_identical());
    assert!(matches!(
        env.payload.diff,
        trace::TraceDiff::Identical { event_count: 1 }
    ));
}

#[test]
fn diff_reports_divergent_traces_with_exit_one() {
    let w1 = ids::WorkerId(1);
    let left_trace = make_trace(
        11,
        vec![trace::TraceEvent::Step {
            step: ids::StepIndex(0),
            worker: w1,
            meta: None,
        }],
    );
    let right_trace = make_trace(
        12,
        vec![
            trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w1,
                meta: None,
            },
            trace::TraceEvent::WakeupObserved {
                step: ids::StepIndex(1),
                worker: w1,
            },
        ],
    );
    let left =
        pgsim_testdb::TempTraceFile::write("cli_diff_div_left", &left_trace.to_json().unwrap())
            .unwrap();
    let right =
        pgsim_testdb::TempTraceFile::write("cli_diff_div_right", &right_trace.to_json().unwrap())
            .unwrap();

    let json_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "diff",
            left.path().to_str().unwrap(),
            right.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert_eq!(json_out.status.code(), Some(1));
    let env: output::CommandEnvelope<output::DiffOutputJson> =
        serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(env.command, "diff");
    assert_eq!(env.outcome, "different");
    assert!(!env.payload.diff.is_identical());
    match env.payload.diff {
        trace::TraceDiff::Different(diffs) => {
            assert_eq!(
                diffs.seed_diff().map(|p| (*p.left(), *p.right())),
                Some((ids::Seed(11), ids::Seed(12)))
            );
            assert_eq!(diffs.events().left_count(), 1);
            assert_eq!(diffs.events().right_count(), 2);
            assert!(matches!(
                diffs.events().first(),
                Some(trace::EventDivergence::RightExtra {
                    index: trace::EventIndex(1),
                    ..
                })
            ));
        }
        other => panic!("expected Different, got {other:?}"),
    }
}

#[test]
fn diff_reports_mode_workers_and_faults_differences() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let fault_a = fault::ScheduledFault {
        worker: w1,
        site_index: ids::SiteIndex(0),
        kind: fault::FaultKind::StatementTimeout,
    };
    let fault_b = fault::ScheduledFault {
        worker: w2,
        site_index: ids::SiteIndex(1),
        kind: fault::FaultKind::DeadlockDetected,
    };
    let left_trace = trace::Trace::new(
        ids::Seed(11),
        policy::ExplorationMode::Pct,
        vec![w1],
        vec![fault_a.clone()],
        vec![],
    )
    .unwrap();
    let right_trace = trace::Trace::new(
        ids::Seed(11),
        policy::ExplorationMode::Scripted,
        vec![w1, w2],
        vec![fault_b.clone()],
        vec![],
    )
    .unwrap();
    let left =
        pgsim_testdb::TempTraceFile::write("cli_diff_meta_left", &left_trace.to_json().unwrap())
            .unwrap();
    let right =
        pgsim_testdb::TempTraceFile::write("cli_diff_meta_right", &right_trace.to_json().unwrap())
            .unwrap();

    let json_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "diff",
            left.path().to_str().unwrap(),
            right.path().to_str().unwrap(),
            "--pretty",
        ])
        .output()
        .unwrap();

    assert_eq!(json_out.status.code(), Some(1));
    let env: output::CommandEnvelope<output::DiffOutputJson> =
        serde_json::from_slice(&json_out.stdout).unwrap();
    match env.payload.diff {
        trace::TraceDiff::Different(diffs) => {
            assert_eq!(
                diffs.mode_diff().map(|p| (*p.left(), *p.right())),
                Some((
                    policy::ExplorationMode::Pct,
                    policy::ExplorationMode::Scripted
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
fn diff_exits_with_contract_codes_on_missing_or_malformed_trace() {
    let valid = make_trace(1, vec![]).to_json().unwrap();
    let valid_file = pgsim_testdb::TempTraceFile::write("cli_diff_err_valid", &valid).unwrap();
    let malformed_file =
        pgsim_testdb::TempTraceFile::write("cli_diff_err_bad", "{not valid json").unwrap();

    let missing_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "diff",
            valid_file.path().to_str().unwrap(),
            "/nonexistent/pgsim_missing_trace_file.trace",
        ])
        .output()
        .unwrap();

    assert_eq!(missing_out.status.code(), Some(3));
    let missing_env: output::ErrorEnvelopeJson =
        serde_json::from_slice(&missing_out.stdout).unwrap();
    assert_eq!(missing_env.error.code, "file_io_error");

    let malformed_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "diff",
            valid_file.path().to_str().unwrap(),
            malformed_file.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert_eq!(malformed_out.status.code(), Some(2));
    let malformed_env: output::ErrorEnvelopeJson =
        serde_json::from_slice(&malformed_out.stdout).unwrap();
    assert_eq!(malformed_env.error.code, "invalid_trace");
}
