//! Integration tests for `pgsim inspect`.

use std::process::Command;

use pgsim::core::{fault, ids, policy, trace};

use crate::output;

#[test]
fn inspect_outputs_valid_json_for_valid_trace() {
    let w1 = ids::WorkerId(1);
    let recorded = trace::Trace::new(
        ids::Seed(11),
        policy::ExplorationMode::Pct,
        vec![w1],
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
            trace::TraceEvent::FaultInjected {
                step: ids::StepIndex(1),
                worker: w1,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::AmbiguousCommit,
            },
        ],
    )
    .unwrap();

    let file =
        pgsim_testdb::TempTraceFile::write("cli_inspect_valid", &recorded.to_json().unwrap())
            .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", file.path().to_str().unwrap()])
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status
    );

    let env: output::CommandEnvelope<output::InspectOutputJson> =
        serde_json::from_str(&stdout).unwrap();
    assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(env.command, "inspect");
    assert_eq!(env.outcome, "ok");
    assert_eq!(env.payload.format_version, 1);
    assert_eq!(env.payload.seed, ids::Seed(11));
    assert_eq!(env.payload.mode, policy::ExplorationMode::Pct);
    assert_eq!(env.payload.workers.len(), 1);
    assert_eq!(env.payload.faults.len(), 1);
    assert_eq!(env.payload.events.len(), 2);

    let json_flag_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", file.path().to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    let json_flag_stdout = String::from_utf8_lossy(&json_flag_out.stdout);
    let json_flag_stderr = String::from_utf8_lossy(&json_flag_out.stderr);
    assert!(
        json_flag_out.status.success(),
        "expected exit 0 with --json, got {:?}\nstdout:\n{json_flag_stdout}\nstderr:\n{json_flag_stderr}",
        json_flag_out.status
    );
    let reparsed: output::CommandEnvelope<output::InspectOutputJson> =
        serde_json::from_str(&json_flag_stdout).unwrap();
    assert_eq!(reparsed.payload.seed, ids::Seed(11));
}

#[test]
fn inspect_rejects_wrong_version_and_invalid_json_with_exit_two() {
    let wrong_version = pgsim_testdb::TempTraceFile::write(
        "cli_inspect_wrong_version",
        r#"{
            "format_version": 99,
            "seed": 1,
            "mode": "pct",
            "workers": [],
            "faults": [],
            "events": []
        }"#,
    )
    .unwrap();
    let out_ver = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", wrong_version.path().to_str().unwrap()])
        .output()
        .unwrap();

    assert_eq!(out_ver.status.code(), Some(2));
    let ver_env: output::ErrorEnvelopeJson = serde_json::from_slice(&out_ver.stdout).unwrap();
    assert_eq!(ver_env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(ver_env.command, "inspect");
    assert_eq!(ver_env.outcome, "error");
    assert!(
        ver_env.error.message.contains("99") || ver_env.error.message.contains("version"),
        "expected version error, got: {:?}",
        ver_env.error
    );

    let bad_json =
        pgsim_testdb::TempTraceFile::write("cli_inspect_bad_json", "{not valid json").unwrap();
    let out_bad = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", bad_json.path().to_str().unwrap()])
        .output()
        .unwrap();

    assert_eq!(out_bad.status.code(), Some(2));
    let bad_env: output::ErrorEnvelopeJson = serde_json::from_slice(&out_bad.stdout).unwrap();
    assert_eq!(bad_env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(bad_env.outcome, "error");
    assert_eq!(bad_env.error.code, "invalid_trace");
}
