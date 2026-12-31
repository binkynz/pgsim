//! Integration tests for `pgsim inspect`.

use std::process::Command;

use pgsim::core::{fault, ids, policy, trace};

use crate::output;

#[test]
fn inspect_outputs_trace_directly_under_data() {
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

    let raw: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert!(
        raw.get("format_version").is_none(),
        "format_version must live under data, not top level"
    );
    assert_eq!(raw["data"]["format_version"], 1);
    assert_eq!(raw["data"]["events"][0]["type"], "step");
    assert_eq!(raw["data"]["events"][1]["type"], "fault_injected");

    let env: output::CommandEnvelope<trace::Trace> = serde_json::from_value(raw).unwrap();
    assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(env.command, "inspect");
    assert_eq!(env.outcome, "ok");
    assert_eq!(env.data.format_version(), 1);
    assert_eq!(env.data.seed(), ids::Seed(11));
    assert_eq!(env.data.mode(), policy::ExplorationMode::Pct);
    assert_eq!(env.data.workers().len(), 1);
    assert_eq!(env.data.faults().len(), 1);
    assert_eq!(env.data.events().len(), 2);

    let json_flag_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", file.path().to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert_eq!(
        json_flag_out.status.code(),
        Some(2),
        "removed --json flag should exit 2"
    );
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

#[test]
fn inspect_timeline_renders_human_readable_output_and_json_errors() {
    let w1 = ids::WorkerId(1);
    let label = trace::CheckpointLabel::new("before_commit").unwrap();
    let recorded = trace::Trace::new(
        ids::Seed(17),
        policy::ExplorationMode::ExhaustiveFaults,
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
            trace::TraceEvent::Checkpoint {
                step: ids::StepIndex(1),
                worker: w1,
                label,
            },
            trace::TraceEvent::FaultInjected {
                step: ids::StepIndex(2),
                worker: w1,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::AmbiguousCommit,
            },
        ],
    )
    .unwrap();

    let file =
        pgsim_testdb::TempTraceFile::write("cli_inspect_timeline", &recorded.to_json().unwrap())
            .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", "--timeline", file.path().to_str().unwrap()])
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status
    );
    assert_eq!(stdout, recorded.render_timeline());
    assert!(stdout.contains("seed=17"));
    assert!(stdout.contains("mode=exhaustive_faults"));
    assert!(stdout.contains("label=\"before_commit\""));
    assert!(stdout.contains("kind=ambiguous_commit"));

    let bad_json =
        pgsim_testdb::TempTraceFile::write("cli_inspect_timeline_bad", "{invalid").unwrap();
    let out_bad = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", "--timeline", bad_json.path().to_str().unwrap()])
        .output()
        .unwrap();

    assert_eq!(out_bad.status.code(), Some(2));
    let bad_env: output::ErrorEnvelopeJson = serde_json::from_slice(&out_bad.stdout).unwrap();
    assert_eq!(bad_env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(bad_env.command, "inspect");
    assert_eq!(bad_env.outcome, "error");
    assert_eq!(bad_env.error.code, "invalid_trace");
}

#[test]
fn inspect_rejects_non_contiguous_choice_indices_with_exit_two() {
    let bad_choices = pgsim_testdb::TempTraceFile::write(
        "cli_inspect_bad_choices",
        r#"{
            "format_version": 1,
            "seed": 5,
            "mode": "pct",
            "workers": [1],
            "faults": [],
            "events": [
                {
                    "type": "choice_made",
                    "step": 0,
                    "index": 1,
                    "worker": 1,
                    "domain_len": 2,
                    "value": 0
                }
            ]
        }"#,
    )
    .unwrap();

    for args in [
        vec!["inspect", bad_choices.path().to_str().unwrap()],
        vec![
            "inspect",
            "--timeline",
            bad_choices.path().to_str().unwrap(),
        ],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
            .args(&args)
            .output()
            .unwrap();

        assert_eq!(
            out.status.code(),
            Some(2),
            "args={args:?} stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let env: output::ErrorEnvelopeJson = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
        assert_eq!(env.command, "inspect");
        assert_eq!(env.outcome, "error");
        assert_eq!(env.error.code, "choice_diverged");
    }
}

#[test]
fn inspect_markdown_renders_summary_and_rejects_conflicts_and_bad_json() {
    let w1 = ids::WorkerId(1);
    let recorded = trace::Trace::new(
        ids::Seed(23),
        policy::ExplorationMode::BoundedExhaustive,
        vec![w1],
        vec![],
        vec![trace::TraceEvent::Step {
            step: ids::StepIndex(0),
            worker: w1,
            meta: None,
        }],
    )
    .unwrap();

    let file =
        pgsim_testdb::TempTraceFile::write("cli_inspect_markdown", &recorded.to_json().unwrap())
            .unwrap();
    let title = file.path().file_name().and_then(|n| n.to_str());
    let out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", "--markdown", file.path().to_str().unwrap()])
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status
    );
    assert_eq!(stdout, recorded.render_markdown_summary(title));
    assert!(stdout.contains("| seed | `23` |"));
    assert!(stdout.contains("| mode | `bounded_exhaustive` |"));
    assert!(stdout.contains("```text\n"));

    let conflict = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "inspect",
            "--timeline",
            "--markdown",
            file.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(conflict.status.code(), Some(2));

    let bad_json =
        pgsim_testdb::TempTraceFile::write("cli_inspect_markdown_bad", "{invalid").unwrap();
    let out_bad = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args(["inspect", "--markdown", bad_json.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(out_bad.status.code(), Some(2));
    let bad_env: output::ErrorEnvelopeJson = serde_json::from_slice(&out_bad.stdout).unwrap();
    assert_eq!(bad_env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(bad_env.command, "inspect");
    assert_eq!(bad_env.outcome, "error");
    assert_eq!(bad_env.error.code, "invalid_trace");
}
