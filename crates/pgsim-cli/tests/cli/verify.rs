//! Integration tests for `pgsim verify`.

use std::{
    fs,
    path::{Path, PathBuf},
    process::{self, Command},
    sync::atomic::{AtomicU64, Ordering},
};

use pgsim::core::{choice, ids, policy, trace};

use crate::{output, process_support};

static VERIFY_TEST_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let seq = VERIFY_TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("pgsim_cli_verify_{label}_{}_{seq}", process::id()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn choice_pair_trace(seed: u64, c0: usize, c1: usize) -> trace::Trace {
    let w1 = ids::WorkerId(1);
    let d0 = choice::ChoiceDecision::new(
        choice::ChoiceIndex(0),
        w1,
        choice::ChoiceDomain::new(2).unwrap(),
        choice::ChoiceValue(c0),
    )
    .unwrap();
    let d1 = choice::ChoiceDecision::new(
        choice::ChoiceIndex(1),
        w1,
        choice::ChoiceDomain::new(2).unwrap(),
        choice::ChoiceValue(c1),
    )
    .unwrap();

    trace::Trace::new(
        ids::Seed(seed),
        policy::ExplorationMode::Scripted,
        vec![w1],
        Vec::new(),
        vec![
            trace::TraceEvent::ChoiceMade {
                step: ids::StepIndex(0),
                decision: d0,
            },
            trace::TraceEvent::ChoiceMade {
                step: ids::StepIndex(1),
                decision: d1,
            },
        ],
    )
    .unwrap()
}

#[test]
fn verify_rejects_missing_empty_and_malformed_trace_dirs_with_exit_two() {
    let upstream = "postgres://postgres@127.0.0.1:1/postgres";
    let missing = std::env::temp_dir().join(format!(
        "pgsim_cli_verify_missing_{}_{}",
        process::id(),
        VERIFY_TEST_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let out_missing = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "verify",
            missing.to_str().unwrap(),
            "--upstream",
            upstream,
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert_eq!(out_missing.status.code(), Some(2));
    let env_missing: output::ErrorEnvelopeJson =
        serde_json::from_slice(&out_missing.stdout).unwrap();
    assert_eq!(env_missing.command, "verify");
    assert_eq!(env_missing.outcome, "error");
    assert_eq!(env_missing.error.code, "invalid_trace_dir");

    let empty = TempDirGuard::new("empty");
    let out_empty = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "verify",
            empty.path().to_str().unwrap(),
            "--upstream",
            upstream,
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert_eq!(out_empty.status.code(), Some(2));
    let env_empty: output::ErrorEnvelopeJson = serde_json::from_slice(&out_empty.stdout).unwrap();
    assert_eq!(env_empty.command, "verify");
    assert_eq!(env_empty.outcome, "error");
    assert_eq!(env_empty.error.code, "empty_trace_suite");

    let malformed = TempDirGuard::new("malformed");
    fs::write(malformed.path().join("bad.trace"), "{not json").unwrap();
    let out_bad = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "verify",
            malformed.path().to_str().unwrap(),
            "--upstream",
            upstream,
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert_eq!(out_bad.status.code(), Some(2));
    let env_bad: output::ErrorEnvelopeJson = serde_json::from_slice(&out_bad.stdout).unwrap();
    assert_eq!(env_bad.command, "verify");
    assert_eq!(env_bad.outcome, "error");
    assert_eq!(env_bad.error.code, "invalid_trace");
}

#[tokio::test]
async fn verify_replays_sorted_traces_handles_failures_and_fail_fast() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let fixture = process_support::harness_fixture_path();

        let pass_dir = TempDirGuard::new("pass");
        fs::write(
            pass_dir.path().join("02-pass.trace"),
            choice_pair_trace(2, 0, 1).to_json().unwrap(),
        )
        .unwrap();
        fs::write(
            pass_dir.path().join("01-pass.trace"),
            choice_pair_trace(1, 0, 0).to_json().unwrap(),
        )
        .unwrap();

        let mut pass_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut pass_cmd);
        pass_cmd.args([
            "verify",
            pass_dir.path().to_str().unwrap(),
            "--upstream",
            &url,
            "--divergence",
            "fallback",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "explore_choice_bug",
        ]);
        let pass_out =
            process_support::run_cli_with_timeout(pass_cmd, process_support::COMMAND_TIMEOUT).await;
        assert_eq!(
            pass_out.status.code(),
            Some(0),
            "stdout:\n{}\nstderr:\n{}",
            pass_out.stdout,
            pass_out.stderr
        );
        let pass_env: output::CommandEnvelope<output::VerifyDataJson> =
            serde_json::from_str(&pass_out.stdout).unwrap();
        assert_eq!(pass_env.schema_version, output::CLI_SCHEMA_VERSION);
        assert_eq!(pass_env.command, "verify");
        assert_eq!(pass_env.outcome, "passed");
        assert_eq!(pass_env.data.traces_replayed, 2);
        assert_eq!(pass_env.data.passed_count, 2);
        assert_eq!(pass_env.data.failed_count, 0);
        assert_eq!(pass_env.data.results[0].name, "01-pass.trace");
        assert_eq!(pass_env.data.results[1].name, "02-pass.trace");

        let mixed_dir = TempDirGuard::new("mixed");
        fs::write(
            mixed_dir.path().join("01-fail.trace"),
            choice_pair_trace(10, 1, 1).to_json().unwrap(),
        )
        .unwrap();
        fs::write(
            mixed_dir.path().join("02-pass.trace"),
            choice_pair_trace(11, 0, 0).to_json().unwrap(),
        )
        .unwrap();

        let mut mixed_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut mixed_cmd);
        mixed_cmd.args([
            "verify",
            mixed_dir.path().to_str().unwrap(),
            "--upstream",
            &url,
            "--divergence",
            "fallback",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "explore_choice_bug",
        ]);
        let mixed_out =
            process_support::run_cli_with_timeout(mixed_cmd, process_support::COMMAND_TIMEOUT)
                .await;
        assert_eq!(
            mixed_out.status.code(),
            Some(1),
            "stdout:\n{}\nstderr:\n{}",
            mixed_out.stdout,
            mixed_out.stderr
        );
        let mixed_env: output::CommandEnvelope<output::VerifyDataJson> =
            serde_json::from_str(&mixed_out.stdout).unwrap();
        assert_eq!(mixed_env.outcome, "failed");
        assert_eq!(mixed_env.data.traces_replayed, 2);
        assert_eq!(mixed_env.data.passed_count, 1);
        assert_eq!(mixed_env.data.failed_count, 1);
        assert!(matches!(
            mixed_env.data.results[0].outcome,
            output::VerifyTraceOutcomeJson::Failed { .. }
        ));
        assert_eq!(
            mixed_env.data.results[1].outcome,
            output::VerifyTraceOutcomeJson::Passed
        );

        let mut ff_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut ff_cmd);
        ff_cmd.args([
            "verify",
            mixed_dir.path().to_str().unwrap(),
            "--upstream",
            &url,
            "--divergence",
            "fallback",
            "--fail-fast",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "explore_choice_bug",
        ]);
        let ff_out =
            process_support::run_cli_with_timeout(ff_cmd, process_support::COMMAND_TIMEOUT).await;
        assert_eq!(ff_out.status.code(), Some(1));
        let ff_env: output::CommandEnvelope<output::VerifyDataJson> =
            serde_json::from_str(&ff_out.stdout).unwrap();
        assert_eq!(ff_env.data.traces_replayed, 1);
        assert_eq!(ff_env.data.passed_count, 0);
        assert_eq!(ff_env.data.failed_count, 1);
    })
    .await
    .unwrap();
}
