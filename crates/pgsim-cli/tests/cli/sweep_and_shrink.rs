//! End-to-end integration tests for `pgsim sweep` and `pgsim shrink`.

use std::{fs, process::Command};

use pgsim::core::{choice, fault, ids, policy, trace};

use crate::{output, process_support};

fn sample_multi_fault_trace() -> (ids::WorkerId, trace::Trace) {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let target_fault = fault::ScheduledFault {
        worker: w1,
        site_index: ids::SiteIndex(3),
        kind: fault::FaultKind::AmbiguousCommit,
    };
    let initial = trace::Trace::new(
        ids::Seed(13),
        policy::ExplorationMode::ExhaustiveFaults,
        vec![w1, w2, w3],
        vec![
            fault::ScheduledFault {
                worker: w2,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::Disconnect,
            },
            target_fault,
            fault::ScheduledFault {
                worker: w3,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::Disconnect,
            },
        ],
        vec![
            trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w1,
                meta: None,
            },
            trace::TraceEvent::Step {
                step: ids::StepIndex(1),
                worker: w2,
                meta: None,
            },
            trace::TraceEvent::Step {
                step: ids::StepIndex(2),
                worker: w3,
                meta: None,
            },
        ],
    )
    .unwrap();

    (w1, initial)
}

#[tokio::test]
async fn sweep_detects_ambiguous_commit_writes_trace_and_outputs_json() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_sweep_ambiguous");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "sweep",
            "--upstream",
            &url,
            "--seed",
            "5",
            "--fault-kind",
            "ambiguous_commit",
            "--reset-sql",
            "CREATE TABLE IF NOT EXISTS cli_sweep_items (id int); TRUNCATE cli_sweep_items;",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "insert_tx",
            "--table",
            "cli_sweep_items",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(
            out.status.code(),
            Some(1),
            "expected exit 1 when sweep finds AmbiguousCommit failure\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );

        let raw: serde_json::Value = serde_json::from_str(&out.stdout).unwrap();
        assert!(raw["data"].get("status").is_none());
        let env: output::CommandEnvelope<output::SweepFailureFoundData> =
            serde_json::from_value(raw).unwrap();
        assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
        assert_eq!(env.command, "sweep");
        assert_eq!(env.outcome, "failure_found");
        assert_eq!(env.data.fault.kind, fault::FaultKind::AmbiguousCommit);
        assert!(env.data.triggered_fault.is_some());
        assert!(env.data.faults_tested >= 1);
        let saved = env.data.failure.saved_trace.as_ref().unwrap();
        assert!(saved.next_commands.is_some());
        assert!(env.data.failure.harness.harness_stderr_tail.is_some());
        assert_eq!(env.data.failure.harness.harness_exit_code, Some(1));
        assert!(env.data.shrunk.is_none());

        let raw_trace = fs::read_to_string(trace_file.path()).unwrap();
        let recorded = trace::Trace::from_json(&raw_trace).unwrap();
        assert!(recorded.events().iter().any(|event| matches!(
            event,
            trace::TraceEvent::FaultInjected {
                kind: fault::FaultKind::AmbiguousCommit,
                ..
            }
        )));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_all_passed_exits_zero_and_strips_stale_pgsim_workers() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.env("PGSIM_WORKERS", "99").args([
            "sweep",
            "--upstream",
            &url,
            "--seed",
            "1",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "check_env",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert!(
            out.status.success(),
            "expected exit 0 on AllPassed\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );
        let env: output::CommandEnvelope<output::SweepAllPassedData> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "all_passed");
        assert_eq!(env.data.faults_tested, 0);
        assert_eq!(env.data.metrics.observed_site_count, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_stops_on_baseline_failed_with_zero_faults_tested() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "sweep",
            "--upstream",
            &url,
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "baseline_fail",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(out.status.code(), Some(1));
        let env: output::CommandEnvelope<output::SweepBaselineFailedData> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "baseline_failed");
        assert_eq!(env.data.faults_tested, 0);
        assert!(env.data.failure.reason.contains("boom line 1"));
        assert!(
            env.data
                .failure
                .harness
                .harness_stdout_tail
                .as_deref()
                .is_some_and(|s| s.contains("out marker"))
        );
        assert_eq!(env.data.failure.harness.harness_exit_code, Some(1));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shrink_minimizes_multi_worker_multi_fault_trace_json() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let (w1, initial_trace) = sample_multi_fault_trace();
        let in_file =
            pgsim_testdb::TempTraceFile::write("cli_shrink_in", &initial_trace.to_json().unwrap())
                .unwrap();
        let out_file = pgsim_testdb::TempTraceFile::new("cli_shrink_out");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "shrink",
            in_file.path().to_str().unwrap(),
            "--upstream",
            &url,
            "--yield-budget",
            "16",
            "--reset-sql",
            "CREATE TABLE IF NOT EXISTS cli_shrink_items (id int); TRUNCATE cli_shrink_items;",
            "--trace-out",
            out_file.path().to_str().unwrap(),
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "insert_tx",
            "--table",
            "cli_shrink_items",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert!(
            out.status.success(),
            "expected exit 0 from shrink\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );

        let raw: serde_json::Value = serde_json::from_str(&out.stdout).unwrap();
        assert!(raw["data"].get("reproduced").is_none());
        let env: output::CommandEnvelope<output::ShrinkReproducedData> =
            serde_json::from_value(raw).unwrap();
        assert_eq!(env.command, "shrink");
        assert_eq!(env.outcome, "reproduced");
        assert!(env.data.candidate.final_size < env.data.candidate.initial_size);
        assert_eq!(env.data.candidate.workers, vec![ids::WorkerId(1)]);
        assert_eq!(env.data.candidate.faults.len(), 1);
        assert_eq!(env.data.candidate.faults[0].worker, ids::WorkerId(1));
        assert_eq!(env.data.candidate.faults[0].site_index, ids::SiteIndex(3));
        assert_eq!(
            env.data.candidate.faults[0].kind,
            fault::FaultKind::AmbiguousCommit
        );
        assert!(env.data.candidate.preemptions.is_empty());
        let saved = env.data.saved_trace.as_ref().unwrap();
        assert!(saved.next_commands.is_some());

        let raw_min = fs::read_to_string(out_file.path()).unwrap();
        let min_trace = trace::Trace::from_json(&raw_min).unwrap();
        assert_eq!(min_trace.workers(), &[w1]);
        assert!(min_trace.events().iter().any(|event| matches!(
            event,
            trace::TraceEvent::FaultInjected {
                worker,
                site_index,
                kind: fault::FaultKind::AmbiguousCommit,
                ..
            } if *worker == w1 && *site_index == ids::SiteIndex(3)
        )));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shrink_non_reproducing_trace_exits_nonzero_without_writing_trace_out() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let initial = trace::Trace::new(
            ids::Seed(1),
            policy::ExplorationMode::Pct,
            vec![ids::WorkerId(1)],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let in_file = pgsim_testdb::TempTraceFile::write(
            "cli_shrink_norepro_in",
            &initial.to_json().unwrap(),
        )
        .unwrap();
        let out_file = pgsim_testdb::TempTraceFile::new("cli_shrink_norepro_out");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "shrink",
            in_file.path().to_str().unwrap(),
            "--upstream",
            &url,
            "--trace-out",
            out_file.path().to_str().unwrap(),
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "noop",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(out.status.code(), Some(1));
        let env: output::CommandEnvelope<output::ShrinkNotReproducedData> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "not_reproduced");
        assert_eq!(env.data.attempt.evaluations, 1);
        assert!(!out_file.path().exists());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shrink_classifies_choice_diverged_as_irrelevant_and_preserves_best_trace() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let d2 = choice::ChoiceDomain::new(2).unwrap();
        let d4 = choice::ChoiceDomain::new(4).unwrap();
        let initial = trace::Trace::new(
            ids::Seed(3),
            policy::ExplorationMode::Pct,
            vec![w1],
            Vec::new(),
            vec![
                trace::TraceEvent::ChoiceMade {
                    step: ids::StepIndex(0),
                    decision: choice::ChoiceDecision::new(
                        choice::ChoiceIndex(0),
                        w1,
                        d2,
                        choice::ChoiceValue(1),
                    )
                    .unwrap(),
                },
                trace::TraceEvent::ChoiceMade {
                    step: ids::StepIndex(0),
                    decision: choice::ChoiceDecision::new(
                        choice::ChoiceIndex(1),
                        w1,
                        d4,
                        choice::ChoiceValue(3),
                    )
                    .unwrap(),
                },
            ],
        )
        .unwrap();
        let in_file = pgsim_testdb::TempTraceFile::write(
            "cli_shrink_choice_div_in",
            &initial.to_json().unwrap(),
        )
        .unwrap();
        let out_file = pgsim_testdb::TempTraceFile::new("cli_shrink_choice_div_out");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "shrink",
            in_file.path().to_str().unwrap(),
            "--upstream",
            &url,
            "--trace-out",
            out_file.path().to_str().unwrap(),
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "choice_diverge",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert!(
            out.status.success(),
            "expected exit 0 from shrink\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );
        let env: output::CommandEnvelope<output::ShrinkReproducedData> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "reproduced");
        assert_eq!(
            env.data.candidate.choices.len(),
            2,
            "ChoiceDiverged must not drop choice 0: {:?}",
            env.data.candidate.choices
        );
        assert_eq!(
            env.data.candidate.choices[0].index(),
            choice::ChoiceIndex(0)
        );
        assert_eq!(
            env.data.candidate.choices[0].value(),
            choice::ChoiceValue(1)
        );
        assert_eq!(
            env.data.candidate.choices[1].index(),
            choice::ChoiceIndex(1)
        );
        assert_eq!(
            env.data.candidate.choices[1].value(),
            choice::ChoiceValue(3)
        );

        let raw_min = fs::read_to_string(out_file.path()).unwrap();
        let min_trace = trace::Trace::from_json(&raw_min).unwrap();
        assert_eq!(min_trace.to_choice_decisions().len(), 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_kills_hanging_child_when_proxy_runtime_stops() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "sweep",
            "--upstream",
            &url,
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "shutdown_and_sleep",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, std::time::Duration::from_secs(15)).await;

        assert_eq!(out.status.code(), Some(3));
        let env: output::ErrorEnvelopeJson = serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "error");
        assert!(
            env.error.message.contains("exited before shutdown"),
            "expected early listener exit diagnostic in JSON error:\n{:?}",
            env.error
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_filters_by_worker_site_kind_fingerprint_max_faults_and_sampling() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let target_sql = "INSERT INTO cli_sweep_filter (id) VALUES (1)";
        let target_fp = trace::SqlFingerprint::from_sql(target_sql);
        let fp_hex = format!("0x{:x}", target_fp.get());

        // Use a Python harness running BEGIN, target INSERT, COMMIT, so filtering to
        // --site-kind executable_query --fingerprint <insert> --worker 1 leaves exactly 1 site.
        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "sweep",
            "--upstream",
            &url,
            "--seed",
            "9",
            "--fault-kind",
            "deadlock_detected",
            "--worker",
            "1",
            "--site-kind",
            "executable_query",
            "--fingerprint",
            &fp_hex,
            "--max-faults",
            "1",
            "--sampling",
            "prefix",
            "--reset-sql",
            "CREATE TABLE IF NOT EXISTS cli_sweep_filter (id int); TRUNCATE cli_sweep_filter;",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "insert_tx",
            "--table",
            "cli_sweep_filter",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(
            out.status.code(),
            Some(1),
            "expected failure_found on injected 40P01\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );
        let env: output::CommandEnvelope<output::SweepFailureFoundData> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "failure_found");
        assert_eq!(env.data.faults_tested, 1);
        assert_eq!(env.data.fault.worker, ids::WorkerId(1));
        assert_eq!(env.data.fault.site_index, ids::SiteIndex(1));
        assert_eq!(env.data.fault.kind, fault::FaultKind::DeadlockDetected);
        let tf = env.data.triggered_fault.unwrap();
        assert_eq!(tf.sql_fingerprint, Some(target_fp));
        assert_eq!(tf.site_kind, Some(fault::SiteKind::ExecutableQuery));

        // Non-matching fingerprint tests zero faults and passes.
        let mut miss_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut miss_cmd);
        miss_cmd.args([
            "sweep",
            "--upstream",
            &url,
            "--fault-kind",
            "deadlock_detected",
            "--fingerprint",
            "0xdeadbeef",
            "--sampling",
            "uniform",
            "--max-faults",
            "2",
            "--reset-sql",
            "CREATE TABLE IF NOT EXISTS cli_sweep_filter (id int); TRUNCATE cli_sweep_filter;",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "insert_tx",
            "--table",
            "cli_sweep_filter",
        ]);
        let miss_out =
            process_support::run_cli_with_timeout(miss_cmd, process_support::COMMAND_TIMEOUT).await;
        assert!(miss_out.status.success(), "stderr:\n{}", miss_out.stderr);
        let miss_env: output::CommandEnvelope<output::SweepAllPassedData> =
            serde_json::from_str(&miss_out.stdout).unwrap();
        assert_eq!(miss_env.outcome, "all_passed");
        assert_eq!(miss_env.data.faults_tested, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_auto_shrink_attaches_shrunk_summary_and_writes_minimized_trace() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_sweep_auto_shrink");
        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "sweep",
            "--upstream",
            &url,
            "--seed",
            "5",
            "--fault-kind",
            "ambiguous_commit",
            "--auto-shrink",
            "--reset-sql",
            "CREATE TABLE IF NOT EXISTS cli_sweep_auto (id int); TRUNCATE cli_sweep_auto;",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "insert_tx",
            "--table",
            "cli_sweep_auto",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(
            out.status.code(),
            Some(1),
            "expected exit 1 when sweep finds failure\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );

        let env: output::CommandEnvelope<output::SweepFailureFoundData> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "failure_found");
        match env.data.shrunk {
            Some(output::ShrunkSummaryJson::Reproduced(c)) => {
                assert!(c.evaluations >= 1);
                assert!(c.final_size <= c.initial_size);
                assert_eq!(c.workers, vec![ids::WorkerId(1)]);
                assert_eq!(c.faults.len(), 1);
                assert_eq!(c.faults[0].kind, fault::FaultKind::AmbiguousCommit);
            }
            other => panic!("expected Reproduced shrunk summary, got {other:?}"),
        }

        let raw_trace = fs::read_to_string(trace_file.path()).unwrap();
        let recorded = trace::Trace::from_json(&raw_trace).unwrap();
        assert!(recorded.events().iter().any(|event| matches!(
            event,
            trace::TraceEvent::FaultInjected {
                kind: fault::FaultKind::AmbiguousCommit,
                ..
            }
        )));
    })
    .await
    .unwrap();
}
