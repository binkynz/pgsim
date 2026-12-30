//! End-to-end integration tests for `pgsim explore` and `pgsim fuzz`.

use std::{
    fs,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use pgsim::core::{choice, fault, trace};

use crate::{output, process_support};

async fn assert_zero_backends(db: &pgsim_testdb::TestDb) {
    let probe = db.connect().await.unwrap();
    let count: i64 = probe
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            &[&db.db_name()],
        )
        .await
        .unwrap()
        .get(0);

    assert_eq!(
        count,
        0,
        "expected zero leftover pg_stat_activity backends on {}",
        db.db_name()
    );
}

#[tokio::test]
async fn explore_finds_hidden_choice_branch_writes_trace_and_outputs_json() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_explore_bug");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "explore",
            "--upstream",
            &url,
            "--max-choice-depth",
            "2",
            "--max-choice-runs",
            "8",
            "--max-dpor-runs",
            "4",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
            "--json",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "explore_choice_bug",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(
            out.status.code(),
            Some(1),
            "expected exit 1 when explore finds hidden branch bug\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );

        let env: output::CommandEnvelope<output::ExploreOutputJson> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
        assert_eq!(env.command, "explore");
        assert_eq!(env.outcome, "failure_found");
        match env.payload {
            output::ExploreOutputJson::FailureFound {
                run_index,
                choices,
                saved_trace,
                ..
            } => {
                assert_eq!(run_index, 3);
                assert_eq!(choices.len(), 2);
                assert_eq!(choices[0].value(), choice::ChoiceValue(1));
                assert_eq!(choices[1].value(), choice::ChoiceValue(1));
                assert!(saved_trace.and_then(|s| s.next_commands).is_some());
            }
            other => panic!("expected FailureFound, got {other:?}"),
        }

        let raw_trace = fs::read_to_string(trace_file.path()).unwrap();
        let recorded = trace::Trace::from_json(&raw_trace).unwrap();
        assert!(
            recorded
                .events()
                .iter()
                .any(|event| matches!(event, trace::TraceEvent::ChoiceMade { .. }))
        );

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explore_all_passed_exits_zero_without_writing_trace_and_runs_multiple_branches() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_explore_all_passed");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "explore",
            "--upstream",
            &url,
            "--max-choice-depth",
            "1",
            "--max-choice-runs",
            "8",
            "--max-dpor-runs",
            "4",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
            "--json",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "explore_pass",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert!(
            out.status.success(),
            "expected exit 0 on AllPassed\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );
        assert!(
            !trace_file.path().exists(),
            "--trace-out must not be created on AllPassed"
        );

        let env: output::CommandEnvelope<output::ExploreOutputJson> =
            serde_json::from_str(&out.stdout).unwrap();
        match env.payload {
            output::ExploreOutputJson::AllPassed { runs_executed, .. } => {
                assert!(runs_executed >= 2);
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

async fn run_explore_sql_mode(
    url: &str,
    reset_sql: &str,
    mode: &str,
) -> output::CommandEnvelope<output::ExploreOutputJson> {
    let fixture = process_support::harness_fixture_path();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
    process_support::configure_python_sdk(&mut cmd);
    cmd.args([
        "explore",
        "--upstream",
        url,
        "--max-choice-depth",
        "0",
        "--max-choice-runs",
        "1",
        "--max-dpor-runs",
        "8",
        "--reset-sql",
        reset_sql,
        "--json",
        "--",
        "python3",
        fixture.to_str().unwrap(),
        "--mode",
        "dpor_sql",
        "--sql-variant",
        mode,
    ]);
    let out = process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;
    assert!(
        out.status.success(),
        "{mode} explore failed\nstdout:\n{}\nstderr:\n{}",
        out.stdout,
        out.stderr
    );

    serde_json::from_str(&out.stdout).unwrap()
}

#[tokio::test]
async fn explore_two_worker_sql_exercises_relation_locks_and_sleep_set_pruning() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let reset_sql = "CREATE TABLE IF NOT EXISTS cli_dpor_gate (id int PRIMARY KEY, v int); \
             CREATE TABLE IF NOT EXISTS cli_dpor_a (id int PRIMARY KEY, v int); \
             CREATE TABLE IF NOT EXISTS cli_dpor_b (id int PRIMARY KEY, v int); \
             TRUNCATE cli_dpor_gate, cli_dpor_a, cli_dpor_b; \
             INSERT INTO cli_dpor_gate VALUES (1, 0); \
             INSERT INTO cli_dpor_a VALUES (1, 0); \
             INSERT INTO cli_dpor_b VALUES (1, 0);";

        let disjoint = run_explore_sql_mode(&url, reset_sql, "disjoint").await;
        match &disjoint.payload {
            output::ExploreOutputJson::AllPassed { runs_executed, .. } => {
                assert_eq!(
                    *runs_executed, 1,
                    "expected WaitAndRelationLocks disjoint tables to prune to 1 DPOR run, got {disjoint:?}"
                );
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }

        let conflict = run_explore_sql_mode(&url, reset_sql, "conflict").await;
        match &conflict.payload {
            output::ExploreOutputJson::AllPassed { runs_executed, .. } => {
                assert!(
                    *runs_executed >= 2,
                    "expected WaitAndRelationLocks conflict to trigger >=2 DPOR runs, got {conflict:?}"
                );
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }

        let sleep = run_explore_sql_mode(&url, reset_sql, "sleep_prune").await;
        match &sleep.payload {
            output::ExploreOutputJson::AllPassed {
                pruned_branches, ..
            } => {
                assert!(
                    *pruned_branches >= 1,
                    "expected SleepSetPruned passthrough to report pruned_branches >= 1, got {sleep:?}"
                );
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explore_propagates_max_steps_exceeded_error() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let reset_sql = "CREATE TABLE IF NOT EXISTS cli_dpor_gate (id int PRIMARY KEY, v int); \
             CREATE TABLE IF NOT EXISTS cli_dpor_a (id int PRIMARY KEY, v int); \
             CREATE TABLE IF NOT EXISTS cli_dpor_b (id int PRIMARY KEY, v int); \
             TRUNCATE cli_dpor_gate, cli_dpor_a, cli_dpor_b; \
             INSERT INTO cli_dpor_gate VALUES (1, 0); \
             INSERT INTO cli_dpor_a VALUES (1, 0); \
             INSERT INTO cli_dpor_b VALUES (1, 0);";

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "explore",
            "--upstream",
            &url,
            "--max-choice-depth",
            "0",
            "--max-choice-runs",
            "1",
            "--max-dpor-runs",
            "4",
            "--max-steps",
            "1",
            "--reset-sql",
            reset_sql,
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "dpor_sql",
            "--sql-variant",
            "conflict",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(
            out.status.code(),
            Some(3),
            "expected exit 3 on MaxStepsExceeded\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );
        let env: output::ErrorEnvelopeJson = serde_json::from_str(&out.stdout).unwrap();
        assert!(
            env.error.message.to_lowercase().contains("step")
                || env.error.message.to_lowercase().contains("limit"),
            "expected MaxStepsExceeded diagnostic in JSON error:\n{:?}",
            env.error
        );

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fuzz_finds_ambiguous_commit_writes_trace_and_outputs_json() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_fuzz_ambiguous");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "fuzz",
            "--upstream",
            &url,
            "--seed",
            "7",
            "--max-iterations",
            "40",
            "--initial-seeds",
            "1",
            "--max-faults",
            "1",
            "--fault-kind",
            "ambiguous_commit",
            "--fault-policy",
            "strict",
            "--reset-sql",
            "CREATE TABLE IF NOT EXISTS cli_fuzz_items (id int); TRUNCATE cli_fuzz_items;",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
            "--json",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "fuzz_proxy",
            "--sql-mode",
            "write",
            "--table",
            "cli_fuzz_items",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(
            out.status.code(),
            Some(1),
            "expected exit 1 when fuzz finds AmbiguousCommit failure\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );

        let env: output::CommandEnvelope<output::FuzzOutputJson> =
            serde_json::from_str(&out.stdout).unwrap();
        match &env.payload {
            output::FuzzOutputJson::FailureFound {
                total_features,
                faults_fired,
                runs_attempted,
                saved_trace,
                ..
            } => {
                assert!(*total_features > 0);
                assert!(
                    !faults_fired.is_empty(),
                    "expected non-empty faults_fired in JSON output: {:?}",
                    env.payload
                );
                assert!(*runs_attempted >= 1);
                assert!(
                    saved_trace
                        .as_ref()
                        .and_then(|s| s.next_commands.as_ref())
                        .is_some()
                );
            }
            other => panic!("expected FailureFound, got {other:?}"),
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
        assert!(
            recorded
                .events()
                .iter()
                .any(|event| matches!(event, trace::TraceEvent::ChoiceMade { .. }))
        );

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fuzz_all_passed_exits_zero_without_writing_trace_and_counts_exact_runs() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_fuzz_all_passed");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "fuzz",
            "--upstream",
            &url,
            "--seed",
            "3",
            "--max-iterations",
            "3",
            "--initial-seeds",
            "2",
            "--max-faults",
            "0",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
            "--json",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "fuzz_proxy",
            "--sql-mode",
            "select",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert!(
            out.status.success(),
            "expected exit 0 on AllPassed\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );
        assert!(
            !trace_file.path().exists(),
            "--trace-out must not be created on AllPassed"
        );

        let env: output::CommandEnvelope<output::FuzzOutputJson> =
            serde_json::from_str(&out.stdout).unwrap();
        match env.payload {
            output::FuzzOutputJson::AllPassed {
                runs_executed,
                runs_attempted,
                total_features,
                ..
            } => {
                assert_eq!(runs_executed, 3);
                assert_eq!(runs_attempted, 3);
                assert!(total_features > 0);
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fuzz_skips_choice_diverged_mutants_and_reports_runs_attempted() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "fuzz",
            "--upstream",
            &url,
            "--seed",
            "1",
            "--max-iterations",
            "20",
            "--initial-seeds",
            "1",
            "--max-faults",
            "0",
            "--json",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "fuzz_choice_diverged",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert!(
            out.status.success(),
            "expected fuzz to skip ChoiceDiverged mutants and exit 0\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );

        let env: output::CommandEnvelope<output::FuzzOutputJson> =
            serde_json::from_str(&out.stdout).unwrap();
        match &env.payload {
            output::FuzzOutputJson::AllPassed {
                runs_executed,
                runs_attempted,
                ..
            } => {
                assert_eq!(*runs_attempted, 20);
                assert!(
                    *runs_executed > 0 && *runs_executed < 20,
                    "expected skipped ChoiceDiverged mutants (0 < runs_executed < 20 == runs_attempted), got {:?}",
                    env.payload
                );
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fuzz_permissive_policy_injects_serialization_failure_under_read_committed() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_fuzz_permissive");

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "fuzz",
            "--upstream",
            &url,
            "--seed",
            "5",
            "--max-iterations",
            "30",
            "--initial-seeds",
            "1",
            "--max-faults",
            "1",
            "--fault-kind",
            "serialization_failure",
            "--fault-policy",
            "permissive",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
            "--json",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "fuzz_proxy",
            "--sql-mode",
            "select",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(
            out.status.code(),
            Some(1),
            "expected permissive policy to inject 40001 under READ COMMITTED\nstdout:\n{}\nstderr:\n{}",
            out.stdout,
            out.stderr
        );

        let env: output::CommandEnvelope<output::FuzzOutputJson> =
            serde_json::from_str(&out.stdout).unwrap();
        match &env.payload {
            output::FuzzOutputJson::FailureFound { faults_fired, .. } => {
                assert!(
                    faults_fired
                        .iter()
                        .any(|entry| entry.kind == fault::FaultKind::SerializationFailure),
                    "expected SerializationFailure in faults_fired: {:?}",
                    env.payload
                );
            }
            other => panic!("expected FailureFound, got {other:?}"),
        }

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explore_and_fuzz_set_phase_and_strip_stale_workers_env() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();

        let fixture = process_support::harness_fixture_path();
        let mut explore_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut explore_cmd);
        explore_cmd.env("PGSIM_WORKERS", "99,100").args([
            "explore",
            "--upstream",
            &url,
            "--max-choice-depth",
            "0",
            "--max-choice-runs",
            "1",
            "--max-dpor-runs",
            "1",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "check_env",
            "--expected-phase",
            "explore",
        ]);
        let explore_out =
            process_support::run_cli_with_timeout(explore_cmd, process_support::COMMAND_TIMEOUT)
                .await;
        assert!(
            explore_out.status.success(),
            "explore env check failed\nstdout:\n{}\nstderr:\n{}",
            explore_out.stdout,
            explore_out.stderr
        );

        let mut fuzz_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut fuzz_cmd);
        fuzz_cmd.env("PGSIM_WORKERS", "99,100").args([
            "fuzz",
            "--upstream",
            &url,
            "--max-iterations",
            "1",
            "--initial-seeds",
            "1",
            "--max-faults",
            "0",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "check_env",
            "--expected-phase",
            "fuzz",
        ]);
        let fuzz_out =
            process_support::run_cli_with_timeout(fuzz_cmd, process_support::COMMAND_TIMEOUT).await;
        assert!(
            fuzz_out.status.success(),
            "fuzz env check failed\nstdout:\n{}\nstderr:\n{}",
            fuzz_out.stdout,
            fuzz_out.stderr
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explore_emits_structured_json_with_harness_stderr_tail_on_failure() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "explore",
            "--upstream",
            &url,
            "--max-choice-depth",
            "0",
            "--max-choice-runs",
            "1",
            "--max-dpor-runs",
            "1",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "stderr_multiline_fail",
        ]);
        let out =
            process_support::run_cli_with_timeout(cmd, process_support::COMMAND_TIMEOUT).await;

        assert_eq!(out.status.code(), Some(1));
        let env: output::CommandEnvelope<output::ExploreOutputJson> =
            serde_json::from_str(&out.stdout).unwrap();
        assert_eq!(env.outcome, "failure_found");
        match env.payload {
            output::ExploreOutputJson::FailureFound {
                reason, harness, ..
            } => {
                assert!(reason.contains("line1 line2  line3"));
                assert!(
                    harness
                        .harness_stderr_tail
                        .as_deref()
                        .is_some_and(|s| s.contains("line1\nline2\r\nline3\n"))
                );
                assert_eq!(harness.harness_exit_code, Some(1));
            }
            other => panic!("expected FailureFound, got {other:?}"),
        }
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn explore_sigterm_interrupts_and_reaps_child_and_backends() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let pid_file = pgsim_testdb::TempTraceFile::new(&format!("sigterm_pid_{}", db.db_name()));
        let pid_path = pid_file.path().to_path_buf();

        let fixture = process_support::harness_fixture_path();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        process_support::configure_python_sdk(&mut cmd);
        cmd.args([
            "explore",
            "--upstream",
            &url,
            "--max-choice-depth",
            "0",
            "--max-choice-runs",
            "2",
            "--max-dpor-runs",
            "1",
            "--",
            "python3",
            fixture.to_str().unwrap(),
            "--mode",
            "hold_backend_and_sleep",
            "--pid-file",
            pid_path.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

        let mut child = process_support::ChildGuard::new(cmd.spawn().unwrap());
        let pgsim_pid = child.id();

        let deadline = Instant::now() + process_support::STARTUP_TIMEOUT;
        let harness_pid: u32 = loop {
            if let Ok(raw) = fs::read_to_string(&pid_path)
                && let Ok(parsed) = raw.trim().parse::<u32>()
            {
                break parsed;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for harness PID file"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        let kill_status = Command::new("kill")
            .args(["-TERM", &pgsim_pid.to_string()])
            .status()
            .unwrap();
        assert!(kill_status.success());

        let exit_deadline = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            assert!(
                Instant::now() < exit_deadline,
                "timed out waiting for pgsim explore to exit after SIGTERM"
            );
            tokio::time::sleep(process_support::WAIT_POLL_INTERVAL).await;
        };

        let out = child.wait_with_output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);

        assert_eq!(
            status.code(),
            Some(143),
            "expected exit 143 after SIGTERM\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        let env: output::ErrorEnvelopeJson = serde_json::from_str(&stdout).unwrap();
        assert_eq!(env.outcome, "error");
        assert_eq!(env.error.code, "interrupted");

        let reap_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let alive = Command::new("kill")
                .args(["-0", &harness_pid.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success();
            if !alive {
                break;
            }
            assert!(
                Instant::now() < reap_deadline,
                "harness child PID {harness_pid} still alive after pgsim exited on SIGTERM"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert_zero_backends(&db).await;
    })
    .await
    .unwrap();
}
