//! End-to-end integration tests for `pgsim doctor`, `pgsim proxy`, `pgsim inspect`, and
//! `pgsim replay`.

use std::{fs, process::Command};

use pgsim::core::{fault, ids, policy, trace};
use pgsim_proxy::rpc;

use crate::{output, process_support};

#[test]
fn invalid_cli_arguments_exit_with_contract_codes_and_json_errors() {
    let doctor_out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "doctor",
            "--upstream",
            "postgres://postgres@127.0.0.1:1/postgres",
        ])
        .output()
        .unwrap();
    assert_eq!(doctor_out.status.code(), Some(3));
    let doctor_env: output::ErrorEnvelopeJson = serde_json::from_slice(&doctor_out.stdout).unwrap();
    assert_eq!(doctor_env.schema_version, output::CLI_SCHEMA_VERSION);
    assert_eq!(doctor_env.command, "doctor");
    assert_eq!(doctor_env.outcome, "error");

    let bad_fault = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "proxy",
            "--upstream",
            "postgres://postgres@127.0.0.1:1/postgres",
            "--fault",
            "+1:0:disconnect",
        ])
        .output()
        .unwrap();
    assert_eq!(bad_fault.status.code(), Some(2));
    let fault_stderr = String::from_utf8_lossy(&bad_fault.stderr);
    assert!(
        fault_stderr.contains("fault") || fault_stderr.contains("+1:0:disconnect"),
        "unexpected fault stderr: {fault_stderr}"
    );

    let missing_path = "/nonexistent/pgsim_missing_trace_file.trace";
    let missing_trace = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "replay",
            missing_path,
            "--upstream",
            "postgres://postgres@127.0.0.1:1/postgres",
        ])
        .output()
        .unwrap();
    assert_eq!(missing_trace.status.code(), Some(3));
    let missing_env: output::ServerEventEnvelopeJson =
        serde_json::from_slice(&missing_trace.stdout).unwrap();
    match missing_env.body {
        output::ServerEventJson::Error { error } => {
            assert!(
                error.message.contains(missing_path),
                "expected missing path in JSON error: {error:?}"
            );
        }
        other => panic!("expected error NDJSON event, got {other:?}"),
    }
}

async fn run_register_status_shutdown(rpc_addr: std::net::SocketAddr, worker: ids::WorkerId) {
    let mut client = rpc::ControlRpcClient::connect(rpc_addr).await.unwrap();
    assert!(matches!(
        client.register(worker).await.unwrap(),
        rpc::RpcResponse::Ok
    ));
    match client.status().await.unwrap() {
        rpc::RpcResponse::Status { workers, .. } => {
            assert!(workers.contains_key(&worker));
        }
        other => panic!("unexpected status response: {other:?}"),
    }
    assert!(matches!(
        client.shutdown().await.unwrap(),
        rpc::RpcResponse::Ok
    ));
}

#[tokio::test]
async fn proxy_writes_trace_inspect_validates_and_replay_restarts() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_proxy_replay");
        let w1 = ids::WorkerId(1);

        let mut proxy_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        proxy_cmd.args([
            "proxy",
            "--listen",
            "127.0.0.1:0",
            "--rpc-listen",
            "127.0.0.1:0",
            "--upstream",
            &url,
            "--seed",
            "7",
            "--max-preemptions",
            "2",
            "--yield-budget",
            "8",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
        ]);
        let proxy_srv = process_support::spawn_and_read_addrs(proxy_cmd);
        run_register_status_shutdown(proxy_srv.rpc_addr, w1).await;

        let (proxy_status, proxy_stdout, proxy_stderr) = proxy_srv.wait_and_collect().await;
        assert!(
            proxy_status.success(),
            "proxy exited with {proxy_status:?}\nstdout:\n{proxy_stdout}\nstderr:\n{proxy_stderr}"
        );
        let lines: Vec<&str> = proxy_stdout.lines().collect();
        assert_eq!(lines.len(), 2, "stdout: {proxy_stdout}");
        let completed: output::ServerEventEnvelopeJson = serde_json::from_str(lines[1]).unwrap();
        match completed.body {
            output::ServerEventJson::Completed { trace: tr, .. } => {
                assert_eq!(tr.seed(), ids::Seed(7));
            }
            other => panic!("expected completed event, got {other:?}"),
        }

        let raw_trace = fs::read_to_string(trace_file.path()).unwrap();
        let parsed = trace::Trace::from_json(&raw_trace).unwrap();
        assert_eq!(parsed.seed(), ids::Seed(7));
        assert_eq!(parsed.workers(), &[w1]);

        let mut inspect_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        inspect_cmd.args(["inspect", trace_file.path().to_str().unwrap()]);
        let inspect_out =
            process_support::run_cli_with_timeout(inspect_cmd, process_support::COMMAND_TIMEOUT)
                .await;
        assert!(inspect_out.status.success());

        let mut replay_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        replay_cmd.args([
            "replay",
            trace_file.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--rpc-listen",
            "127.0.0.1:0",
            "--upstream",
            &url,
            "--reset-sql",
            "SELECT 1;",
            "--divergence",
            "fallback",
            "--fault-policy",
            "permissive",
        ]);
        let replay_srv = process_support::spawn_and_read_addrs(replay_cmd);
        run_register_status_shutdown(replay_srv.rpc_addr, w1).await;

        let (replay_status, replay_stdout, replay_stderr) = replay_srv.wait_and_collect().await;
        assert!(
            replay_status.success(),
            "replay exited with {replay_status:?}\nstdout:\n{replay_stdout}\nstderr:\n{replay_stderr}"
        );
        let replay_lines: Vec<&str> = replay_stdout.lines().collect();
        assert_eq!(replay_lines.len(), 2, "stdout: {replay_stdout}");
        let replay_completed: output::ServerEventEnvelopeJson =
            serde_json::from_str(replay_lines[1]).unwrap();
        match replay_completed.body {
            output::ServerEventJson::Completed { trace: tr, .. } => {
                assert_eq!(tr.seed(), ids::Seed(7));
            }
            other => panic!("expected completed event, got {other:?}"),
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn proxy_fault_flag_injects_ambiguous_commit_and_records_trace() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let trace_file = pgsim_testdb::TempTraceFile::new("cli_fault_flag");

        let admin = db.connect().await.unwrap();
        admin
            .batch_execute(
                "DROP TABLE IF EXISTS cli_fault_items; CREATE TABLE cli_fault_items (id int);",
            )
            .await
            .unwrap();

        let mut proxy_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        proxy_cmd.args([
            "proxy",
            "--listen",
            "127.0.0.1:0",
            "--rpc-listen",
            "127.0.0.1:0",
            "--upstream",
            &url,
            "--seed",
            "19",
            // Sites 0, 1, 2 are ExecutableQuery (BEGIN, INSERT, COMMIT); site 3 is CommitBoundary.
            "--fault",
            "w1:3:ambiguous_commit",
            "--trace-out",
            trace_file.path().to_str().unwrap(),
        ]);

        let proxy_srv = process_support::spawn_and_read_addrs(proxy_cmd);
        let mut rpc_client = rpc::ControlRpcClient::connect(proxy_srv.rpc_addr)
            .await
            .unwrap();
        let w1 = ids::WorkerId(1);
        assert!(matches!(
            rpc_client.register(w1).await.unwrap(),
            rpc::RpcResponse::Ok
        ));

        let conn_url =
            pgsim_testdb::TestProxy::worker_url(&url, proxy_srv.proxy_addr, &w1.application_name())
                .unwrap();
        let (pg_client, conn) = tokio_postgres::connect(&conn_url, tokio_postgres::NoTls)
            .await
            .unwrap();
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        pg_client.simple_query("BEGIN").await.unwrap();
        pg_client
            .simple_query("INSERT INTO cli_fault_items (id) VALUES (1)")
            .await
            .unwrap();
        let commit_res = pg_client.simple_query("COMMIT").await;
        assert!(
            commit_res.is_err(),
            "expected ambiguous_commit RST to fail COMMIT"
        );
        drop(pg_client);
        let _ = conn_task.await;

        assert!(matches!(
            rpc_client.shutdown().await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        let (status, stdout, stderr) = proxy_srv.wait_and_collect().await;
        assert!(
            status.success(),
            "proxy exited with {status:?}\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );

        let raw = fs::read_to_string(trace_file.path()).unwrap();
        let recorded = trace::Trace::from_json(&raw).unwrap();
        assert!(recorded.events().iter().any(|event| matches!(
            event,
            trace::TraceEvent::FaultInjected {
                worker,
                site_index,
                kind: fault::FaultKind::AmbiguousCommit,
                ..
            } if *worker == w1 && *site_index == ids::SiteIndex(3)
        )));

        let rows: i64 = admin
            .query_one("SELECT count(*) FROM cli_fault_items", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(rows, 1, "expected committed row to survive ambiguous RST");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn proxy_permissive_fault_policy_allows_40001_under_read_committed() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let mut proxy_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        proxy_cmd.args([
            "proxy",
            "--listen",
            "127.0.0.1:0",
            "--rpc-listen",
            "127.0.0.1:0",
            "--upstream",
            &url,
            "--seed",
            "29",
            "--fault-policy",
            "permissive",
            "--fault",
            "w1:0:serialization_failure",
        ]);

        let proxy_srv = process_support::spawn_and_read_addrs(proxy_cmd);
        let mut rpc_client = rpc::ControlRpcClient::connect(proxy_srv.rpc_addr)
            .await
            .unwrap();
        let w1 = ids::WorkerId(1);
        assert!(matches!(
            rpc_client.register(w1).await.unwrap(),
            rpc::RpcResponse::Ok
        ));

        let conn_url =
            pgsim_testdb::TestProxy::worker_url(&url, proxy_srv.proxy_addr, &w1.application_name())
                .unwrap();
        let (pg_client, conn) = tokio_postgres::connect(&conn_url, tokio_postgres::NoTls)
            .await
            .unwrap();
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        let err = pg_client.simple_query("SELECT 1").await.unwrap_err();
        let sqlstate = err.as_db_error().map(|db_err| db_err.code().code());
        assert_eq!(sqlstate, Some("40001"));

        drop(pg_client);
        let _ = conn_task.await;
        assert!(matches!(
            rpc_client.shutdown().await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        let (status, stdout, stderr) = proxy_srv.wait_and_collect().await;
        assert!(
            status.success(),
            "proxy exited with {status:?}\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replay_strict_exits_nonzero_on_schedule_divergence() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();

        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let recorded = trace::Trace::new(
            ids::Seed(3),
            policy::ExplorationMode::Scripted,
            vec![w2],
            Vec::new(),
            vec![trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w2,
                meta: None,
            }],
        )
        .unwrap();
        let trace_file = pgsim_testdb::TempTraceFile::write(
            "cli_strict_divergence",
            &recorded.to_json().unwrap(),
        )
        .unwrap();

        let mut replay_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        replay_cmd.args([
            "replay",
            trace_file.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--rpc-listen",
            "127.0.0.1:0",
            "--upstream",
            &url,
            "--divergence",
            "strict",
        ]);

        let replay_srv = process_support::spawn_and_read_addrs(replay_cmd);
        let conn_url = pgsim_testdb::TestProxy::worker_url(
            &url,
            replay_srv.proxy_addr,
            &w1.application_name(),
        )
        .unwrap();
        let (pg_client, conn) = tokio_postgres::connect(&conn_url, tokio_postgres::NoTls)
            .await
            .unwrap();
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        let query_res = pg_client.simple_query("SELECT 1").await;
        assert!(
            query_res.is_err(),
            "expected strict schedule divergence to fail worker query"
        );
        drop(pg_client);
        let _ = conn_task.await;

        let (status, stdout, stderr) = replay_srv.wait_and_collect().await;
        assert_eq!(
            status.code(),
            Some(3),
            "expected exit 3 on strict divergence\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        let lines: Vec<&str> = stdout.lines().collect();
        let err_event: output::ServerEventEnvelopeJson =
            serde_json::from_str(lines.last().unwrap()).unwrap();
        match err_event.body {
            output::ServerEventJson::Error { error } => {
                assert_eq!(error.code, "schedule_diverged");
            }
            other => panic!("expected error NDJSON event, got {other:?}"),
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn proxy_json_emits_ndjson_ready_with_protocol_version_and_completed() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        cmd.args([
            "proxy",
            "--listen",
            "127.0.0.1:0",
            "--rpc-listen",
            "127.0.0.1:0",
            "--upstream",
            &url,
            "--seed",
            "23",
            "--reset-sql",
            "SELECT 1;",
            "--json",
        ]);

        let (proxy_srv, ready) = process_support::spawn_json_and_read_ready(cmd);
        assert_eq!(ready.schema_version, output::CLI_SCHEMA_VERSION);
        match ready.body {
            output::ServerEventJson::Ready {
                protocol_version,
                pgsim_version,
                ..
            } => {
                assert_eq!(protocol_version, rpc::PROTOCOL_VERSION);
                assert!(!pgsim_version.is_empty());
            }
            other => panic!("expected ready event, got {other:?}"),
        }

        let mut client = rpc::ControlRpcClient::connect(proxy_srv.rpc_addr)
            .await
            .unwrap();
        assert!(matches!(
            client.register(ids::WorkerId(1)).await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        assert!(matches!(
            client.shutdown().await.unwrap(),
            rpc::RpcResponse::Ok
        ));

        let (status, stdout, stderr) = proxy_srv.wait_and_collect().await;
        let stdout_lines: Vec<&str> = stdout.lines().collect();
        assert!(
            status.success(),
            "proxy --json exited with {status:?}\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        assert_eq!(
            stdout_lines.len(),
            2,
            "expected exactly ready + completed NDJSON lines, got: {stdout_lines:?}"
        );

        let completed: output::ServerEventEnvelopeJson =
            serde_json::from_str(stdout_lines[1]).unwrap();
        assert_eq!(completed.schema_version, output::CLI_SCHEMA_VERSION);
        assert!(matches!(
            completed.body,
            output::ServerEventJson::Completed { .. }
        ));
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn proxy_sigterm_emits_completed_and_exits_143() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();
        let mut proxy_cmd = Command::new(env!("CARGO_BIN_EXE_pgsim"));
        proxy_cmd.args([
            "proxy",
            "--listen",
            "127.0.0.1:0",
            "--rpc-listen",
            "127.0.0.1:0",
            "--upstream",
            &url,
            "--json",
        ]);
        let proxy_srv = process_support::spawn_and_read_addrs(proxy_cmd);
        let pid = proxy_srv.pid();
        let kill_status = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .unwrap();
        assert!(kill_status.success());

        let (status, stdout, stderr) = proxy_srv.wait_and_collect().await;
        assert_eq!(
            status.code(),
            Some(143),
            "expected exit 143 on SIGTERM\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        let stdout_lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(stdout_lines.len(), 2, "stdout: {stdout}");
        let completed: output::ServerEventEnvelopeJson =
            serde_json::from_str(stdout_lines[1]).unwrap();
        assert!(matches!(
            completed.body,
            output::ServerEventJson::Completed { .. }
        ));
    })
    .await
    .unwrap();
}
