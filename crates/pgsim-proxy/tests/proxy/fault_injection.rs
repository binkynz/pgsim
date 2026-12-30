//! Tests for server-authoritative SQLSTATE injection, `AmbiguousCommit` RST, and `NOTIFY`.

use std::time::Duration;

use pgsim_core::{fault, ids, policy, trace};
use pgwire_core::sqlstate;
use tokio_postgres::AsyncMessage;

use crate::common;

#[tokio::test]
async fn injects_real_sqlstate_on_extended_execute_and_preserves_prepared_statement() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute("CREATE TABLE fi_ext (id int PRIMARY KEY);")
            .await
            .unwrap();

        // First executable site (index 0) is the first Execute (`INSERT`).
        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::SerializationFailure,
            },
            fault::FaultPolicy::strict(),
        );

        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(11),
            policy::ExplorationMode::ExhaustiveFaults,
            plan,
            fault::IsolationLevel::Serializable,
        )
        .await
        .unwrap();

        let url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:1")
                .unwrap();
        let client = pgsim_testdb::TestProxy::connect_client(&url).await.unwrap();

        // Parse/Describe/Sync must never be faulted.
        let stmt = client
            .prepare("INSERT INTO fi_ext (id) VALUES ($1)")
            .await
            .unwrap();

        // First Execute hits site 0 and receives real server-authoritative SQLSTATE 40001.
        let err = client.execute(&stmt, &[&1i32]).await.unwrap_err();
        let code = err.code().expect("expected SQLSTATE error code");
        assert_eq!(
            code.code(),
            sqlstate::SqlState::SERIALIZATION_FAILURE.as_str()
        );

        // Retrying the same prepared statement succeeds (cache was not poisoned).
        let rows = client.execute(&stmt, &[&2i32]).await.unwrap();
        assert_eq!(rows, 1);

        drop(client);
        let outcome = proxy.shutdown().await.unwrap();
        assert_eq!(outcome.faults_fired.len(), 1);
        assert_eq!(
            outcome.faults_fired[0].kind,
            fault::FaultKind::SerializationFailure
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ambiguous_commit_emits_rst_after_real_server_commit() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute("CREATE TABLE fi_commit (id int PRIMARY KEY);")
            .await
            .unwrap();

        // Simple query autocommit INSERT produces site 0 = ExecutableQuery, site 1 = AutocommitDml.
        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: ids::WorkerId(2),
                site_index: ids::SiteIndex(1),
                kind: fault::FaultKind::AmbiguousCommit,
            },
            fault::FaultPolicy::strict(),
        );

        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(11),
            policy::ExplorationMode::ExhaustiveFaults,
            plan,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:2")
                .unwrap();
        let client = pgsim_testdb::TestProxy::connect_client(&url).await.unwrap();

        // Client must observe a connection error even though PostgreSQL committed the row.
        let res = client
            .simple_query("INSERT INTO fi_commit (id) VALUES (99)")
            .await;
        assert!(res.is_err(), "expected RST connection error, got {res:?}");

        // Verify row is really committed on upstream PostgreSQL.
        let count: i64 = setup
            .query_one("SELECT count(*) FROM fi_commit WHERE id = 99", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 1);

        drop(client);
        let outcome = proxy.shutdown().await.unwrap();
        assert_eq!(outcome.faults_fired.len(), 1);
        assert_eq!(
            outcome.faults_fired[0].kind,
            fault::FaultKind::AmbiguousCommit
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn continuous_backend_reader_delivers_unsolicited_notify() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(11),
            policy::ExplorationMode::ExhaustiveFaults,
            fault::NoFaults,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:3")
                .unwrap();
        let (client, mut conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .unwrap();

        let (notif_tx, mut notif_rx) = tokio::sync::mpsc::channel(4);
        let mut conn_guard = common::AbortOnDrop(Some(tokio::spawn(async move {
            while let Some(msg) = std::future::poll_fn(|cx| conn.poll_message(cx)).await {
                if let Ok(AsyncMessage::Notification(n)) = msg {
                    let _ = notif_tx
                        .send((n.channel().to_owned(), n.payload().to_owned()))
                        .await;
                }
            }
        })));

        client.batch_execute("LISTEN pgsim_chan").await.unwrap();

        // Send NOTIFY from a completely separate direct connection while worker 3 is idle.
        let notifier = db.connect().await.unwrap();
        notifier
            .batch_execute("NOTIFY pgsim_chan, 'ping'")
            .await
            .unwrap();

        let received = tokio::time::timeout(Duration::from_secs(3), notif_rx.recv())
            .await
            .expect("timed out waiting for async NOTIFY")
            .expect("notification channel closed");
        assert_eq!(received, ("pgsim_chan".to_owned(), "ping".to_owned()));

        drop(client);
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            conn_guard.0.as_mut().expect("conn_task handle must exist"),
        )
        .await;
        conn_guard.0 = None;
        let _ = proxy.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn injects_statement_timeout_and_read_only_transaction_with_redacted_fingerprints() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute("CREATE TABLE fi_fp (id int PRIMARY KEY, note text);")
            .await
            .unwrap();

        let simple_sql = "INSERT INTO fi_fp (id, note) VALUES (1, 'secret_simple_marker')";
        let prepared_sql = "INSERT INTO fi_fp (id, note) VALUES ($1, $2)";
        let simple_fp = trace::SqlFingerprint::from_sql(simple_sql);
        let prepared_fp = trace::SqlFingerprint::from_sql(prepared_sql);

        // Site 0 = simple_query ExecutableQuery (inject 57014).
        // Site 1 = prepared Execute ExecutableQuery (inject 25006).
        // Site 2 = prepared Execute ExecutableQuery retry (passes through) -> Site 3 = AutocommitDml.
        let plan = fault::FaultPlan::new(
            vec![
                fault::ScheduledFault {
                    worker: ids::WorkerId(4),
                    site_index: ids::SiteIndex(0),
                    kind: fault::FaultKind::StatementTimeout,
                },
                fault::ScheduledFault {
                    worker: ids::WorkerId(4),
                    site_index: ids::SiteIndex(1),
                    kind: fault::FaultKind::ReadOnlyTransaction,
                },
            ],
            fault::FaultPolicy::strict(),
        );

        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(19),
            policy::ExplorationMode::ExhaustiveFaults,
            plan,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:4")
                .unwrap();
        let client = pgsim_testdb::TestProxy::connect_client(&url).await.unwrap();

        // Site 0: simple query -> 57014.
        let err0 = client.simple_query(simple_sql).await.unwrap_err();
        assert_eq!(
            err0.code().expect("expected SQLSTATE").code(),
            sqlstate::SqlState::QUERY_CANCELED.as_str()
        );

        // Prepare does not create an ExecutableQuery site, then Execute hits site 1 -> 25006.
        let stmt = client.prepare(prepared_sql).await.unwrap();
        let err1 = client
            .execute(&stmt, &[&10i32, &"secret_param_marker"])
            .await
            .unwrap_err();
        assert_eq!(
            err1.code().expect("expected SQLSTATE").code(),
            sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION.as_str()
        );

        // Retry succeeds (site 2 = ExecutableQuery, site 3 = AutocommitDml).
        let rows = client
            .execute(&stmt, &[&10i32, &"secret_param_marker"])
            .await
            .unwrap();
        assert_eq!(rows, 1);

        drop(client);
        let outcome = proxy.shutdown().await.unwrap();

        assert_eq!(outcome.faults_fired.len(), 2);
        assert_eq!(
            outcome.faults_fired[0].kind,
            fault::FaultKind::StatementTimeout
        );
        assert_eq!(
            outcome.faults_fired[1].kind,
            fault::FaultKind::ReadOnlyTransaction
        );

        assert_eq!(outcome.observed_sites.len(), 4);
        assert_eq!(
            outcome.observed_sites[0].kind,
            fault::SiteKind::ExecutableQuery
        );
        assert_eq!(outcome.observed_sites[0].sql_fingerprint, Some(simple_fp));
        assert_eq!(
            outcome.observed_sites[1].kind,
            fault::SiteKind::ExecutableQuery
        );
        assert_eq!(outcome.observed_sites[1].sql_fingerprint, Some(prepared_fp));
        assert_eq!(
            outcome.observed_sites[2].kind,
            fault::SiteKind::ExecutableQuery
        );
        assert_eq!(outcome.observed_sites[2].sql_fingerprint, Some(prepared_fp));
        assert_eq!(
            outcome.observed_sites[3].kind,
            fault::SiteKind::AutocommitDml
        );
        assert_eq!(outcome.observed_sites[3].sql_fingerprint, Some(prepared_fp));

        // Privacy check: neither raw SQL nor parameter markers appear in serialized sites or trace.
        let sites_json = serde_json::to_string(&outcome.observed_sites).unwrap();
        let trace_json = outcome.trace.to_json().unwrap();
        for needle in ["fi_fp", "secret_simple_marker", "secret_param_marker"] {
            assert!(!sites_json.contains(needle), "leaked {needle} in sites");
            assert!(!trace_json.contains(needle), "leaked {needle} in trace");
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn disconnect_fault_drops_connection_and_tears_down_backend() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: ids::WorkerId(5),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::Disconnect,
            },
            fault::FaultPolicy::strict(),
        );

        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(23),
            policy::ExplorationMode::ExhaustiveFaults,
            plan,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:5")
                .unwrap();
        let client = pgsim_testdb::TestProxy::connect_client(&url).await.unwrap();

        let res = client.simple_query("SELECT 1").await;
        assert!(res.is_err(), "expected disconnect error, got {res:?}");

        let outcome = proxy.shutdown().await.unwrap();
        assert_eq!(outcome.faults_fired.len(), 1);
        assert_eq!(outcome.faults_fired[0].kind, fault::FaultKind::Disconnect);
        assert!(outcome.trace.events().iter().any(|e| {
            matches!(
                e,
                trace::TraceEvent::TeardownCompleted { worker, .. }
                    if *worker == ids::WorkerId(5)
            )
        }));

        let verify = db.connect().await.unwrap();
        let lingering: i64 = verify
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND application_name = 'pgsim:5'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(lingering, 0, "expected disconnected backend to be reaped");
    })
    .await
    .unwrap();
}
