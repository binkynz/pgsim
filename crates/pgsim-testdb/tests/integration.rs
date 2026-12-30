//! Blackbox integration tests covering the public `pgsim-testdb` API.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fs;

use pgsim_core::{fault, ids, policy};

#[tokio::test]
async fn with_db_and_test_proxy_execute_query_and_clean_up() {
    let observed_db = pgsim_testdb::TestPostgres::with_db(|db| async move {
        let db_name = db.db_name().to_owned();
        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(1),
            policy::ExplorationMode::Pct,
            fault::NoFaults,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let worker_url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:1")
                .unwrap();
        let client = pgsim_testdb::TestProxy::connect_client(&worker_url)
            .await
            .unwrap();
        let value: i32 = client.query_one("SELECT 42", &[]).await.unwrap().get(0);
        assert_eq!(value, 42);

        drop(client);
        let outcome = proxy.shutdown().await.unwrap();
        assert!(outcome.trace.workers().contains(&ids::WorkerId(1)));

        db_name
    })
    .await
    .unwrap();

    // Confirm the isolated database created by `with_db` is gone on a fresh database session.
    pgsim_testdb::TestPostgres::with_db(move |db| async move {
        let client = db.connect().await.unwrap();
        let exists: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_database WHERE datname = $1",
                &[&observed_db],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(exists, 0, "expected {observed_db} to be dropped");
    })
    .await
    .unwrap();
}

#[test]
fn temp_trace_file_writes_and_deletes_on_drop() {
    let path = {
        let file = pgsim_testdb::TempTraceFile::write("blackbox_temp", "{}").unwrap();
        assert!(file.path().exists());
        assert_eq!(fs::read_to_string(file.path()).unwrap(), "{}");
        file.path().to_path_buf()
    };

    assert!(!path.exists(), "expected TempTraceFile to delete {path:?}");
}
