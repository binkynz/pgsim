//! Tests for unmanaged pass-through connections and out-of-band `CancelRequest` forwarding.

use std::time::Duration;

use pgsim_core::{fault, ids, policy};
use pgsim_proxy::config;

use crate::common;

#[tokio::test]
async fn unmanaged_passthrough_and_cancel_request_work() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(7),
            policy::ExplorationMode::Pct,
            fault::NoFaults,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let endpoint = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let unmanaged_url = endpoint.rewrite_endpoint(proxy.proxy_addr());

        let client = pgsim_testdb::TestProxy::connect_client(&unmanaged_url.to_string())
            .await
            .unwrap();
        let observer = db.connect().await.unwrap();

        client
            .batch_execute("CREATE TABLE pt_items (id int PRIMARY KEY, val text);")
            .await
            .unwrap();
        client
            .execute("INSERT INTO pt_items VALUES (1, 'hello')", &[])
            .await
            .unwrap();

        let val: String = client
            .query_one("SELECT val FROM pt_items WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(val, "hello");

        let backend_pid: i32 = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let cancel_token = client.cancel_token();
        let mut query_guard = common::AbortOnDrop(Some(tokio::spawn(async move {
            let _ = client.simple_query("SELECT pg_sleep(10)").await;
        })));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let active: bool = observer
                .query_one(
                    "SELECT EXISTS ( \
                         SELECT 1 FROM pg_stat_activity \
                         WHERE pid = $1 AND state = 'active' AND query LIKE '%pg_sleep%' \
                     )",
                    &[&backend_pid],
                )
                .await
                .unwrap()
                .get(0);
            if active {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for pg_sleep to become active in pg_stat_activity"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        cancel_token
            .cancel_query(tokio_postgres::NoTls)
            .await
            .unwrap();

        let query_res = tokio::time::timeout(
            Duration::from_secs(3),
            query_guard
                .0
                .as_mut()
                .expect("query_task handle must exist"),
        )
        .await;
        query_guard.0 = None;
        assert!(query_res.is_ok(), "cancel request did not abort pg_sleep");

        let outcome = proxy.shutdown().await.unwrap();
        assert!(outcome.observed_sites.is_empty());
    })
    .await
    .unwrap();
}
