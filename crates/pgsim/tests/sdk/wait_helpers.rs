//! Shared polling helpers, gate choreography, and site lookup for real-PostgreSQL SDK tests.

use std::{future::Future, sync::Arc, time::Duration};

use pgsim::{core::ids, worker};
use tokio::sync::Notify;

const GATE_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(2);

pub async fn wait_for_pg_lock_wait(url: &str, application_name: &str) {
    let probe = pgsim_testdb::TestDb::connect_url(url).await.unwrap();
    let deadline = tokio::time::Instant::now() + GATE_WAIT_TIMEOUT;

    loop {
        let waiting: bool = probe
            .query_one(
                "SELECT EXISTS( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE application_name = $1 \
                       AND state = 'active' \
                       AND wait_event_type = 'Lock' \
                 )",
                &[&application_name],
            )
            .await
            .unwrap()
            .get(0);

        if waiting {
            return;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {application_name} to block on gate row lock"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

pub async fn wait_for_queued_workers(handle: &worker::WorkerHandle, required: &[ids::WorkerId]) {
    let deadline = tokio::time::Instant::now() + GATE_WAIT_TIMEOUT;

    loop {
        let status = handle.status().await.unwrap();

        if required
            .iter()
            .all(|id| status.queued_waiters.get(id).copied().unwrap_or(0) >= 1)
        {
            return;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for queued waiters {required:?}; status: {status:?}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Coordinates a gate row lock so worker 1's real transaction and worker 2 queue together at step 1.
pub struct DporGateFixture {
    gate_table: &'static str,
    started: Arc<Notify>,
}

impl DporGateFixture {
    pub fn new(gate_table: &'static str, started: Arc<Notify>) -> Self {
        Self {
            gate_table,
            started,
        }
    }

    pub async fn run_w1<F, Fut>(
        &self,
        handle: worker::WorkerHandle,
        base_url: String,
        hold_sql: Option<String>,
        op: F,
    ) -> Result<(), String>
    where
        F: FnOnce(tokio_postgres::Client) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let conn_url = handle.connection_url(&base_url).unwrap();
        let c1_tx = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
        let c1_gate = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
        let gate = pgsim_testdb::TestDb::connect_url(&base_url).await.unwrap();

        gate.batch_execute(&format!(
            "BEGIN; SELECT id FROM {} WHERE id = 1 FOR UPDATE;",
            self.gate_table
        ))
        .await
        .unwrap();

        let hold_query = hold_sql.unwrap_or_else(|| {
            format!(
                "BEGIN; SELECT id FROM {} WHERE id = 1; \
                 UPDATE {} SET v = 1 WHERE id = 1;",
                self.gate_table, self.gate_table
            )
        });
        let hold = tokio::spawn(async move {
            c1_gate.simple_query(&hold_query).await.unwrap();
            c1_gate
        });

        wait_for_pg_lock_wait(&base_url, handle.application_name()).await;
        self.started.notify_one();

        let tx_task = tokio::spawn(op(c1_tx));

        wait_for_queued_workers(&handle, &[ids::WorkerId(1), ids::WorkerId(2)]).await;
        gate.batch_execute("COMMIT;").await.unwrap();
        drop(gate);

        let res = tx_task.await.unwrap();
        let c1_gate = hold.await.unwrap();
        let _ = c1_gate.simple_query("COMMIT;").await;
        let _ = handle.done().await;

        res
    }
}
