//! Integration tests for `AttributionMode::DynamicSession`, `AttributionMode::AutoAssign`, and
//! `pgsim-control` pass-through immunity against real PostgreSQL.

use std::sync::Arc;

use pgsim::{
    AttributionMode, AutoAssignConfig, DisconnectPolicy, UpstreamEndpoint,
    core::{coordinator, fault, observer, policy, trace},
    prelude::*,
};
use pgsim_proxy::{config as proxy_config, runtime};
use tokio::sync::Mutex;

const POOL_SETUP_SQL: &str =
    "CREATE TABLE IF NOT EXISTS attr_accounts (id int PRIMARY KEY, balance int NOT NULL);";
const POOL_RESET_SQL: &str = "\
    TRUNCATE TABLE attr_accounts; \
    INSERT INTO attr_accounts (id, balance) VALUES (1, 0);";

/// Minimal pooled connection wrapper simulating an HTTP app pool sharing physical TCP connections.
#[derive(Clone)]
struct SimplePool {
    url: String,
    conns: Arc<Mutex<Vec<tokio_postgres::Client>>>,
}

impl SimplePool {
    fn new(url: String) -> Self {
        Self {
            url,
            conns: Arc::new(Mutex::new(Vec::new())),
        }
    }

    async fn acquire(&self) -> tokio_postgres::Client {
        if let Some(client) = self.conns.lock().await.pop() {
            return client;
        }

        pgsim_testdb::TestDb::connect_url(&self.url).await.unwrap()
    }

    async fn release(&self, client: tokio_postgres::Client) {
        self.conns.lock().await.push(client);
    }
}

#[tokio::test]
async fn dynamic_session_catches_lost_update_on_shared_pool_and_reuses_single_backend_pid() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let pids = Arc::new(Mutex::new(Vec::<i32>::new()));

        // (a) Catch a lost update deterministically under explore() using a shared pool whose
        // connections carry no startup `application_name=pgsim:<id>`.
        let buggy = Scenario::connect(&base_url)
            .unwrap()
            .seed(Seed(202))
            .attribution(AttributionMode::DynamicSession)
            .setup_sql(POOL_SETUP_SQL)
            .reset_sql(POOL_RESET_SQL)
            .workers(nz!(2), |worker| async move {
                let pool_url = UpstreamEndpoint::parse(worker.url())
                    .unwrap()
                    .with_application_name("my-app-pool")
                    .to_string();
                let client = pgsim_testdb::TestDb::connect_url(&pool_url).await.unwrap();

                client.simple_query("BEGIN").await.unwrap();
                client.simple_query(&worker.bind_tx_sql()).await.unwrap();
                let bal: i32 = client
                    .query_one("SELECT balance FROM attr_accounts WHERE id = 1", &[])
                    .await
                    .unwrap()
                    .get(0);
                client
                    .execute(
                        "UPDATE attr_accounts SET balance = $1 WHERE id = 1",
                        &[&(bal + 10)],
                    )
                    .await
                    .unwrap();
                client.simple_query("COMMIT").await.unwrap();

                Ok(())
            })
            .explore()
            .max_dpor_runs(nz!(16))
            .check(|ctx| async move {
                let bal: i64 = ctx
                    .query_scalar("SELECT balance::bigint FROM attr_accounts WHERE id = 1")
                    .await?;
                ctx.ensure_eq(bal, 20, "lost update through dynamic session pool")
            })
            .await
            .unwrap();
        buggy.assert_failed();

        // (b) Verify a single physical TCP connection (`pg_backend_pid()`) cleanly serves worker 1,
        // unbinds automatically after COMMIT, and then serves worker 2.
        let pool_holder: Arc<Mutex<Option<SimplePool>>> = Arc::new(Mutex::new(None));
        let single_conn = Scenario::connect(&base_url)
            .unwrap()
            .seed(Seed(203))
            .attribution(AttributionMode::DynamicSession)
            .setup_sql(POOL_SETUP_SQL)
            .reset_sql(POOL_RESET_SQL)
            .workers(nz!(2), {
                let pool_holder = Arc::clone(&pool_holder);
                let pids = Arc::clone(&pids);
                move |worker| {
                    let pool_holder = Arc::clone(&pool_holder);
                    let pids = Arc::clone(&pids);
                    async move {
                        let pool = {
                            let mut guard = pool_holder.lock().await;
                            let url = UpstreamEndpoint::parse(worker.url())
                                .unwrap()
                                .with_application_name("shared-pool")
                                .to_string();
                            guard.get_or_insert_with(|| SimplePool::new(url)).clone()
                        };

                        let client = pool.acquire().await;
                        client.simple_query("BEGIN").await.unwrap();
                        client.simple_query(&worker.bind_tx_sql()).await.unwrap();
                        let pid: i32 = client
                            .query_one("SELECT pg_backend_pid()", &[])
                            .await
                            .unwrap()
                            .get(0);
                        client
                            .execute(
                                "UPDATE attr_accounts SET balance = balance + 10 WHERE id = 1",
                                &[],
                            )
                            .await
                            .unwrap();
                        client.simple_query("COMMIT").await.unwrap();

                        // Post-COMMIT on the same physical connection must be unbound and succeed.
                        let app: String = client
                            .query_one("SHOW application_name", &[])
                            .await
                            .unwrap()
                            .get(0);
                        assert_eq!(app, "shared-pool");
                        pids.lock().await.push(pid);
                        pool.release(client).await;

                        Ok(())
                    }
                }
            })
            .run()
            .await
            .unwrap();
        let observed_pids = pids.lock().await.clone();
        assert_eq!(observed_pids.len(), 2);
        let w1_steps = single_conn
            .broker
            .trace
            .events()
            .iter()
            .filter(
                |e| matches!(e, trace::TraceEvent::Step { worker, .. } if *worker == WorkerId(1)),
            )
            .count();
        let w2_steps = single_conn
            .broker
            .trace
            .events()
            .iter()
            .filter(
                |e| matches!(e, trace::TraceEvent::Step { worker, .. } if *worker == WorkerId(2)),
            )
            .count();
        assert!(w1_steps >= 1, "expected worker 1 steps in trace");
        assert!(w2_steps >= 1, "expected worker 2 steps in trace");

        // Explicit sequential reuse of the exact same physical connection.
        let upstream = UpstreamEndpoint::parse(&base_url).unwrap();
        let mut proxy_cfg =
            proxy_config::ProxyConfig::new("127.0.0.1:0".parse().unwrap(), upstream);
        proxy_cfg.attribution = AttributionMode::DynamicSession;
        let opts = runtime::RuntimeOptions::new(Seed(204), policy::ExplorationMode::Pct);
        let coord = coordinator::Coordinator::with_observer(
            policy::round_robin::RoundRobin::new(),
            observer::Noop,
        );
        let rt = runtime::ProxyRuntime::start(proxy_cfg, opts, coord, fault::NoFaults)
            .await
            .unwrap();
        let pool_url = UpstreamEndpoint::parse(&base_url)
            .unwrap()
            .rewrite_endpoint_with_app_name(rt.proxy_addr(), "one-conn-pool")
            .to_string();
        let shared = pgsim_testdb::TestDb::connect_url(&pool_url).await.unwrap();

        let pid_a: i32 = shared
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        shared.simple_query("BEGIN").await.unwrap();
        shared
            .simple_query("SELECT set_config('application_name', 'pgsim:1', true)")
            .await
            .unwrap();
        shared.simple_query("SELECT 1").await.unwrap();
        shared.simple_query("COMMIT").await.unwrap();

        shared.simple_query("BEGIN").await.unwrap();
        shared
            .simple_query("SELECT set_config('application_name', 'pgsim:2', true)")
            .await
            .unwrap();
        shared.simple_query("SELECT 2").await.unwrap();
        shared.simple_query("COMMIT").await.unwrap();
        let pid_b: i32 = shared
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(pid_a, pid_b, "both workers reused the same backend PID");
        drop(shared);

        let outcome = rt.shutdown().await.unwrap();
        let workers = outcome.trace.workers();
        assert!(workers.contains(&WorkerId(1)));
        assert!(workers.contains(&WorkerId(2)));
        let w1_count = outcome
            .trace
            .events()
            .iter()
            .filter(
                |e| matches!(e, trace::TraceEvent::Step { worker, .. } if *worker == WorkerId(1)),
            )
            .count();
        let w2_count = outcome
            .trace
            .events()
            .iter()
            .filter(
                |e| matches!(e, trace::TraceEvent::Step { worker, .. } if *worker == WorkerId(2)),
            )
            .count();
        assert!(w1_count >= 1 && w2_count >= 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn auto_assign_mints_distinct_workers_and_marks_done_on_disconnect() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let upstream = UpstreamEndpoint::parse(&base_url).unwrap();
        let mut proxy_cfg =
            proxy_config::ProxyConfig::new("127.0.0.1:0".parse().unwrap(), upstream);
        proxy_cfg.attribution = AttributionMode::AutoAssign(AutoAssignConfig::new(
            WorkerId(1),
            DisconnectPolicy::MarkDone,
        ));
        let opts = runtime::RuntimeOptions::new(Seed(301), policy::ExplorationMode::Pct);
        let coord = coordinator::Coordinator::with_observer(
            policy::round_robin::RoundRobin::new(),
            observer::Noop,
        );
        let rt = runtime::ProxyRuntime::start(proxy_cfg, opts, coord, fault::NoFaults)
            .await
            .unwrap();
        let handle = rt.handle().clone();

        // Connect two unmodified clients with NO application_name and NO RPC registration.
        let bare_url = UpstreamEndpoint::parse(&base_url)
            .unwrap()
            .rewrite_endpoint(rt.proxy_addr())
            .to_string();
        let c1 = pgsim_testdb::TestDb::connect_url(&bare_url).await.unwrap();
        let c2 = pgsim_testdb::TestDb::connect_url(&bare_url).await.unwrap();

        let (r1, r2) = tokio::join!(c1.simple_query("SELECT 1"), c2.simple_query("SELECT 2"));
        r1.unwrap();
        r2.unwrap();

        drop(c1);
        drop(c2);

        // Wait until both auto-assigned workers transition to Done under MarkDone policy.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let status = handle.status().await.unwrap();
            let w1_done = status.workers.get(&WorkerId(1)) == Some(&coordinator::WorkerState::Done);
            let w2_done = status.workers.get(&WorkerId(2)) == Some(&coordinator::WorkerState::Done);
            if w1_done && w2_done {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "auto-assigned workers did not transition to Done; status={status:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        let outcome = rt.shutdown().await.unwrap();
        assert_eq!(outcome.trace.workers(), &[WorkerId(1), WorkerId(2)]);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pgsim_control_passes_through_unmanaged_in_all_attribution_modes() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();

        for mode in [
            AttributionMode::DynamicSession,
            AttributionMode::AutoAssign(AutoAssignConfig::default()),
        ] {
            let upstream = UpstreamEndpoint::parse(&base_url).unwrap();
            let mut proxy_cfg =
                proxy_config::ProxyConfig::new("127.0.0.1:0".parse().unwrap(), upstream);
            proxy_cfg.attribution = mode;
            let opts = runtime::RuntimeOptions::new(Seed(401), policy::ExplorationMode::Pct);
            let coord = coordinator::Coordinator::with_observer(
                policy::round_robin::RoundRobin::new(),
                observer::Noop,
            );
            let rt = runtime::ProxyRuntime::start(proxy_cfg, opts, coord, fault::NoFaults)
                .await
                .unwrap();
            let handle = rt.handle().clone();

            let control_url = UpstreamEndpoint::parse(&base_url)
                .unwrap()
                .rewrite_endpoint_with_app_name(
                    rt.proxy_addr(),
                    proxy_config::CONTROL_APPLICATION_NAME,
                )
                .to_string();
            let control = pgsim_testdb::TestDb::connect_url(&control_url)
                .await
                .unwrap();
            let val: i32 = control
                .query_one("SELECT 42", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(val, 42);

            let status = handle.status().await.unwrap();
            assert!(
                status.workers.is_empty(),
                "pgsim-control must never register or auto-assign a worker in mode {mode:?}; status={status:?}"
            );

            drop(control);
            let outcome = rt.shutdown().await.unwrap();
            assert!(
                outcome.trace.workers().is_empty(),
                "pgsim-control must not appear in trace workers in mode {mode:?}"
            );
        }
    })
    .await
    .unwrap();
}
