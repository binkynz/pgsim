//! End-to-end `SimBuilder` tests against a real ephemeral PostgreSQL instance.

use pgsim::{
    core::{
        fault, ids,
        policy::{self, round_robin},
    },
    error, sim,
    wire::sqlstate,
};

#[tokio::test]
async fn sim_builder_runs_two_workers_with_reset_sql() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .policy(ids::Seed(123), round_robin::RoundRobin::new())
            .reset_sql(
                "DROP TABLE IF EXISTS sdk_events; \
                 CREATE TABLE sdk_events (worker_id int PRIMARY KEY, note text);",
            )
            .worker(ids::WorkerId(1), {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                    client
                        .execute("INSERT INTO sdk_events VALUES (1, 'ok')", &[])
                        .await
                        .unwrap();
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .worker(ids::WorkerId(2), {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                    client
                        .execute("INSERT INTO sdk_events VALUES (2, 'ok')", &[])
                        .await
                        .unwrap();
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert!(outcome.doctor.is_healthy());
        assert_eq!(outcome.worker_results.len(), 2);
        assert_eq!(
            outcome.worker_results.get(&ids::WorkerId(1)),
            Some(&sim::WorkerResult::Ok)
        );
        assert_eq!(
            outcome.worker_results.get(&ids::WorkerId(2)),
            Some(&sim::WorkerResult::Ok)
        );
        assert!(outcome.broker.final_step.get() >= 2);
        assert!(!outcome.broker.observed_sites.is_empty());

        let verify = db.connect().await.unwrap();
        let count: i64 = verify
            .query_one("SELECT count(*) FROM sdk_events", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sim_builder_supports_fault_injection() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();

        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::DeadlockDetected,
            },
            fault::FaultPolicy::strict(),
        );

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .fault_injector(plan)
            .reset_sql("CREATE TABLE sdk_faults (id int PRIMARY KEY);")
            .worker(ids::WorkerId(1), {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                    let err = client
                        .simple_query("INSERT INTO sdk_faults VALUES (1)")
                        .await
                        .unwrap_err();
                    assert_eq!(
                        err.code().map(|c| c.code()),
                        Some(sqlstate::SqlState::DEADLOCK_DETECTED.as_str())
                    );

                    // Retry succeeds cleanly.
                    client
                        .simple_query("INSERT INTO sdk_faults VALUES (1)")
                        .await
                        .unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert_eq!(outcome.broker.faults_fired.len(), 1);
        assert_eq!(
            outcome.broker.faults_fired[0].kind,
            fault::FaultKind::DeadlockDetected
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sim_builder_seed_runs_with_matching_pct_seed() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let target_seed = ids::Seed(42);

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .seed(target_seed)
            .worker(ids::WorkerId(1), {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                    let _ = client.simple_query("SELECT 1").await.unwrap();
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert_eq!(outcome.broker.trace.seed(), target_seed);
        assert_eq!(outcome.broker.trace.mode(), policy::ExplorationMode::Pct);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sim_builder_reports_actual_panicking_worker_id() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let panicking = ids::WorkerId(42);

        let err = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .worker(
                ids::WorkerId(7),
                |_worker| async move { Ok::<_, String>(()) },
            )
            .worker(panicking, |_worker| async move {
                panic!("boom from worker 42");
                #[allow(unreachable_code)]
                Ok::<_, String>(())
            })
            .run()
            .await
            .unwrap_err();

        match err {
            error::SimError::WorkerPanicked { worker, detail } => {
                assert_eq!(worker, panicking);
                assert!(
                    detail.contains("boom from worker 42"),
                    "unexpected detail: {detail}"
                );
            }
            other => panic!("expected WorkerPanicked, got {other:?}"),
        }
    })
    .await
    .unwrap();
}
