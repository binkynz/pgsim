//! Multi-driver integration tests verifying `sqlx` works end-to-end through `pgsim`.

use std::str::FromStr;

use pgsim::{
    core::{fault, ids, observer},
    explore, scenario, sim, sweep, trace_io,
    wire::{backend, sqlstate},
};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};

use super::wait_helpers;

async fn connect_sqlx_pool_with_cache(
    conn_url: &str,
    max_connections: u32,
    statement_cache_capacity: usize,
) -> PgPool {
    let options = PgConnectOptions::from_str(conn_url)
        .unwrap()
        .statement_cache_capacity(statement_cache_capacity);

    PgPoolOptions::new()
        .max_connections(max_connections)
        .test_before_acquire(false)
        .connect_with(options)
        .await
        .unwrap()
}

async fn connect_sqlx_pool(conn_url: &str, max_connections: u32) -> PgPool {
    connect_sqlx_pool_with_cache(conn_url, max_connections, 0).await
}

#[tokio::test]
async fn sqlx_parameterized_query_retries_injected_serialization_failure() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::SerializationFailure,
            },
            fault::FaultPolicy::permissive(),
        );

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .seed(ids::Seed(11))
            .fault_injector(plan)
            .reset_sql(
                "DROP TABLE IF EXISTS sqlx_retry; \
                 CREATE TABLE sqlx_retry (id int PRIMARY KEY, val int NOT NULL);",
            )
            .worker(w1, {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let pool = connect_sqlx_pool(&conn_url, 2).await;

                    let err = sqlx::query("INSERT INTO sqlx_retry (id, val) VALUES ($1, $2)")
                        .bind(1_i32)
                        .bind(42_i32)
                        .execute(&pool)
                        .await
                        .unwrap_err();
                    let db_err = err.as_database_error().expect("expected database error");
                    assert_eq!(
                        db_err.code().as_deref(),
                        Some(sqlstate::SqlState::SERIALIZATION_FAILURE.as_str())
                    );

                    let inserted = sqlx::query("INSERT INTO sqlx_retry (id, val) VALUES ($1, $2)")
                        .bind(1_i32)
                        .bind(42_i32)
                        .execute(&pool)
                        .await
                        .unwrap();
                    assert_eq!(inserted.rows_affected(), 1);

                    let got: i32 = sqlx::query_scalar("SELECT val FROM sqlx_retry WHERE id = $1")
                        .bind(1_i32)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                    assert_eq!(got, 42);

                    pool.close().await;
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert_eq!(outcome.broker.faults_fired.len(), 1);
        assert_eq!(
            outcome.broker.faults_fired[0].kind,
            fault::FaultKind::SerializationFailure
        );
        assert!(
            outcome
                .broker
                .coverage
                .contains(&observer::CoverageFeature::SqlError {
                    sqlstate: sqlstate::SqlState::SERIALIZATION_FAILURE,
                })
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sqlx_ambiguous_commit_rst_recovers_pool_and_persists_row() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(3),
                kind: fault::FaultKind::AmbiguousCommit,
            },
            fault::FaultPolicy::strict(),
        );

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .seed(ids::Seed(19))
            .fault_injector(plan)
            .reset_sql(
                "DROP TABLE IF EXISTS sqlx_commits; \
                 CREATE TABLE sqlx_commits (id int PRIMARY KEY, note text NOT NULL);",
            )
            .worker(w1, {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let pool = connect_sqlx_pool(&conn_url, 2).await;

                    // Site 0: BEGIN (ExecutableQuery)
                    let mut tx = pool.begin().await.unwrap();
                    // Site 1: INSERT (ExecutableQuery)
                    sqlx::query("INSERT INTO sqlx_commits (id, note) VALUES ($1, $2)")
                        .bind(1_i32)
                        .bind("persisted")
                        .execute(&mut *tx)
                        .await
                        .unwrap();
                    // Site 2: COMMIT (ExecutableQuery), Site 3: COMMIT CommandComplete (CommitBoundary)
                    let commit_err = tx.commit().await.unwrap_err();
                    assert!(
                        commit_err.as_database_error().is_none(),
                        "expected RST/IO error on ambiguous commit, got {commit_err:?}"
                    );

                    // Pool must recover and read the row committed before the RST.
                    let note: String =
                        sqlx::query_scalar("SELECT note FROM sqlx_commits WHERE id = $1")
                            .bind(1_i32)
                            .fetch_one(&pool)
                            .await
                            .unwrap();
                    assert_eq!(note, "persisted");

                    pool.close().await;
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert_eq!(outcome.broker.faults_fired.len(), 1);
        assert_eq!(
            outcome.broker.faults_fired[0].kind,
            fault::FaultKind::AmbiguousCommit
        );

        let verify = db.connect().await.unwrap();
        let count: i64 = verify
            .query_one("SELECT count(*) FROM sqlx_commits WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sqlx_wire_coverage_captures_buckets_sqlstates_and_tx_transitions() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .seed(ids::Seed(23))
            .reset_sql(
                "DROP TABLE IF EXISTS sqlx_cov; \
                 CREATE TABLE sqlx_cov (id int PRIMARY KEY, v int NOT NULL);",
            )
            .worker(w1, {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let pool = connect_sqlx_pool(&conn_url, 1).await;

                    // SELECT Zero
                    let missing: Option<i32> =
                        sqlx::query_scalar("SELECT v FROM sqlx_cov WHERE id = $1")
                            .bind(999_i32)
                            .fetch_optional(&pool)
                            .await
                            .unwrap();
                    assert!(missing.is_none());

                    // INSERT One
                    sqlx::query("INSERT INTO sqlx_cov (id, v) VALUES ($1, $2)")
                        .bind(1_i32)
                        .bind(10_i32)
                        .execute(&pool)
                        .await
                        .unwrap();

                    // SELECT One
                    let present: i32 = sqlx::query_scalar("SELECT v FROM sqlx_cov WHERE id = $1")
                        .bind(1_i32)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                    assert_eq!(present, 10);

                    // Idle -> InTransaction -> Failed (real PG 23505) -> Idle
                    let mut bad_tx = pool.begin().await.unwrap();
                    let dup_err = sqlx::query("INSERT INTO sqlx_cov (id, v) VALUES ($1, $2)")
                        .bind(1_i32)
                        .bind(20_i32)
                        .execute(&mut *bad_tx)
                        .await
                        .unwrap_err();
                    assert_eq!(
                        dup_err
                            .as_database_error()
                            .and_then(|e| e.code())
                            .as_deref(),
                        Some("23505")
                    );
                    bad_tx.rollback().await.unwrap();

                    // Idle -> InTransaction -> UPDATE One -> Idle
                    let mut good_tx = pool.begin().await.unwrap();
                    sqlx::query("UPDATE sqlx_cov SET v = $1 WHERE id = $2")
                        .bind(99_i32)
                        .bind(1_i32)
                        .execute(&mut *good_tx)
                        .await
                        .unwrap();
                    good_tx.commit().await.unwrap();

                    pool.close().await;
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        let cov = &outcome.broker.coverage;
        let expected = [
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Select(observer::RowCountBucket::Zero),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Select(observer::RowCountBucket::One),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Insert(observer::RowCountBucket::One),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Update(observer::RowCountBucket::One),
            },
            observer::CoverageFeature::SqlError {
                sqlstate: "23505".parse::<sqlstate::SqlState>().unwrap(),
            },
            observer::CoverageFeature::TxTransition(observer::TxStatusTransition {
                from: backend::TransactionStatus::Idle,
                to: backend::TransactionStatus::InTransaction,
            }),
            observer::CoverageFeature::TxTransition(observer::TxStatusTransition {
                from: backend::TransactionStatus::InTransaction,
                to: backend::TransactionStatus::Failed,
            }),
            observer::CoverageFeature::TxTransition(observer::TxStatusTransition {
                from: backend::TransactionStatus::Failed,
                to: backend::TransactionStatus::Idle,
            }),
            observer::CoverageFeature::TxTransition(observer::TxStatusTransition {
                from: backend::TransactionStatus::InTransaction,
                to: backend::TransactionStatus::Idle,
            }),
        ];

        for feature in &expected {
            assert!(
                cov.contains(feature),
                "missing expected feature {feature:?} in coverage {cov:?}"
            );
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sqlx_savepoint_fault_and_pool_close_do_not_deadlock_sibling() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);

        for iter in 0..5_u64 {
            // Site 0: BEGIN; Site 1: SAVEPOINT _sqlx_savepoint_1 (injected 57014).
            let plan = fault::FaultPlan::single(
                fault::ScheduledFault {
                    worker: w1,
                    site_index: ids::SiteIndex(1),
                    kind: fault::FaultKind::StatementTimeout,
                },
                fault::FaultPolicy::permissive(),
            );
            let overlap = std::sync::Arc::new(tokio::sync::Barrier::new(2));
            let w1_overlap = std::sync::Arc::clone(&overlap);
            let w2_overlap = std::sync::Arc::clone(&overlap);

            let run_future = sim::SimBuilder::try_new(&base_url)
                .unwrap()
                .seed(ids::Seed(40 + iter))
                .fault_injector(plan)
                .worker(w1, {
                    let url = base_url.clone();
                    move |worker| async move {
                        let conn_url = worker.connection_url(&url).unwrap();
                        let pool = connect_sqlx_pool(&conn_url, 1).await;

                        let mut outer = pool.begin().await.unwrap();
                        let err = sqlx::Connection::begin(&mut *outer).await.unwrap_err();
                        assert_eq!(
                            err.as_database_error().and_then(|e| e.code()).as_deref(),
                            Some(sqlstate::SqlState::QUERY_CANCELED.as_str()),
                            "expected injected 57014 on nested savepoint, got {err:?}"
                        );

                        // Synchronize with w2 so sibling contention overlaps w1's teardown.
                        w1_overlap.wait().await;

                        // Dropping outer inside an aborted transaction + pool.close() pipelines
                        // ROLLBACK TO SAVEPOINT / ROLLBACK / Terminate and closes the TCP socket.
                        drop(outer);
                        pool.close().await;
                        worker.done().await.unwrap();

                        Ok::<_, String>(())
                    }
                })
                .worker(w2, {
                    let url = base_url.clone();
                    move |worker| async move {
                        let conn_url = worker.connection_url(&url).unwrap();
                        let pool = connect_sqlx_pool(&conn_url, 1).await;

                        w2_overlap.wait().await;

                        let val: i32 = sqlx::query_scalar("SELECT 1")
                            .fetch_one(&pool)
                            .await
                            .unwrap();
                        assert_eq!(val, 1);

                        pool.close().await;
                        worker.done().await.unwrap();

                        Ok::<_, String>(())
                    }
                })
                .run();

            let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), run_future)
                .await
                .expect("savepoint fault + pool close deadlocked or stalled shutdown")
                .unwrap();
            assert_eq!(outcome.broker.faults_fired.len(), 1);
        }

        let verify = db.connect().await.unwrap();
        let lingering: i64 = verify
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND application_name LIKE 'pgsim:%'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(lingering, 0, "expected no lingering pgsim backends");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sqlx_statement_cache_on_reuses_prepared_statements_and_recovers_from_faults() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let plan = fault::FaultPlan::new(
            vec![
                fault::ScheduledFault {
                    worker: w1,
                    site_index: ids::SiteIndex(2),
                    kind: fault::FaultKind::DeadlockDetected,
                },
                fault::ScheduledFault {
                    worker: w1,
                    site_index: ids::SiteIndex(9),
                    kind: fault::FaultKind::AmbiguousCommit,
                },
            ],
            fault::FaultPolicy::strict(),
        );

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .seed(ids::Seed(53))
            .fault_injector(plan)
            .reset_sql(
                "DROP TABLE IF EXISTS sqlx_cached; \
                 CREATE TABLE sqlx_cached (id int PRIMARY KEY, val int NOT NULL);",
            )
            .worker(w1, {
                let url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&url).unwrap();
                    let pool = connect_sqlx_pool_with_cache(&conn_url, 2, 16).await;

                    // First INSERT warms PreparedCatalog and statement cache (sites 0: ExecutableQuery, 1: AutocommitDml).
                    sqlx::query("INSERT INTO sqlx_cached (id, val) VALUES ($1, $2)")
                        .bind(1_i32)
                        .bind(10_i32)
                        .execute(&pool)
                        .await
                        .unwrap();

                    // Second cached INSERT hits injected 40P01 (site 2: ExecutableQuery).
                    let err = sqlx::query("INSERT INTO sqlx_cached (id, val) VALUES ($1, $2)")
                        .bind(2_i32)
                        .bind(20_i32)
                        .execute(&pool)
                        .await
                        .unwrap_err();
                    assert_eq!(
                        err.as_database_error().and_then(|e| e.code()).as_deref(),
                        Some(sqlstate::SqlState::DEADLOCK_DETECTED.as_str())
                    );

                    // Repeated cached SELECT and UPDATE inside explicit tx ending in RST.
                    // Sites: BEGIN (3), SELECT (4, 5), UPDATE (6, 7),
                    // COMMIT (8: ExecutableQuery, 9: CommitBoundary AmbiguousCommit).
                    let mut tx = pool.begin().await.unwrap();
                    for expected in [10_i32, 10_i32] {
                        let v: i32 = sqlx::query_scalar("SELECT val FROM sqlx_cached WHERE id = $1")
                            .bind(1_i32)
                            .fetch_one(&mut *tx)
                            .await
                            .unwrap();
                        assert_eq!(v, expected);
                    }
                    for next_val in [11_i32, 12_i32] {
                        sqlx::query("UPDATE sqlx_cached SET val = $1 WHERE id = $2")
                            .bind(next_val)
                            .bind(1_i32)
                            .execute(&mut *tx)
                            .await
                            .unwrap();
                    }
                    let commit_err = tx.commit().await.unwrap_err();
                    assert!(
                        commit_err.as_database_error().is_none(),
                        "expected RST/IO error on ambiguous commit, got {commit_err:?}"
                    );

                    // AmbiguousCommit RST fires post-CommandComplete, so the UPDATE persisted.
                    let persisted: i32 = sqlx::query_scalar("SELECT val FROM sqlx_cached WHERE id = $1")
                        .bind(1_i32)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                    assert_eq!(persisted, 12);

                    // Pool opens fresh connection, re-prepares cached query, and succeeds.
                    for id in [1_i32, 2_i32] {
                        sqlx::query("INSERT INTO sqlx_cached (id, val) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val")
                            .bind(id)
                            .bind(id * 100)
                            .execute(&pool)
                            .await
                            .unwrap();
                    }
                    let sum: i64 = sqlx::query_scalar("SELECT coalesce(sum(val), 0)::bigint FROM sqlx_cached")
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                    assert_eq!(sum, 300);

                    pool.close().await;
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert_eq!(outcome.broker.faults_fired.len(), 2);
        assert_eq!(
            outcome.broker.faults_fired[0].kind,
            fault::FaultKind::DeadlockDetected
        );
        assert_eq!(
            outcome.broker.faults_fired[1].kind,
            fault::FaultKind::AmbiguousCommit
        );
        assert!(
            outcome
                .broker
                .coverage
                .contains(&observer::CoverageFeature::SqlError {
                    sqlstate: sqlstate::SqlState::DEADLOCK_DETECTED,
                })
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sqlx_scenario_api_setup_sweep_shrink_explore_and_replay() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let trace_guard = wait_helpers::TempTraceGuard::unique("pgsim-sqlx-scenario");
        let trace_path = trace_guard.path().to_path_buf();

        let sc = scenario::Scenario::connect(&base_url)
            .unwrap()
            .seed(81_u64)
            .fault_policy(fault::FaultPolicy::permissive())
            .setup_sql(
                "CREATE TABLE IF NOT EXISTS sqlx_sc_items (id int PRIMARY KEY, v int NOT NULL);",
            )
            .reset_sql("TRUNCATE TABLE sqlx_sc_items;")
            .worker_at(1_u32, {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let pool = connect_sqlx_pool(&conn_url, 1).await;
                        let res = sqlx::query("INSERT INTO sqlx_sc_items (id, v) VALUES ($1, $2)")
                            .bind(1_i32)
                            .bind(10_i32)
                            .execute(&pool)
                            .await;
                        pool.close().await;
                        worker.done().await?;

                        res.map(|_| ()).map_err(|e| {
                            let code = e
                                .as_database_error()
                                .and_then(|d| d.code())
                                .map(|c| c.into_owned());
                            match code {
                                Some(code) => {
                                    pgsim::error::WorkerError::from(format!("[{code}] {e}"))
                                }
                                None => pgsim::error::WorkerError::from(e.to_string()),
                            }
                        })
                    }
                }
            })
            .unwrap()
            .worker_at(2_u32, {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let pool = connect_sqlx_pool(&conn_url, 1).await;
                        let res = sqlx::query("INSERT INTO sqlx_sc_items (id, v) VALUES ($1, $2)")
                            .bind(2_i32)
                            .bind(20_i32)
                            .execute(&pool)
                            .await;
                        pool.close().await;
                        worker.done().await?;

                        res.map(|_| ()).map_err(|e| {
                            let code = e
                                .as_database_error()
                                .and_then(|d| d.code())
                                .map(|c| c.into_owned());
                            match code {
                                Some(code) => {
                                    pgsim::error::WorkerError::from(format!("[{code}] {e}"))
                                }
                                None => pgsim::error::WorkerError::from(e.to_string()),
                            }
                        })
                    }
                }
            })
            .unwrap();

        // 1. Explore passes cleanly with both workers inserting disjoint rows.
        let explored = sc
            .explore()
            .max_dpor_runs(std::num::NonZeroUsize::new(8).unwrap())
            .check(|ctx| async move {
                let pool = connect_sqlx_pool(&ctx.upstream_url(), 1).await;
                let count: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlx_sc_items")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                pool.close().await;

                ctx.ensure_eq(count, 2, "both disjoint sqlx inserts must persist")
            })
            .await
            .unwrap();
        assert!(
            matches!(explored, explore::ExploreOutcome::AllPassed { .. }),
            "expected AllPassed from sqlx Scenario::explore, got {explored:?}"
        );

        // 2. Sweep catches injected SerializationFailure, auto-shrinks, saves trace, and replays.
        let swept = sc
            .sweep()
            .faults(fault::FaultKind::SerializationFailure)
            .auto_shrink()
            .save_trace(&trace_path)
            .allow_worker_errors()
            .check(|ctx| async move {
                if ctx.outcome().all_workers_ok() {
                    return Ok(());
                }

                let expected_sqlstate = sqlstate::SqlState::SERIALIZATION_FAILURE.as_str();
                let saw_fault = ctx
                    .outcome()
                    .broker
                    .faults_fired
                    .iter()
                    .any(|f| f.kind == fault::FaultKind::SerializationFailure);
                let saw_40001 = ctx.outcome().worker_results.values().any(|res| match res {
                    sim::WorkerResult::Failed(err) => err.contains(expected_sqlstate),
                    _ => false,
                });

                assert!(
                    saw_fault && saw_40001,
                    "expected SerializationFailure fault and SQLSTATE {expected_sqlstate}, \
                     got faults={:?}, results={:?}",
                    ctx.outcome().broker.faults_fired,
                    ctx.outcome().worker_results
                );

                ctx.fail("sqlx worker hit injected 40001")
            })
            .await
            .unwrap();
        assert!(matches!(swept, sweep::SweepOutcome::FailureFound { .. }));
        let shrunk = swept.shrunk().expect("auto_shrink should produce outcome");
        assert!(shrunk.reproduced());
        assert!(trace_path.exists());

        let disk_trace = trace_io::load_trace(&trace_path).unwrap();

        let replayed = sc.replay(&disk_trace).allow_worker_errors().await.unwrap();
        assert!(!replayed.all_workers_ok());
        assert!(replayed.broker.deadlocks.is_empty());
        assert_eq!(replayed.broker.faults_fired.len(), 1);
        assert_eq!(
            replayed.broker.faults_fired[0].kind,
            fault::FaultKind::SerializationFailure
        );
    })
    .await
    .unwrap();
}
