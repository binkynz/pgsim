//! Real-PostgreSQL concurrency and fault archetype test suite.
//!
//! Exercises classic database anomalies and recovery bugs without wall-clock sleeps:
//! 1. Lost Update (`READ COMMITTED`, unlocked read-modify-write vs `SELECT ... FOR UPDATE`).
//! 2. Write Skew (`REPEATABLE READ` vs `SERIALIZABLE` with SQLSTATE `40001` retry).
//! 3. Statement Timeout (`57014`) transaction recovery (ignoring error hits `25P02` vs rollback+retry).
//! 4. Failover Read-Only (`25006`) write handling (failing vs rollback+retry).

use std::{future::Future, sync::Arc};

use pgsim::{
    core::{choice, fault, ids, policy},
    explore, sim, sweep,
    wire::sqlstate,
    worker,
};
use tokio::sync::Notify;
use tokio_postgres::SimpleQueryMessage;

use super::wait_helpers;

const MAX_RETRY_ATTEMPTS: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryPolicy {
    FailImmediately,
    RetryOnSqlState(&'static str),
}

impl RetryPolicy {
    const fn max_attempts(self) -> usize {
        match self {
            Self::FailImmediately => 1,
            Self::RetryOnSqlState(_) => MAX_RETRY_ATTEMPTS,
        }
    }

    fn should_retry(self, code: Option<&str>) -> bool {
        match self {
            Self::FailImmediately => false,
            Self::RetryOnSqlState(target) => code == Some(target),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeoutRecovery {
    IgnoreAndContinue,
    RollbackAndRetry,
}

struct DporFixture {
    seed: ids::Seed,
    gate_table: &'static str,
    setup_sql: &'static str,
    reset_sql: &'static str,
}

struct FaultSweepFixture {
    seed: ids::Seed,
    fault_kind: fault::FaultKind,
    setup_sql: &'static str,
    reset_sql: &'static str,
    verify_sql: &'static str,
    expected_rows: i64,
}

fn sqlstate_code(err: &tokio_postgres::Error) -> Option<&str> {
    err.code().map(tokio_postgres::error::SqlState::code)
}

fn first_i64_column(messages: &[SimpleQueryMessage]) -> i64 {
    messages
        .iter()
        .find_map(|msg| match msg {
            SimpleQueryMessage::Row(row) => row.get(0).and_then(|v| v.parse::<i64>().ok()),
            _ => None,
        })
        .expect("expected single-row integer query result")
}

fn check_workers_ok(outcome: &sim::SimOutcome) -> Option<String> {
    outcome
        .worker_results
        .iter()
        .find_map(|(worker, result)| match result {
            sim::WorkerResult::Ok => None,
            sim::WorkerResult::Failed(err) => Some(format!("{worker} failed: {err}")),
            _ => Some(format!("{worker} returned unexpected result: {result:?}")),
        })
}

async fn verify_worker_ok_and_i64(
    worker_err: Option<String>,
    db: &pgsim_testdb::TestDb,
    query_sql: &str,
    predicate: impl FnOnce(i64) -> Result<(), String>,
) -> sweep::InvariantStatus {
    if let Some(err) = worker_err {
        return sweep::InvariantStatus::Violated(err);
    }

    let value: i64 = db
        .connect()
        .await
        .unwrap()
        .query_one(query_sql, &[])
        .await
        .unwrap()
        .get(0);

    match predicate(value) {
        Ok(()) => sweep::InvariantStatus::Held,
        Err(reason) => sweep::InvariantStatus::Violated(reason),
    }
}

async fn open_gate_and_run_w1<F, Fut>(
    handle: worker::WorkerHandle,
    base_url: String,
    gate_table: &'static str,
    started: Arc<Notify>,
    op: F,
) -> Result<(), String>
where
    F: FnOnce(tokio_postgres::Client) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), String>> + Send + 'static,
{
    wait_helpers::DporGateFixture::new(gate_table, started)
        .run_w1(handle, base_url, None, op)
        .await
}

async fn run_dpor_int_check<FOp, FOpFut, FPred>(
    db: &pgsim_testdb::TestDb,
    fixture: DporFixture,
    verify_sql: &'static str,
    worker_op: FOp,
    predicate: FPred,
) -> explore::ExploreOutcome
where
    FOp: Fn(ids::WorkerId, tokio_postgres::Client) -> FOpFut + Clone + Send + Sync + 'static,
    FOpFut: Future<Output = Result<(), String>> + Send + 'static,
    FPred: Fn(i64) -> Result<(), String> + Clone + Send + Sync + 'static,
{
    let base_url = db.database_url().to_owned();
    let init = db.connect().await.unwrap();

    init.batch_execute(fixture.setup_sql).await.unwrap();
    drop(init);

    let explorer = explore::BoundedExhaustiveRunner::new(explore::BoundedExhaustiveConfig::new(
        choice::ChoiceBounds::new(0, std::num::NonZeroUsize::new(4).unwrap()),
        policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(16).unwrap())
            .with_max_steps(std::num::NonZeroUsize::new(64).unwrap()),
    ));
    let gate_table = fixture.gate_table;
    let reset_sql = fixture.reset_sql;
    let seed = fixture.seed;

    explorer
        .run_async(
            |plan| {
                let url = base_url.clone();
                let op_w1 = worker_op.clone();
                let op_w2 = worker_op.clone();
                async move {
                    let (tape, dpor_policy) = plan.into_parts();
                    let started = Arc::new(Notify::new());
                    let started_w2 = Arc::clone(&started);

                    sim::SimBuilder::try_new(&url)
                        .unwrap()
                        .policy(seed, dpor_policy)
                        .lock_observation(pgsim::LockObservationMode::WaitAndRelationLocks)
                        .choice_oracle(tape)
                        .reset_sql(reset_sql)
                        .worker(ids::WorkerId(1), {
                            let w_url = url.clone();
                            move |h| {
                                open_gate_and_run_w1(h, w_url, gate_table, started, move |c1| {
                                    op_w1(ids::WorkerId(1), c1)
                                })
                            }
                        })
                        .worker(ids::WorkerId(2), {
                            let w_url = url.clone();
                            move |h| async move {
                                let conn_url = h.connection_url(&w_url).unwrap();
                                let c2 =
                                    pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                                started_w2.notified().await;

                                let res = op_w2(ids::WorkerId(2), c2).await;
                                h.done()
                                    .await
                                    .map_err(|e| format!("worker 2 done RPC failed: {e}"))?;

                                res
                            }
                        })
                        .run_with_policy()
                        .await
                        .into_dpor_outcome()
                }
            },
            |outcome| {
                let worker_err = check_workers_ok(outcome);
                let predicate = predicate.clone();
                async move { verify_worker_ok_and_i64(worker_err, db, verify_sql, predicate).await }
            },
        )
        .await
        .unwrap()
}

async fn run_lost_update_dpor(
    db: &pgsim_testdb::TestDb,
    lock_clause: &'static str,
) -> explore::ExploreOutcome {
    let fixture = DporFixture {
        seed: ids::Seed(101),
        gate_table: "lu_gate",
        setup_sql: "CREATE TABLE IF NOT EXISTS lu_accounts (id int PRIMARY KEY, balance int NOT NULL); \
                    CREATE TABLE IF NOT EXISTS lu_gate (id int PRIMARY KEY, v int NOT NULL);",
        reset_sql: "TRUNCATE TABLE lu_accounts, lu_gate; \
                    INSERT INTO lu_accounts VALUES (1, 0); \
                    INSERT INTO lu_gate VALUES (1, 0);",
    };

    run_dpor_int_check(
        db,
        fixture,
        "SELECT balance::bigint FROM lu_accounts WHERE id = 1",
        move |_worker, client| async move {
            let rows = client
                .simple_query(&format!(
                    "BEGIN; SELECT balance FROM lu_accounts WHERE id = 1{lock_clause};"
                ))
                .await
                .map_err(|e| e.to_string())?;
            let next = first_i64_column(&rows) + 10;

            client
                .simple_query(&format!(
                    "UPDATE lu_accounts SET balance = {next} WHERE id = 1; COMMIT;"
                ))
                .await
                .map_err(|e| e.to_string())?;

            Ok(())
        },
        |balance| {
            if balance == 20 {
                Ok(())
            } else {
                Err(format!("lost update: expected balance 20, got {balance}"))
            }
        },
    )
    .await
}

async fn try_go_off_call(
    client: &tokio_postgres::Client,
    doctor_id: i32,
    isolation_sql: &'static str,
    retry_policy: RetryPolicy,
) -> Result<(), String> {
    for _ in 0..retry_policy.max_attempts() {
        let rows = match client
            .simple_query(&format!(
                "BEGIN ISOLATION LEVEL {isolation_sql}; \
                 SELECT count(*) FILTER (WHERE on_call) FROM ws_doctors;"
            ))
            .await
        {
            Ok(rows) => rows,
            Err(err) if retry_policy.should_retry(sqlstate_code(&err)) => {
                let _ = client.simple_query("ROLLBACK").await;
                continue;
            }
            Err(err) => return Err(err.to_string()),
        };

        if first_i64_column(&rows) < 2 {
            let _ = client.simple_query("ROLLBACK").await;
            return Ok(());
        }

        if let Err(err) = client
            .simple_query(&format!(
                "UPDATE ws_doctors SET on_call = false WHERE id = {doctor_id};"
            ))
            .await
        {
            let _ = client.simple_query("ROLLBACK").await;

            if retry_policy.should_retry(sqlstate_code(&err)) {
                continue;
            }

            return Err(err.to_string());
        }

        match client.simple_query("COMMIT;").await {
            Ok(_) => return Ok(()),
            Err(err) if retry_policy.should_retry(sqlstate_code(&err)) => {
                let _ = client.simple_query("ROLLBACK").await;
                continue;
            }
            Err(err) => return Err(err.to_string()),
        }
    }

    Err("exhausted 40001 retries".to_owned())
}

async fn run_write_skew_dpor(
    db: &pgsim_testdb::TestDb,
    isolation_sql: &'static str,
    retry_policy: RetryPolicy,
) -> explore::ExploreOutcome {
    let fixture = DporFixture {
        seed: ids::Seed(202),
        gate_table: "ws_gate",
        setup_sql: "CREATE TABLE IF NOT EXISTS ws_doctors (id int PRIMARY KEY, on_call boolean NOT NULL); \
                    CREATE TABLE IF NOT EXISTS ws_gate (id int PRIMARY KEY, v int NOT NULL);",
        reset_sql: "TRUNCATE TABLE ws_doctors, ws_gate; \
                    INSERT INTO ws_doctors VALUES (1, true), (2, true); \
                    INSERT INTO ws_gate VALUES (1, 0);",
    };

    run_dpor_int_check(
        db,
        fixture,
        "SELECT count(*) FILTER (WHERE on_call) FROM ws_doctors",
        move |worker, client| async move {
            let doctor_id = i32::try_from(worker.0).unwrap();

            try_go_off_call(&client, doctor_id, isolation_sql, retry_policy).await
        },
        |on_call| {
            if on_call >= 1 {
                Ok(())
            } else {
                Err(format!(
                    "write skew: expected at least 1 on-call doctor, got {on_call}"
                ))
            }
        },
    )
    .await
}

async fn run_sql_sequence_with_retry(
    client: &tokio_postgres::Client,
    statements: &[&str],
    retry_policy: RetryPolicy,
) -> Result<(), String> {
    for _ in 0..retry_policy.max_attempts() {
        let mut retry_needed = false;

        for sql in statements {
            if let Err(err) = client.simple_query(sql).await {
                let code = sqlstate_code(&err);
                let _ = client.simple_query("ROLLBACK").await;

                if retry_policy.should_retry(code) {
                    retry_needed = true;
                    break;
                }

                return Err(format!("sqlstate={}: {err}", code.unwrap_or("unknown")));
            }
        }

        if !retry_needed {
            return Ok(());
        }
    }

    let target = match retry_policy {
        RetryPolicy::RetryOnSqlState(code) => code,
        RetryPolicy::FailImmediately => "unknown",
    };

    Err(format!("exhausted {target} retries"))
}

async fn run_statement_timeout_worker(
    handle: worker::WorkerHandle,
    base_url: String,
    recovery: TimeoutRecovery,
) -> Result<(), String> {
    let conn_url = handle.connection_url(&base_url).unwrap();
    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

    let res = match recovery {
        TimeoutRecovery::IgnoreAndContinue => {
            let _ = client.simple_query("BEGIN").await;
            // Deliberate bug: ignore 57014 without ROLLBACK and issue the next statement.
            let _ = client
                .simple_query("INSERT INTO timeout_items (id, note) VALUES (1, 'first')")
                .await;

            let next = client
                .simple_query("INSERT INTO timeout_items (id, note) VALUES (2, 'second')")
                .await
                .map(|_| ())
                .map_err(|err| {
                    format!(
                        "sqlstate={}: {err}",
                        sqlstate_code(&err).unwrap_or("unknown")
                    )
                });

            let cleanup = if next.is_ok() { "COMMIT" } else { "ROLLBACK" };
            let _ = client.simple_query(cleanup).await;

            next
        }
        TimeoutRecovery::RollbackAndRetry => {
            run_sql_sequence_with_retry(
                &client,
                &[
                    "BEGIN",
                    "INSERT INTO timeout_items (id, note) VALUES (1, 'first')",
                    "INSERT INTO timeout_items (id, note) VALUES (2, 'second')",
                    "COMMIT",
                ],
                RetryPolicy::RetryOnSqlState(sqlstate::SqlState::QUERY_CANCELED.as_str()),
            )
            .await
        }
    };

    let _ = handle.done().await;

    res
}

async fn run_read_only_worker(
    handle: worker::WorkerHandle,
    base_url: String,
    retry_policy: RetryPolicy,
) -> Result<(), String> {
    let conn_url = handle.connection_url(&base_url).unwrap();
    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

    let res = run_sql_sequence_with_retry(
        &client,
        &[
            "BEGIN",
            "INSERT INTO failover_items (id, note) VALUES (1, 'write')",
            "COMMIT",
        ],
        retry_policy,
    )
    .await;

    let _ = handle.done().await;

    res
}

async fn run_fault_sweep_check<FWorker, FWorkerFut>(
    db: &pgsim_testdb::TestDb,
    fixture: &FaultSweepFixture,
    worker_fn: FWorker,
) -> sweep::SweepOutcome
where
    FWorker: Fn(worker::WorkerHandle, String) -> FWorkerFut + Clone + Send + Sync + 'static,
    FWorkerFut: Future<Output = Result<(), String>> + Send + 'static,
{
    let base_url = db.database_url().to_owned();
    let init = db.connect().await.unwrap();

    init.batch_execute(fixture.setup_sql).await.unwrap();
    drop(init);

    let sweeper = sweep::SweepRunner::new(fixture.fault_kind, fault::FaultPolicy::strict());
    let seed = fixture.seed;
    let reset_sql = fixture.reset_sql;
    let verify_sql = fixture.verify_sql;
    let expected_rows = fixture.expected_rows;

    sweeper
        .run_async(
            |maybe_plan| {
                let url = base_url.clone();
                let worker_fn = worker_fn.clone();
                async move {
                    let plan = maybe_plan.unwrap_or_else(|| {
                        fault::FaultPlan::new(Vec::new(), fault::FaultPolicy::strict())
                    });

                    sim::SimBuilder::try_new(&url)
                        .unwrap()
                        .seed(seed)
                        .fault_injector(plan)
                        .reset_sql(reset_sql)
                        .worker(ids::WorkerId(1), move |h| worker_fn(h, url))
                        .run()
                        .await
                }
            },
            |outcome| {
                let worker_err = check_workers_ok(outcome);
                async move {
                    verify_worker_ok_and_i64(worker_err, db, verify_sql, |count| {
                        if count == expected_rows {
                            Ok(())
                        } else {
                            Err(format!("expected {expected_rows} rows, got {count}"))
                        }
                    })
                    .await
                }
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn archetype_lost_update_caught_and_fixed_with_for_update() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let buggy = run_lost_update_dpor(&db, "").await;

        match buggy {
            explore::ExploreOutcome::FailureFound { reason, .. } => {
                assert!(reason.contains("lost update"), "reason={reason}");
            }
            other => panic!("expected FailureFound for buggy lost update, got {other:?}"),
        }

        let fixed = run_lost_update_dpor(&db, " FOR UPDATE").await;

        assert!(
            matches!(fixed, explore::ExploreOutcome::AllPassed { .. }),
            "expected AllPassed with FOR UPDATE, got {fixed:?}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn archetype_write_skew_caught_under_rr_and_fixed_under_serializable() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let buggy = run_write_skew_dpor(&db, "REPEATABLE READ", RetryPolicy::FailImmediately).await;

        match buggy {
            explore::ExploreOutcome::FailureFound { reason, .. } => {
                assert!(reason.contains("write skew"), "reason={reason}");
            }
            other => panic!("expected FailureFound under REPEATABLE READ, got {other:?}"),
        }

        let no_retry = run_write_skew_dpor(&db, "SERIALIZABLE", RetryPolicy::FailImmediately).await;

        match no_retry {
            explore::ExploreOutcome::FailureFound { reason, .. } => {
                assert!(
                    reason.contains("failed:"),
                    "expected worker error failure under SERIALIZABLE without retry, got: {reason}"
                );
            }
            other => {
                panic!("expected FailureFound under SERIALIZABLE without retry, got {other:?}")
            }
        }

        let fixed = run_write_skew_dpor(
            &db,
            "SERIALIZABLE",
            RetryPolicy::RetryOnSqlState(sqlstate::SqlState::SERIALIZATION_FAILURE.as_str()),
        )
        .await;

        assert!(
            matches!(fixed, explore::ExploreOutcome::AllPassed { .. }),
            "expected AllPassed under SERIALIZABLE + retry, got {fixed:?}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn archetype_statement_timeout_57014_recovery() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let fixture = FaultSweepFixture {
            seed: ids::Seed(303),
            fault_kind: fault::FaultKind::StatementTimeout,
            setup_sql: "CREATE TABLE IF NOT EXISTS timeout_items (id int PRIMARY KEY, note text NOT NULL);",
            reset_sql: "TRUNCATE TABLE timeout_items;",
            verify_sql: "SELECT count(*) FROM timeout_items",
            expected_rows: 2,
        };

        let buggy = run_fault_sweep_check(&db, &fixture, |h, url| {
            run_statement_timeout_worker(h, url, TimeoutRecovery::IgnoreAndContinue)
        })
        .await;

        match buggy {
            sweep::SweepOutcome::FailureFound { fault, reason, .. } => {
                assert_eq!(fault.kind, fault::FaultKind::StatementTimeout);
                assert!(
                    reason.contains("25P02"),
                    "expected 25P02 after ignoring 57014, got: {reason}"
                );
            }
            other => panic!("expected FailureFound for buggy 57014 handler, got {other:?}"),
        }

        let fixed = run_fault_sweep_check(&db, &fixture, |h, url| {
            run_statement_timeout_worker(h, url, TimeoutRecovery::RollbackAndRetry)
        })
        .await;

        assert!(
            matches!(fixed, sweep::SweepOutcome::AllPassed { .. }),
            "expected AllPassed for fixed 57014 handler, got {fixed:?}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn archetype_failover_read_only_25006_handling() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let fixture = FaultSweepFixture {
            seed: ids::Seed(404),
            fault_kind: fault::FaultKind::ReadOnlyTransaction,
            setup_sql: "CREATE TABLE IF NOT EXISTS failover_items (id int PRIMARY KEY, note text NOT NULL);",
            reset_sql: "TRUNCATE TABLE failover_items;",
            verify_sql: "SELECT count(*) FROM failover_items",
            expected_rows: 1,
        };

        let buggy = run_fault_sweep_check(&db, &fixture, |h, url| {
            run_read_only_worker(h, url, RetryPolicy::FailImmediately)
        })
        .await;

        match buggy {
            sweep::SweepOutcome::FailureFound { fault, reason, .. } => {
                assert_eq!(fault.kind, fault::FaultKind::ReadOnlyTransaction);
                assert!(
                    reason.contains(sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION.as_str()),
                    "expected 25006 failure, got: {reason}"
                );
            }
            other => panic!("expected FailureFound for buggy 25006 handler, got {other:?}"),
        }

        let fixed = run_fault_sweep_check(&db, &fixture, |h, url| {
            run_read_only_worker(
                h,
                url,
                RetryPolicy::RetryOnSqlState(sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION.as_str()),
            )
        })
        .await;

        assert!(
            matches!(fixed, sweep::SweepOutcome::AllPassed { .. }),
            "expected AllPassed for fixed 25006 handler, got {fixed:?}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_tracks_dynamic_repeatable_read_isolation_without_override() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute("CREATE TABLE IF NOT EXISTS dyn_iso (id int PRIMARY KEY);")
            .await
            .unwrap();
        drop(setup);

        let injected_sites = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let injected_ref = std::sync::Arc::clone(&injected_sites);
        let sweeper = sweep::SweepRunner::new(
            fault::FaultKind::SerializationFailure,
            fault::FaultPolicy::strict(),
        );

        let outcome = sweeper
            .run_async(
                |maybe_plan| {
                    let url = base_url.clone();
                    let injected = std::sync::Arc::clone(&injected_ref);
                    let run_faults: Vec<fault::ScheduledFault> = maybe_plan
                        .as_ref()
                        .map(|p| p.faults().cloned().collect())
                        .unwrap_or_default();

                    async move {
                        let injector = maybe_plan.unwrap_or_else(|| {
                            fault::FaultPlan::new(Vec::new(), fault::FaultPolicy::strict())
                        });
                        let sim_out = sim::SimBuilder::try_new(&url)
                            .unwrap()
                            .seed(ids::Seed(77))
                            .fault_injector(injector)
                            .reset_sql("TRUNCATE TABLE dyn_iso;")
                            .worker(ids::WorkerId(1), move |worker| {
                                let w_url = url.clone();
                                async move {
                                    let conn_url = worker.connection_url(&w_url).unwrap();
                                    let client =
                                        pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                                    // Plain READ COMMITTED transaction: must NOT get 40001.
                                    client.simple_query("BEGIN;").await.unwrap();
                                    client
                                        .simple_query("SELECT count(*) FROM dyn_iso;")
                                        .await
                                        .unwrap();
                                    client.simple_query("COMMIT;").await.unwrap();

                                    // Dynamic REPEATABLE READ transaction: MUST get 40001.
                                    client
                                        .simple_query("BEGIN ISOLATION LEVEL REPEATABLE READ;")
                                        .await
                                        .unwrap();
                                    let _ =
                                        client.simple_query("SELECT count(*) FROM dyn_iso;").await;
                                    let _ = client.simple_query("COMMIT;").await;
                                    worker.done().await.unwrap();

                                    Ok::<_, String>(())
                                }
                            })
                            .run()
                            .await?;

                        if !run_faults.is_empty() {
                            injected
                                .lock()
                                .unwrap()
                                .push((run_faults, sim_out.broker.faults_fired.clone()));
                        }

                        Ok::<_, pgsim::error::SimError>(sim_out)
                    }
                },
                |_outcome| async { sweep::InvariantStatus::Held },
            )
            .await
            .unwrap();

        let baseline = match outcome {
            sweep::SweepOutcome::AllPassed {
                baseline,
                faults_tested,
            } => {
                assert!(
                    faults_tested >= 1,
                    "expected at least one 40001 test in RR tx"
                );
                baseline
            }
            other => panic!("expected AllPassed, got {other:?}"),
        };

        assert_eq!(
            baseline.effective_isolation,
            fault::IsolationLevel::ReadCommitted
        );

        let rc_sites: Vec<_> = baseline
            .broker
            .observed_sites
            .iter()
            .filter(|s| s.isolation.is_none())
            .map(|s| s.index)
            .collect();
        let rr_sites: Vec<_> = baseline
            .broker
            .observed_sites
            .iter()
            .filter(|s| s.isolation == Some(fault::IsolationLevel::RepeatableRead))
            .map(|s| s.index)
            .collect();

        assert!(!rc_sites.is_empty());
        assert!(!rr_sites.is_empty());

        let runs = injected_sites.lock().unwrap();
        assert!(!runs.is_empty());
        for (planned, fired) in runs.iter() {
            assert_eq!(fired, planned);
            for fault_item in planned {
                assert!(
                    rr_sites.contains(&fault_item.site_index),
                    "40001 fired on non-RR site {:?}",
                    fault_item.site_index
                );
                assert!(
                    !rc_sites.contains(&fault_item.site_index),
                    "40001 fired on RC site {:?}",
                    fault_item.site_index
                );
            }
        }
    })
    .await
    .unwrap();
}
