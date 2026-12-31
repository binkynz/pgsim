//! Real-PostgreSQL protocol stress tests covering extended-query savepoints, spin-poller
//! starvation resistance under PCT `yield_budget`, deadlock capture/shrink/replay through
//! [`pgsim::scenario::Scenario`], and rapid reconnect loops after `AmbiguousCommit` and
//! `ReadOnlyTransaction`.

use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use pgsim::{
    core::{fault, ids, policy::pct, trace},
    explore, scenario, sim, trace_io,
    wire::sqlstate,
};

use super::wait_helpers;

/// Upper bound waiting for any single stress simulation or replay run.
const STRESS_TIMEOUT: Duration = Duration::from_secs(10);
/// Poll interval for the deadlock peer barrier table.
const SYNC_POLL_INTERVAL: Duration = Duration::from_millis(5);
/// Maximum wait for the deadlock peer to lock its first row.
const SYNC_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

/// Returns `true` if `trace` records a step immediately switching from `from` to `to`.
fn trace_switched_between(recorded: &trace::Trace, from: ids::WorkerId, to: ids::WorkerId) -> bool {
    let mut prev = None;

    for event in recorded.events() {
        if let trace::TraceEvent::Step { worker, .. } = *event {
            if prev == Some(from) && worker == to {
                return true;
            }
            prev = Some(worker);
        }
    }

    false
}

/// Panic-safe bidirectional rendezvous that never stalls until `STRESS_TIMEOUT` if one side panics.
async fn rendezvous_pair(
    tx: tokio::sync::oneshot::Sender<()>,
    rx: tokio::sync::oneshot::Receiver<()>,
    label: &str,
) {
    let _ = tx.send(());
    rx.await
        .unwrap_or_else(|_| panic!("{label}: peer dropped rendezvous channel before arriving"));
}

fn sqlstate_code(err: &tokio_postgres::Error) -> Option<&str> {
    err.code().map(tokio_postgres::error::SqlState::code)
}

async fn assert_no_lingering_pgsim_backends(db: &pgsim_testdb::TestDb) {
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

    assert_eq!(
        lingering, 0,
        "expected zero lingering pgsim:% backends in pg_stat_activity"
    );
}

#[tokio::test]
async fn extended_query_savepoint_rollback_recovers_across_all_sqlstate_faults() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let cases = [
            (
                fault::FaultKind::SerializationFailure,
                sqlstate::SqlState::SERIALIZATION_FAILURE,
            ),
            (
                fault::FaultKind::DeadlockDetected,
                sqlstate::SqlState::DEADLOCK_DETECTED,
            ),
            (
                fault::FaultKind::StatementTimeout,
                sqlstate::SqlState::QUERY_CANCELED,
            ),
            (
                fault::FaultKind::ReadOnlyTransaction,
                sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION,
            ),
            (
                fault::FaultKind::LockNotAvailable,
                sqlstate::SqlState::LOCK_NOT_AVAILABLE,
            ),
        ];

        for (idx, (fault_kind, expected_sqlstate)) in cases.into_iter().enumerate() {
            let plan = fault::FaultPlan::single(
                fault::ScheduledFault {
                    worker: w1,
                    // Site 0: BEGIN, Site 1: outer INSERT (prepared), Site 2: SAVEPOINT sp,
                    // Site 3: inner INSERT (prepared) -> inject fault here.
                    site_index: ids::SiteIndex(3),
                    kind: fault_kind,
                },
                fault::FaultPolicy::permissive(),
            );

            let outcome = tokio::time::timeout(
                STRESS_TIMEOUT,
                sim::SimBuilder::try_new(&base_url)
                    .unwrap()
                    .seed(ids::Seed(300 + idx as u64))
                    .fault_injector(plan)
                    .reset_sql(
                        "DROP TABLE IF EXISTS sp_ext; \
                         CREATE TABLE sp_ext (id int PRIMARY KEY, note text NOT NULL);",
                    )
                    .worker(w1, {
                        let url = base_url.clone();
                        move |worker| async move {
                            let conn_url = worker.connection_url(&url).unwrap();
                            let client =
                                pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                            // Prepare outside the transaction so Parse occurs before site 0.
                            let insert_stmt = client
                                .prepare("INSERT INTO sp_ext (id, note) VALUES ($1, $2)")
                                .await
                                .map_err(|e| format!("prepare: {e}"))?;

                            client
                                .simple_query("BEGIN")
                                .await
                                .map_err(|e| format!("begin: {e}"))?;
                            client
                                .execute(&insert_stmt, &[&1_i32, &"outer-before"])
                                .await
                                .map_err(|e| format!("outer before: {e}"))?;
                            client
                                .simple_query("SAVEPOINT sp")
                                .await
                                .map_err(|e| format!("savepoint: {e}"))?;

                            let fault_err = client
                                .execute(&insert_stmt, &[&99_i32, &"must-roll-back"])
                                .await
                                .expect_err("expected injected SQLSTATE fault inside savepoint");
                            assert_eq!(
                                sqlstate_code(&fault_err),
                                Some(expected_sqlstate.as_str()),
                                "unexpected SQLSTATE for {fault_kind:?}: {fault_err:?}"
                            );

                            // Server-side transaction state must be aborted until ROLLBACK TO SAVEPOINT.
                            let aborted_err = client
                                .execute(&insert_stmt, &[&100_i32, &"aborted-check"])
                                .await
                                .expect_err("expected 25P02 before ROLLBACK TO SAVEPOINT");
                            assert_eq!(
                                sqlstate_code(&aborted_err),
                                Some(sqlstate::SqlState::IN_FAILED_SQL_TRANSACTION.as_str()),
                                "expected 25P02 in aborted savepoint tx, got {aborted_err:?}"
                            );

                            client
                                .simple_query("ROLLBACK TO SAVEPOINT sp")
                                .await
                                .map_err(|e| format!("rollback to savepoint: {e}"))?;
                            client
                                .execute(&insert_stmt, &[&2_i32, &"outer-after"])
                                .await
                                .map_err(|e| format!("outer after: {e}"))?;
                            client
                                .simple_query("COMMIT")
                                .await
                                .map_err(|e| format!("commit: {e}"))?;

                            worker.done().await.unwrap();

                            Ok::<_, String>(())
                        }
                    })
                    .run(),
            )
            .await
            .expect("extended-query savepoint fault test timed out")
            .unwrap();

            assert!(
                outcome.all_workers_ok(),
                "expected all workers ok for {fault_kind:?}, got {:?}",
                outcome.worker_results
            );
            assert_eq!(outcome.broker.faults_fired.len(), 1);
            assert_eq!(outcome.broker.faults_fired[0].kind, fault_kind);

            let verify = db.connect().await.unwrap();
            let rows = verify
                .query("SELECT id, note FROM sp_ext ORDER BY id", &[])
                .await
                .unwrap();
            let observed: Vec<(i32, String)> =
                rows.into_iter().map(|r| (r.get(0), r.get(1))).collect();
            assert_eq!(
                observed,
                vec![
                    (1, "outer-before".to_owned()),
                    (2, "outer-after".to_owned()),
                ],
                "outer tx must commit intact after {fault_kind:?} savepoint rollback"
            );
        }

        assert_no_lingering_pgsim_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pct_yield_budget_prevents_skip_locked_and_advisory_spin_starvation() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let max_steps = ids::StepIndex(160);

        // Case A: Lock holder holds row id=1 while spinner busy-polls FOR UPDATE SKIP LOCKED.
        // Run across multiple seeds so at least one run grants the spinner higher PCT priority.
        let skip_locked_contended = Arc::new(AtomicBool::new(false));
        let mut skip_locked_yielded = false;
        for seed_val in 1..=4_u64 {
            let seed = ids::Seed(400 + seed_val);
            let contended = Arc::clone(&skip_locked_contended);
            let pct_pol = pct::Pct::new(pct::PctConfig::with_params(
                seed,
                ids::PreemptionBound(0),
                ids::EstimatedSteps::DEFAULT,
                ids::YieldBudget::new(2).unwrap(),
            ));

            let outcome = tokio::time::timeout(
                STRESS_TIMEOUT,
                sim::SimBuilder::try_new(&base_url)
                    .unwrap()
                    .policy(seed, pct_pol)
                    .reset_sql(
                        "DROP TABLE IF EXISTS starv_jobs; \
                         CREATE TABLE starv_jobs (id int PRIMARY KEY, holder text NOT NULL); \
                         INSERT INTO starv_jobs VALUES (1, 'free');",
                    )
                    .worker(ids::WorkerId(1), {
                        let url = base_url.clone();
                        move |handle| async move {
                            let client = pgsim_testdb::TestDb::connect_url(
                                &handle.connection_url(&url).unwrap(),
                            )
                            .await
                            .unwrap();

                            client
                                .simple_query("BEGIN; SELECT id FROM starv_jobs WHERE id = 1 FOR UPDATE;")
                                .await
                                .map_err(|e| format!("w1 begin lock: {e}"))?;
                            for _ in 0..3_u8 {
                                client
                                    .simple_query("SELECT 1")
                                    .await
                                    .map_err(|e| format!("w1 hold tick: {e}"))?;
                            }
                            client
                                .simple_query(
                                    "UPDATE starv_jobs SET holder = 'w1_done' WHERE id = 1; COMMIT;",
                                )
                                .await
                                .map_err(|e| format!("w1 release: {e}"))?;
                            handle.done().await.unwrap();

                            Ok::<_, String>(())
                        }
                    })
                    .worker(ids::WorkerId(2), {
                        let url = base_url.clone();
                        move |handle| async move {
                            let client = pgsim_testdb::TestDb::connect_url(
                                &handle.connection_url(&url).unwrap(),
                            )
                            .await
                            .unwrap();

                            let mut claimed = false;
                            for _ in 0..64_u32 {
                                client
                                    .simple_query("BEGIN")
                                    .await
                                    .map_err(|e| format!("w2 begin: {e}"))?;
                                let row = client
                                    .query_opt(
                                        "SELECT id FROM starv_jobs \
                                         WHERE id = 1 AND holder = 'w1_done' \
                                         FOR UPDATE SKIP LOCKED",
                                        &[],
                                    )
                                    .await
                                    .map_err(|e| format!("w2 skip locked: {e}"))?;

                                if row.is_some() {
                                    client
                                        .simple_query(
                                            "UPDATE starv_jobs SET holder = 'w2_done' WHERE id = 1; COMMIT;",
                                        )
                                        .await
                                        .map_err(|e| format!("w2 commit: {e}"))?;
                                    claimed = true;
                                    break;
                                }

                                contended.store(true, Ordering::Relaxed);
                                client
                                    .simple_query("COMMIT")
                                    .await
                                    .map_err(|e| format!("w2 empty commit: {e}"))?;
                            }

                            handle.done().await.unwrap();

                            if claimed {
                                Ok::<_, String>(())
                            } else {
                                Err("SKIP LOCKED spinner never observed w1 release".to_owned())
                            }
                        }
                    })
                    .run(),
            )
            .await
            .expect("SKIP LOCKED starvation test timed out")
            .unwrap();

            assert!(outcome.all_workers_ok(), "seed {seed}: {:?}", outcome.worker_results);
            assert!(outcome.broker.deadlocks.is_empty());
            assert!(
                outcome.broker.final_step < max_steps,
                "seed {seed} exceeded bounded step count: {}",
                outcome.broker.final_step
            );

            let verify = db.connect().await.unwrap();
            let holder: String = verify
                .query_one("SELECT holder FROM starv_jobs WHERE id = 1", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(holder, "w2_done");

            if trace_switched_between(&outcome.broker.trace, ids::WorkerId(2), ids::WorkerId(1)) {
                skip_locked_yielded = true;
            }
        }
        assert!(
            skip_locked_contended.load(Ordering::Relaxed),
            "expected at least one SKIP LOCKED seed to observe contention before w1 released"
        );
        assert!(
            skip_locked_yielded,
            "expected at least one SKIP LOCKED seed to yield from w2 to w1"
        );

        // Case B: Lock holder holds advisory lock 4242 while spinner polls pg_try_advisory_lock(4242).
        let adv_contended = Arc::new(AtomicBool::new(false));
        let mut adv_yielded = false;
        for seed_val in 1..=4_u64 {
            let seed = ids::Seed(450 + seed_val);
            let contended = Arc::clone(&adv_contended);
            let pct_pol = pct::Pct::new(pct::PctConfig::with_params(
                seed,
                ids::PreemptionBound(0),
                ids::EstimatedSteps::DEFAULT,
                ids::YieldBudget::new(2).unwrap(),
            ));

            let outcome = tokio::time::timeout(
                STRESS_TIMEOUT,
                sim::SimBuilder::try_new(&base_url)
                    .unwrap()
                    .policy(seed, pct_pol)
                    .reset_sql(
                        "DROP TABLE IF EXISTS starv_adv; \
                         CREATE TABLE starv_adv (id int PRIMARY KEY, owner text NOT NULL);",
                    )
                    .worker(ids::WorkerId(1), {
                        let url = base_url.clone();
                        move |handle| async move {
                            let client = pgsim_testdb::TestDb::connect_url(
                                &handle.connection_url(&url).unwrap(),
                            )
                            .await
                            .unwrap();

                            client
                                .simple_query("SELECT pg_advisory_lock(4242)")
                                .await
                                .map_err(|e| format!("w1 lock: {e}"))?;
                            client
                                .simple_query("INSERT INTO starv_adv VALUES (1, 'w1')")
                                .await
                                .map_err(|e| format!("w1 insert: {e}"))?;
                            client
                                .simple_query("SELECT pg_advisory_unlock(4242)")
                                .await
                                .map_err(|e| format!("w1 unlock: {e}"))?;
                            handle.done().await.unwrap();

                            Ok::<_, String>(())
                        }
                    })
                    .worker(ids::WorkerId(2), {
                        let url = base_url.clone();
                        move |handle| async move {
                            let client = pgsim_testdb::TestDb::connect_url(
                                &handle.connection_url(&url).unwrap(),
                            )
                            .await
                            .unwrap();

                            let mut acquired = false;
                            for _ in 0..64_u32 {
                                let got: bool = client
                                    .query_one("SELECT pg_try_advisory_lock(4242)", &[])
                                    .await
                                    .map_err(|e| format!("w2 try lock: {e}"))?
                                    .get(0);
                                let saw_w1: bool = client
                                    .query_one("SELECT EXISTS(SELECT 1 FROM starv_adv WHERE id = 1)", &[])
                                    .await
                                    .map_err(|e| format!("w2 check: {e}"))?
                                    .get(0);

                                if got && saw_w1 {
                                    client
                                        .simple_query("INSERT INTO starv_adv VALUES (2, 'w2')")
                                        .await
                                        .map_err(|e| format!("w2 insert: {e}"))?;
                                    client
                                        .simple_query("SELECT pg_advisory_unlock(4242)")
                                        .await
                                        .map_err(|e| format!("w2 unlock: {e}"))?;
                                    acquired = true;
                                    break;
                                }

                                contended.store(true, Ordering::Relaxed);
                                if got {
                                    client
                                        .simple_query("SELECT pg_advisory_unlock(4242)")
                                        .await
                                        .map_err(|e| format!("w2 release early: {e}"))?;
                                }
                            }

                            handle.done().await.unwrap();

                            if acquired {
                                Ok::<_, String>(())
                            } else {
                                Err("pg_try_advisory_lock spinner never made progress".to_owned())
                            }
                        }
                    })
                    .run(),
            )
            .await
            .expect("advisory lock starvation test timed out")
            .unwrap();

            assert!(outcome.all_workers_ok(), "seed {seed}: {:?}", outcome.worker_results);
            assert!(outcome.broker.deadlocks.is_empty());
            assert!(
                outcome.broker.final_step < max_steps,
                "seed {seed} exceeded bounded step count: {}",
                outcome.broker.final_step
            );

            let verify = db.connect().await.unwrap();
            let rows = verify
                .query("SELECT id, owner FROM starv_adv ORDER BY id", &[])
                .await
                .unwrap();
            let observed: Vec<(i32, String)> =
                rows.into_iter().map(|r| (r.get(0), r.get(1))).collect();
            assert_eq!(
                observed,
                vec![(1, "w1".to_owned()), (2, "w2".to_owned())],
                "seed {seed} must leave both rows committed in starv_adv"
            );

            if trace_switched_between(&outcome.broker.trace, ids::WorkerId(2), ids::WorkerId(1)) {
                adv_yielded = true;
            }
        }
        assert!(
            adv_contended.load(Ordering::Relaxed),
            "expected at least one advisory-lock seed to observe contention or retry"
        );
        assert!(
            adv_yielded,
            "expected at least one advisory-lock seed to yield from w2 to w1"
        );

        assert_no_lingering_pgsim_backends(&db).await;
    })
    .await
    .unwrap();
}

async fn wait_for_deadlock_peer(base_url: &str, self_id: i32, peer_id: i32) {
    let sync = pgsim_testdb::TestDb::connect_url(base_url).await.unwrap();
    sync.execute(
        "INSERT INTO sc_dl_ready (worker) VALUES ($1) ON CONFLICT DO NOTHING",
        &[&self_id],
    )
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + SYNC_WAIT_TIMEOUT;
    loop {
        let ready: bool = sync
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM sc_dl_ready WHERE worker = $1)",
                &[&peer_id],
            )
            .await
            .unwrap()
            .get(0);
        if ready {
            return;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for deadlock peer {peer_id} (self={self_id})"
        );
        tokio::time::sleep(SYNC_POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn scenario_explore_captures_deadlock_shrinks_saves_and_replays() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let trace_guard = wait_helpers::TempTraceGuard::unique("pgsim-scenario-deadlock");
        let trace_path = trace_guard.path().to_path_buf();

        let build_worker = |worker_num: i32, peer_num: i32| {
            let url = base_url.clone();
            move |worker: pgsim::worker::WorkerHandle| {
                let conn_url = worker.connection_url(&url).unwrap();
                let sync_url = url.clone();
                async move {
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                    client
                        .simple_query("BEGIN")
                        .await
                        .map_err(|e| format!("begin: {e}"))?;
                    client
                        .simple_query(&format!(
                            "UPDATE sc_dl_items SET val = {worker_num} WHERE id = {worker_num}"
                        ))
                        .await
                        .map_err(|e| format!("first lock: {e}"))?;

                    let has_peer = worker
                        .status()
                        .await?
                        .workers
                        .contains_key(&ids::WorkerId(peer_num as u32));
                    if has_peer {
                        wait_for_deadlock_peer(&sync_url, worker_num, peer_num).await;
                    }

                    // Lock-order inversion: may block on peer and hit deadlock (40P01).
                    if let Err(err) = client
                        .simple_query(&format!(
                            "UPDATE sc_dl_items SET val = {worker_num} WHERE id = {peer_num}"
                        ))
                        .await
                    {
                        let expected_deadlock = sqlstate::SqlState::DEADLOCK_DETECTED.as_str();
                        if sqlstate_code(&err) != Some(expected_deadlock) {
                            return Err(pgsim::error::WorkerError::from(format!(
                                "unexpected second lock error (expected {expected_deadlock}): {err}"
                            )));
                        }
                    }

                    client
                        .simple_query("ROLLBACK")
                        .await
                        .map_err(|e| pgsim::error::WorkerError::from(format!("rollback: {e}")))?;
                    worker.done().await?;

                    Ok::<_, pgsim::error::WorkerError>(())
                }
            }
        };

        let sc = scenario::Scenario::connect(&base_url)
            .unwrap()
            .seed(501_u64)
            .setup_sql(
                "CREATE TABLE IF NOT EXISTS sc_dl_items (id int PRIMARY KEY, val int NOT NULL); \
                 CREATE TABLE IF NOT EXISTS sc_dl_ready (worker int PRIMARY KEY);",
            )
            .reset_sql(
                "TRUNCATE TABLE sc_dl_items, sc_dl_ready; \
                 INSERT INTO sc_dl_items VALUES (1, 0), (2, 0);",
            )
            .worker_at(1_u32, build_worker(1, 2))
            .unwrap()
            .worker_at(2_u32, build_worker(2, 1))
            .unwrap();

        let res = tokio::time::timeout(
            STRESS_TIMEOUT,
            sc.explore()
                .max_dpor_runs(NonZeroUsize::new(8).unwrap())
                .max_steps(NonZeroUsize::new(64).unwrap())
                .auto_shrink()
                .save_trace(&trace_path)
                .check(|ctx| async move {
                    if ctx.outcome().broker.deadlocks.is_empty() {
                        Ok(())
                    } else {
                        ctx.fail("observed lock-ordering deadlock")
                    }
                }),
        )
        .await
        .expect("scenario explore deadlock test timed out")
        .unwrap();

        assert!(
            matches!(res, explore::ExploreOutcome::FailureFound { .. }),
            "expected FailureFound on deadlock, got {res:?}"
        );
        let shrunk = res.shrunk().expect("auto_shrink should produce outcome");
        assert!(
            shrunk.reproduced(),
            "deadlock trace must reproduce during auto_shrink"
        );
        assert!(trace_path.exists());

        let disk_trace = trace_io::load_trace(&trace_path).unwrap();

        assert!(
            disk_trace
                .events()
                .iter()
                .any(|e| matches!(e, trace::TraceEvent::DeadlockObserved { .. })),
            "saved trace must contain DeadlockObserved: {:?}",
            disk_trace.events()
        );

        let replayed = tokio::time::timeout(STRESS_TIMEOUT, sc.replay(&disk_trace))
            .await
            .expect("scenario replay deadlock test timed out")
            .unwrap();
        assert!(
            !replayed.broker.deadlocks.is_empty(),
            "1-shot replay must reproduce the deadlock"
        );
        assert!(
            replayed
                .broker
                .trace
                .events()
                .iter()
                .any(|e| matches!(e, trace::TraceEvent::DeadlockObserved { .. }))
        );

        assert_no_lingering_pgsim_backends(&db).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rapid_reconnect_under_ambiguous_commit_and_read_only_faults() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let iterations = 10_u64;

        for iter in 0..iterations {
            let expected_id = (iter as i32) + 1;
            let (w1_tx, w2_rx) = tokio::sync::oneshot::channel();
            let (w2_tx, w1_rx) = tokio::sync::oneshot::channel();

            // Site 0: BEGIN, Site 1: INSERT, Site 2: COMMIT (ExecutableQuery),
            // Site 3: COMMIT CommandComplete (CommitBoundary -> AmbiguousCommit RST).
            let rst_plan = fault::FaultPlan::single(
                fault::ScheduledFault {
                    worker: w1,
                    site_index: ids::SiteIndex(3),
                    kind: fault::FaultKind::AmbiguousCommit,
                },
                fault::FaultPolicy::strict(),
            );

            let rst_outcome = tokio::time::timeout(
                STRESS_TIMEOUT,
                sim::SimBuilder::try_new(&base_url)
                    .unwrap()
                    .seed(ids::Seed(600 + iter))
                    .fault_injector(rst_plan)
                    .reset_sql(
                        "CREATE TABLE IF NOT EXISTS reconn_rst (id int PRIMARY KEY, v int NOT NULL);",
                    )
                    .worker(w1, {
                        let url = base_url.clone();
                        move |worker| async move {
                            let conn_url = worker.connection_url(&url).unwrap();
                            let c1 = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                            c1.simple_query("BEGIN")
                                .await
                                .map_err(|e| format!("rst begin: {e}"))?;
                            c1.simple_query(&format!(
                                "INSERT INTO reconn_rst VALUES ({expected_id}, 10) \
                                 ON CONFLICT (id) DO UPDATE SET v = 10"
                            ))
                            .await
                            .map_err(|e| format!("rst insert: {e}"))?;

                            let err = c1
                                .simple_query("COMMIT")
                                .await
                                .expect_err("expected RST on ambiguous commit");
                            assert!(err.code().is_none(), "expected IO/RST error, got {err:?}");
                            drop(c1);

                            rendezvous_pair(w1_tx, w1_rx, "rst w1").await;

                            // Immediately reconnect on the same WorkerId and verify commit persisted.
                            let c1_reconn =
                                pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
                            let val: i32 = c1_reconn
                                .query_one(
                                    "SELECT v FROM reconn_rst WHERE id = $1",
                                    &[&expected_id],
                                )
                                .await
                                .map_err(|e| format!("rst verify: {e}"))?
                                .get(0);
                            assert_eq!(val, 10);
                            drop(c1_reconn);
                            worker.done().await.unwrap();

                            Ok::<_, String>(())
                        }
                    })
                    .worker(w2, {
                        let url = base_url.clone();
                        move |worker| async move {
                            let conn_url = worker.connection_url(&url).unwrap();
                            let c2 = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                            rendezvous_pair(w2_tx, w2_rx, "rst w2").await;

                            let one: i32 = c2
                                .query_one("SELECT 1", &[])
                                .await
                                .map_err(|e| format!("rst sibling: {e}"))?
                                .get(0);
                            assert_eq!(one, 1);
                            drop(c2);
                            worker.done().await.unwrap();

                            Ok::<_, String>(())
                        }
                    })
                    .run(),
            )
            .await
            .expect("AmbiguousCommit reconnect loop timed out")
            .unwrap();

            assert!(rst_outcome.all_workers_ok());
            assert!(rst_outcome.broker.deadlocks.is_empty());
            assert_eq!(rst_outcome.broker.faults_fired.len(), 1);
            assert_eq!(
                rst_outcome.broker.faults_fired[0].kind,
                fault::FaultKind::AmbiguousCommit
            );
        }

        for iter in 0..iterations {
            let expected_id = (iter as i32) + 1;
            let (w1_tx, w2_rx) = tokio::sync::oneshot::channel();
            let (w2_tx, w1_rx) = tokio::sync::oneshot::channel();

            // Site 0: BEGIN, Site 1: INSERT (ReadOnlyTransaction 25006).
            let ro_plan = fault::FaultPlan::single(
                fault::ScheduledFault {
                    worker: w1,
                    site_index: ids::SiteIndex(1),
                    kind: fault::FaultKind::ReadOnlyTransaction,
                },
                fault::FaultPolicy::permissive(),
            );

            let ro_outcome = tokio::time::timeout(
                STRESS_TIMEOUT,
                sim::SimBuilder::try_new(&base_url)
                    .unwrap()
                    .seed(ids::Seed(700 + iter))
                    .fault_injector(ro_plan)
                    .reset_sql(
                        "CREATE TABLE IF NOT EXISTS reconn_ro (id int PRIMARY KEY, v int NOT NULL);",
                    )
                    .worker(w1, {
                        let url = base_url.clone();
                        move |worker| async move {
                            let conn_url = worker.connection_url(&url).unwrap();
                            let c1 = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                            c1.simple_query("BEGIN")
                                .await
                                .map_err(|e| format!("ro begin: {e}"))?;
                            let err = c1
                                .simple_query(&format!(
                                    "INSERT INTO reconn_ro VALUES ({expected_id}, 20)"
                                ))
                                .await
                                .expect_err("expected 25006 ReadOnlyTransaction");
                            assert_eq!(
                                sqlstate_code(&err),
                                Some(sqlstate::SqlState::READ_ONLY_SQL_TRANSACTION.as_str())
                            );
                            // Drop aborted connection without ROLLBACK and reconnect immediately.
                            drop(c1);

                            rendezvous_pair(w1_tx, w1_rx, "ro w1").await;

                            let c1_reconn =
                                pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
                            c1_reconn
                                .simple_query(&format!(
                                    "BEGIN; INSERT INTO reconn_ro VALUES ({expected_id}, 20) \
                                     ON CONFLICT (id) DO UPDATE SET v = 20; COMMIT;"
                                ))
                                .await
                                .map_err(|e| format!("ro retry: {e}"))?;
                            let val: i32 = c1_reconn
                                .query_one(
                                    "SELECT v FROM reconn_ro WHERE id = $1",
                                    &[&expected_id],
                                )
                                .await
                                .map_err(|e| format!("ro verify: {e}"))?
                                .get(0);
                            assert_eq!(val, 20);
                            drop(c1_reconn);
                            worker.done().await.unwrap();

                            Ok::<_, String>(())
                        }
                    })
                    .worker(w2, {
                        let url = base_url.clone();
                        move |worker| async move {
                            let conn_url = worker.connection_url(&url).unwrap();
                            let c2 = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                            rendezvous_pair(w2_tx, w2_rx, "ro w2").await;

                            let one: i32 = c2
                                .query_one("SELECT 1", &[])
                                .await
                                .map_err(|e| format!("ro sibling: {e}"))?
                                .get(0);
                            assert_eq!(one, 1);
                            drop(c2);
                            worker.done().await.unwrap();

                            Ok::<_, String>(())
                        }
                    })
                    .run(),
            )
            .await
            .expect("ReadOnlyTransaction reconnect loop timed out")
            .unwrap();

            assert!(ro_outcome.all_workers_ok());
            assert!(ro_outcome.broker.deadlocks.is_empty());
            assert_eq!(ro_outcome.broker.faults_fired.len(), 1);
            assert_eq!(
                ro_outcome.broker.faults_fired[0].kind,
                fault::FaultKind::ReadOnlyTransaction
            );
        }

        let verify = db.connect().await.unwrap();
        let rst_count: i64 = verify
            .query_one("SELECT count(*) FROM reconn_rst", &[])
            .await
            .unwrap()
            .get(0);
        let ro_count: i64 = verify
            .query_one("SELECT count(*) FROM reconn_ro", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(rst_count, iterations as i64);
        assert_eq!(ro_count, iterations as i64);

        assert_no_lingering_pgsim_backends(&db).await;
    })
    .await
    .unwrap();
}
