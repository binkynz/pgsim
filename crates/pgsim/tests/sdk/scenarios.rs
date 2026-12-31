//! End-to-end real-PostgreSQL simulation scenarios (sweep, shrink, replay, and locks).

use std::{
    collections::BTreeSet,
    fs,
    sync::{Arc, Mutex},
};

use pgsim::{
    core::{
        fault, ids,
        policy::{pct, scripted},
        shrink, trace,
    },
    error, sim, sweep, worker,
};
use tokio::sync::Barrier;

const EVENTS_RESET_SQL: &str = "\
    DROP TABLE IF EXISTS snapshots; \
    DROP TABLE IF EXISTS events; \
    CREATE TABLE events ( \
        id bigserial PRIMARY KEY, \
        stream_id text NOT NULL, \
        version int NOT NULL, \
        payload text NOT NULL \
    ); \
    CREATE TABLE snapshots ( \
        stream_id text PRIMARY KEY, \
        last_version int NOT NULL, \
        state text NOT NULL \
    ); \
    INSERT INTO events (stream_id, version, payload) VALUES ('temp-stream', 1, 'seed');";

async fn connect_worker(handle: &worker::WorkerHandle, base_url: &str) -> tokio_postgres::Client {
    let conn_url = handle.connection_url(base_url).unwrap();
    pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap()
}

async fn append_with_buggy_retry(
    handle: worker::WorkerHandle,
    base_url: String,
) -> Result<(), String> {
    let first = connect_worker(&handle, &base_url).await;
    first
        .simple_query("BEGIN")
        .await
        .map_err(|e| e.to_string())?;
    first
        .simple_query(
            "INSERT INTO events (stream_id, version, payload) VALUES ('orders-1', 1, 'created')",
        )
        .await
        .map_err(|e| e.to_string())?;

    if first.simple_query("COMMIT").await.is_err() {
        // Deliberate missing-idempotency bug: retry blindly after an ambiguous commit RST.
        drop(first);
        let retry = connect_worker(&handle, &base_url).await;
        retry
            .batch_execute(
                "BEGIN; \
                 INSERT INTO events (stream_id, version, payload) VALUES ('orders-1', 1, 'created'); \
                 COMMIT;",
            )
            .await
            .map_err(|e| e.to_string())?;
    }

    let _ = handle.done().await;

    Ok(())
}

async fn snapshot_worker(handle: worker::WorkerHandle, base_url: String) -> Result<(), String> {
    let client = connect_worker(&handle, &base_url).await;
    let _ = client
        .simple_query(
            "INSERT INTO snapshots (stream_id, last_version, state) \
             VALUES ('orders-1', 1, 'snap') \
             ON CONFLICT (stream_id) DO UPDATE SET last_version = EXCLUDED.last_version",
        )
        .await;
    let _ = handle.done().await;

    Ok(())
}

async fn delete_temp_stream_worker(
    handle: worker::WorkerHandle,
    base_url: String,
) -> Result<(), String> {
    let client = connect_worker(&handle, &base_url).await;
    let _ = client
        .simple_query("DELETE FROM events WHERE stream_id = 'temp-stream'")
        .await;
    let _ = handle.done().await;

    Ok(())
}

async fn check_no_duplicate_event_versions(db: &pgsim_testdb::TestDb) -> sweep::InvariantStatus {
    let client = db.connect().await.unwrap();
    let duplicates: i64 = client
        .query_one(
            "SELECT count(*) FROM ( \
                 SELECT stream_id, version FROM events \
                 GROUP BY stream_id, version HAVING count(*) > 1 \
             ) dupes",
            &[],
        )
        .await
        .unwrap()
        .get(0);

    if duplicates > 0 {
        sweep::InvariantStatus::Violated(format!("found {duplicates} duplicate event versions"))
    } else {
        sweep::InvariantStatus::Held
    }
}

async fn run_events_scenario(
    base_url: &str,
    workers: &BTreeSet<ids::WorkerId>,
    fault_plan: fault::FaultPlan,
    seed: ids::Seed,
) -> Result<sim::SimOutcome, error::SimError> {
    let mut builder = sim::SimBuilder::try_new(base_url)
        .unwrap()
        .seed(seed)
        .fault_injector(fault_plan)
        .reset_sql(EVENTS_RESET_SQL);

    if workers.contains(&ids::WorkerId(1)) {
        let url = base_url.to_owned();
        builder = builder.worker(ids::WorkerId(1), move |h| append_with_buggy_retry(h, url));
    }

    if workers.contains(&ids::WorkerId(2)) {
        let url = base_url.to_owned();
        builder = builder.worker(ids::WorkerId(2), move |h| snapshot_worker(h, url));
    }

    if workers.contains(&ids::WorkerId(3)) {
        let url = base_url.to_owned();
        builder = builder.worker(ids::WorkerId(3), move |h| delete_temp_stream_worker(h, url));
    }

    builder.run().await
}

#[tokio::test]
async fn ambiguous_commit_sweep_shrink_and_replay() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let all_workers = BTreeSet::from([ids::WorkerId(1), ids::WorkerId(2), ids::WorkerId(3)]);
        let seed = ids::Seed(2026);
        let sweeper = sweep::SweepRunner::new(
            fault::FaultKind::AmbiguousCommit,
            fault::FaultPolicy::strict(),
        );

        let sweep_outcome = sweeper
            .run_async(
                |maybe_plan| {
                    let url = base_url.clone();
                    let workers = all_workers.clone();
                    async move {
                        let plan = maybe_plan.unwrap_or_else(|| {
                            fault::FaultPlan::new(Vec::new(), fault::FaultPolicy::strict())
                        });

                        run_events_scenario(&url, &workers, plan, seed).await
                    }
                },
                |_out| check_no_duplicate_event_versions(&db),
            )
            .await
            .unwrap();

        let failing_fault = match sweep_outcome {
            sweep::SweepOutcome::FailureFound { fault, reason, .. } => {
                assert_eq!(fault.kind, fault::FaultKind::AmbiguousCommit);
                assert_eq!(fault.worker, ids::WorkerId(1));
                assert!(
                    reason.contains("duplicate event"),
                    "unexpected failure reason: {reason}"
                );
                fault
            }
            other => panic!("expected FailureFound, got {other:?}"),
        };

        // Build a 3-worker multi-fault candidate containing the discovered failure plus noise.
        let initial = shrink::ShrinkCandidate::new(
            all_workers,
            vec![
                fault::ScheduledFault {
                    worker: ids::WorkerId(2),
                    site_index: ids::SiteIndex(0),
                    kind: fault::FaultKind::AmbiguousCommit,
                },
                failing_fault.clone(),
                fault::ScheduledFault {
                    worker: ids::WorkerId(3),
                    site_index: ids::SiteIndex(0),
                    kind: fault::FaultKind::AmbiguousCommit,
                },
            ],
            vec![
                shrink::PreemptionPoint {
                    step: ids::StepIndex(0),
                    next_worker: ids::WorkerId(2),
                },
                shrink::PreemptionPoint {
                    step: ids::StepIndex(1),
                    next_worker: ids::WorkerId(3),
                },
            ],
        )
        .unwrap();

        let best_minimal_trace: Arc<Mutex<Option<(usize, trace::Trace)>>> =
            Arc::new(Mutex::new(None));
        let report = pgsim::shrink::run(initial, |candidate| {
            let url = base_url.clone();
            let db_ref = &db;
            let best = Arc::clone(&best_minimal_trace);
            async move {
                if candidate.workers().is_empty() {
                    return Ok::<_, pgsim::error::SimError>(
                        shrink::TestOutcome::PassedOrIrrelevant,
                    );
                }

                let size = candidate.size();
                let plan = fault::FaultPlan::new(
                    candidate.faults().to_vec(),
                    fault::FaultPolicy::strict(),
                );
                let out = run_events_scenario(&url, candidate.workers(), plan, seed).await?;
                let inv = check_no_duplicate_event_versions(db_ref).await;

                if inv.is_held() {
                    Ok(shrink::TestOutcome::PassedOrIrrelevant)
                } else {
                    let mut guard = best.lock().unwrap();
                    if guard.as_ref().is_none_or(|(best_sz, _)| size <= *best_sz) {
                        *guard = Some((size, out.broker.trace));
                    }

                    Ok(shrink::TestOutcome::ReproducesFailure)
                }
            }
        })
        .await
        .unwrap();

        assert!(
            report.final_size < report.initial_size,
            "expected shrinking: initial={}, final={}",
            report.initial_size,
            report.final_size
        );
        assert_eq!(
            report.minimal.workers(),
            &BTreeSet::from([ids::WorkerId(1)])
        );
        assert_eq!(report.minimal.faults(), &[failing_fault]);
        assert!(report.minimal.preemptions().is_empty());

        // Write the minimal 1-worker run's redacted .trace v1 JSON to disk and verify no leaks.
        let (captured_size, minimal_trace) = best_minimal_trace
            .lock()
            .unwrap()
            .take()
            .expect("shrink run must capture trace of minimal failing candidate");
        assert_eq!(captured_size, report.final_size);
        assert_eq!(minimal_trace.workers(), &[ids::WorkerId(1)]);

        let json = minimal_trace.to_json().unwrap();
        let trace_file = pgsim_testdb::TempTraceFile::write("events_minimal", &json).unwrap();
        let disk_json = fs::read_to_string(trace_file.path()).unwrap();
        assert!(
            !disk_json.contains("INSERT INTO"),
            "trace leaked raw SQL: {disk_json}"
        );
        assert!(
            !disk_json.contains("orders-1"),
            "trace leaked SQL literal: {disk_json}"
        );
        assert!(
            !disk_json.contains("postgres://"),
            "trace leaked URL: {disk_json}"
        );

        let reloaded = trace::Trace::from_json(&disk_json).unwrap();
        let replay_policy = scripted::Scripted::new(reloaded.to_scripted_steps());
        let replay_plan = reloaded.to_fault_plan(fault::FaultPolicy::default());

        let replay_outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .policy(reloaded.seed(), replay_policy)
            .fault_injector(replay_plan)
            .reset_sql(EVENTS_RESET_SQL)
            .worker(ids::WorkerId(1), {
                let url = base_url.clone();
                move |h| append_with_buggy_retry(h, url)
            })
            .run()
            .await
            .unwrap();

        assert_eq!(replay_outcome.broker.faults_fired.len(), 1);
        let replay_inv = check_no_duplicate_event_versions(&db).await;
        assert!(
            !replay_inv.is_held(),
            "expected deterministic replay to reproduce duplicate event violation"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn skip_locked_spin_poller_and_deadlock_detection() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();

        // Part 1: 3-worker SKIP LOCKED job claim under PCT with a tight YieldBudget.
        let total_jobs: i64 = 6;
        let pct_policy = pct::Pct::new(pct::PctConfig::with_params(
            ids::Seed(77),
            ids::PreemptionBound(2),
            ids::EstimatedSteps::DEFAULT,
            ids::YieldBudget::new(2).unwrap(),
        ));

        let mut claim_builder = sim::SimBuilder::try_new(&base_url).unwrap()
            .policy(ids::Seed(77), pct_policy)
            .reset_sql(
                "DROP TABLE IF EXISTS job_queue; \
                 CREATE TABLE job_queue ( \
                     id int PRIMARY KEY, \
                     state text NOT NULL DEFAULT 'available', \
                     claimed_by int, \
                     claim_count int NOT NULL DEFAULT 0 \
                 ); \
                 INSERT INTO job_queue (id) VALUES (1), (2), (3), (4), (5), (6);",
            );

        for worker_num in 1..=3u32 {
            let url = base_url.clone();
            claim_builder =
                claim_builder.worker(ids::WorkerId(worker_num), move |handle| async move {
                    let client = connect_worker(&handle, &url).await;
                    let mut empty_polls = 0u32;

                    loop {
                        client
                            .execute("BEGIN", &[])
                            .await
                            .map_err(|e| format!("begin: {e}"))?;
                        let claimed = client
                            .query_opt(
                                "SELECT id FROM job_queue \
                                 WHERE state = 'available' \
                                 ORDER BY id LIMIT 1 \
                                 FOR UPDATE SKIP LOCKED",
                                &[],
                            )
                            .await
                            .map_err(|e| format!("select: {e}"))?;

                        if let Some(row) = claimed {
                            empty_polls = 0;
                            let job_id: i32 = row.get(0);
                            client
                                .execute(
                                    "UPDATE job_queue \
                                     SET state = 'claimed', claimed_by = $1, claim_count = claim_count + 1 \
                                     WHERE id = $2",
                                    &[&(worker_num as i32), &job_id],
                                )
                                .await
                                .map_err(|e| format!("update: {e}"))?;
                            client
                                .execute("COMMIT", &[])
                                .await
                                .map_err(|e| format!("commit_after_update: {e}"))?;
                        } else {
                            client
                                .execute("COMMIT", &[])
                                .await
                                .map_err(|e| format!("commit_empty: {e}"))?;
                            empty_polls += 1;
                            if empty_polls >= 2 {
                                break;
                            }
                        }
                    }

                    let _ = handle.done().await;

                    Ok::<_, String>(())
                });
        }

        let claim_outcome = claim_builder.run().await.unwrap();
        for (worker_id, res) in &claim_outcome.worker_results {
            assert_eq!(
                res,
                &sim::WorkerResult::Ok,
                "worker {worker_id} failed: {res:?}"
            );
        }
        assert!(claim_outcome.broker.deadlocks.is_empty());

        let verify = db.connect().await.unwrap();
        let stats = verify
            .query_one(
                "SELECT count(*) FILTER (WHERE state = 'claimed'), \
                        count(*) FILTER (WHERE claim_count = 1) \
                 FROM job_queue",
                &[],
            )
            .await
            .unwrap();
        let claimed_count: i64 = stats.get(0);
        let exact_once_count: i64 = stats.get(1);
        assert_eq!(claimed_count, total_jobs);
        assert_eq!(exact_once_count, total_jobs);

        // Part 2: 2-worker lock-order inversion deadlock detected via pg_blocking_pids().
        let barrier = Arc::new(Barrier::new(2));
        let deadlock_outcome = sim::SimBuilder::try_new(&base_url).unwrap()
            .reset_sql(
                "DROP TABLE IF EXISTS dl_items; \
                 CREATE TABLE dl_items (id int PRIMARY KEY, val int NOT NULL); \
                 INSERT INTO dl_items VALUES (1, 0), (2, 0);",
            )
            .worker(ids::WorkerId(1), {
                let url = base_url.clone();
                let barrier = Arc::clone(&barrier);
                move |handle| async move {
                    let client = connect_worker(&handle, &url).await;
                    client
                        .simple_query("BEGIN")
                        .await
                        .map_err(|e| e.to_string())?;
                    client
                        .simple_query("UPDATE dl_items SET val = 1 WHERE id = 1")
                        .await
                        .map_err(|e| e.to_string())?;

                    barrier.wait().await;

                    // Expected to block on w2 and eventually hit PG's deadlock detector (or succeed if w2 aborts).
                    let _ = client
                        .simple_query("UPDATE dl_items SET val = 1 WHERE id = 2")
                        .await;
                    let _ = client.simple_query("ROLLBACK").await;
                    let _ = handle.done().await;

                    Ok::<_, String>(())
                }
            })
            .worker(ids::WorkerId(2), {
                let url = base_url.clone();
                let barrier = Arc::clone(&barrier);
                move |handle| async move {
                    let client = connect_worker(&handle, &url).await;
                    client
                        .simple_query("BEGIN")
                        .await
                        .map_err(|e| e.to_string())?;
                    client
                        .simple_query("UPDATE dl_items SET val = 2 WHERE id = 2")
                        .await
                        .map_err(|e| e.to_string())?;

                    barrier.wait().await;

                    let _ = client
                        .simple_query("UPDATE dl_items SET val = 2 WHERE id = 1")
                        .await;
                    let _ = client.simple_query("ROLLBACK").await;
                    let _ = handle.done().await;

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert!(
            !deadlock_outcome.broker.deadlocks.is_empty(),
            "expected pg_blocking_pids() cycle detection to record a deadlock; trace events: {:?}",
            deadlock_outcome.broker.trace.events()
        );
    })
    .await
    .unwrap();
}
