//! End-to-end tests for `any()` choice exploration, replay, and lock-driven DPOR on real PG.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use pgsim::{
    core::{
        choice, ids,
        policy::{dpor, scripted},
        trace,
    },
    explore, sim, sweep, worker as sim_worker,
};
use tokio::sync::{Barrier, Notify};

use super::wait_helpers;

#[tokio::test]
async fn choice_tree_discovers_hidden_branch_and_replays_deterministically() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let cfg = explore::BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(2, std::num::NonZeroUsize::new(16).unwrap()),
            dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap()),
        );
        let explorer = explore::BoundedExhaustiveRunner::new(cfg);

        let result = explorer
            .run(
                |plan| {
                    let url = base_url.clone();
                    async move {
                        let (tape, policy) = plan.into_parts();

                        sim::SimBuilder::try_new(&url).unwrap()
                            .policy(ids::Seed(7), policy)
                            .choice_oracle(tape)
                            .reset_sql(
                                "DROP TABLE IF EXISTS choice_hits; \
                                 CREATE TABLE choice_hits (mode text NOT NULL, val int NOT NULL);",
                            )
                            .worker(ids::WorkerId(1), {
                                let w_url = url.clone();
                                move |worker| async move {
                                    let conn_url = worker.connection_url(&w_url).unwrap();
                                    let client =
                                        pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
                                    let mode = *worker.any_choice(&["safe", "buggy"]).await.unwrap();
                                    let val = worker.any_range(0..2).await.unwrap();
                                    let sql = format!(
                                        "INSERT INTO choice_hits (mode, val) VALUES ('{mode}', {val})"
                                    );

                                    client.batch_execute(&sql).await.unwrap();
                                    worker.done().await.unwrap();

                                    Ok::<_, String>(())
                                }
                            })
                            .run_with_policy()
                            .await
                            .into_dpor_outcome()
                    }
                },
                |outcome| {
                    let hit_bug = outcome.broker.choices.len() == 2
                        && outcome.broker.choices[0].value() == choice::ChoiceValue(1)
                        && outcome.broker.choices[1].value() == choice::ChoiceValue(1);

                    if hit_bug {
                        sweep::InvariantStatus::Violated("buggy branch (1, 1)".to_owned())
                    } else {
                        sweep::InvariantStatus::Held
                    }
                },
            )
            .await
            .unwrap();

        let (failing_choices, failing_trace) = match result {
            explore::ExploreOutcome::FailureFound {
                choices,
                outcome,
                reason,
                ..
            } => {
                assert_eq!(reason, "buggy branch (1, 1)");
                (choices, outcome.broker.trace)
            }
            other => panic!("expected FailureFound, got {other:?}"),
        };

        let choice_events: Vec<_> = failing_trace
            .events()
            .iter()
            .filter(|e| matches!(e, trace::TraceEvent::ChoiceMade { .. }))
            .collect();
        assert_eq!(choice_events.len(), 2);
        assert_eq!(failing_trace.to_choice_decisions(), failing_choices);

        // Deterministic replay using Scripted schedule + ScriptedChoices extracted from trace.
        let replay_steps = failing_trace.to_scripted_steps();
        let replay_choices = failing_trace.to_choice_decisions();
        let replay_outcome = sim::SimBuilder::try_new(&base_url).unwrap()
            .policy(ids::Seed(7), scripted::Scripted::new(replay_steps))
            .choice_oracle(choice::ScriptedChoices::new(replay_choices))
            .reset_sql(
                "DROP TABLE IF EXISTS choice_hits; \
                 CREATE TABLE choice_hits (mode text NOT NULL, val int NOT NULL);",
            )
            .worker(ids::WorkerId(1), {
                let w_url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&w_url).unwrap();
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
                    let mode = *worker.any_choice(&["safe", "buggy"]).await.unwrap();
                    let val = worker.any_range(0..2).await.unwrap();

                    assert_eq!(mode, "buggy");
                    assert_eq!(val, 1);

                    let sql = format!("INSERT INTO choice_hits (mode, val) VALUES ('{mode}', {val})");
                    client.batch_execute(&sql).await.unwrap();
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert_eq!(replay_outcome.broker.choices, failing_choices);
        let verify = db.connect().await.unwrap();
        let row = verify
            .query_one("SELECT mode, val FROM choice_hits", &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, String>(0), "buggy");
        assert_eq!(row.get::<_, i32>(1), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dpor_prunes_disjoint_table_transactions_on_real_postgres() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let cfg = explore::BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(0, std::num::NonZeroUsize::new(4).unwrap()),
            dpor::DporConfig::new(std::num::NonZeroUsize::new(8).unwrap()),
        );
        let explorer = explore::BoundedExhaustiveRunner::new(cfg);
        let observed_traces = Arc::new(Mutex::new(Vec::new()));
        let observed_ref = Arc::clone(&observed_traces);

        let init = db.connect().await.unwrap();
        init.batch_execute(
            "CREATE TABLE IF NOT EXISTS dpor_a (id int PRIMARY KEY, v int NOT NULL); \
             CREATE TABLE IF NOT EXISTS dpor_b (id int PRIMARY KEY, v int NOT NULL); \
             CREATE TABLE IF NOT EXISTS dpor_gate (id int PRIMARY KEY, v int NOT NULL);",
        )
        .await
        .unwrap();
        drop(init);

        let result = explorer
            .run(
                |plan| {
                    let url = base_url.clone();
                    let obs = Arc::clone(&observed_ref);
                    async move {
                        let (tape, policy) = plan.into_parts();
                        let started = Arc::new(Notify::new());
                        let started_w2 = Arc::clone(&started);

                        let dpor_out = sim::SimBuilder::try_new(&url).unwrap()
                            .policy(ids::Seed(11), policy)
                            .lock_observation(pgsim::LockObservationMode::WaitAndRelationLocks)
                            .choice_oracle(tape)
                            .reset_sql(
                                "TRUNCATE TABLE dpor_a, dpor_b, dpor_gate; \
                                 INSERT INTO dpor_a VALUES (1, 0); \
                                 INSERT INTO dpor_b VALUES (1, 0); \
                                 INSERT INTO dpor_gate VALUES (1, 0);",
                            )
                            .worker(ids::WorkerId(1), {
                                let w_url = url.clone();
                                move |worker| async move {
                                    wait_helpers::DporGateFixture::new("dpor_gate", started)
                                        .run_w1_with_cleanup(
                                            worker,
                                            w_url,
                                            Some(
                                                "BEGIN; SELECT id FROM dpor_a WHERE id = 1; \
                                                 UPDATE dpor_gate SET v = 1 WHERE id = 1;"
                                                    .to_owned(),
                                            ),
                                            wait_helpers::GateCleanup::CommitAfterTx,
                                            |c1b| async move {
                                                c1b.simple_query(
                                                    "BEGIN; UPDATE dpor_a SET v = 1 WHERE id = 1;",
                                                )
                                                .await
                                                .unwrap();
                                                c1b.simple_query("COMMIT;").await.unwrap();
                                                Ok(())
                                            },
                                        )
                                        .await
                                }
                            })
                            .worker(ids::WorkerId(2), {
                                let w_url = url.clone();
                                move |worker| async move {
                                    let conn_url = worker.connection_url(&w_url).unwrap();
                                    let c2 = pgsim_testdb::TestDb::connect_url(&conn_url)
                                        .await
                                        .unwrap();

                                    started_w2.notified().await;
                                    c2.simple_query("BEGIN; UPDATE dpor_b SET v = 2 WHERE id = 1;")
                                        .await
                                        .unwrap();
                                    c2.simple_query("COMMIT;").await.unwrap();
                                    worker.done().await.unwrap();

                                    Ok::<_, String>(())
                                }
                            })
                            .run_with_policy()
                            .await
                            .into_dpor_outcome()?;

                        if let explore::DporRunOutcome::Completed { outcome, policy } = &dpor_out {
                            obs.lock()
                                .unwrap()
                                .push(policy.build_trace(&outcome.broker.step_accesses));
                        }

                        Ok::<_, pgsim::error::SimError>(dpor_out)
                    }
                },
                |_outcome| sweep::InvariantStatus::Held,
            )
            .await
            .unwrap();

        match result {
            explore::ExploreOutcome::AllPassed {
                runs_executed,
                pruned_branches,
                ..
            } => {
                assert!(
                    runs_executed == 1 || pruned_branches > 0,
                    "expected DPOR pruning on disjoint tables, got runs={runs_executed}, pruned={pruned_branches}"
                );
                assert_eq!(runs_executed, 1);
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }

        let run_trace = {
            let runs = observed_traces.lock().unwrap();
            assert_eq!(runs.len(), 1);
            runs[0].clone()
        };
        assert!(
            run_trace.steps().iter().any(|rec| rec.enabled.len() >= 2),
            "expected at least one step with both workers simultaneously runnable, got {:?}",
            run_trace.steps()
        );
        assert!(
            run_trace.steps().iter().all(|rec| !rec.access.is_opaque()),
            "expected all steps on open transactions to have non-opaque lock footprints, got {:?}",
            run_trace.steps()
        );

        let verify = db.connect().await.unwrap();
        let a_oid_raw: i64 = verify
            .query_one("SELECT 'dpor_a'::regclass::oid::int8", &[])
            .await
            .unwrap()
            .get(0);
        let a_oid = dpor::dependence::RelationOid(u32::try_from(a_oid_raw).unwrap());
        let w1_steps: Vec<_> = run_trace
            .steps()
            .iter()
            .filter(|rec| rec.worker == ids::WorkerId(1))
            .collect();
        // With per-PID tracking, c1b's COMMIT carries RowExclusive on dpor_a and c1a's COMMIT
        // carries only AccessShare on dpor_a (plus dpor_gate), without leaking RowExclusive.
        assert_eq!(w1_steps.len(), 4, "expected 4 w1 steps: {w1_steps:?}");
        for commit_step in [w1_steps[2], w1_steps[3]] {
            let relations = commit_step
                .access
                .relations()
                .unwrap_or_else(|| panic!("expected Observed footprint, got {commit_step:?}"));
            assert!(
                relations.contains_key(&a_oid),
                "expected dpor_a lock: {commit_step:?}"
            );
        }
        let c1a_commit_modes = &w1_steps[3]
            .access
            .relations()
            .unwrap_or_else(|| panic!("expected Observed footprint, got {:?}", w1_steps[3]))
            [&a_oid];
        assert!(
            !c1a_commit_modes.contains(&dpor::dependence::PgLockMode::RowExclusive),
            "c1b's RowExclusive leaked into c1a's COMMIT: {c1a_commit_modes:?}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dpor_explores_conflicting_same_table_write_race_on_real_postgres() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let cfg = explore::BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(0, std::num::NonZeroUsize::new(4).unwrap()),
            dpor::DporConfig::new(std::num::NonZeroUsize::new(8).unwrap()),
        );
        let explorer = explore::BoundedExhaustiveRunner::new(cfg);
        let verify_client = db.connect().await.unwrap();
        verify_client
            .batch_execute(
                "CREATE TABLE IF NOT EXISTS dpor_log (seq bigserial PRIMARY KEY, writer int NOT NULL); \
                 CREATE TABLE IF NOT EXISTS dpor_log_gate (id int PRIMARY KEY, v int NOT NULL);",
            )
            .await
            .unwrap();

        let result = explorer
            .run_async(
                |plan| {
                    let url = base_url.clone();
                    async move {
                        let (tape, policy) = plan.into_parts();
                        let started = Arc::new(Notify::new());
                        let started_w2 = Arc::clone(&started);
                        let both_inserted = Arc::new(Barrier::new(2));
                        let both_inserted_w2 = Arc::clone(&both_inserted);
                        let w1_committed = Arc::new(Notify::new());
                        let w1_committed_w2 = Arc::clone(&w1_committed);

                        sim::SimBuilder::try_new(&url).unwrap()
                            .policy(ids::Seed(23), policy)
                            .lock_observation(pgsim::LockObservationMode::WaitAndRelationLocks)
                            .choice_oracle(tape)
                            .reset_sql(
                                "TRUNCATE TABLE dpor_log RESTART IDENTITY; \
                                 TRUNCATE TABLE dpor_log_gate; \
                                 INSERT INTO dpor_log_gate VALUES (1, 0);",
                            )
                            .worker(ids::WorkerId(1), {
                                let w_url = url.clone();
                                move |worker| async move {
                                    let conn_url = worker.connection_url(&w_url).unwrap();
                                    let c1a = pgsim_testdb::TestDb::connect_url(&conn_url)
                                        .await
                                        .unwrap();
                                    let c1b = pgsim_testdb::TestDb::connect_url(&conn_url)
                                        .await
                                        .unwrap();
                                    let gate = pgsim_testdb::TestDb::connect_url(&w_url)
                                        .await
                                        .unwrap();

                                    gate.batch_execute(
                                        "BEGIN; SELECT id FROM dpor_log_gate WHERE id = 1 FOR UPDATE;",
                                    )
                                    .await
                                    .unwrap();

                                    // Hold c1a in-flight deterministically on dpor_log_gate until
                                    // both c1b and w2 are queued at the broker for step 1.
                                    let hold = tokio::spawn(async move {
                                        c1a.simple_query(
                                            "BEGIN; SELECT writer FROM dpor_log; \
                                             UPDATE dpor_log_gate SET v = 1 WHERE id = 1;",
                                        )
                                        .await
                                        .unwrap();
                                        c1a
                                    });

                                    wait_helpers::wait_for_pg_lock_wait(
                                        &w_url,
                                        worker.application_name(),
                                    )
                                    .await;
                                    started.notify_one();

                                    let c1b_task = tokio::spawn(async move {
                                        c1b.simple_query(
                                            "BEGIN; INSERT INTO dpor_log (writer) VALUES (1);",
                                        )
                                        .await
                                        .unwrap();
                                        c1b
                                    });

                                    wait_helpers::wait_for_queued_workers(
                                        &worker,
                                        &[ids::WorkerId(1), ids::WorkerId(2)],
                                    )
                                    .await;
                                    gate.batch_execute("COMMIT;").await.unwrap();
                                    drop(gate);

                                    let c1b = c1b_task.await.unwrap();
                                    // Keep both INSERTs open until both complete so the only
                                    // multi-worker choice point is step 1 (c1b vs c2).
                                    both_inserted.wait().await;
                                    c1b.simple_query("COMMIT;").await.unwrap();
                                    w1_committed.notify_one();

                                    let c1a = hold.await.unwrap();
                                    c1a.simple_query("COMMIT;").await.unwrap();
                                    worker.done().await.unwrap();

                                    Ok::<_, String>(())
                                }
                            })
                            .worker(ids::WorkerId(2), {
                                let w_url = url.clone();
                                move |worker| async move {
                                    let conn_url = worker.connection_url(&w_url).unwrap();
                                    let c2 = pgsim_testdb::TestDb::connect_url(&conn_url)
                                        .await
                                        .unwrap();

                                    started_w2.notified().await;
                                    c2.simple_query(
                                        "BEGIN; INSERT INTO dpor_log (writer) VALUES (2);",
                                    )
                                    .await
                                    .unwrap();
                                    both_inserted_w2.wait().await;
                                    w1_committed_w2.notified().await;
                                    c2.simple_query("COMMIT;").await.unwrap();
                                    worker.done().await.unwrap();

                                    Ok::<_, String>(())
                                }
                            })
                            .run_with_policy()
                            .await
                            .into_dpor_outcome()
                    }
                },
                |_outcome| {
                    let verify = &verify_client;
                    async move {
                        let first_writer: i32 = verify
                            .query_one(
                                "SELECT writer FROM dpor_log ORDER BY seq ASC LIMIT 1",
                                &[],
                            )
                            .await
                            .unwrap()
                            .get(0);

                        if first_writer == 1 {
                            sweep::InvariantStatus::Held
                        } else {
                            sweep::InvariantStatus::Violated(format!(
                                "worker 2 wrote first (first_writer={first_writer})"
                            ))
                        }
                    }
                },
            )
            .await
            .unwrap();

        match result {
            explore::ExploreOutcome::FailureFound {
                run_index, reason, ..
            } => {
                assert!(run_index >= 1, "expected DPOR backtrack run to catch race");
                assert!(reason.contains("worker 2 wrote first"), "reason={reason}");
            }
            other => panic!("expected FailureFound, got {other:?}"),
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dpor_prefix_arrival_grace_waits_for_delayed_forced_prefix_worker() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let init = db.connect().await.unwrap();
        init.batch_execute(
            "CREATE TABLE IF NOT EXISTS dpor_grace (id int PRIMARY KEY, v int NOT NULL);",
        )
        .await
        .unwrap();
        drop(init);

        let cfg = explore::BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(0, std::num::NonZeroUsize::new(4).unwrap()),
            dpor::DporConfig::new(std::num::NonZeroUsize::new(8).unwrap()),
        )
        .with_divergence_policy(explore::ExploreDivergence::FailFast);
        let explorer = explore::BoundedExhaustiveRunner::new(cfg);

        let outcome = explorer
            .run(
                |plan| {
                    let url = base_url.clone();
                    async move {
                        let (tape, policy) = plan.into_parts();
                        let w1_arrived = Arc::new(Notify::new());
                        let w1_arrived_w2 = Arc::clone(&w1_arrived);

                        sim::SimBuilder::try_new(&url)
                            .unwrap()
                            .policy(ids::Seed(31), policy)
                            .prefix_arrival_timeout(std::time::Duration::from_secs(2))
                            .lock_observation(pgsim::LockObservationMode::WaitAndRelationLocks)
                            .choice_oracle(tape)
                            .reset_sql(
                                "TRUNCATE TABLE dpor_grace; INSERT INTO dpor_grace VALUES (1, 0);",
                            )
                            .worker(ids::WorkerId(1), {
                                let w_url = url.clone();
                                move |worker| async move {
                                    let conn_url = worker.connection_url(&w_url).unwrap();
                                    let client =
                                        pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                                    // Worker 1 arrives first and notifies worker 2 to connect after
                                    // a deliberate delay. On the backtrack branch [w2], the broker
                                    // must hold w1 under the prefix arrival grace timer instead of
                                    // emitting ScheduleDiverged.
                                    w1_arrived.notify_one();
                                    client
                                        .simple_query(
                                            "BEGIN; UPDATE dpor_grace SET v = 1 WHERE id = 1;",
                                        )
                                        .await
                                        .unwrap();
                                    client.simple_query("COMMIT;").await.unwrap();
                                    worker.done().await.unwrap();

                                    Ok::<_, String>(())
                                }
                            })
                            .worker(ids::WorkerId(2), {
                                let w_url = url.clone();
                                move |worker| async move {
                                    w1_arrived_w2.notified().await;
                                    tokio::time::sleep(std::time::Duration::from_millis(60)).await;

                                    let conn_url = worker.connection_url(&w_url).unwrap();
                                    let client =
                                        pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
                                    client
                                        .simple_query(
                                            "BEGIN; UPDATE dpor_grace SET v = 2 WHERE id = 1;",
                                        )
                                        .await
                                        .unwrap();
                                    client.simple_query("COMMIT;").await.unwrap();
                                    worker.done().await.unwrap();

                                    Ok::<_, String>(())
                                }
                            })
                            .run_with_policy()
                            .await
                            .into_dpor_outcome()
                    }
                },
                |_outcome| sweep::InvariantStatus::Held,
            )
            .await
            .unwrap();

        match outcome {
            explore::ExploreOutcome::AllPassed {
                runs_executed,
                diverged_branches,
                ..
            } => {
                assert!(runs_executed >= 1);
                assert_eq!(diverged_branches, 0);
            }
            other => panic!("expected AllPassed, got {other:?}"),
        }
    })
    .await
    .unwrap();
}

async fn run_advisory_pair_worker1(
    worker: sim_worker::WorkerHandle,
    w_url: String,
    w1_sql: String,
    started: Arc<Notify>,
) -> Result<(), String> {
    wait_helpers::DporGateFixture::new("dpor_adv_gate", started)
        .run_w1(worker, w_url, None, move |c1b| async move {
            c1b.simple_query(&w1_sql).await.unwrap();
            c1b.simple_query("COMMIT;").await.unwrap();
            Ok(())
        })
        .await
}

async fn run_advisory_pair_dpor(
    db: &pgsim_testdb::TestDb,
    seed: u64,
    w1_lock_sql: &str,
    w2_lock_sql: &str,
) -> (explore::ExploreOutcome, Vec<dpor::DporRunTrace>) {
    let base_url = db.database_url().to_owned();
    let cfg = explore::BoundedExhaustiveConfig::new(
        choice::ChoiceBounds::new(0, std::num::NonZeroUsize::new(4).unwrap()),
        dpor::DporConfig::new(std::num::NonZeroUsize::new(8).unwrap()),
    );
    let explorer = explore::BoundedExhaustiveRunner::new(cfg);
    let observed_traces = Arc::new(Mutex::new(Vec::new()));
    let observed_ref = Arc::clone(&observed_traces);
    let w1_sql = format!("BEGIN; {w1_lock_sql}");
    let w2_sql = format!("BEGIN; {w2_lock_sql}");

    let init = db.connect().await.unwrap();
    init.batch_execute(
        "CREATE TABLE IF NOT EXISTS dpor_adv_gate (id int PRIMARY KEY, v int NOT NULL);",
    )
    .await
    .unwrap();
    drop(init);

    let outcome = explorer
        .run(
            |plan| {
                let url = base_url.clone();
                let obs = Arc::clone(&observed_ref);
                let w1_sql = w1_sql.clone();
                let w2_sql = w2_sql.clone();
                async move {
                    let (tape, policy) = plan.into_parts();
                    let started = Arc::new(Notify::new());
                    let started_w2 = Arc::clone(&started);

                    let dpor_out = sim::SimBuilder::try_new(&url)
                        .unwrap()
                        .policy(ids::Seed(seed), policy)
                        .lock_observation(pgsim::LockObservationMode::WaitAndRelationLocks)
                        .choice_oracle(tape)
                        .reset_sql(
                            "TRUNCATE TABLE dpor_adv_gate; \
                             INSERT INTO dpor_adv_gate VALUES (1, 0);",
                        )
                        .worker(ids::WorkerId(1), {
                            let w_url = url.clone();
                            move |worker| run_advisory_pair_worker1(worker, w_url, w1_sql, started)
                        })
                        .worker(ids::WorkerId(2), {
                            let w_url = url.clone();
                            move |worker| async move {
                                let conn_url = worker.connection_url(&w_url).unwrap();
                                let c2 =
                                    pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                                started_w2.notified().await;
                                c2.simple_query(&w2_sql).await.unwrap();
                                c2.simple_query("COMMIT;").await.unwrap();
                                worker.done().await.unwrap();

                                Ok::<_, String>(())
                            }
                        })
                        .run_with_policy()
                        .await
                        .into_dpor_outcome()?;

                    if let explore::DporRunOutcome::Completed { outcome, policy } = &dpor_out {
                        obs.lock()
                            .unwrap()
                            .push(policy.build_trace(&outcome.broker.step_accesses));
                    }

                    Ok::<_, pgsim::error::SimError>(dpor_out)
                }
            },
            |_outcome| sweep::InvariantStatus::Held,
        )
        .await
        .unwrap();

    let traces = observed_traces.lock().unwrap().clone();

    (outcome, traces)
}

fn first_advisory_worker_order(
    trace: &dpor::DporRunTrace,
    expected_key: dpor::dependence::AdvisoryLockKey,
) -> Vec<ids::WorkerId> {
    let mut order = Vec::new();

    for rec in trace.steps() {
        let holds_key = rec
            .access
            .advisory()
            .is_some_and(|advisory| advisory.contains_key(&expected_key));

        if holds_key && !order.contains(&rec.worker) {
            order.push(rec.worker);
        }
    }

    order
}

fn has_advisory_lock(
    fp: &dpor::dependence::AccessFootprint,
    expected_key: dpor::dependence::AdvisoryLockKey,
    expected_mode: dpor::dependence::AdvisoryLockMode,
) -> bool {
    fp.advisory().is_some_and(|advisory| {
        advisory
            .get(&expected_key)
            .is_some_and(|modes| modes.contains(&expected_mode))
    })
}

struct AdvisoryCase {
    name: &'static str,
    seed: u64,
    w1_sql: &'static str,
    w2_sql: &'static str,
    w1_key: dpor::dependence::AdvisoryLockKey,
    w1_mode: dpor::dependence::AdvisoryLockMode,
    w2_key: dpor::dependence::AdvisoryLockKey,
    w2_mode: dpor::dependence::AdvisoryLockMode,
    expect_conflicts: bool,
}

#[tokio::test]
async fn dpor_advisory_lock_matrix_on_real_postgres() {
    let key = |objid: u32| dpor::dependence::AdvisoryLockKey::BigInt(i64::from(objid));
    let cases = [
        AdvisoryCase {
            name: "disjoint_exclusive",
            seed: 41,
            w1_sql: "SELECT pg_advisory_xact_lock(1);",
            w2_sql: "SELECT pg_advisory_xact_lock(2);",
            w1_key: key(1),
            w1_mode: dpor::dependence::AdvisoryLockMode::Exclusive,
            w2_key: key(2),
            w2_mode: dpor::dependence::AdvisoryLockMode::Exclusive,
            expect_conflicts: false,
        },
        AdvisoryCase {
            name: "conflicting_exclusive",
            seed: 43,
            w1_sql: "SELECT pg_advisory_xact_lock(1);",
            w2_sql: "SELECT pg_advisory_xact_lock(1);",
            w1_key: key(1),
            w1_mode: dpor::dependence::AdvisoryLockMode::Exclusive,
            w2_key: key(1),
            w2_mode: dpor::dependence::AdvisoryLockMode::Exclusive,
            expect_conflicts: true,
        },
        AdvisoryCase {
            name: "shared_commutes",
            seed: 47,
            w1_sql: "SELECT pg_advisory_xact_lock_shared(7);",
            w2_sql: "SELECT pg_advisory_xact_lock_shared(7);",
            w1_key: key(7),
            w1_mode: dpor::dependence::AdvisoryLockMode::Share,
            w2_key: key(7),
            w2_mode: dpor::dependence::AdvisoryLockMode::Share,
            expect_conflicts: false,
        },
        AdvisoryCase {
            name: "shared_vs_exclusive_conflicts",
            seed: 53,
            w1_sql: "SELECT pg_advisory_xact_lock_shared(7);",
            w2_sql: "SELECT pg_advisory_xact_lock(7);",
            w1_key: key(7),
            w1_mode: dpor::dependence::AdvisoryLockMode::Share,
            w2_key: key(7),
            w2_mode: dpor::dependence::AdvisoryLockMode::Exclusive,
            expect_conflicts: true,
        },
    ];

    pgsim_testdb::TestPostgres::with_db(move |db| async move {
        for case in cases {
            let (outcome, traces) =
                run_advisory_pair_dpor(&db, case.seed, case.w1_sql, case.w2_sql).await;

            match outcome {
                explore::ExploreOutcome::AllPassed { runs_executed, .. } => {
                    if case.expect_conflicts {
                        assert!(
                            runs_executed >= 2,
                            "{}: expected >= 2 runs, got {runs_executed}",
                            case.name
                        );
                    } else {
                        assert_eq!(
                            runs_executed, 1,
                            "{}: expected 1 pruned run, got {runs_executed}",
                            case.name
                        );
                    }
                }
                other => panic!("{}: expected AllPassed, got {other:?}", case.name),
            }

            assert!(
                traces.iter().all(|trace| {
                    let steps = trace.steps();
                    steps.iter().all(|rec| !rec.access.is_opaque())
                        && steps.iter().any(|rec| rec.enabled.len() >= 2)
                        && steps.iter().any(|rec| {
                            rec.worker == ids::WorkerId(1)
                                && has_advisory_lock(&rec.access, case.w1_key, case.w1_mode)
                        })
                        && steps.iter().any(|rec| {
                            rec.worker == ids::WorkerId(2)
                                && has_advisory_lock(&rec.access, case.w2_key, case.w2_mode)
                        })
                }),
                "{}: trace invariant failed: {traces:?}",
                case.name
            );

            if case.expect_conflicts {
                let orders: BTreeSet<Vec<ids::WorkerId>> = traces
                    .iter()
                    .map(|trace| first_advisory_worker_order(trace, case.w1_key))
                    .collect();
                assert!(
                    orders.contains(&vec![ids::WorkerId(1), ids::WorkerId(2)])
                        && orders.contains(&vec![ids::WorkerId(2), ids::WorkerId(1)]),
                    "{}: expected both worker orders, got {orders:?}",
                    case.name
                );
            }
        }
    })
    .await
    .unwrap();
}
