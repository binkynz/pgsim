//! End-to-end tests for the high-level `Scenario` facade, checkpoints, and `FaultRule`.

use std::num::NonZeroUsize;

use pgsim::{
    core::{choice, policy::dpor, trace},
    error, explore,
    prelude::*,
    sweep,
};

#[tokio::test]
async fn scenario_records_checkpoints_and_step_metadata_and_checks_workers() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let scenario = Scenario::try_new(&base_url)
            .unwrap()
            .seed(Seed(7))
            .reset_sql(
                "DROP TABLE IF EXISTS sc_chk; \
                 CREATE TABLE sc_chk (id int PRIMARY KEY);",
            )
            .worker(WorkerId(1), {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        worker.checkpoint("before_insert").await.unwrap();
                        client
                            .execute("INSERT INTO sc_chk VALUES (1)", &[])
                            .await
                            .unwrap();
                        worker.checkpoint("after_insert").await.unwrap();
                        worker.done().await.unwrap();

                        Ok::<_, String>(())
                    }
                }
            });

        let outcome = scenario.run().await.unwrap();
        let events = outcome.trace().events();

        let labels: Vec<&str> = events
            .iter()
            .filter_map(|ev| match ev {
                trace::TraceEvent::Checkpoint { label, .. } => Some(label.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(labels, vec!["before_insert", "after_insert"]);

        let has_meta = events.iter().any(|ev| match ev {
            trace::TraceEvent::Step {
                meta: Some(meta), ..
            } => !meta.commands.is_empty() && meta.tx_status.is_some(),
            _ => false,
        });
        assert!(
            has_meta,
            "expected enriched StepMetadata in trace: {events:?}"
        );

        // Failing worker causes Scenario::run() to return SimError::WorkerFailed.
        let failing =
            Scenario::try_new(&base_url)
                .unwrap()
                .worker(WorkerId(1), |worker| async move {
                    worker.done().await.unwrap();
                    Err::<(), _>("boom")
                });
        let err = failing.run().await.unwrap_err();
        assert!(
            matches!(
                err,
                error::SimError::WorkerFailed {
                    worker,
                    ref message
                } if worker == WorkerId(1) && message == "boom"
            ),
            "unexpected error: {err:?}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scenario_run_with_rules_targets_fingerprint_without_site_index() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let target_sql = "UPDATE sc_rules SET val = 2 WHERE id = 1";
        let target_fp = trace::SqlFingerprint::from_sql(target_sql);

        let scenario = Scenario::try_new(&base_url)
            .unwrap()
            .seed(Seed(11))
            .reset_sql(
                "DROP TABLE IF EXISTS sc_rules; \
                 CREATE TABLE sc_rules (id int PRIMARY KEY, val int); \
                 INSERT INTO sc_rules VALUES (1, 1);",
            )
            .worker(WorkerId(1), {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        client
                            .execute("SELECT val FROM sc_rules WHERE id = 1", &[])
                            .await
                            .unwrap();
                        let err = client
                            .execute(target_sql, &[])
                            .await
                            .expect_err("rule should inject 40P01 on target SQL");
                        let code = err
                            .as_db_error()
                            .map(|db_err| db_err.code().code().to_owned());
                        worker.done().await.unwrap();

                        assert_eq!(code.as_deref(), Some("40P01"));
                        Ok::<_, String>(())
                    }
                }
            });

        let outcome = scenario
            .run_with_rules(vec![
                FaultRule::new(FaultKind::DeadlockDetected)
                    .with_worker(WorkerId(1))
                    .with_site_kind(SiteKind::ExecutableQuery)
                    .with_fingerprint(target_fp),
            ])
            .await
            .unwrap();

        assert_eq!(outcome.broker.faults_fired.len(), 1);
        assert_eq!(
            outcome.broker.faults_fired[0].kind,
            FaultKind::DeadlockDetected
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scenario_sweep_auto_shrink_save_trace_and_replay_file() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let trace_path =
            std::env::temp_dir().join(format!("pgsim-scenario-sweep-{}.trace", std::process::id()));
        let _ = std::fs::remove_file(&trace_path);

        let scenario = Scenario::try_new(&base_url)
            .unwrap()
            .seed(Seed(19))
            .reset_sql(
                "DROP TABLE IF EXISTS sc_sweep; \
                 CREATE TABLE sc_sweep (id int PRIMARY KEY);",
            )
            .worker(WorkerId(1), {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        let res = client.execute("INSERT INTO sc_sweep VALUES (1)", &[]).await;
                        worker.done().await.unwrap();

                        res.map(|_| ()).map_err(|err| err.to_string())
                    }
                }
            });

        let res = scenario
            .sweep()
            .faults([FaultKind::DeadlockDetected])
            .auto_shrink()
            .save_trace(&trace_path)
            .run(|out| async move {
                if out.all_workers_ok() {
                    InvariantStatus::Held
                } else {
                    InvariantStatus::Violated("worker hit injected fault".to_owned())
                }
            })
            .await
            .unwrap();

        assert!(matches!(
            res.sweep,
            sweep::SweepOutcome::FailureFound { .. }
        ));
        assert!(res.shrunk.is_some());
        assert!(trace_path.exists());

        let replayed = scenario.replay_file(&trace_path).await.unwrap();
        let _ = std::fs::remove_file(&trace_path);
        assert!(!replayed.all_workers_ok());
        assert_eq!(replayed.broker.faults_fired.len(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scenario_explore_enables_relation_lock_observation_automatically() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let scenario = Scenario::try_new(&base_url)
            .unwrap()
            .seed(Seed(23))
            .lock_observation(LockObservationMode::WaitOnly)
            .reset_sql(
                "DROP TABLE IF EXISTS sc_exp; \
                 CREATE TABLE sc_exp (id int PRIMARY KEY, v int); \
                 INSERT INTO sc_exp VALUES (1, 0);",
            )
            .worker(WorkerId(1), {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        client
                            .execute("UPDATE sc_exp SET v = v + 1 WHERE id = 1", &[])
                            .await
                            .unwrap();
                        worker.done().await.unwrap();

                        Ok::<_, String>(())
                    }
                }
            })
            .worker(WorkerId(2), {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        client
                            .execute("SELECT v FROM sc_exp WHERE id = 1", &[])
                            .await
                            .unwrap();
                        worker.done().await.unwrap();

                        Ok::<_, String>(())
                    }
                }
            });

        let cfg = explore::BoundedExhaustiveConfig::new(
            choice::ChoiceBounds::new(0, NonZeroUsize::new(1).unwrap()),
            dpor::DporConfig::new(NonZeroUsize::new(2).unwrap()),
        );
        let outcome = scenario
            .explore()
            .config(cfg)
            .run(|out| async move {
                assert!(
                    !out.broker.step_accesses.is_empty(),
                    "Scenario::explore must enable WaitAndRelationLocks automatically"
                );
                InvariantStatus::Held
            })
            .await
            .unwrap();

        assert!(matches!(
            outcome.explore,
            explore::BoundedExhaustiveOutcome::AllPassed { .. }
        ));
    })
    .await
    .unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn scenario_explore_catches_lost_update_without_gate_table() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let init = db.connect().await.unwrap();
        init.batch_execute(
            "CREATE TABLE IF NOT EXISTS sc_lu_nogate (id int PRIMARY KEY, balance int NOT NULL);",
        )
        .await
        .unwrap();
        drop(init);

        let scenario = Scenario::try_new(db.database_url())
            .unwrap()
            .seed(Seed(37))
            .reset_sql(
                "TRUNCATE TABLE sc_lu_nogate; \
                 INSERT INTO sc_lu_nogate VALUES (1, 0);",
            )
            .workers(2, |worker| async move {
                let client = worker.connect().await?;
                let rows = client
                    .simple_query("BEGIN; SELECT balance FROM sc_lu_nogate WHERE id = 1;")
                    .await?;
                let current = rows
                    .iter()
                    .find_map(|msg| match msg {
                        tokio_postgres::SimpleQueryMessage::Row(row) => {
                            row.get(0).and_then(|val| val.parse::<i64>().ok())
                        }
                        _ => None,
                    })
                    .unwrap();
                let next = current + 10;
                client
                    .simple_query(&format!(
                        "UPDATE sc_lu_nogate SET balance = {next} WHERE id = 1; COMMIT;"
                    ))
                    .await?;

                Ok::<_, pgsim::error::SimError>(())
            });

        let outcome = scenario
            .explore()
            .max_runs(16)
            .max_steps(64)
            .max_choice_depth(0)
            .max_choice_runs(1)
            .check(|ctx| async move {
                let balance: i64 = ctx
                    .query_scalar("SELECT balance::bigint FROM sc_lu_nogate WHERE id = 1")
                    .await?;
                if balance == 20 {
                    Ok::<_, pgsim::error::SimError>(InvariantStatus::ok())
                } else {
                    Ok(ctx.violated(format!("lost update: expected 20, got {balance}")))
                }
            })
            .await
            .unwrap();

        match outcome.explore {
            explore::BoundedExhaustiveOutcome::FailureFound { reason, .. } => {
                assert!(
                    reason.contains("lost update"),
                    "unexpected violation reason: {reason}"
                );
            }
            other => panic!("expected lost update FailureFound without gate table, got {other:?}"),
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scenario_run_honors_worker_errors_fail_and_default_ignore() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let failing = Scenario::try_new(db.database_url())
            .unwrap()
            .seed(Seed(41))
            .worker(WorkerId(1), |_worker| async move { Err::<(), _>("boom") });

        // By default, .run() passes worker failures to the closure.
        let passed = failing
            .sweep()
            .faults([])
            .run(|out| async move {
                assert!(!out.all_workers_ok());
                InvariantStatus::Held
            })
            .await
            .unwrap();
        assert!(matches!(
            passed.sweep,
            sweep::SweepOutcome::AllPassed { .. }
        ));

        // Explicit .worker_errors(WorkerErrorHandling::Fail) short-circuits .run().
        let failed = failing
            .sweep()
            .faults([])
            .worker_errors(WorkerErrorHandling::Fail)
            .run(|_out| async move {
                panic!("closure must not run when WorkerErrorHandling::Fail is set");
                #[allow(unreachable_code)]
                InvariantStatus::Held
            })
            .await
            .unwrap();
        assert!(matches!(
            failed.sweep,
            sweep::SweepOutcome::BaselineFailed { ref reason, .. }
                if reason.contains("w1 failed: boom")
        ));
    })
    .await
    .unwrap();
}
