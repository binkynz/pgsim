//! End-to-end tests for the high-level `Scenario` facade, checkpoints, and `FaultRule`.

use pgsim::{
    LockObservationMode,
    core::{fault::SiteKind, policy::dpor, trace},
    error, explore,
    prelude::*,
    sweep, trace_io,
};

#[tokio::test]
async fn scenario_records_checkpoints_and_step_metadata_and_checks_workers() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let scenario = Scenario::connect(&base_url)
            .unwrap()
            .seed(7u64)
            .reset_sql(
                "DROP TABLE IF EXISTS sc_chk; \
                 CREATE TABLE sc_chk (id int PRIMARY KEY);",
            )
            .worker_at(1u32, {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        worker.checkpoint("before_insert").await?;
                        client.execute("INSERT INTO sc_chk VALUES (1)", &[]).await?;
                        worker.checkpoint("after_insert").await?;
                        worker.done().await?;

                        Ok(())
                    }
                }
            })
            .unwrap();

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
        let failing = Scenario::connect(&base_url)
            .unwrap()
            .worker_at(1u32, |worker| async move {
                worker.done().await?;
                Err("boom".into())
            })
            .unwrap();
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

        let scenario = Scenario::connect(&base_url)
            .unwrap()
            .seed(11u64)
            .reset_sql(
                "DROP TABLE IF EXISTS sc_rules; \
                 CREATE TABLE sc_rules (id int PRIMARY KEY, val int); \
                 INSERT INTO sc_rules VALUES (1, 1);",
            )
            .worker_at(1u32, {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        client
                            .execute("SELECT val FROM sc_rules WHERE id = 1", &[])
                            .await?;
                        let err = client
                            .execute(target_sql, &[])
                            .await
                            .expect_err("rule should inject 40P01 on target SQL");
                        let code = err
                            .as_db_error()
                            .map(|db_err| db_err.code().code().to_owned());
                        worker.done().await?;

                        assert_eq!(code.as_deref(), Some("40P01"));
                        Ok(())
                    }
                }
            })
            .unwrap();

        let outcome = scenario
            .run()
            .faults(vec![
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

        let scenario = Scenario::connect(&base_url)
            .unwrap()
            .seed(19u64)
            .reset_sql(
                "DROP TABLE IF EXISTS sc_sweep; \
                 CREATE TABLE sc_sweep (id int PRIMARY KEY);",
            )
            .worker_at(1u32, {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        let res = client.execute("INSERT INTO sc_sweep VALUES (1)", &[]).await;
                        worker.done().await?;

                        res.map(|_| ()).map_err(Into::into)
                    }
                }
            })
            .unwrap();

        let res = scenario
            .sweep()
            .faults(FaultKind::DeadlockDetected)
            .auto_shrink()
            .save_trace(&trace_path)
            .allow_worker_errors()
            .check(|ctx| async move {
                if ctx.outcome().all_workers_ok() {
                    Ok(())
                } else {
                    ctx.fail("worker hit injected fault")
                }
            })
            .await
            .unwrap();

        res.assert_failed();
        assert!(matches!(res, sweep::SweepOutcome::FailureFound { .. }));
        let shrunk = res.shrunk().expect("auto_shrink should produce outcome");
        assert!(
            shrunk.reproduced(),
            "initial failing trace must reproduce during auto_shrink"
        );
        assert!(
            shrunk.trace().is_some(),
            "reproducing 1-worker/1-fault trace should retain its trace"
        );
        assert_eq!(shrunk.final_size(), shrunk.initial_size());
        assert_eq!(res.trace_path(), Some(trace_path.as_path()));
        assert!(trace_path.exists());

        let disk_trace = trace_io::load_trace(&trace_path).unwrap();
        assert_eq!(Some(&disk_trace), res.failing_trace());

        let replayed = scenario
            .replay(&disk_trace)
            .allow_worker_errors()
            .await
            .unwrap();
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
        let scenario = Scenario::connect(&base_url)
            .unwrap()
            .seed(23u64)
            .lock_observation(LockObservationMode::WaitOnly)
            .reset_sql(
                "DROP TABLE IF EXISTS sc_exp; \
                 CREATE TABLE sc_exp (id int PRIMARY KEY, v int); \
                 INSERT INTO sc_exp VALUES (1, 0);",
            )
            .worker_at(1u32, {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        client
                            .execute("UPDATE sc_exp SET v = v + 1 WHERE id = 1", &[])
                            .await?;
                        worker.done().await?;

                        Ok(())
                    }
                }
            })
            .unwrap()
            .worker_at(2u32, {
                let url = base_url.clone();
                move |worker| {
                    let conn_url = worker.connection_url(&url).unwrap();
                    async move {
                        let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                        client
                            .execute("SELECT v FROM sc_exp WHERE id = 1", &[])
                            .await?;
                        worker.done().await?;

                        Ok(())
                    }
                }
            })
            .unwrap();

        let cfg = explore::BoundedExhaustiveConfig::new(
            ChoiceBounds::new(0, nz!(1)),
            dpor::DporConfig::new(nz!(2)),
        );
        let outcome = scenario
            .explore_with(cfg)
            .check(|ctx| async move {
                assert!(
                    !ctx.outcome().broker.step_accesses.is_empty(),
                    "Scenario::explore must enable WaitAndRelationLocks automatically"
                );
                Ok(())
            })
            .await
            .unwrap();

        outcome.assert_passed();
    })
    .await
    .unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn scenario_explore_catches_lost_update_without_gate_table() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(37u64)
            .setup_sql(
                "CREATE TABLE IF NOT EXISTS sc_lu_nogate (id int PRIMARY KEY, balance int NOT NULL);",
            )
            .reset_sql(
                "TRUNCATE TABLE sc_lu_nogate; \
                 INSERT INTO sc_lu_nogate VALUES (1, 0);",
            )
            .workers(nz!(2), |worker| async move {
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

                Ok(())
            });

        let outcome = scenario
            .explore()
            .max_dpor_runs(nz!(16))
            .max_steps(nz!(64))
            .choices(ChoiceBounds::new(0, nz!(1)))
            .check(|ctx| async move {
                let balance: i64 = ctx
                    .query_scalar("SELECT balance::bigint FROM sc_lu_nogate WHERE id = 1")
                    .await?;
                ctx.ensure_eq(balance, 20, "lost update")
            })
            .await
            .unwrap();

        outcome.assert_failed();
        assert!(
            outcome
                .failure_reason()
                .is_some_and(|r| r.contains("lost update")),
            "unexpected violation reason: {:?}",
            outcome.failure_reason()
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scenario_check_honors_worker_errors_fail_and_allow() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let failing = Scenario::connect(db.database_url())
            .unwrap()
            .seed(41u64)
            .worker_at(1u32, |_worker| async move { Err("boom".into()) })
            .unwrap();

        // By default, .check() fails immediately on worker error.
        let failed = failing
            .sweep()
            .faults(FaultKind::DeadlockDetected)
            .check(|_ctx| async move {
                panic!("closure must not run when WorkerErrors::Fail is set");
                #[allow(unreachable_code)]
                Ok(())
            })
            .await
            .unwrap();
        assert!(matches!(
            failed,
            sweep::SweepOutcome::BaselineFailed { ref reason, .. }
                if reason.contains("w1 failed: boom")
        ));

        // Explicit .allow_worker_errors() passes worker failures to the closure.
        let passed = failing
            .sweep()
            .faults(FaultKind::DeadlockDetected)
            .allow_worker_errors()
            .check(|ctx| async move {
                assert!(!ctx.outcome().all_workers_ok());
                Ok(())
            })
            .await
            .unwrap();
        passed.assert_passed();
    })
    .await
    .unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn scenario_auto_shrink_aborts_on_check_error_instead_of_reproducing() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = Arc::clone(&calls);

        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(53u64)
            .reset_sql(
                "DROP TABLE IF EXISTS sc_shrink_err; \
                 CREATE TABLE sc_shrink_err (id int PRIMARY KEY);",
            )
            .worker_at(1u32, |worker| async move {
                let client = worker.connect().await?;
                let _ = client
                    .execute("INSERT INTO sc_shrink_err VALUES (1)", &[])
                    .await;
                worker.done().await?;
                Ok(())
            })
            .unwrap();

        let err = scenario
            .sweep()
            .faults(FaultKind::DeadlockDetected)
            .auto_shrink()
            .allow_worker_errors()
            .check(move |ctx| {
                let n = calls_ref.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        return Ok(());
                    }

                    if n == 1 {
                        return ctx.fail("initial violation");
                    }

                    Err(CheckError::Sim(SimError::Check("sql check blew up".into())))
                }
            })
            .await
            .unwrap_err();

        assert!(
            matches!(err, SimError::Check(_)),
            "expected SimError::Check to abort auto_shrink, got {err:?}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "shrinking must stop immediately after the first check error"
        );
    })
    .await
    .unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn scenario_auto_shrink_overwrites_save_trace_with_minimized_trace() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let trace_path = std::env::temp_dir().join(format!(
            "pgsim-scenario-shrink-min-{}.trace",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&trace_path);

        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(61u64)
            .reset_sql(
                "DROP TABLE IF EXISTS sc_shrink_min; \
                 CREATE TABLE sc_shrink_min (id int PRIMARY KEY);",
            )
            .worker_at(1u32, |worker| async move {
                let client = worker.connect().await?;
                let _ = client
                    .execute("INSERT INTO sc_shrink_min VALUES (1)", &[])
                    .await;
                worker.done().await?;
                Ok(())
            })
            .unwrap()
            .worker_at(2u32, |worker| async move {
                let client = worker.connect().await?;
                let _ = client.execute("SELECT 1", &[]).await;
                worker.done().await?;
                Ok(())
            })
            .unwrap();

        let res = scenario
            .sweep()
            .faults(FaultKind::DeadlockDetected)
            .auto_shrink()
            .save_trace(&trace_path)
            .check(|ctx| async move {
                if ctx
                    .outcome()
                    .broker
                    .faults_fired
                    .iter()
                    .any(|f| f.worker == WorkerId(1))
                {
                    ctx.fail("worker 1 faulted")
                } else {
                    Ok(())
                }
            })
            .await
            .unwrap();

        let shrunk = res.shrunk().expect("auto_shrink should produce outcome");
        let min_trace = shrunk.trace().expect("minimized trace should be recorded");
        assert!(
            shrunk.final_size() < shrunk.initial_size(),
            "expected shrinking to drop noise worker: initial={} final={}",
            shrunk.initial_size(),
            shrunk.final_size()
        );
        assert_eq!(min_trace.workers(), &[WorkerId(1)]);

        let disk_trace = trace_io::load_trace(&trace_path).unwrap();
        let _ = std::fs::remove_file(&trace_path);
        assert_eq!(&disk_trace, min_trace);
        assert_eq!(res.failing_trace(), Some(min_trace));
        assert_eq!(res.trace_path(), Some(trace_path.as_path()));
    })
    .await
    .unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn check_context_reuses_upstream_connection_and_supports_params() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(59u64)
            .worker(|worker| async move {
                let client = worker.connect().await?;
                client.simple_query("SELECT 1").await?;
                Ok(())
            });

        let res = scenario
            .sweep()
            .faults(FaultKind::AmbiguousCommit)
            .check(|ctx| async move {
                let pid1: i32 = ctx.query_scalar("SELECT pg_backend_pid()").await?;
                let pid2: i32 = ctx
                    .query_scalar_with("SELECT pg_backend_pid() WHERE $1::int = 42", &[&42_i32])
                    .await?;

                ctx.ensure_eq(pid1, pid2, "reused backend pid")
            })
            .await
            .unwrap();

        res.assert_passed();
    })
    .await
    .unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn check_context_query_opt_all_scalar_opt_and_range_assertions() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(67u64)
            .setup_sql(
                "CREATE TABLE IF NOT EXISTS sc_chk_helpers (id int PRIMARY KEY, label text);",
            )
            .reset_sql(
                "TRUNCATE sc_chk_helpers; \
                 INSERT INTO sc_chk_helpers VALUES (1, 'alpha'), (2, NULL);",
            )
            .worker(|worker| async move {
                let client = worker.connect().await?;
                client.simple_query("SELECT 1").await?;
                Ok(())
            });

        let res = scenario
            .sweep()
            .faults(FaultKind::AmbiguousCommit)
            .check(|ctx| async move {
                let some_row = ctx
                    .query_opt("SELECT label FROM sc_chk_helpers WHERE id = $1", &[&1_i32])
                    .await?;
                ctx.ensure_eq(
                    some_row.and_then(|r| r.get::<_, Option<String>>(0)),
                    Some("alpha".to_owned()),
                    "query_opt some",
                )?;

                let none_row = ctx
                    .query_opt("SELECT label FROM sc_chk_helpers WHERE id = $1", &[&99_i32])
                    .await?;
                ctx.ensure_eq(none_row.is_none(), true, "query_opt none")?;

                let all_rows = ctx
                    .query_all("SELECT id FROM sc_chk_helpers ORDER BY id", &[])
                    .await?;
                let ids: Vec<i32> = all_rows.iter().map(|r| r.get(0)).collect();
                ctx.ensure_eq(ids, vec![1, 2], "query_all ids")?;

                let scalar_some: Option<i32> = ctx
                    .query_scalar_opt("SELECT id FROM sc_chk_helpers WHERE id = 1")
                    .await?;
                ctx.ensure_eq(scalar_some, Some(1), "query_scalar_opt some")?;

                let scalar_none: Option<i32> = ctx
                    .query_scalar_opt("SELECT id FROM sc_chk_helpers WHERE id = 99")
                    .await?;
                ctx.ensure_eq(scalar_none, None, "query_scalar_opt none")?;

                let scalar_null: Option<Option<String>> = ctx
                    .query_scalar_opt_with(
                        "SELECT label FROM sc_chk_helpers WHERE id = $1",
                        &[&2_i32],
                    )
                    .await?;
                ctx.ensure_eq(scalar_null, Some(None), "query_scalar_opt_with null")?;

                ctx.ensure_at_most(all_rows.len(), 2, "row cap")?;
                ctx.ensure_in_range(all_rows.len(), 1..=3, "row range")
            })
            .await
            .unwrap();

        res.assert_passed();
    })
    .await
    .unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn check_context_preserves_handle_on_sql_error_and_reconnects_after_terminate() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(71u64)
            .worker(|worker| async move {
                let client = worker.connect().await?;
                client.simple_query("SELECT 1").await?;
                Ok(())
            });

        let res = scenario
            .sweep()
            .faults(FaultKind::AmbiguousCommit)
            .check(|ctx| async move {
                let pid1: i32 = ctx.query_scalar("SELECT pg_backend_pid()").await?;

                let div_err = ctx.query_scalar::<i32>("SELECT 1 / 0").await;
                assert!(div_err.is_err(), "expected division-by-zero error");

                let pid_after_sql_err: i32 = ctx.query_scalar("SELECT pg_backend_pid()").await?;
                ctx.ensure_eq(
                    pid_after_sql_err,
                    pid1,
                    "non-close SQL error must not evict cached handle",
                )?;

                let admin = ctx.connect().await?;
                let terminated: bool = admin
                    .query_one("SELECT pg_terminate_backend($1)", &[&pid1])
                    .await?
                    .get(0);
                ctx.ensure_eq(terminated, true, "pg_terminate_backend should return true")?;

                let pid2 = match ctx.query_scalar::<i32>("SELECT pg_backend_pid()").await {
                    Ok(pid) => pid,
                    Err(_) => ctx.query_scalar::<i32>("SELECT pg_backend_pid()").await?,
                };
                ctx.ensure_ne(pid2, pid1, "reconnected handle must use a new backend pid")
            })
            .await
            .unwrap();

        res.assert_passed();
    })
    .await
    .unwrap();
}
