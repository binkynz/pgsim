//! End-to-end tests for wire coverage fidelity and coverage-guided search on real PostgreSQL.

use std::{sync::Arc, time::Duration};

use pgsim::{
    core::{choice, fault, ids, observer, policy},
    fuzz, sim, sweep,
    wire::{backend, frame, frontend, limits, sqlstate, version, wire},
};
use tokio::sync::Notify;

use super::wait_helpers;

async fn wait_for_worker_blocked(worker: &pgsim::worker::WorkerHandle, target: ids::WorkerId) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

    loop {
        let status = worker.status().await.unwrap();

        if status.workers.get(&target) == Some(&pgsim::core::coordinator::WorkerState::Blocked) {
            return;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {target} to become blocked; status={status:?}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn wire_coverage_captures_buckets_sqlstates_transitions_and_wait_edge() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let w1_locked = Arc::new(Notify::new());
        let w1_locked_w2 = Arc::clone(&w1_locked);
        let w2_blocked = Arc::new(Notify::new());
        let w2_blocked_w1 = Arc::clone(&w2_blocked);
        let fault_plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(7),
                kind: fault::FaultKind::DeadlockDetected,
            },
            fault::FaultPolicy::strict(),
        );

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .seed(ids::Seed(31))
            .wait_observation_delay(Duration::from_millis(5))
            .fault_injector(fault_plan)
            .reset_sql(
                "DROP TABLE IF EXISTS cov_items; \
                 CREATE TABLE cov_items (id int PRIMARY KEY, v int NOT NULL);",
            )
            .worker(w1, {
                let w_url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&w_url).unwrap();
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                    // Site 0: SELECT Zero (ExecutableQuery)
                    let _ = client
                        .simple_query("SELECT id FROM cov_items WHERE id = 999;")
                        .await
                        .unwrap();
                    // Site 1: INSERT Zero (ExecutableQuery)
                    let _ = client
                        .simple_query("INSERT INTO cov_items SELECT 99, 99 WHERE false;")
                        .await
                        .unwrap();
                    // Site 2/3 -> actually Site 3/4: INSERT One (ExecutableQuery + AutocommitDml)
                    let _ = client
                        .simple_query("INSERT INTO cov_items VALUES (1, 10);")
                        .await
                        .unwrap();
                    // Site 5/6: INSERT Many (ExecutableQuery + AutocommitDml)
                    let _ = client
                        .simple_query("INSERT INTO cov_items VALUES (2, 20), (3, 30);")
                        .await
                        .unwrap();
                    // Site 7: injected DeadlockDetected (40P01)
                    let injected_err = client
                        .simple_query("SELECT id FROM cov_items WHERE id = 1;")
                        .await
                        .unwrap_err();
                    assert_eq!(
                        injected_err.code().map(|c| c.code()),
                        Some(sqlstate::SqlState::DEADLOCK_DETECTED.as_str())
                    );

                    // UPDATE Zero, One, Many
                    let _ = client
                        .simple_query("UPDATE cov_items SET v = 0 WHERE id = 999;")
                        .await
                        .unwrap();
                    let _ = client
                        .simple_query("UPDATE cov_items SET v = 11 WHERE id = 1;")
                        .await
                        .unwrap();
                    let _ = client
                        .simple_query("UPDATE cov_items SET v = 99 WHERE id IN (2, 3);")
                        .await
                        .unwrap();

                    // SELECT One, Many
                    let _ = client
                        .simple_query("SELECT id FROM cov_items WHERE id = 1;")
                        .await
                        .unwrap();
                    let _ = client
                        .simple_query("SELECT id FROM cov_items WHERE id IN (2, 3);")
                        .await
                        .unwrap();

                    // DELETE Zero, One, Many
                    let _ = client
                        .simple_query("DELETE FROM cov_items WHERE id = 999;")
                        .await
                        .unwrap();
                    let _ = client
                        .simple_query("DELETE FROM cov_items WHERE id = 3;")
                        .await
                        .unwrap();
                    let _ = client
                        .simple_query("INSERT INTO cov_items VALUES (4, 40), (5, 50);")
                        .await
                        .unwrap();
                    let _ = client
                        .simple_query("DELETE FROM cov_items WHERE id IN (4, 5);")
                        .await
                        .unwrap();

                    // Idle -> InTransaction -> Failed (real PG 23505) -> Idle
                    let _ = client.simple_query("BEGIN;").await.unwrap();
                    let dup_err = client
                        .simple_query("INSERT INTO cov_items VALUES (1, 999);")
                        .await
                        .unwrap_err();
                    assert_eq!(dup_err.code().map(|c| c.code()), Some("23505"));
                    let _ = client.simple_query("ROLLBACK;").await.unwrap();

                    // Idle -> InTransaction -> hold lock for real pg_blocking_pids() WaitEdge -> Idle
                    let _ = client
                        .simple_query("BEGIN; UPDATE cov_items SET v = 123 WHERE id = 1;")
                        .await
                        .unwrap();
                    w1_locked.notify_one();
                    w2_blocked.notified().await;
                    let _ = client.simple_query("COMMIT;").await.unwrap();

                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .worker(w2, {
                let w_url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&w_url).unwrap();
                    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();

                    w1_locked_w2.notified().await;
                    let app_name = worker.application_name().to_owned();
                    let update_task = tokio::spawn(async move {
                        client
                            .simple_query("UPDATE cov_items SET v = 456 WHERE id = 1;")
                            .await
                            .unwrap();
                    });

                    wait_helpers::wait_for_pg_lock_wait(&w_url, &app_name).await;
                    wait_for_worker_blocked(&worker, w2).await;
                    w2_blocked_w1.notify_one();
                    update_task.await.unwrap();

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
                bucket: observer::CommandBucket::Select(observer::RowCountBucket::Many),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Insert(observer::RowCountBucket::Zero),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Insert(observer::RowCountBucket::One),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Insert(observer::RowCountBucket::Many),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Update(observer::RowCountBucket::Zero),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Update(observer::RowCountBucket::One),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Update(observer::RowCountBucket::Many),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Delete(observer::RowCountBucket::Zero),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Delete(observer::RowCountBucket::One),
            },
            observer::CoverageFeature::CommandCompleted {
                bucket: observer::CommandBucket::Delete(observer::RowCountBucket::Many),
            },
            observer::CoverageFeature::SqlError {
                sqlstate: "23505".parse::<sqlstate::SqlState>().unwrap(),
            },
            observer::CoverageFeature::SqlError {
                sqlstate: sqlstate::SqlState::DEADLOCK_DETECTED,
            },
            observer::CoverageFeature::FaultFired {
                kind: fault::FaultKind::DeadlockDetected,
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
            observer::CoverageFeature::WaitEdge(observer::LockWaitEdge {
                waiter: w2,
                blocker: w1,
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

async fn run_cov_search_worker(
    worker: pgsim::worker::WorkerHandle,
    w_url: String,
) -> Result<(), String> {
    let conn_url = worker.connection_url(&w_url).unwrap();
    let client = pgsim_testdb::TestDb::connect_url(&conn_url).await.unwrap();
    let mode = *worker.any_choice(&["normal", "retry"]).await.unwrap();
    let query_res = client
        .simple_query(&format!(
            "INSERT INTO cov_search (id, mode) VALUES (1, '{mode}');"
        ))
        .await;

    if let Err(err) = query_res {
        let code = err.code().map(|c| c.code()).unwrap_or("other");
        let deadlock = sqlstate::SqlState::DEADLOCK_DETECTED.as_str();
        if mode == "retry" && code == deadlock {
            client
                .simple_query(&format!(
                    "INSERT INTO cov_search (id, mode, err) VALUES (2, 'retry', '{deadlock}');"
                ))
                .await
                .unwrap();
            return Err(format!("retry path hit unrecoverable deadlock ({code})"));
        }
    }

    worker.done().await.unwrap();

    Ok(())
}

#[tokio::test]
async fn coverage_guided_runner_finds_fault_and_choice_bug_and_replays() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let fault_cfg = policy::coverage::FaultMutationConfig::new()
            .with_faults(policy::coverage::FuzzFaults::up_to_per_run(
                pgsim::nz!(1),
                fault::FaultKind::DeadlockDetected,
            ))
            .with_fault_policy(fault::FaultPolicy::strict());
        let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(19))
            .with_max_iterations(std::num::NonZeroUsize::new(64).unwrap())
            .with_initial_seeds(2)
            .with_fault(fault_cfg);

        let explorer = fuzz::CoverageGuidedRunner::new(cfg);

        let result = explorer
            .run(
                |plan| {
                    let url = base_url.clone();
                    async move {
                        let (input, sched_policy, fault_plan, tape) = plan.into_parts();

                        sim::SimBuilder::try_new(&url).unwrap()
                            .policy(input.seed, sched_policy)
                            .fault_injector(fault_plan)
                            .choice_oracle(tape)
                            .reset_sql(
                                "DROP TABLE IF EXISTS cov_search; \
                                 CREATE TABLE cov_search (id int PRIMARY KEY, mode text NOT NULL, err text);",
                            )
                            .worker(w1, {
                                let w_url = url.clone();
                                move |worker| run_cov_search_worker(worker, w_url)
                            })
                            .run_with_policy()
                            .await
                            .into_fuzz_outcome()
                    }
                },
                |outcome| match outcome.worker_results.get(&w1) {
                    Some(sim::WorkerResult::Failed(reason)) => {
                        sweep::InvariantStatus::Violated(reason.clone())
                    }
                    _ => sweep::InvariantStatus::Held,
                },
            )
            .await
            .unwrap();

        let failing_outcome = match result {
            fuzz::FuzzOutcome::FailureFound {
                run_index,
                outcome,
                reason,
                coverage_features,
                ..
            } => {
                assert!(
                    run_index >= 1,
                    "bug should require mutation after clean baseline"
                );
                assert!(
                    reason.contains(sqlstate::SqlState::DEADLOCK_DETECTED.as_str()),
                    "unexpected reason: {reason}"
                );
                assert!(
                    coverage_features >= 4,
                    "expected coverage growth: {coverage_features}"
                );
                outcome
            }
            other => panic!("expected FailureFound, got {other:?}"),
        };

        // Deterministically replay the failing trace (steps + choices + faults).
        let replay_steps = failing_outcome.broker.trace.to_scripted_steps();
        let replay_choices = failing_outcome.broker.trace.to_choice_decisions();
        let replay_faults = failing_outcome
            .broker
            .trace
            .to_fault_plan(fault::FaultPolicy::strict());
        let replay = sim::SimBuilder::try_new(&base_url).unwrap()
            .policy(
                failing_outcome.broker.trace.seed(),
                policy::scripted::Scripted::new(replay_steps),
            )
            .choice_oracle(choice::ScriptedChoices::new(replay_choices))
            .fault_injector(replay_faults)
            .reset_sql(
                "DROP TABLE IF EXISTS cov_search; \
                 CREATE TABLE cov_search (id int PRIMARY KEY, mode text NOT NULL, err text);",
            )
            .worker(w1, {
                let w_url = base_url.clone();
                move |worker| run_cov_search_worker(worker, w_url)
            })
            .run()
            .await
            .unwrap();

        assert!(matches!(
            replay.worker_results.get(&w1),
            Some(sim::WorkerResult::Failed(reason))
                if reason.contains(sqlstate::SqlState::DEADLOCK_DETECTED.as_str())
        ));
        assert_eq!(replay.broker.choices, failing_outcome.broker.choices);
        assert_eq!(replay.broker.faults_fired, failing_outcome.broker.faults_fired);
        assert_eq!(replay.broker.coverage, failing_outcome.broker.coverage);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn extended_query_internal_sync_and_flush_preserve_wire_coverage() {
    use bytes::BytesMut;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let base_url = db.database_url().to_owned();
        let w1 = ids::WorkerId(1);
        let fault_plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: w1,
                site_index: ids::SiteIndex(1),
                kind: fault::FaultKind::LockNotAvailable,
            },
            fault::FaultPolicy::strict(),
        );

        let outcome = sim::SimBuilder::try_new(&base_url)
            .unwrap()
            .seed(ids::Seed(47))
            .fault_injector(fault_plan)
            .reset_sql(
                "DROP TABLE IF EXISTS ext_cov; \
                 CREATE TABLE ext_cov (id int PRIMARY KEY);",
            )
            .worker(w1, {
                let w_url = base_url.clone();
                move |worker| async move {
                    let conn_url = worker.connection_url(&w_url).unwrap();
                    let endpoint = pgsim::UpstreamEndpoint::parse(&conn_url).unwrap();
                    let host_port =
                        format!("{}:{}", endpoint.host().unwrap(), endpoint.port().unwrap());
                    let db_name = endpoint.database().unwrap_or("postgres").to_owned();
                    let mut stream = tokio::net::TcpStream::connect(&host_port).await.unwrap();
                    let lim = limits::FrameLimits::default();

                    let startup = frame::StartupMessage::new(
                        version::ProtocolVersion::V3_0,
                        vec![
                            ("user", "postgres"),
                            ("database", db_name.as_str()),
                            ("application_name", worker.application_name()),
                        ],
                    );
                    let startup_bytes = wire::Encode::encode_to_bytes(&startup, lim).unwrap();
                    stream.write_all(&startup_bytes).await.unwrap();
                    let mut buf = BytesMut::with_capacity(4096);
                    read_until_rfq(&mut stream, &mut buf, lim).await;

                    let mut batch = Vec::new();
                    let p1 = frame::RawFrame::from_payload(
                        frontend::FE_PARSE,
                        b"ins1\0INSERT INTO ext_cov VALUES (1)\0\0\0",
                        lim,
                    )
                    .unwrap();
                    let b1 = frame::RawFrame::from_payload(
                        frontend::FE_BIND,
                        b"\0ins1\0\0\0\0\0\0\0",
                        lim,
                    )
                    .unwrap();
                    let e1 =
                        frame::RawFrame::from_payload(frontend::FE_EXECUTE, b"\0\0\0\0\0", lim)
                            .unwrap();
                    let b2 = frame::RawFrame::from_payload(
                        frontend::FE_BIND,
                        b"\0ins1\0\0\0\0\0\0\0",
                        lim,
                    )
                    .unwrap();
                    let e2 =
                        frame::RawFrame::from_payload(frontend::FE_EXECUTE, b"\0\0\0\0\0", lim)
                            .unwrap();
                    let flush =
                        frame::RawFrame::from_payload(frontend::FE_FLUSH, b"", lim).unwrap();
                    for f in [&p1, &b1, &e1, &b2, &e2, &flush] {
                        batch.extend_from_slice(&wire::Encode::encode_to_bytes(f, lim).unwrap());
                    }
                    stream.write_all(&batch).await.unwrap();

                    let sync = frame::RawFrame::from_payload(frontend::FE_SYNC, b"", lim).unwrap();
                    stream
                        .write_all(&wire::Encode::encode_to_bytes(&sync, lim).unwrap())
                        .await
                        .unwrap();
                    let (saw_55p03, seen) = read_until_rfq(&mut stream, &mut buf, lim).await;
                    assert!(
                        saw_55p03,
                        "expected injected 55P03 error on wire; received: {seen:?}"
                    );

                    let term =
                        frame::RawFrame::from_payload(frontend::FE_TERMINATE, b"", lim).unwrap();
                    stream
                        .write_all(&wire::Encode::encode_to_bytes(&term, lim).unwrap())
                        .await
                        .unwrap();
                    worker.done().await.unwrap();

                    Ok::<_, String>(())
                }
            })
            .run()
            .await
            .unwrap();

        assert!(
            outcome
                .broker
                .coverage
                .contains(&observer::CoverageFeature::CommandCompleted {
                    bucket: observer::CommandBucket::Insert(observer::RowCountBucket::One),
                })
        );
        assert!(
            outcome
                .broker
                .coverage
                .contains(&observer::CoverageFeature::SqlError {
                    sqlstate: sqlstate::SqlState::LOCK_NOT_AVAILABLE,
                })
        );
    })
    .await
    .unwrap();

    async fn read_until_rfq(
        stream: &mut tokio::net::TcpStream,
        buf: &mut BytesMut,
        lim: limits::FrameLimits,
    ) -> (bool, Vec<u8>) {
        let mut saw_55p03 = false;
        let mut seen = Vec::new();

        loop {
            while let Some(raw) = frame::RawFrame::decode(buf, lim).unwrap() {
                let tag = raw.tag();
                seen.push(tag);
                let view =
                    backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();
                if let backend::BackendView::ErrorResponse(fields) = view
                    && fields.sqlstate() == Some(sqlstate::SqlState::LOCK_NOT_AVAILABLE)
                {
                    saw_55p03 = true;
                }
                if matches!(view, backend::BackendView::ReadyForQuery { .. }) {
                    return (saw_55p03, seen);
                }
            }

            let read = stream.read_buf(buf).await.unwrap();
            assert!(read > 0, "unexpected EOF waiting for ReadyForQuery");
        }
    }
}
