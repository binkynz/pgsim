//! Real PostgreSQL lock-wait observation (`pg_blocking_pids`), `step_locks`, multi-connection
//! per-worker isolation, and synchronous teardown barrier tests.

use std::{net::SocketAddr, time::Duration};

use pgsim_core::{
    coordinator, fault, ids, observer,
    policy::{self, dpor::dependence, round_robin},
    trace,
};
use pgsim_proxy::{
    config,
    pg_control::{self, ControlBackend as _},
    runtime,
};
use pgwire_core::cancel;

use crate::common;

#[tokio::test]
async fn observes_lock_wait_and_releases_on_disconnect_teardown() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute(
                "CREATE TABLE lk_rows (id int PRIMARY KEY, v int); INSERT INTO lk_rows VALUES (1, 0);",
            )
            .await
            .unwrap();

        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let mut cfg = config::ProxyConfig::new(listen, upstream);
        cfg.timings.wait_observation_delay = Duration::from_millis(5);
        let options = runtime::RuntimeOptions::new(ids::Seed(99), policy::ExplorationMode::Pct);
        let coord =
            coordinator::Coordinator::with_observer(round_robin::RoundRobin::new(), observer::Noop);
        let proxy = pgsim_testdb::TestProxy::start(cfg, options, coord, fault::NoFaults)
            .await
            .unwrap();

        let url1 =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:1")
                .unwrap();
        let url2 =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:2")
                .unwrap();

        let c1 = pgsim_testdb::TestProxy::connect_client(&url1)
            .await
            .unwrap();
        let c2 = pgsim_testdb::TestProxy::connect_client(&url2)
            .await
            .unwrap();

        c1.batch_execute("BEGIN; UPDATE lk_rows SET v = 1 WHERE id = 1;")
            .await
            .unwrap();

        let mut w2_guard = common::AbortOnDrop(Some(tokio::spawn(async move {
            c2.simple_query("UPDATE lk_rows SET v = 2 WHERE id = 1")
                .await
        })));

        let w2 = ids::WorkerId(2);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let status = proxy.handle().status().await.unwrap();
            if status.workers.get(&w2) == Some(&coordinator::WorkerState::Blocked) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for worker 2 to reach blocked state; status: {status:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        drop(c1);

        let w2_res = tokio::time::timeout(
            Duration::from_secs(5),
            w2_guard.0.as_mut().expect("w2_task handle must exist"),
        )
        .await
        .expect("worker 2 should unblock after worker 1 teardown")
        .unwrap();
        w2_guard.0 = None;
        assert!(w2_res.is_ok(), "worker 2 query failed: {w2_res:?}");

        let outcome = proxy.shutdown().await.unwrap();

        let saw_wakeup = outcome
            .trace
            .events()
            .iter()
            .any(|e| matches!(e, trace::TraceEvent::WakeupObserved { worker, .. } if *worker == w2));
        let saw_teardown = outcome
            .trace
            .events()
            .iter()
            .any(|e| matches!(e, trace::TraceEvent::TeardownCompleted { worker, .. } if *worker == ids::WorkerId(1)));
        assert!(
            saw_wakeup,
            "expected WakeupObserved for w2: {:?}",
            outcome.trace.events()
        );
        assert!(
            saw_teardown,
            "expected TeardownCompleted for w1: {:?}",
            outcome.trace.events()
        );

        let final_v: i32 = setup
            .query_one("SELECT v FROM lk_rows WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(final_v, 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn single_worker_two_connections_isolate_tx_locks_without_self_deadlock() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute(
                "CREATE TABLE tbl_a (id int PRIMARY KEY, v int); \
                 CREATE TABLE tbl_b (id int PRIMARY KEY, v int); \
                 INSERT INTO tbl_a VALUES (1, 0); \
                 INSERT INTO tbl_b VALUES (1, 0);",
            )
            .await
            .unwrap();
        let oid_a = dependence::RelationOid(
            u32::try_from(
                setup
                    .query_one("SELECT 'tbl_a'::regclass::oid::int8", &[])
                    .await
                    .unwrap()
                    .get::<_, i64>(0),
            )
            .unwrap(),
        );
        let oid_b = dependence::RelationOid(
            u32::try_from(
                setup
                    .query_one("SELECT 'tbl_b'::regclass::oid::int8", &[])
                    .await
                    .unwrap()
                    .get::<_, i64>(0),
            )
            .unwrap(),
        );

        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let mut cfg = config::ProxyConfig::new(listen, upstream);
        cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
        let options = runtime::RuntimeOptions::new(ids::Seed(7), policy::ExplorationMode::Pct);
        let coord =
            coordinator::Coordinator::with_observer(round_robin::RoundRobin::new(), observer::Noop);
        let proxy = pgsim_testdb::TestProxy::start(cfg, options, coord, fault::NoFaults)
            .await
            .unwrap();

        let worker_url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:1")
                .unwrap();
        let conn_a = pgsim_testdb::TestProxy::connect_client(&worker_url)
            .await
            .unwrap();
        let conn_b = pgsim_testdb::TestProxy::connect_client(&worker_url)
            .await
            .unwrap();

        // Connection A opens a transaction acquiring a lock on tbl_a and stays open.
        conn_a.simple_query("BEGIN").await.unwrap();
        conn_a
            .simple_query("SELECT v FROM tbl_a WHERE id = 1")
            .await
            .unwrap();

        // Connection B (same WorkerId!) runs its own transaction on tbl_b and commits.
        conn_b.simple_query("BEGIN").await.unwrap();
        conn_b
            .simple_query("UPDATE tbl_b SET v = 42 WHERE id = 1")
            .await
            .unwrap();
        conn_b.simple_query("COMMIT").await.unwrap();

        // Connection A commits afterward; its tx_locks must still hold tbl_a without tbl_b leaking.
        conn_a.simple_query("COMMIT").await.unwrap();

        let outcome = proxy.shutdown().await.unwrap();

        let probe_a = dependence::AccessFootprint::from_locks([dependence::RelationLock {
            relation: oid_a,
            mode: dependence::PgLockMode::AccessExclusive,
            grant: dependence::LockGrantState::Granted,
        }]);
        let probe_b = dependence::AccessFootprint::from_locks([dependence::RelationLock {
            relation: oid_b,
            mode: dependence::PgLockMode::AccessExclusive,
            grant: dependence::LockGrantState::Granted,
        }]);

        let commit_b_idx = outcome
            .step_accesses
            .iter()
            .position(|rec| {
                !rec.access.is_opaque()
                    && rec.access.conflicts_with(&probe_b)
                    && !rec.access.conflicts_with(&probe_a)
            })
            .expect("expected isolated tbl_b footprint from conn_b");
        let commit_a_after_b = outcome.step_accesses[commit_b_idx + 1..].iter().any(|rec| {
            !rec.access.is_opaque()
                && rec.access.conflicts_with(&probe_a)
                && !rec.access.conflicts_with(&probe_b)
        });
        assert!(
            commit_a_after_b,
            "expected isolated tbl_a footprint on conn_a commit after conn_b committed: {:?}",
            outcome.step_accesses
        );

        let final_b: i32 = setup
            .query_one("SELECT v FROM tbl_b WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(final_b, 42);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn control_pg_step_locks_observes_relation_and_advisory_locks() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let control = pg_control::ControlPg::connect(&upstream).await.unwrap();
        let worker = db.connect().await.unwrap();

        worker
            .batch_execute("CREATE TABLE lk_step_adv (id int PRIMARY KEY);")
            .await
            .unwrap();

        let rel_oid_raw: i64 = worker
            .query_one("SELECT 'lk_step_adv'::regclass::oid::int8", &[])
            .await
            .unwrap()
            .get(0);
        let rel_oid = dependence::RelationOid(u32::try_from(rel_oid_raw).unwrap());
        let backend_pid_raw: i32 = worker
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let backend_pid = cancel::BackendPid(backend_pid_raw);

        worker
            .batch_execute(
                "BEGIN; \
                 SELECT id FROM lk_step_adv; \
                 SELECT pg_advisory_xact_lock(4294967298); \
                 SELECT pg_advisory_xact_lock_shared(7, 9); \
                 SELECT pg_advisory_xact_lock(-1); \
                 SELECT pg_advisory_xact_lock_shared(-1, -2);",
            )
            .await
            .unwrap();

        let snapshot = control.step_locks(backend_pid).await.unwrap();
        assert!(snapshot.relations.iter().any(|lock| {
            lock.relation == rel_oid
                && lock.mode == dependence::PgLockMode::AccessShare
                && lock.grant == dependence::LockGrantState::Granted
        }));
        assert!(snapshot.advisory.iter().any(|lock| {
            lock.key
                == dependence::AdvisoryLockKey {
                    classid: 1,
                    objid: 2,
                    objsubid: 1,
                }
                && lock.mode == dependence::PgLockMode::Exclusive
                && lock.grant == dependence::LockGrantState::Granted
        }));
        assert!(snapshot.advisory.iter().any(|lock| {
            lock.key
                == dependence::AdvisoryLockKey {
                    classid: 7,
                    objid: 9,
                    objsubid: 2,
                }
                && lock.mode == dependence::PgLockMode::Share
                && lock.grant == dependence::LockGrantState::Granted
        }));
        assert!(snapshot.advisory.iter().any(|lock| {
            lock.key
                == dependence::AdvisoryLockKey {
                    classid: u32::MAX,
                    objid: u32::MAX,
                    objsubid: 1,
                }
                && lock.mode == dependence::PgLockMode::Exclusive
                && lock.grant == dependence::LockGrantState::Granted
        }));
        assert!(snapshot.advisory.iter().any(|lock| {
            lock.key
                == dependence::AdvisoryLockKey {
                    classid: u32::MAX,
                    objid: u32::MAX - 1,
                    objsubid: 2,
                }
                && lock.mode == dependence::PgLockMode::Share
                && lock.grant == dependence::LockGrantState::Granted
        }));

        worker.batch_execute("ROLLBACK;").await.unwrap();
        let cleared = control.step_locks(backend_pid).await.unwrap();
        assert!(cleared.relations.is_empty());
        assert!(cleared.advisory.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn control_pg_step_locks_observes_waiting_advisory_lock_and_rejects_unsupported_locktype() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let control = pg_control::ControlPg::connect(&upstream).await.unwrap();
        let holder = db.connect().await.unwrap();
        let waiter = db.connect().await.unwrap();
        let observer = db.connect().await.unwrap();

        let waiter_pid_raw: i32 = waiter
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let waiter_pid = cancel::BackendPid(waiter_pid_raw);

        holder
            .batch_execute("BEGIN; SELECT pg_advisory_xact_lock(99);")
            .await
            .unwrap();

        let mut wait_guard = common::AbortOnDrop(Some(tokio::spawn(async move {
            waiter
                .batch_execute("BEGIN; SELECT pg_advisory_xact_lock(99);")
                .await
                .unwrap();
            waiter
        })));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let waiting: bool = observer
                .query_one(
                    "SELECT EXISTS ( \
                         SELECT 1 FROM pg_locks \
                         WHERE pid = $1 AND locktype = 'advisory' AND NOT granted \
                     )",
                    &[&waiter_pid_raw],
                )
                .await
                .unwrap()
                .get(0);
            if waiting {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for advisory lock waiter in pg_locks"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let waiting_snapshot = control.step_locks(waiter_pid).await.unwrap();
        assert!(waiting_snapshot.advisory.iter().any(|lock| {
            lock.key
                == dependence::AdvisoryLockKey {
                    classid: 0,
                    objid: 99,
                    objsubid: 1,
                }
                && lock.mode == dependence::PgLockMode::Exclusive
                && lock.grant == dependence::LockGrantState::Waiting
        }));

        holder.batch_execute("ROLLBACK;").await.unwrap();
        let waiter = wait_guard
            .0
            .take()
            .expect("waiter handle must exist")
            .await
            .unwrap();
        waiter.batch_execute("ROLLBACK;").await.unwrap();

        let holder_pid_raw: i32 = holder
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        holder
            .batch_execute(
                "BEGIN; CREATE SCHEMA lk_unsupported_schema; \
                 CREATE TABLE lk_unsupported_schema.t (id int);",
            )
            .await
            .unwrap();
        let has_unsupported: bool = observer
            .query_one(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_locks \
                     WHERE pid = $1 \
                       AND locktype NOT IN ( \
                           'relation', 'advisory', 'virtualxid', 'transactionid', \
                           'tuple', 'page', 'extend', 'spectoken', 'frozenid' \
                       ) \
                 )",
                &[&holder_pid_raw],
            )
            .await
            .unwrap()
            .get(0);
        assert!(
            has_unsupported,
            "expected transaction to hold an unsupported pg_locks locktype"
        );
        let err = control
            .step_locks(cancel::BackendPid(holder_pid_raw))
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                pgsim_proxy::error::ProxyError::UnsupportedLockType { .. }
            ),
            "expected UnsupportedLockType for unsupported locktype, got {err:?}"
        );
        holder.batch_execute("ROLLBACK;").await.unwrap();
    })
    .await
    .unwrap();
}
