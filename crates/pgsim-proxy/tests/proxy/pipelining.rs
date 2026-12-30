//! `tokio-postgres` smoke tests and deterministic raw-TCP wire-level pipelining regression tests
//! for `Close + Sync` interleavings.

use std::{net::SocketAddr, time::Duration};

use bytes::{BufMut, BytesMut};
use pgsim_core::{coordinator, fault, ids, observer, policy};
use pgsim_proxy::{config, runtime};
use pgwire_core::{backend, limits, sqlstate, version};

use crate::common;

#[tokio::test]
async fn raw_tcp_close_sync_before_query_preserves_framing_order() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(33),
            policy::ExplorationMode::Pct,
            fault::NoFaults,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let mut client =
            common::RawPgClient::connect(proxy.proxy_addr(), "postgres", db.db_name(), "pgsim:1")
                .await;

        let mut parse_sync = BytesMut::new();
        parse_sync.put_slice(&client.encode_parse("s1", "SELECT 42"));
        parse_sync.put_slice(&client.encode_sync());
        client.send_raw(&parse_sync).await;
        let parse_tags = client.read_until_ready().await;
        assert_eq!(
            parse_tags,
            vec![backend::BE_PARSE_COMPLETE, backend::BE_READY_FOR_QUERY]
        );

        // Coalesce `Close(s1) + Sync + Query("SELECT 1")` into a single TCP write so both frames
        // are deterministically pipelined in flight together.
        let mut pipelined = BytesMut::new();
        pipelined.put_slice(&client.encode_close_stmt("s1"));
        pipelined.put_slice(&client.encode_sync());
        pipelined.put_slice(&client.encode_query("SELECT 1"));
        client.send_raw(&pipelined).await;

        let first_tags = client.read_until_ready().await;
        assert_eq!(
            first_tags,
            vec![backend::BE_CLOSE_COMPLETE, backend::BE_READY_FOR_QUERY],
            "expected CloseComplete + ReadyForQuery first, got {first_tags:?}"
        );

        let second_tags = client.read_until_ready().await;
        assert_eq!(
            second_tags,
            vec![
                backend::BE_ROW_DESCRIPTION,
                backend::BE_DATA_ROW,
                backend::BE_COMMAND_COMPLETE,
                backend::BE_READY_FOR_QUERY,
            ],
            "expected Query response + ReadyForQuery second, got {second_tags:?}"
        );

        client.close().await;
        let _ = proxy.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn raw_tcp_close_sync_before_faulted_execute_preserves_framing_order() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::SerializationFailure,
            },
            fault::FaultPolicy::strict(),
        );

        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(34),
            policy::ExplorationMode::ExhaustiveFaults,
            plan,
            fault::IsolationLevel::Serializable,
        )
        .await
        .unwrap();

        let mut client =
            common::RawPgClient::connect(proxy.proxy_addr(), "postgres", db.db_name(), "pgsim:1")
                .await;

        let mut setup = BytesMut::new();
        setup.put_slice(&client.encode_parse("stale", "SELECT 1"));
        setup.put_slice(&client.encode_parse("live", "SELECT 2"));
        setup.put_slice(&client.encode_sync());
        client.send_raw(&setup).await;
        let setup_tags = client.read_until_ready().await;
        assert_eq!(
            setup_tags,
            vec![
                backend::BE_PARSE_COMPLETE,
                backend::BE_PARSE_COMPLETE,
                backend::BE_READY_FOR_QUERY,
            ]
        );

        // Coalesce `Close(stale) + Sync + Bind(live) + Execute + Sync` into one write_all call.
        let mut pipelined = BytesMut::new();
        pipelined.put_slice(&client.encode_close_stmt("stale"));
        pipelined.put_slice(&client.encode_sync());
        pipelined.put_slice(&client.encode_bind_unnamed("live"));
        pipelined.put_slice(&client.encode_execute_unnamed());
        pipelined.put_slice(&client.encode_sync());
        client.send_raw(&pipelined).await;

        let close_tags = client.read_until_ready().await;
        assert_eq!(
            close_tags,
            vec![backend::BE_CLOSE_COMPLETE, backend::BE_READY_FOR_QUERY],
            "expected CloseComplete + ReadyForQuery first, got {close_tags:?}"
        );

        // Second exchange must emit ErrorResponse(40001) + ReadyForQuery (BindComplete may precede
        // ErrorResponse depending on proxy forwarding).
        let mut saw_40001 = false;
        let mut exec_tags = Vec::new();
        loop {
            let f = client.next_frame().await;
            let tag = f.tag();
            exec_tags.push(tag);
            if let backend::BackendView::ErrorResponse(fields) =
                backend::BackendView::decode(&f, version::ProtocolVersion::V3_0).unwrap()
                && fields.sqlstate() == Some(sqlstate::SqlState::SERIALIZATION_FAILURE)
            {
                saw_40001 = true;
            }
            if tag == backend::BE_READY_FOR_QUERY {
                break;
            }
        }
        assert!(
            saw_40001,
            "expected injected SQLSTATE 40001 in faulted Execute exchange, got tags {exec_tags:?}"
        );

        // Follow-up query must succeed cleanly with no framing desync.
        let follow = client.encode_query("SELECT 3");
        client.send_raw(&follow).await;
        let follow_tags = client.read_until_ready().await;
        assert_eq!(
            follow_tags,
            vec![
                backend::BE_ROW_DESCRIPTION,
                backend::BE_DATA_ROW,
                backend::BE_COMMAND_COMPLETE,
                backend::BE_READY_FOR_QUERY,
            ]
        );

        client.close().await;
        let outcome = proxy.shutdown().await.unwrap();
        assert_eq!(outcome.faults_fired.len(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn prepared_statement_drop_before_simple_query_succeeds() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute("CREATE TABLE pipe_simple (id int PRIMARY KEY);")
            .await
            .unwrap();

        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(31),
            policy::ExplorationMode::Pct,
            fault::NoFaults,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:1")
                .unwrap();
        let client = pgsim_testdb::TestProxy::connect_client(&url).await.unwrap();

        for i in 0..10i32 {
            let stmt = client
                .prepare("INSERT INTO pipe_simple (id) VALUES ($1)")
                .await
                .unwrap();
            let inserted = client.execute(&stmt, &[&(i * 2)]).await.unwrap();
            assert_eq!(inserted, 1);

            // Dropping `stmt` enqueues `Close + Sync` asynchronously; immediately issuing
            // `simple_query` exercises pipelined `Close + Sync` followed by `Query`.
            drop(stmt);
            let sql = format!("INSERT INTO pipe_simple (id) VALUES ({})", i * 2 + 1);
            let msgs = tokio::time::timeout(Duration::from_secs(5), client.simple_query(&sql))
                .await
                .expect("simple_query after Statement drop timed out")
                .expect("simple_query after Statement drop failed");
            assert!(
                msgs.iter().any(|msg| matches!(
                    msg,
                    tokio_postgres::SimpleQueryMessage::CommandComplete(1)
                )),
                "unexpected simple_query response: {msgs:?}"
            );
        }

        let count: i64 = setup
            .query_one("SELECT count(*) FROM pipe_simple", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 20);

        drop(client);
        let _ = proxy.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn inflight_close_sync_before_faulted_execute_delivers_both_and_retries() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let setup = db.connect().await.unwrap();
        setup
            .batch_execute("CREATE TABLE pipe_fault (id int PRIMARY KEY);")
            .await
            .unwrap();

        let plan = fault::FaultPlan::single(
            fault::ScheduledFault {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(0),
                kind: fault::FaultKind::SerializationFailure,
            },
            fault::FaultPolicy::strict(),
        );

        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(32),
            policy::ExplorationMode::ExhaustiveFaults,
            plan,
            fault::IsolationLevel::Serializable,
        )
        .await
        .unwrap();

        let url =
            pgsim_testdb::TestProxy::worker_url(db.database_url(), proxy.proxy_addr(), "pgsim:1")
                .unwrap();
        let client = pgsim_testdb::TestProxy::connect_client(&url).await.unwrap();

        let stale_stmt = client.prepare("SELECT $1::int4").await.unwrap();
        let live_stmt = client
            .prepare("INSERT INTO pipe_fault (id) VALUES ($1)")
            .await
            .unwrap();

        // Queue `Close(stale_stmt) + Sync` immediately ahead of `Bind + Execute(live_stmt) + Sync`
        // where Execute hits injected SerializationFailure (40001).
        drop(stale_stmt);
        let err =
            tokio::time::timeout(Duration::from_secs(5), client.execute(&live_stmt, &[&1i32]))
                .await
                .expect("faulted Execute after Close+Sync timed out")
                .expect_err("expected injected SerializationFailure");

        assert_eq!(
            err.code().map(tokio_postgres::error::SqlState::code),
            Some(sqlstate::SqlState::SERIALIZATION_FAILURE.as_str()),
            "expected SQLSTATE 40001, got {err:?}"
        );

        // Retrying the live prepared statement proves CloseComplete + ReadyForQuery + ErrorResponse
        // were framed cleanly and neither client nor proxy desynchronized.
        let rows =
            tokio::time::timeout(Duration::from_secs(5), client.execute(&live_stmt, &[&2i32]))
                .await
                .expect("retry after faulted Execute timed out")
                .expect("retry after faulted Execute failed");
        assert_eq!(rows, 1);

        let count: i64 = setup
            .query_one("SELECT count(*) FROM pipe_fault WHERE id = 2", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 1);

        drop(client);
        let outcome = proxy.shutdown().await.unwrap();
        assert_eq!(outcome.faults_fired.len(), 1);
        assert_eq!(
            outcome.faults_fired[0].kind,
            fault::FaultKind::SerializationFailure
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pipelined_queries_with_immediate_client_rst_do_not_deadlock_sibling() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let proxy = pgsim_testdb::TestProxy::start_with_faults(
            db.database_url(),
            ids::Seed(35),
            policy::ExplorationMode::Pct,
            fault::NoFaults,
            fault::IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();

        let w1_id = ids::WorkerId(1);
        let w2_id = ids::WorkerId(2);
        let mut w1 =
            common::RawPgClient::connect(proxy.proxy_addr(), "postgres", db.db_name(), "pgsim:1")
                .await;
        let mut w2 =
            common::RawPgClient::connect(proxy.proxy_addr(), "postgres", db.db_name(), "pgsim:2")
                .await;

        w1.send_raw(&w1.encode_query("BEGIN")).await;
        let begin_tags = w1.read_until_ready().await;
        assert_eq!(
            begin_tags,
            vec![backend::BE_COMMAND_COMPLETE, backend::BE_READY_FOR_QUERY]
        );

        // Pipeline a slow failing Q1 followed by Q2 so we can deterministically confirm Q2 is
        // queued in broker.request_step while Q1 is in flight before sending a TCP RST.
        let mut pipelined = BytesMut::new();
        pipelined.put_slice(
            &w1.encode_query("DO $$ BEGIN PERFORM pg_sleep(0.2); RAISE EXCEPTION 'boom'; END $$"),
        );
        pipelined.put_slice(&w1.encode_query("ROLLBACK"));
        w1.send_raw(&pipelined).await;

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = proxy.handle().status().await.unwrap();
                if status.workers.get(&w1_id)
                    == Some(&pgsim_core::coordinator::WorkerState::InFlight)
                    && status.queued_waiters.get(&w1_id) == Some(&1)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("w1 Q2 should be queued in request_step while Q1 is in flight");

        // Force a hard TCP RST so BackendPump deterministically hits ConnectionReset/BrokenPipe
        // when writing Q1's ErrorResponse/ReadyForQuery.
        pgsim_proxy::transport::abort_with_rst(w1.stream).unwrap();

        // Sibling worker must make progress promptly without stalling on w1.
        w2.send_raw(&w2.encode_query("SELECT 1")).await;
        let w2_tags = tokio::time::timeout(Duration::from_secs(5), w2.read_until_ready())
            .await
            .expect("sibling worker deadlocked after w1 RST with pipelined queries");
        assert_eq!(
            w2_tags,
            vec![
                backend::BE_ROW_DESCRIPTION,
                backend::BE_DATA_ROW,
                backend::BE_COMMAND_COMPLETE,
                backend::BE_READY_FOR_QUERY,
            ]
        );

        w2.close().await;
        drop(w2);

        // Shutdown must finish well under the 10s teardown grace period.
        let outcome = tokio::time::timeout(Duration::from_secs(5), proxy.shutdown())
            .await
            .expect("proxy shutdown stalled on queued waiter after w1 RST")
            .unwrap();

        // Only w1's BEGIN and DO should have recorded steps/sites; Q2 must never execute.
        let w1_steps = outcome
            .trace
            .events()
            .iter()
            .filter(|e| matches!(e, pgsim_core::trace::TraceEvent::Step { worker, .. } if *worker == w1_id))
            .count();
        let w2_steps = outcome
            .trace
            .events()
            .iter()
            .filter(|e| matches!(e, pgsim_core::trace::TraceEvent::Step { worker, .. } if *worker == w2_id))
            .count();
        assert_eq!(w1_steps, 2, "expected no spurious step for queued Q2");
        assert_eq!(w2_steps, 1);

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
async fn max_pipeline_depth_overflow_rejected_over_real_tcp() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let mut cfg = config::ProxyConfig::new(listen, upstream);
        cfg.frame_limits = limits::FrameLimits::new(
            limits::MaxFrameBytes::DEFAULT,
            limits::MaxPipelineDepth::new(2).unwrap(),
        );
        let options = runtime::RuntimeOptions::new(ids::Seed(36), policy::ExplorationMode::Pct);
        let coord = coordinator::Coordinator::with_observer(
            policy::round_robin::RoundRobin::new(),
            observer::Noop,
        );
        let proxy = pgsim_testdb::TestProxy::start(cfg, options, coord, fault::NoFaults)
            .await
            .unwrap();

        let mut client =
            common::RawPgClient::connect(proxy.proxy_addr(), "postgres", db.db_name(), "pgsim:1")
                .await;

        let mut burst = BytesMut::new();
        burst.put_slice(&client.encode_parse("s1", "SELECT 1"));
        burst.put_slice(&client.encode_parse("s2", "SELECT 2"));
        burst.put_slice(&client.encode_parse("s3", "SELECT 3"));
        burst.put_slice(&client.encode_sync());
        client.send_raw(&burst).await;

        let mut parse_completes = 0usize;
        let closed_by = loop {
            match client.next_frame_outcome(Duration::from_secs(5)).await {
                common::ReadOutcome::Frame(frame) => match frame.tag() {
                    backend::BE_PARSE_COMPLETE => {
                        parse_completes += 1;
                        assert!(
                            parse_completes <= 2,
                            "proxy forwarded overflow Parse past max_pipeline_depth=2"
                        );
                    }
                    backend::BE_READY_FOR_QUERY => {
                        panic!("proxy completed overflowing pipeline with ReadyForQuery");
                    }
                    backend::BE_ERROR_RESPONSE => {
                        panic!("unexpected ErrorResponse on PipelineTooDeep close: {frame:?}");
                    }
                    other => panic!("unexpected backend frame tag 0x{other:02x}"),
                },
                common::ReadOutcome::Timeout => {
                    panic!("timed out waiting for proxy to close overflowing pipeline");
                }
                outcome @ (common::ReadOutcome::Eof | common::ReadOutcome::Reset) => {
                    break outcome;
                }
            }
        };
        assert!(matches!(
            closed_by,
            common::ReadOutcome::Eof | common::ReadOutcome::Reset
        ));

        let _ = proxy.shutdown().await;
    })
    .await
    .unwrap();
}
