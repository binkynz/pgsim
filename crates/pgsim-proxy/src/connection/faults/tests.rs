use std::{sync::Arc, time::Duration};

use pgsim_core::{coordinator, fault, ids, policy};
use pgwire_core::{backend, frontend};

use super::*;
use crate::test_support;

const TEST_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

fn spawn_test_broker() -> (
    broker::BrokerHandle,
    tokio::task::JoinHandle<broker::BrokerRunOutput<policy::round_robin::RoundRobin>>,
) {
    let config = test_support::default_proxy_config();
    let broker_cfg = broker::BrokerConfig::new(config, ids::Seed(1), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());
    let (sim_broker, handle) = broker::SimBroker::new(
        broker_cfg,
        coord,
        fault::NoFaults,
        Arc::new(test_support::StubControl::new()),
    );
    let task = tokio::spawn(sim_broker.run());

    (handle, task)
}

#[tokio::test]
async fn drain_drops_bind_and_describe_portal_keeps_statement_frames_and_sync_cap() {
    let lim = test_support::limits_with_depth(2);
    let (client_end, proxy_client) = test_support::tcp_pair(lim).await;
    let (proxy_backend, backend_end) = test_support::tcp_pair(lim).await;
    let (client_reader, client_writer) = proxy_client.into_split();
    let (backend_reader, backend_writer) = proxy_backend.into_split();
    let (_, mut client_peer_writer) = client_end.into_split();
    let (mut backend_peer_reader, mut backend_peer_writer) = backend_end.into_split();

    let frames = [
        test_support::raw_frame(frontend::FE_BIND, b"p2\0s1\0\0\0\0\0\0\0", lim),
        test_support::raw_frame(frontend::FE_DESCRIBE, b"Pp2\0", lim),
        test_support::raw_frame(frontend::FE_DESCRIBE, b"Ss1\0", lim),
        test_support::raw_frame(frontend::FE_PARSE, b"s3\0SELECT 1\0\0\0", lim),
        test_support::raw_frame(frontend::FE_CLOSE, b"Ss1\0", lim),
        test_support::raw_frame(frontend::FE_SYNC, b"", lim),
    ];
    for f in &frames {
        client_peer_writer.write_frame(f).await.unwrap();
    }
    drop(client_peer_writer);

    // Fake backend answering the two internal Sync barriers.
    let backend_task = tokio::spawn(async move {
        let mut tags = Vec::new();
        for _ in 0..6 {
            let f = backend_peer_reader.read_frame().await.unwrap().unwrap();
            let tag = f.tag();
            tags.push(tag);
            if tag == frontend::FE_SYNC {
                let rfq = test_support::raw_frame(backend::BE_READY_FOR_QUERY, b"I", lim);
                backend_peer_writer.write_frame(&rfq).await.unwrap();
            }
        }
        tags
    });

    let (broker_handle, broker_task) = spawn_test_broker();
    let conn = broker_handle
        .attach_connection(ids::WorkerId(1), None)
        .await
        .unwrap();
    let mut control = connection::SessionControl::new(broker_handle.clone());
    let mut sockets = connection::ProxySockets {
        client: connection::FramedHalves {
            reader: client_reader,
            writer: client_writer,
        },
        backend: connection::FramedHalves {
            reader: backend_reader,
            writer: backend_writer,
        },
    };
    let mut pipe = test_support::ready_pipeline(lim);
    let mut io = ExtendedFaultIo {
        peer: connection::PeerIdentity {
            conn,
            worker: ids::WorkerId(1),
        },
        control: &mut control,
        sockets: &mut sockets,
        pipeline: &mut pipe,
    };

    let outcome = tokio::time::timeout(
        TEST_WAIT_TIMEOUT,
        inject_sqlstate_extended(
            fault::RAISE_SERIALIZATION_FAILURE_SQL,
            &mut io,
            pipeline::WaitProbe::Disarmed,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(outcome, ExtendedFaultOutcome::Continue);

    let tags = backend_task.await.unwrap();
    assert_eq!(
        tags,
        vec![
            frontend::FE_DESCRIBE,
            frontend::FE_PARSE,
            frontend::FE_SYNC,
            frontend::FE_CLOSE,
            frontend::FE_SYNC,
            frontend::FE_QUERY,
        ]
    );

    drop(sockets);
    drop(control);
    broker_handle.shutdown().await.unwrap();
    broker_task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn flush_boundary_swallows_injected_simple_query_rfq() {
    let lim = test_support::limits_with_depth(4);
    let (client_end, proxy_client) = test_support::tcp_pair(lim).await;
    let (proxy_backend, backend_end) = test_support::tcp_pair(lim).await;
    let (client_reader, client_writer) = proxy_client.into_split();
    let (backend_reader, backend_writer) = proxy_backend.into_split();
    let (mut client_peer_reader, mut client_peer_writer) = client_end.into_split();
    let (mut backend_peer_reader, mut backend_peer_writer) = backend_end.into_split();

    client_peer_writer
        .write_frame(&test_support::raw_frame(frontend::FE_FLUSH, b"", lim))
        .await
        .unwrap();
    drop(client_peer_writer);

    let backend_task = tokio::spawn(async move {
        let sync = backend_peer_reader.read_frame().await.unwrap().unwrap();
        assert_eq!(sync.tag(), frontend::FE_SYNC);
        backend_peer_writer
            .write_frame(&test_support::raw_frame(
                backend::BE_READY_FOR_QUERY,
                b"I",
                lim,
            ))
            .await
            .unwrap();

        let query = backend_peer_reader.read_frame().await.unwrap().unwrap();
        assert_eq!(query.tag(), frontend::FE_QUERY);
        backend_peer_writer
            .write_frame(&test_support::raw_frame(
                backend::BE_ERROR_RESPONSE,
                b"C40P01\0\0",
                lim,
            ))
            .await
            .unwrap();
        backend_peer_writer
            .write_frame(&test_support::raw_frame(
                backend::BE_READY_FOR_QUERY,
                b"I",
                lim,
            ))
            .await
            .unwrap();
    });

    let (broker_handle, broker_task) = spawn_test_broker();
    let conn = broker_handle
        .attach_connection(ids::WorkerId(1), None)
        .await
        .unwrap();
    let mut control = connection::SessionControl::new(broker_handle.clone());
    let mut sockets = connection::ProxySockets {
        client: connection::FramedHalves {
            reader: client_reader,
            writer: client_writer,
        },
        backend: connection::FramedHalves {
            reader: backend_reader,
            writer: backend_writer,
        },
    };
    let mut pipe = test_support::ready_pipeline(lim);
    let mut io = ExtendedFaultIo {
        peer: connection::PeerIdentity {
            conn,
            worker: ids::WorkerId(1),
        },
        control: &mut control,
        sockets: &mut sockets,
        pipeline: &mut pipe,
    };

    let outcome = tokio::time::timeout(
        TEST_WAIT_TIMEOUT,
        inject_sqlstate_extended(
            fault::RAISE_DEADLOCK_DETECTED_SQL,
            &mut io,
            pipeline::WaitProbe::Disarmed,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(outcome, ExtendedFaultOutcome::Continue);
    backend_task.await.unwrap();

    // Client receives ErrorResponse, NOT the swallowed ReadyForQuery.
    drop(sockets.client.writer);
    let err = client_peer_reader.read_frame().await.unwrap().unwrap();
    assert_eq!(err.tag(), backend::BE_ERROR_RESPONSE);
    assert!(client_peer_reader.read_frame().await.unwrap().is_none());

    drop(sockets.client.reader);
    drop(sockets.backend);
    drop(control);
    broker_handle.shutdown().await.unwrap();
    broker_task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn eof_and_terminate_do_not_inject_sql() {
    let lim = test_support::limits_with_depth(4);

    for send_terminate in [false, true] {
        let (client_end, proxy_client) = test_support::tcp_pair(lim).await;
        let (proxy_backend, backend_end) = test_support::tcp_pair(lim).await;
        let (client_reader, client_writer) = proxy_client.into_split();
        let (backend_reader, backend_writer) = proxy_backend.into_split();
        let (_, mut client_peer_writer) = client_end.into_split();
        let (mut backend_peer_reader, _backend_peer_writer) = backend_end.into_split();

        if send_terminate {
            client_peer_writer
                .write_frame(&test_support::raw_frame(frontend::FE_TERMINATE, b"", lim))
                .await
                .unwrap();
        }
        drop(client_peer_writer);

        let (broker_handle, broker_task) = spawn_test_broker();
        let conn = broker_handle
            .attach_connection(ids::WorkerId(1), None)
            .await
            .unwrap();
        let mut control = connection::SessionControl::new(broker_handle.clone());
        let mut sockets = connection::ProxySockets {
            client: connection::FramedHalves {
                reader: client_reader,
                writer: client_writer,
            },
            backend: connection::FramedHalves {
                reader: backend_reader,
                writer: backend_writer,
            },
        };
        let mut pipe = test_support::ready_pipeline(lim);
        let mut io = ExtendedFaultIo {
            peer: connection::PeerIdentity {
                conn,
                worker: ids::WorkerId(1),
            },
            control: &mut control,
            sockets: &mut sockets,
            pipeline: &mut pipe,
        };

        let outcome = inject_sqlstate_extended(
            fault::RAISE_LOCK_NOT_AVAILABLE_SQL,
            &mut io,
            pipeline::WaitProbe::Disarmed,
        )
        .await
        .unwrap();
        assert_eq!(outcome, ExtendedFaultOutcome::Early(EarlyExit::Terminate));

        drop(sockets.backend.writer);
        assert!(backend_peer_reader.read_frame().await.unwrap().is_none());

        drop(sockets.client);
        drop(sockets.backend.reader);
        drop(control);
        broker_handle.shutdown().await.unwrap();
        broker_task.await.unwrap().outcome.unwrap();
    }
}
