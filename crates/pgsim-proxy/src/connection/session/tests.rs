use std::{sync::Arc, time::Duration};

use pgsim_core::{coordinator, fault, ids, policy, trace};
use pgwire_core::{backend, cancel, frame, frontend, limits, wire};

use super::{super::FramedHalves, *};
use crate::{broker, test_support, transport};

const TEST_WAIT_TIMEOUT: Duration = Duration::from_secs(1);
const TEST_QUIET_TIMEOUT: Duration = Duration::from_millis(50);

#[tokio::test]
async fn error_response_write_failure_releases_worker_only_after_teardown() {
    let lim = limits::FrameLimits::default();
    let (client_peer, proxy_client) = test_support::tcp_pair(lim).await;
    let (proxy_backend, backend_peer) = test_support::tcp_pair(lim).await;
    let (client_reader, client_writer) = proxy_client.into_split();
    let (backend_reader, backend_writer) = proxy_backend.into_split();
    let (client_peer_reader, mut client_peer_writer) = client_peer.into_split();
    let (mut backend_peer_reader, mut backend_peer_writer) = backend_peer.into_split();

    let (stub, entered, release) = test_support::StubControl::gated();
    let control = Arc::new(stub);
    let config = test_support::default_proxy_config();
    let broker_cfg =
        broker::BrokerConfig::new(config.clone(), ids::Seed(7), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());
    let (sim_broker, broker_handle) =
        broker::SimBroker::new(broker_cfg, coord, fault::NoFaults, Arc::clone(&control));
    let broker_task = tokio::spawn(sim_broker.run());

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(701);
    let pid2 = cancel::BackendPid(702);
    let c2 = broker_handle
        .attach_connection(w2, Some(pid2))
        .await
        .unwrap();

    let managed = ManagedConnection::start(
        &config,
        broker_handle.clone(),
        handshake::AuthenticatedConnection {
            binding: handshake::AuthenticatedBinding::Bound(w1),
            sockets: connection::ProxySockets {
                client: FramedHalves {
                    reader: client_reader,
                    writer: client_writer,
                },
                backend: FramedHalves {
                    reader: backend_reader,
                    writer: backend_writer,
                },
            },
            session: test_support::ready_session(Some(pid1)),
        },
    )
    .await
    .unwrap();
    let session_task = tokio::spawn(managed.run());

    let q1 = frontend::SimpleQuery::new(
        wire::WireStr::new("ROLLBACK TO SAVEPOINT _missing_sp").unwrap(),
    );
    let q2 = frontend::SimpleQuery::new(wire::WireStr::new("ROLLBACK").unwrap());
    client_peer_writer.write_encode(&q1).await.unwrap();
    client_peer_writer.write_encode(&q2).await.unwrap();

    let forwarded_q1 = backend_peer_reader.read_frame().await.unwrap().unwrap();
    assert_eq!(forwarded_q1.tag(), frontend::FE_QUERY);
    tokio::time::timeout(TEST_WAIT_TIMEOUT, async {
        loop {
            if broker_handle
                .status()
                .await
                .unwrap()
                .queued_waiters
                .get(&w1)
                == Some(&1)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Q2 should be queued in request_step while Q1 is in flight");

    let w2_step = {
        let h = broker_handle.clone();
        tokio::spawn(async move { h.request_step(c2, w2, Some(pid2)).await })
    };
    tokio::time::timeout(TEST_WAIT_TIMEOUT, async {
        loop {
            if broker_handle
                .status()
                .await
                .unwrap()
                .queued_waiters
                .get(&w2)
                == Some(&1)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    transport::FramedStream::reunite(client_peer_reader, client_peer_writer)
        .unwrap()
        .abort_with_rst()
        .unwrap();

    let err_frame = frame::RawFrame::from_payload(
        backend::BE_ERROR_RESPONSE,
        b"C3B001\0Msavepoint does not exist\0\0",
        lim,
    )
    .unwrap();
    let rfq_frame = frame::RawFrame::from_payload(backend::BE_READY_FOR_QUERY, b"I", lim).unwrap();
    backend_peer_writer.write_frame(&err_frame).await.unwrap();
    backend_peer_writer.write_frame(&rfq_frame).await.unwrap();

    tokio::time::timeout(TEST_WAIT_TIMEOUT, entered.notified())
        .await
        .expect("teardown_and_terminate should start after ErrorResponse write failure");

    assert!(!w2_step.is_finished());
    assert_eq!(*control.terminated.lock().unwrap(), vec![pid1]);
    let backend_next =
        tokio::time::timeout(TEST_QUIET_TIMEOUT, backend_peer_reader.read_frame()).await;
    assert!(
        matches!(backend_next, Ok(Ok(None)) | Err(_)),
        "Q2 must never be written to a dying backend, got {backend_next:?}"
    );

    release.notify_waiters();
    let _ = tokio::time::timeout(TEST_WAIT_TIMEOUT, session_task)
        .await
        .expect("managed connection should exit after teardown")
        .unwrap();
    tokio::time::timeout(TEST_WAIT_TIMEOUT, w2_step)
        .await
        .expect("sibling w2 should run after w1 teardown finishes")
        .unwrap()
        .unwrap();

    broker_handle.shutdown().await.unwrap();
    let outcome = broker_task.await.unwrap().outcome.unwrap();
    assert_eq!(
        outcome
            .trace
            .events()
            .iter()
            .filter(|e| matches!(e, trace::TraceEvent::Step { worker, .. } if *worker == w1))
            .count(),
        1,
        "w1 must record only the single in-flight Q1 step, never a phantom Q2 step"
    );
}

#[tokio::test]
async fn async_notification_is_forwarded_while_waiting_in_request_step() {
    let lim = limits::FrameLimits::default();
    let (client_peer, proxy_client) = test_support::tcp_pair(lim).await;
    let (proxy_backend, backend_peer) = test_support::tcp_pair(lim).await;
    let (client_reader, client_writer) = proxy_client.into_split();
    let (backend_reader, backend_writer) = proxy_backend.into_split();
    let (mut client_peer_reader, mut client_peer_writer) = client_peer.into_split();
    let (_backend_peer_reader, mut backend_peer_writer) = backend_peer.into_split();

    let control = Arc::new(test_support::StubControl::new());
    let config = test_support::default_proxy_config();
    let broker_cfg =
        broker::BrokerConfig::new(config.clone(), ids::Seed(11), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());
    let (sim_broker, broker_handle) =
        broker::SimBroker::new(broker_cfg, coord, fault::NoFaults, control);
    let broker_task = tokio::spawn(sim_broker.run());

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid2 = cancel::BackendPid(722);
    let c2 = broker_handle
        .attach_connection(w2, Some(pid2))
        .await
        .unwrap();
    broker_handle
        .request_step(c2, w2, Some(pid2))
        .await
        .unwrap();

    let managed = ManagedConnection::start(
        &config,
        broker_handle.clone(),
        handshake::AuthenticatedConnection {
            binding: handshake::AuthenticatedBinding::Bound(w1),
            sockets: connection::ProxySockets {
                client: FramedHalves {
                    reader: client_reader,
                    writer: client_writer,
                },
                backend: FramedHalves {
                    reader: backend_reader,
                    writer: backend_writer,
                },
            },
            session: test_support::ready_session(None),
        },
    )
    .await
    .unwrap();
    let session_task = tokio::spawn(managed.run());

    let q1 = frontend::SimpleQuery::new(wire::WireStr::new("SELECT 1").unwrap());
    client_peer_writer.write_encode(&q1).await.unwrap();
    tokio::time::timeout(TEST_WAIT_TIMEOUT, async {
        loop {
            if broker_handle
                .status()
                .await
                .unwrap()
                .queued_waiters
                .get(&w1)
                == Some(&1)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let notify_frame = frame::RawFrame::from_payload(
        backend::BE_NOTIFICATION_RESPONSE,
        b"\0\0\0\x01chan\0payload\0",
        lim,
    )
    .unwrap();
    backend_peer_writer
        .write_frame(&notify_frame)
        .await
        .unwrap();

    let received = tokio::time::timeout(TEST_WAIT_TIMEOUT, client_peer_reader.read_frame())
        .await
        .expect("NotificationResponse must be forwarded even while waiting in request_step")
        .unwrap()
        .unwrap();
    assert_eq!(received.tag(), backend::BE_NOTIFICATION_RESPONSE);

    broker_handle.signal_shutdown();
    let _ = tokio::time::timeout(TEST_WAIT_TIMEOUT, session_task)
        .await
        .unwrap();
    broker_handle.shutdown().await.unwrap();
    broker_task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn untracked_backend_pid_none_releases_active_unit_on_exit() {
    let lim = limits::FrameLimits::default();
    let (client_peer, proxy_client) = test_support::tcp_pair(lim).await;
    let (proxy_backend, _backend_peer) = test_support::tcp_pair(lim).await;
    let (client_reader, client_writer) = proxy_client.into_split();
    let (backend_reader, backend_writer) = proxy_backend.into_split();
    let (_client_peer_reader, mut client_peer_writer) = client_peer.into_split();

    let control = Arc::new(test_support::StubControl::new());
    let config = test_support::default_proxy_config();
    let broker_cfg =
        broker::BrokerConfig::new(config.clone(), ids::Seed(8), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());
    let (sim_broker, broker_handle) =
        broker::SimBroker::new(broker_cfg, coord, fault::NoFaults, control);
    let broker_task = tokio::spawn(sim_broker.run());

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid2 = cancel::BackendPid(712);
    let c2 = broker_handle
        .attach_connection(w2, Some(pid2))
        .await
        .unwrap();

    let managed = ManagedConnection::start(
        &config,
        broker_handle.clone(),
        handshake::AuthenticatedConnection {
            binding: handshake::AuthenticatedBinding::Bound(w1),
            sockets: connection::ProxySockets {
                client: FramedHalves {
                    reader: client_reader,
                    writer: client_writer,
                },
                backend: FramedHalves {
                    reader: backend_reader,
                    writer: backend_writer,
                },
            },
            session: test_support::ready_session(None),
        },
    )
    .await
    .unwrap();
    let session_task = tokio::spawn(managed.run());

    let q1 = frontend::SimpleQuery::new(wire::WireStr::new("SELECT 1").unwrap());
    client_peer_writer.write_encode(&q1).await.unwrap();
    tokio::time::timeout(TEST_WAIT_TIMEOUT, async {
        loop {
            if broker_handle.status().await.unwrap().workers.get(&w1)
                == Some(&coordinator::WorkerState::InFlight)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let w2_step = {
        let h = broker_handle.clone();
        tokio::spawn(async move { h.request_step(c2, w2, Some(pid2)).await })
    };

    broker_handle.signal_shutdown();
    let _ = tokio::time::timeout(TEST_WAIT_TIMEOUT, session_task)
        .await
        .expect("untracked connection should exit on shutdown")
        .unwrap();
    assert!(w2_step.await.unwrap().is_err());
    assert_eq!(
        broker_handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::Parked)
    );

    broker_handle.shutdown().await.unwrap();
    broker_task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn extended_fault_drain_exits_immediately_on_shutdown() {
    let lim = limits::FrameLimits::default();
    let (_client_peer, proxy_client) = test_support::tcp_pair(lim).await;
    let (proxy_backend, _backend_peer) = test_support::tcp_pair(lim).await;
    let (client_reader, client_writer) = proxy_client.into_split();
    let (backend_reader, backend_writer) = proxy_backend.into_split();

    let control = Arc::new(test_support::StubControl::new());
    let config = test_support::default_proxy_config();
    let broker_cfg =
        broker::BrokerConfig::new(config.clone(), ids::Seed(9), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());
    let w1 = ids::WorkerId(1);
    let plan = fault::FaultPlan::single(
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::SerializationFailure,
        },
        fault::FaultPolicy::permissive(),
    );
    let (sim_broker, broker_handle) = broker::SimBroker::new(broker_cfg, coord, plan, control);
    let broker_task = tokio::spawn(sim_broker.run());

    let mut managed = ManagedConnection::start(
        &config,
        broker_handle.clone(),
        handshake::AuthenticatedConnection {
            binding: handshake::AuthenticatedBinding::Bound(w1),
            sockets: connection::ProxySockets {
                client: FramedHalves {
                    reader: client_reader,
                    writer: client_writer,
                },
                backend: FramedHalves {
                    reader: backend_reader,
                    writer: backend_writer,
                },
            },
            session: test_support::ready_session(None),
        },
    )
    .await
    .unwrap();

    let exec_frame =
        frame::RawFrame::from_payload(frontend::FE_EXECUTE, b"\0\0\0\0\0", lim).unwrap();
    let exec_task = tokio::spawn(async move {
        let res = managed.handle_frontend_frame(&exec_frame).await;
        (managed, res)
    });

    tokio::time::timeout(TEST_WAIT_TIMEOUT, async {
        loop {
            if broker_handle.status().await.unwrap().workers.get(&w1)
                == Some(&coordinator::WorkerState::InFlight)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    broker_handle.signal_shutdown();
    let (_managed, res) = tokio::time::timeout(TEST_WAIT_TIMEOUT, exec_task)
        .await
        .expect("inject_sqlstate_extended drain must unblock immediately on shutdown")
        .unwrap();
    assert!(matches!(
        res,
        Ok(LoopAction::Stop(ShutdownDisposition::Clean))
    ));

    broker_handle.shutdown().await.unwrap();
    broker_task.await.unwrap().outcome.unwrap();
}
