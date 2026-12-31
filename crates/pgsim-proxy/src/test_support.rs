//! Shared unit-test helpers, configurable control backend stub, and wire fixtures for
//! `pgsim-proxy`.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::BytesMut;
use pgsim_core::{coordinator, fault, ids, observer, policy, trace};
use pgwire_core::{
    backend, cancel, frame, handshake as wire_handshake, limits, session, version, wire,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Notify,
};

use crate::{broker, config, connection::pipeline, error, pg_control, transport};

/// Sets an atomic flag when dropped, asserting async task cancellation completed.
pub(crate) struct DropFlag(pub(crate) Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

pub(crate) fn limits_with_depth(depth: usize) -> limits::FrameLimits {
    limits::FrameLimits::new(
        limits::MaxFrameBytes::DEFAULT,
        limits::MaxPipelineDepth::new(depth).unwrap(),
    )
}

pub(crate) fn ready_pipeline(lim: limits::FrameLimits) -> pipeline::ConnectionPipeline {
    let startup =
        frame::StartupMessage::new(version::ProtocolVersion::V3_0, Vec::<(&str, &str)>::new());
    let encoded = wire::Encode::encode_to_bytes(&startup, lim).unwrap();
    let mut buf = BytesMut::from(encoded.as_ref());
    let packet = wire_handshake::Handshake::new(lim)
        .decode(&mut buf)
        .unwrap()
        .unwrap();
    let wire_handshake::HandshakeStep::Authenticate(auth) =
        wire_handshake::Handshake::new(lim).step(&packet).unwrap()
    else {
        panic!("expected Authenticate");
    };
    let wire_handshake::AuthStep::Ready(sess) = auth
        .on_backend(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        })
        .unwrap()
    else {
        panic!("expected Ready");
    };

    pipeline::ConnectionPipeline::new(sess)
}

pub(crate) fn raw_frame(tag: u8, payload: &[u8], lim: limits::FrameLimits) -> frame::RawFrame {
    frame::RawFrame::from_payload(tag, payload, lim).unwrap()
}

/// Observer recording every emitted [`trace::TraceEvent`] for unit-test assertions.
#[derive(Clone, Default)]
pub(crate) struct RecordingObserver {
    events: Arc<Mutex<Vec<trace::TraceEvent>>>,
}

impl RecordingObserver {
    pub(crate) fn snapshot(&self) -> Vec<trace::TraceEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl observer::Observer for RecordingObserver {
    fn on_event(&mut self, event: &trace::TraceEvent) {
        self.events.lock().unwrap().push(event.clone());
    }
}

/// Configurable [`pg_control::ControlBackend`] stub supporting teardown failure, blocking PID
/// injection, drain-poll failure, and optional termination gating.
pub(crate) struct StubControl {
    pub(crate) fail_teardown: AtomicBool,
    pub(crate) fail_blocking: AtomicBool,
    pub(crate) blocking_calls: AtomicUsize,
    pub(crate) blocking_pids: Mutex<Vec<cancel::BackendPid>>,
    pub(crate) terminated: Mutex<Vec<cancel::BackendPid>>,
    pub(crate) terminate_entered: Option<Arc<Notify>>,
    pub(crate) terminate_release: Option<Arc<Notify>>,
}

impl StubControl {
    pub(crate) fn new() -> Self {
        Self {
            fail_teardown: AtomicBool::new(false),
            fail_blocking: AtomicBool::new(false),
            blocking_calls: AtomicUsize::new(0),
            blocking_pids: Mutex::new(Vec::new()),
            terminated: Mutex::new(Vec::new()),
            terminate_entered: None,
            terminate_release: None,
        }
    }

    pub(crate) fn with_fail_teardown(fail: bool) -> Self {
        let stub = Self::new();
        stub.fail_teardown.store(fail, Ordering::SeqCst);
        stub
    }

    pub(crate) fn gated() -> (Self, Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut stub = Self::new();
        stub.terminate_entered = Some(Arc::clone(&entered));
        stub.terminate_release = Some(Arc::clone(&release));
        (stub, entered, release)
    }
}

impl pg_control::ControlBackend for StubControl {
    fn doctor(
        &self,
    ) -> pg_control::BoxFuture<'_, Result<pg_control::DoctorReport, error::ProxyError>> {
        Box::pin(async {
            Ok(pg_control::DoctorReport {
                checks: Vec::new(),
                detected_isolation: fault::IsolationLevel::ReadCommitted,
            })
        })
    }

    fn blocking_pids(
        &self,
        _pid: cancel::BackendPid,
    ) -> pg_control::BoxFuture<'_, Result<Vec<cancel::BackendPid>, error::ProxyError>> {
        self.blocking_calls.fetch_add(1, Ordering::SeqCst);
        let fail = self.fail_blocking.load(Ordering::SeqCst);
        let pids = self.blocking_pids.lock().unwrap().clone();
        Box::pin(async move {
            if fail {
                Err(error::ProxyError::SessionClosed {
                    detail: "simulated drain poll error",
                })
            } else {
                Ok(pids)
            }
        })
    }

    fn step_locks(
        &self,
        _pid: cancel::BackendPid,
    ) -> pg_control::BoxFuture<'_, Result<pg_control::LockSnapshot, error::ProxyError>> {
        Box::pin(async { Ok(pg_control::LockSnapshot::default()) })
    }

    fn terminate_and_wait(
        &self,
        pid: cancel::BackendPid,
        timeout: Duration,
        _poll_interval: Duration,
    ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
        self.terminated.lock().unwrap().push(pid);
        let fail = self.fail_teardown.load(Ordering::SeqCst);
        let entered = self.terminate_entered.clone();
        let release = self.terminate_release.clone();
        Box::pin(async move {
            if let Some(notify) = entered {
                notify.notify_waiters();
            }
            if let Some(gate) = release {
                gate.notified().await;
            }
            if fail {
                Err(error::ProxyError::TeardownTimeout { pid, timeout })
            } else {
                Ok(())
            }
        })
    }

    fn reset_sql<'a>(
        &'a self,
        _sql: &'a str,
    ) -> pg_control::BoxFuture<'a, Result<(), error::ProxyError>> {
        Box::pin(async { Ok(()) })
    }

    fn sync_virtual_clock(
        &self,
        _now: pgsim_core::clock::SimTimestamp,
    ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
        Box::pin(async { Ok(()) })
    }
}

pub(crate) fn default_proxy_config() -> config::ProxyConfig {
    let upstream = "postgres://postgres@127.0.0.1:5432/postgres"
        .parse()
        .unwrap();
    config::ProxyConfig::new("127.0.0.1:0".parse().unwrap(), upstream)
}

pub(crate) fn make_broker_with_observer<O: observer::Observer + Send + 'static>(
    control: Arc<StubControl>,
    obs: O,
) -> (
    broker::SimBroker<policy::round_robin::RoundRobin, O, fault::NoFaults, StubControl>,
    broker::BrokerHandle,
) {
    let cfg = broker::BrokerConfig::new(
        default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord =
        coordinator::Coordinator::with_observer(policy::round_robin::RoundRobin::new(), obs);

    broker::SimBroker::new(cfg, coord, fault::NoFaults, control)
}

pub(crate) fn make_broker(
    control: Arc<StubControl>,
) -> (
    broker::SimBroker<
        policy::round_robin::RoundRobin,
        observer::Noop,
        fault::NoFaults,
        StubControl,
    >,
    broker::BrokerHandle,
) {
    make_broker_with_observer(control, observer::Noop)
}

pub(crate) fn ready_session(backend_pid: Option<cancel::BackendPid>) -> session::Session {
    let lim = limits::FrameLimits::default();
    let startup =
        frame::StartupMessage::new(version::ProtocolVersion::V3_0, Vec::<(&str, &str)>::new());
    let encoded = wire::Encode::encode_to_bytes(&startup, lim).unwrap();
    let mut buf = BytesMut::from(encoded.as_ref());
    let packet = wire_handshake::Handshake::new(lim)
        .decode(&mut buf)
        .unwrap()
        .unwrap();
    let wire_handshake::HandshakeStep::Authenticate(auth) =
        wire_handshake::Handshake::new(lim).step(&packet).unwrap()
    else {
        panic!("expected Authenticate");
    };
    let auth = if let Some(pid) = backend_pid {
        let secret =
            cancel::CancelKey::for_version(version::ProtocolVersion::V3_0, &[1u8, 2, 3, 4][..])
                .unwrap();
        let wire_handshake::AuthStep::Continue(next) = auth
            .on_backend(&backend::BackendView::BackendKeyData(cancel::BackendKey {
                pid,
                secret,
            }))
            .unwrap()
        else {
            panic!("expected Continue on BackendKeyData");
        };
        next
    } else {
        auth
    };
    let wire_handshake::AuthStep::Ready(sess) = auth
        .on_backend(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        })
        .unwrap()
    else {
        panic!("expected Ready");
    };

    sess
}

pub(crate) async fn tcp_pair(
    lim: limits::FrameLimits,
) -> (transport::FramedStream, transport::FramedStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (a, b) = tokio::join!(TcpStream::connect(addr), listener.accept());
    (
        transport::FramedStream::new(a.unwrap(), lim),
        transport::FramedStream::new(b.unwrap().0, lim),
    )
}
