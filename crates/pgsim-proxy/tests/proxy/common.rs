//! Shared integration-test helpers for `pgsim-proxy`.

use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::BytesMut;
use pgsim_core::fault;
use pgsim_proxy::{error, pg_control};
use pgwire_core::{backend, cancel, frame, frontend, limits, version, wire};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Notify, watch},
};

/// Outcome of reading one backend frame with a bounded timeout.
pub enum ReadOutcome {
    Frame(frame::RawFrame),
    Eof,
    Reset,
    Timeout,
}

/// Aborts a spawned Tokio task on drop so failed assertions never leave detached tasks behind.
pub struct AbortOnDrop<T>(pub Option<tokio::task::JoinHandle<T>>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Sticky gate that can be waited on and opened permanently without losing wakeups.
#[derive(Clone)]
pub struct StickyGate {
    tx: watch::Sender<bool>,
    rx: watch::Receiver<bool>,
}

impl StickyGate {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(false);
        Self { tx, rx }
    }

    pub fn open(&self) {
        let _ = self.tx.send(true);
    }

    pub async fn wait(&self) {
        let mut rx = self.rx.clone();
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Gated/delayed [`pg_control::ControlBackend`] mock for deterministic race orchestration.
pub struct GatedControl {
    pub blocking_pids: Mutex<Vec<cancel::BackendPid>>,
    pub blocking_entered: Option<Arc<Notify>>,
    pub blocking_release: Option<StickyGate>,
    pub blocking_calls: AtomicUsize,
    pub terminate_entered: Option<Arc<Notify>>,
    pub terminate_release: Option<StickyGate>,
    pub terminate_calls: AtomicUsize,
    pub terminated_pids: Mutex<Vec<cancel::BackendPid>>,
}

impl GatedControl {
    pub fn new() -> Self {
        Self {
            blocking_pids: Mutex::new(Vec::new()),
            blocking_entered: None,
            blocking_release: None,
            blocking_calls: AtomicUsize::new(0),
            terminate_entered: None,
            terminate_release: None,
            terminate_calls: AtomicUsize::new(0),
            terminated_pids: Mutex::new(Vec::new()),
        }
    }

    pub fn with_terminate_gate(entered: Arc<Notify>, release: StickyGate) -> Self {
        let mut s = Self::new();
        s.terminate_entered = Some(entered);
        s.terminate_release = Some(release);
        s
    }

    pub fn with_gates(
        blocking_entered: Arc<Notify>,
        blocking_release: StickyGate,
        terminate_entered: Arc<Notify>,
        terminate_release: StickyGate,
    ) -> Self {
        let mut s = Self::new();
        s.blocking_entered = Some(blocking_entered);
        s.blocking_release = Some(blocking_release);
        s.terminate_entered = Some(terminate_entered);
        s.terminate_release = Some(terminate_release);
        s
    }
}

impl pg_control::ControlBackend for GatedControl {
    fn doctor(
        &self,
    ) -> pg_control::BoxFuture<'_, Result<pg_control::DoctorReport, error::ProxyError>> {
        Box::pin(async {
            Ok(pg_control::DoctorReport::new(
                Vec::new(),
                fault::IsolationLevel::ReadCommitted,
            ))
        })
    }

    fn blocking_pids(
        &self,
        _pid: cancel::BackendPid,
    ) -> pg_control::BoxFuture<'_, Result<Vec<cancel::BackendPid>, error::ProxyError>> {
        self.blocking_calls.fetch_add(1, Ordering::SeqCst);
        let pids = self.blocking_pids.lock().unwrap().clone();
        let entered = self.blocking_entered.clone();
        let release = self.blocking_release.clone();

        Box::pin(async move {
            if let Some(n) = entered {
                n.notify_waiters();
            }
            if let Some(g) = release {
                g.wait().await;
            }
            Ok(pids)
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
        _timeout: Duration,
        _poll_interval: Duration,
    ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
        self.terminate_calls.fetch_add(1, Ordering::SeqCst);
        self.terminated_pids.lock().unwrap().push(pid);
        let entered = self.terminate_entered.clone();
        let release = self.terminate_release.clone();

        Box::pin(async move {
            if let Some(n) = entered {
                n.notify_waiters();
            }
            if let Some(g) = release {
                g.wait().await;
            }
            Ok(())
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

/// Minimal raw TCP PostgreSQL v3.0 wire client using `pgwire_core` typed encoders/decoders.
pub struct RawPgClient {
    pub stream: TcpStream,
    buf: BytesMut,
    limits: limits::FrameLimits,
}

impl RawPgClient {
    pub async fn connect(addr: SocketAddr, user: &str, db: &str, app_name: &str) -> Self {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let limits = limits::FrameLimits::default();
        let startup = frame::StartupMessage::new(
            version::ProtocolVersion::V3_0,
            [
                ("user", user),
                ("database", db),
                ("application_name", app_name),
            ],
        );
        let mut out = BytesMut::new();
        wire::Encode::encode(&startup, &mut out, limits).unwrap();
        stream.write_all(&out).await.unwrap();

        let mut client = Self {
            stream,
            buf: BytesMut::with_capacity(4096),
            limits,
        };

        loop {
            let f = client.next_frame().await;
            if let backend::BackendView::ReadyForQuery { .. } =
                backend::BackendView::decode(&f, version::ProtocolVersion::V3_0).unwrap()
            {
                break;
            }
        }

        client
    }

    pub async fn send_raw(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
    }

    pub async fn next_frame(&mut self) -> frame::RawFrame {
        loop {
            if let Some(f) = frame::RawFrame::decode(&mut self.buf, self.limits).unwrap() {
                return f;
            }

            let n =
                tokio::time::timeout(Duration::from_secs(5), self.stream.read_buf(&mut self.buf))
                    .await
                    .expect("timed out reading backend frame")
                    .unwrap();
            assert!(n > 0, "unexpected EOF waiting for backend frame");
        }
    }

    pub async fn next_frame_outcome(&mut self, timeout: Duration) -> ReadOutcome {
        loop {
            if let Some(f) = frame::RawFrame::decode(&mut self.buf, self.limits).unwrap() {
                return ReadOutcome::Frame(f);
            }

            match tokio::time::timeout(timeout, self.stream.read_buf(&mut self.buf)).await {
                Err(_) => return ReadOutcome::Timeout,
                Ok(Ok(0)) => return ReadOutcome::Eof,
                Ok(Ok(_)) => {}
                Ok(Err(err))
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::BrokenPipe
                            | std::io::ErrorKind::ConnectionAborted
                    ) =>
                {
                    return ReadOutcome::Reset;
                }
                Ok(Err(err)) => panic!("unexpected I/O error reading backend frame: {err}"),
            }
        }
    }

    pub async fn read_until_ready(&mut self) -> Vec<u8> {
        let mut tags = Vec::new();
        loop {
            let f = self.next_frame().await;
            let tag = f.tag();
            tags.push(tag);
            if tag == backend::BE_READY_FOR_QUERY {
                return tags;
            }
        }
    }

    pub fn encode_parse(&self, stmt: &str, sql: &str) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.extend_from_slice(stmt.as_bytes());
        payload.push(0);
        payload.extend_from_slice(sql.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0i16.to_be_bytes());

        frame::RawFrame::from_payload(frontend::FE_PARSE, &payload, self.limits)
            .unwrap()
            .as_wire_bytes()
            .to_vec()
    }

    pub fn encode_close_stmt(&self, stmt: &str) -> Vec<u8> {
        let mut payload = Vec::with_capacity(stmt.len() + 2);
        payload.push(frontend::TARGET_STATEMENT);
        payload.extend_from_slice(stmt.as_bytes());
        payload.push(0);

        frame::RawFrame::from_payload(frontend::FE_CLOSE, &payload, self.limits)
            .unwrap()
            .as_wire_bytes()
            .to_vec()
    }

    pub fn encode_bind_unnamed(&self, stmt: &str) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.push(0);
        payload.extend_from_slice(stmt.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0i16.to_be_bytes());
        payload.extend_from_slice(&0i16.to_be_bytes());
        payload.extend_from_slice(&0i16.to_be_bytes());

        frame::RawFrame::from_payload(frontend::FE_BIND, &payload, self.limits)
            .unwrap()
            .as_wire_bytes()
            .to_vec()
    }

    pub fn encode_execute_unnamed(&self) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.push(0);
        payload.extend_from_slice(&0i32.to_be_bytes());

        frame::RawFrame::from_payload(frontend::FE_EXECUTE, &payload, self.limits)
            .unwrap()
            .as_wire_bytes()
            .to_vec()
    }

    pub fn encode_sync(&self) -> Vec<u8> {
        let mut out = BytesMut::new();
        wire::Encode::encode(&frontend::SyncFrame, &mut out, self.limits).unwrap();
        out.to_vec()
    }

    pub fn encode_query(&self, sql: &str) -> Vec<u8> {
        let mut out = BytesMut::new();
        let q = frontend::SimpleQuery::new(wire::WireStr::new(sql).unwrap());
        wire::Encode::encode(&q, &mut out, self.limits).unwrap();
        out.to_vec()
    }

    pub async fn close(&mut self) {
        let mut out = BytesMut::new();
        wire::Encode::encode(&frontend::TerminateFrame, &mut out, self.limits).unwrap();
        let _ = self.stream.write_all(&out).await;
    }
}
