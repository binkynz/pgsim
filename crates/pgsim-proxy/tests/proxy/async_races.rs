//! Deterministic Tokio async race tests using `start_paused = true`, gated/delayed
//! `ControlBackend` mocks, and loopback TCP fake PostgreSQL v3.0 servers (zero wall-clock sleeps).

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::Duration,
};

use bytes::{BufMut, BytesMut};
use pgsim_core::{coordinator, error as core_error, fault, ids, observer, policy};
use pgsim_proxy::{config, error, pg_control, runtime};
use pgwire_core::{backend, cancel, frame, frontend, limits, version, wire};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::JoinSet,
};

use crate::common;

fn encode_backend_frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let lim = limits::FrameLimits::default();
    let raw = frame::RawFrame::from_payload(tag, payload, lim).unwrap();
    wire::Encode::encode_to_bytes(&raw, lim).unwrap().to_vec()
}

fn encode_query_frame(sql: &str) -> Vec<u8> {
    let lim = limits::FrameLimits::default();
    let mut payload = sql.as_bytes().to_vec();
    payload.push(0);
    let raw = frame::RawFrame::from_payload(frontend::FE_QUERY, payload, lim).unwrap();
    wire::Encode::encode_to_bytes(&raw, lim).unwrap().to_vec()
}

async fn read_exact_frame(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    if stream.read_exact(&mut hdr).await.is_err() {
        return None;
    }
    let tag = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let body_len = len.checked_sub(4)?;
    let mut body = vec![0u8; body_len];
    if stream.read_exact(&mut body).await.is_err() {
        return None;
    }
    Some((tag, body))
}

struct FakePgHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl FakePgHandle {
    async fn stop(self) {
        self.stop.store(true, Ordering::SeqCst);
        self.task.abort();
        let _ = self.task.await;
    }
}

async fn handle_fake_pg_conn(
    mut stream: TcpStream,
    pid: u32,
    commit_entered: Option<Arc<Notify>>,
    commit_release: Option<common::StickyGate>,
) {
    let mut len_buf = [0u8; 4];
    if stream.read_exact(&mut len_buf).await.is_err() {
        return;
    }
    let msg_len = u32::from_be_bytes(len_buf) as usize;
    let mut rest = vec![0u8; msg_len.saturating_sub(4)];
    if stream.read_exact(&mut rest).await.is_err() {
        return;
    }

    let mut key = BytesMut::with_capacity(8);
    key.put_i32(pid as i32);
    key.extend_from_slice(&[1, 2, 3, 4]);
    let _ = stream
        .write_all(&encode_backend_frame(
            backend::BE_AUTHENTICATION,
            &0_i32.to_be_bytes(),
        ))
        .await;
    let _ = stream
        .write_all(&encode_backend_frame(backend::BE_BACKEND_KEY_DATA, &key))
        .await;
    let _ = stream
        .write_all(&encode_backend_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .await;

    let mut tx_status = b'I';

    while let Some((tag, body)) = read_exact_frame(&mut stream).await {
        if tag == frontend::FE_TERMINATE {
            break;
        }
        if tag != frontend::FE_QUERY {
            continue;
        }

        let sql = std::str::from_utf8(&body)
            .unwrap_or("")
            .trim_end_matches('\0');
        let upper = sql.to_ascii_uppercase();

        for part in upper.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            if part.starts_with("BEGIN") {
                tx_status = b'T';
                let _ = stream
                    .write_all(&encode_backend_frame(
                        backend::BE_COMMAND_COMPLETE,
                        b"BEGIN\0",
                    ))
                    .await;
            } else if part.starts_with("COMMIT") {
                if let Some(n) = &commit_entered {
                    n.notify_waiters();
                }
                if let Some(g) = &commit_release {
                    g.wait().await;
                }
                tx_status = b'I';
                let _ = stream
                    .write_all(&encode_backend_frame(
                        backend::BE_COMMAND_COMPLETE,
                        b"COMMIT\0",
                    ))
                    .await;
            } else if part.starts_with("INSERT") {
                let _ = stream
                    .write_all(&encode_backend_frame(
                        backend::BE_COMMAND_COMPLETE,
                        b"INSERT 0 1\0",
                    ))
                    .await;
            } else {
                let _ = stream
                    .write_all(&encode_backend_frame(
                        backend::BE_COMMAND_COMPLETE,
                        b"SELECT 1\0",
                    ))
                    .await;
            }
        }

        let _ = stream
            .write_all(&encode_backend_frame(
                backend::BE_READY_FOR_QUERY,
                &[tx_status],
            ))
            .await;
    }
}

/// Spawns a minimal loopback PostgreSQL v3.0 server that assigns unique PIDs, replies to simple
/// queries with `CommandComplete` + `ReadyForQuery`, and optionally gates `COMMIT` replies.
async fn spawn_fake_pg(
    commit_entered: Option<Arc<Notify>>,
    commit_release: Option<common::StickyGate>,
) -> FakePgHandle {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let next_pid = Arc::new(AtomicU32::new(1000));
    let stop = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop);

    let task = tokio::spawn(async move {
        let mut conns = JoinSet::new();
        while !stop_clone.load(Ordering::SeqCst) {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let pid = next_pid.fetch_add(1, Ordering::SeqCst);
            let commit_entered = commit_entered.clone();
            let commit_release = commit_release.clone();

            conns.spawn(handle_fake_pg_conn(
                stream,
                pid,
                commit_entered,
                commit_release,
            ));
        }
        conns.abort_all();
    });

    FakePgHandle { addr, stop, task }
}

async fn connect_fake_worker(proxy_addr: SocketAddr, worker: ids::WorkerId) -> TcpStream {
    let mut stream = TcpStream::connect(proxy_addr).await.unwrap();
    let lim = limits::FrameLimits::default();
    let app = format!("pgsim:{}", worker.0);
    let startup = frame::StartupMessage::new(
        version::ProtocolVersion::V3_0,
        [
            ("user", "postgres"),
            ("database", "postgres"),
            ("application_name", app.as_str()),
        ],
    );
    let bytes = wire::Encode::encode_to_bytes(&startup, lim).unwrap();
    stream.write_all(&bytes).await.unwrap();

    loop {
        let (tag, _) = read_exact_frame(&mut stream)
            .await
            .expect("EOF during fake handshake");
        if tag == backend::BE_READY_FOR_QUERY {
            break;
        }
    }

    stream
}

fn proxy_config(upstream_addr: SocketAddr) -> config::ProxyConfig {
    let url = format!("postgres://postgres@{upstream_addr}/postgres");
    let upstream = config::UpstreamEndpoint::parse(&url).unwrap();
    config::ProxyConfig::new("127.0.0.1:0".parse().unwrap(), upstream)
}

async fn wait_for_status<F>(handle: &pgsim_proxy::broker::BrokerHandle, mut pred: F)
where
    F: FnMut(&pgsim_proxy::broker::BrokerStatus) -> bool,
{
    for _ in 0..2000 {
        let status = handle.status().await.unwrap();
        if pred(&status) {
            return;
        }
        tokio::task::yield_now().await;
    }
    let last = handle.status().await.unwrap();
    panic!("timed out waiting for broker status condition; last={last:?}");
}

#[tokio::test(start_paused = true)]
async fn prefix_arrival_grace_timer_races_with_late_worker_and_teardown_barrier() {
    let pg = spawn_fake_pg(None, None).await;
    let term_entered = Arc::new(Notify::new());
    let term_release = common::StickyGate::new();
    let control = Arc::new(common::GatedControl::with_terminate_gate(
        Arc::clone(&term_entered),
        term_release.clone(),
    ));

    let mut cfg = proxy_config(pg.addr);
    cfg.timings.prefix_arrival_timeout = Duration::from_secs(5);
    let options = runtime::RuntimeOptions::new(ids::Seed(1), policy::ExplorationMode::Scripted);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let coord = coordinator::Coordinator::with_observer(
        policy::scripted::Scripted::new(vec![w1, w2]),
        observer::Noop,
    );
    let doctor = pg_control::DoctorReport::new(Vec::new(), fault::IsolationLevel::ReadCommitted);
    let rt = runtime::ProxyRuntime::start_with_control(
        cfg,
        options,
        coord,
        fault::NoFaults,
        Arc::clone(&control),
        doctor,
    )
    .await
    .unwrap();
    let proxy_addr = rt.proxy_addr();
    let handle = rt.handle().clone();

    // Connect w2 first and submit a query while w1 has not arrived yet.
    let mut c2 = connect_fake_worker(proxy_addr, w2).await;
    let w2_exited = Arc::new(AtomicBool::new(false));
    let w2_exited_flag = Arc::clone(&w2_exited);
    let w2_task = tokio::spawn(async move {
        c2.write_all(&encode_query_frame("SELECT 2")).await.unwrap();
        let res = read_exact_frame(&mut c2).await;
        w2_exited_flag.store(true, Ordering::SeqCst);
        res
    });

    // Wait until w2 actually sits in the broker waiter queue before advancing virtual time.
    wait_for_status(&handle, |st| {
        st.queued_waiters.get(&w2).copied().unwrap_or(0) == 1
    })
    .await;

    // Advance virtual time partway through the grace timeout; w2 must still be waiting on w1.
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(
        !w2_exited.load(Ordering::SeqCst),
        "w2 must wait for w1 before prefix_arrival_timeout expires"
    );

    // Late worker w1 connects and immediately disconnects, activating the teardown barrier.
    let c1 = connect_fake_worker(proxy_addr, w1).await;
    drop(c1);
    term_entered.notified().await;

    // Advance virtual time past prefix_arrival_timeout: timer must NOT bypass teardown barrier.
    tokio::time::advance(Duration::from_secs(10)).await;
    wait_for_status(&handle, |st| {
        st.workers.get(&w1) == Some(&coordinator::WorkerState::Terminating)
            && st.queued_waiters.get(&w2).copied().unwrap_or(0) == 1
    })
    .await;
    assert!(
        !w2_exited.load(Ordering::SeqCst),
        "prefix timeout must not dispatch or fail w2 while w1 teardown barrier is active"
    );

    // Release w1 teardown gate; because w1 never called mark_done(), it returns to Parked so it
    // could reconnect. Advance past prefix_arrival_timeout to verify the strict scripted policy
    // fails loudly with ScheduleDiverged and unblocks w2 cleanly without hanging.
    term_release.open();
    wait_for_status(&handle, |st| {
        st.workers.get(&w1) == Some(&coordinator::WorkerState::Parked)
    })
    .await;
    tokio::time::advance(Duration::from_secs(6)).await;
    let _ = w2_task.await.unwrap();
    let err = rt.shutdown().await.unwrap_err();
    assert!(
        matches!(
            err,
            error::ProxyError::Core(core_error::CoreError::ScheduleDiverged { .. })
        ),
        "expected ScheduleDiverged after scripted w1 terminated, got {err:?}"
    );
    pg.stop().await;
}

#[tokio::test(start_paused = true)]
async fn concurrent_shutdown_teardown_sibling_detach_and_stale_blocking_polls() {
    let commit_entered = Arc::new(Notify::new());
    let commit_release = common::StickyGate::new();
    let pg = spawn_fake_pg(
        Some(Arc::clone(&commit_entered)),
        Some(commit_release.clone()),
    )
    .await;
    let blocking_entered = Arc::new(Notify::new());
    let blocking_release = common::StickyGate::new();
    let term_entered = Arc::new(Notify::new());
    let term_release = common::StickyGate::new();
    let control = Arc::new(common::GatedControl::with_gates(
        Arc::clone(&blocking_entered),
        blocking_release.clone(),
        Arc::clone(&term_entered),
        term_release.clone(),
    ));

    let mut cfg = proxy_config(pg.addr);
    cfg.timings.wait_observation_delay = Duration::from_millis(1);
    cfg.timings.lock_poll_interval = Duration::from_millis(1);
    let options = runtime::RuntimeOptions::new(ids::Seed(2), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let doctor = pg_control::DoctorReport::new(Vec::new(), fault::IsolationLevel::ReadCommitted);
    let rt = runtime::ProxyRuntime::start_with_control(
        cfg,
        options,
        coord,
        fault::NoFaults,
        Arc::clone(&control),
        doctor,
    )
    .await
    .unwrap();
    let proxy_addr = rt.proxy_addr();
    let handle = rt.handle().clone();

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let c1a = connect_fake_worker(proxy_addr, w1).await;
    let c1b = connect_fake_worker(proxy_addr, w1).await;
    let mut c2 = connect_fake_worker(proxy_addr, w2).await;

    // Seed stale blocker PID so the in-flight poll reports an old PID after teardown.
    *control.blocking_pids.lock().unwrap() = vec![cancel::BackendPid(1000)];

    // Have c2 acquire a step and stall on COMMIT so ObserveBlocked/blocking_pids actually fires.
    c2.write_all(&encode_query_frame("BEGIN; COMMIT;"))
        .await
        .unwrap();
    commit_entered.notified().await;
    wait_for_status(&handle, |st| {
        st.workers.get(&w2) == Some(&coordinator::WorkerState::InFlight)
    })
    .await;
    tokio::time::advance(Duration::from_millis(5)).await;
    blocking_entered.notified().await;
    assert!(
        control.blocking_calls.load(Ordering::SeqCst) > 0,
        "expected blocking_pids poll to execute before teardown"
    );

    // Trigger deferred mark_done on w1 while c1a/c1b live, then start teardown racing with the
    // gated stale blocking_pids poll.
    handle.mark_done(w1).await.unwrap();
    drop(c1a);
    term_entered.notified().await;

    // Drop remaining sibling and c2, and request shutdown while teardown & stale poll race.
    drop(c1b);
    drop(c2);
    let shutdown_task = tokio::spawn(async move { rt.shutdown().await });

    // Open sticky gates so fake PG, terminate_and_wait, and blocking_pids all finish cleanly.
    commit_release.open();
    blocking_release.open();
    term_release.open();
    let outcome = shutdown_task.await.unwrap().unwrap();
    assert!(
        control.blocking_calls.load(Ordering::SeqCst) > 0,
        "stale blocking poll must have been exercised"
    );
    assert!(
        outcome.trace.workers().contains(&w1) && outcome.trace.workers().contains(&w2),
        "expected both workers in shutdown outcome trace: {:?}",
        outcome.trace.workers()
    );
    pg.stop().await;
}

#[tokio::test(start_paused = true)]
async fn channel_backpressure_under_bursty_multi_connection_step_requests() {
    let pg = spawn_fake_pg(None, None).await;
    let control = Arc::new(common::GatedControl::new());
    let cfg = proxy_config(pg.addr);
    let options = runtime::RuntimeOptions::new(ids::Seed(3), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let doctor = pg_control::DoctorReport::new(Vec::new(), fault::IsolationLevel::ReadCommitted);
    let rt = runtime::ProxyRuntime::start_with_control(
        cfg,
        options,
        coord,
        fault::NoFaults,
        control,
        doctor,
    )
    .await
    .unwrap();
    let proxy_addr = rt.proxy_addr();

    let mut tasks = JoinSet::new();
    for idx in 0..24_u32 {
        let worker = ids::WorkerId(1 + (idx % 4));
        tasks.spawn(async move {
            let mut stream = connect_fake_worker(proxy_addr, worker).await;
            for _ in 0..3 {
                stream
                    .write_all(&encode_query_frame("SELECT 1"))
                    .await
                    .unwrap();
                loop {
                    let (tag, _) = read_exact_frame(&mut stream).await.expect("burst EOF");
                    if tag == backend::BE_READY_FOR_QUERY {
                        break;
                    }
                }
            }
        });
    }

    while let Some(res) = tasks.join_next().await {
        res.unwrap();
    }

    let outcome = rt.shutdown().await.unwrap();
    assert_eq!(outcome.final_step.get(), 24 * 3);
    for worker_id in 1..=4_u32 {
        assert!(
            outcome.trace.workers().contains(&ids::WorkerId(worker_id)),
            "missing worker {worker_id} in {:?}",
            outcome.trace.workers()
        );
    }
    pg.stop().await;
}

#[tokio::test(start_paused = true)]
async fn mid_pipeline_client_eof_and_deferred_commit_site_drain_cleanly() {
    let commit_entered = Arc::new(Notify::new());
    let commit_release = common::StickyGate::new();
    let pg = spawn_fake_pg(
        Some(Arc::clone(&commit_entered)),
        Some(commit_release.clone()),
    )
    .await;
    let term_entered = Arc::new(Notify::new());
    let term_release = common::StickyGate::new();
    let control = Arc::new(common::GatedControl::with_terminate_gate(
        Arc::clone(&term_entered),
        term_release.clone(),
    ));

    let cfg = proxy_config(pg.addr);
    let options = runtime::RuntimeOptions::new(ids::Seed(4), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let doctor = pg_control::DoctorReport::new(Vec::new(), fault::IsolationLevel::ReadCommitted);
    let rt = runtime::ProxyRuntime::start_with_control(
        cfg,
        options,
        coord,
        fault::NoFaults,
        control,
        doctor,
    )
    .await
    .unwrap();
    let proxy_addr = rt.proxy_addr();

    // Client 1 sends a multi-statement BEGIN; INSERT; COMMIT; then drops immediately mid-COMMIT.
    let mut c1 = connect_fake_worker(proxy_addr, ids::WorkerId(1)).await;
    c1.write_all(&encode_query_frame(
        "BEGIN; INSERT INTO t VALUES (1); COMMIT;",
    ))
    .await
    .unwrap();
    commit_entered.notified().await;
    drop(c1);

    // Release COMMIT reply so proxy handles deferred CommitSiteEvent against closed client socket.
    commit_release.open();
    term_entered.notified().await;
    term_release.open();

    // Client 2 must still execute cleanly through the same proxy runtime.
    let mut c2 = connect_fake_worker(proxy_addr, ids::WorkerId(2)).await;
    c2.write_all(&encode_query_frame("SELECT 1")).await.unwrap();
    loop {
        let (tag, _) = read_exact_frame(&mut c2).await.expect("c2 EOF");
        if tag == backend::BE_READY_FOR_QUERY {
            break;
        }
    }
    drop(c2);

    let outcome = rt.shutdown().await.unwrap();
    assert!(outcome.trace.workers().contains(&ids::WorkerId(2)));
    pg.stop().await;
}
