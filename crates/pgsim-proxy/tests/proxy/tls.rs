//! Integration tests for feature-gated upstream TLS, client TLS termination, post-upgrade
//! double-TLS rejection, `SCRAM-SHA-256-PLUS` rejection, and `SO_LINGER(0)` TCP RST over TLS.

use std::{io::ErrorKind, net::SocketAddr, sync::Arc, time::Duration};

use bytes::BytesMut;
use pgsim_core::{coordinator, fault, ids, observer, policy};
use pgsim_proxy::{
    broker, config, error, pg_control, runtime, tls,
    transport::{self, FramedStream},
};
use pgwire_core::{backend, cancel, frame, limits, version, wire};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

const CA_PEM: &[u8] = include_bytes!("../fixtures/ca.pem");
const OTHER_CA_PEM: &[u8] = include_bytes!("../fixtures/other-ca.pem");
const LEAF_PEM: &[u8] = include_bytes!("../fixtures/leaf.pem");
const LEAF_KEY_PEM: &[u8] = include_bytes!("../fixtures/leaf.key.pem");

fn test_server_acceptor() -> TlsAcceptor {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(LEAF_PEM)
        .map(Result::unwrap)
        .collect();
    let key = PrivateKeyDer::from_pem_slice(LEAF_KEY_PEM).unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();

    TlsAcceptor::from(Arc::new(cfg))
}

fn test_client_connector(ca_pem: &[u8]) -> TlsConnector {
    let mut roots = RootCertStore::empty();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(ca_pem)
        .map(Result::unwrap)
        .collect();
    roots.add_parsable_certificates(certs);
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();

    TlsConnector::from(Arc::new(cfg))
}

fn test_server_tls() -> tls::VerifiedServerTls {
    tls::VerifiedServerTls::from_pem_bytes(LEAF_PEM, LEAF_KEY_PEM).unwrap()
}

struct StubControl;

impl pg_control::ControlBackend for StubControl {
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
        Box::pin(async { Ok(Vec::new()) })
    }

    fn step_locks(
        &self,
        _pid: cancel::BackendPid,
    ) -> pg_control::BoxFuture<'_, Result<pg_control::LockSnapshot, error::ProxyError>> {
        Box::pin(async { Ok(pg_control::LockSnapshot::default()) })
    }

    fn terminate_and_wait(
        &self,
        _pid: cancel::BackendPid,
        _timeout: Duration,
        _poll_interval: Duration,
    ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
        Box::pin(async { Ok(()) })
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

fn auth_ok_frame(lim: limits::FrameLimits) -> frame::RawFrame {
    frame::RawFrame::from_payload(backend::BE_AUTHENTICATION, 0i32.to_be_bytes(), lim).unwrap()
}

fn ready_idle_frame(lim: limits::FrameLimits) -> frame::RawFrame {
    frame::RawFrame::from_payload(backend::BE_READY_FOR_QUERY, *b"I", lim).unwrap()
}

fn command_complete_frame(lim: limits::FrameLimits, tag: &str) -> frame::RawFrame {
    let mut payload = tag.as_bytes().to_vec();
    payload.push(0);

    frame::RawFrame::from_payload(backend::BE_COMMAND_COMPLETE, payload, lim).unwrap()
}

fn sasl_frame(lim: limits::FrameLimits, mechanisms: &[&str]) -> frame::RawFrame {
    let mut payload = 10i32.to_be_bytes().to_vec();
    for mech in mechanisms {
        payload.extend_from_slice(mech.as_bytes());
        payload.push(0);
    }
    payload.push(0);

    frame::RawFrame::from_payload(backend::BE_AUTHENTICATION, payload, lim).unwrap()
}

fn startup_bytes(lim: limits::FrameLimits, app_name: &str) -> Vec<u8> {
    let msg = frame::StartupMessage::new(
        version::ProtocolVersion::V3_0,
        [("user", "postgres"), ("application_name", app_name)],
    );

    wire::Encode::encode_to_bytes(&msg, lim).unwrap().to_vec()
}

async fn spawn_mock_tls_pg(
    accept_ssl: bool,
    advertise_scram_plus: bool,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let acceptor = test_server_acceptor();
    let lim = limits::FrameLimits::default();

    let task = tokio::spawn(async move {
        let Ok((tcp, _)) = listener.accept().await else {
            return;
        };

        let mut stream = FramedStream::new(tcp, lim);
        let Some(first) = stream.read_startup().await.ok().flatten() else {
            return;
        };

        let mut stream = match first.as_view() {
            frame::StartupView::SslRequest => {
                if !accept_ssl {
                    let _ = stream.write_ssl_decline().await;
                    return;
                }

                if stream.write_ssl_accept().await.is_err() {
                    return;
                }
                let (transport::TransportStream::Plain(tcp), _) = stream.into_parts() else {
                    return;
                };
                let Ok(tls_stream) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut tls_framed = FramedStream::from_transport(
                    transport::TransportStream::ClientTls(Box::new(tls_stream)),
                    lim,
                );
                let Some(_startup) = tls_framed.read_startup().await.ok().flatten() else {
                    return;
                };
                tls_framed
            }
            frame::StartupView::Startup { .. } => stream,
            _ => return,
        };

        if advertise_scram_plus {
            let sasl = sasl_frame(lim, &["SCRAM-SHA-256", backend::SASL_SCRAM_SHA_256_PLUS]);
            if stream.write_frame(&sasl).await.is_err() {
                return;
            }
            // Read client SASLInitialResponse; if it arrives (fallback SCRAM-SHA-256), complete auth.
            let Some(_resp) = stream.read_frame().await.ok().flatten() else {
                return;
            };
        }

        if stream.write_frame(&auth_ok_frame(lim)).await.is_err() {
            return;
        }
        if stream.write_frame(&ready_idle_frame(lim)).await.is_err() {
            return;
        }

        while let Ok(Some(req)) = stream.read_frame().await {
            if req.tag() == b'X' {
                break;
            }
            if req.tag() == b'Q' {
                let _ = stream
                    .write_frame(&command_complete_frame(lim, "SELECT 1"))
                    .await;
                let _ = stream.write_frame(&ready_idle_frame(lim)).await;
            }
        }
    });

    (addr, task)
}

async fn start_proxy_with_tls(
    upstream_addr: SocketAddr,
    tls_policy: tls::TlsPolicy,
) -> runtime::ProxyRuntime<policy::round_robin::RoundRobin> {
    let upstream = config::UpstreamEndpoint::parse(&format!(
        "postgres://postgres@127.0.0.1:{}/postgres",
        upstream_addr.port()
    ))
    .unwrap();
    let mut cfg = config::ProxyConfig::new("127.0.0.1:0".parse().unwrap(), upstream);
    cfg.tls = tls_policy;
    let opts = runtime::RuntimeOptions::new(ids::Seed(1), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let doctor = pg_control::DoctorReport::new(Vec::new(), fault::IsolationLevel::ReadCommitted);

    runtime::ProxyRuntime::start_with_control(
        cfg,
        opts,
        coord,
        fault::NoFaults,
        Arc::new(StubControl),
        doctor,
    )
    .await
    .unwrap()
}

async fn run_plain_client_query(proxy_addr: SocketAddr) -> Result<(), error::ProxyError> {
    let lim = limits::FrameLimits::default();
    let tcp = TcpStream::connect(proxy_addr).await?;
    let mut client = FramedStream::new(tcp, lim);

    client.write_bytes(&startup_bytes(lim, "pgsim:1")).await?;
    let _auth = client
        .read_frame()
        .await?
        .ok_or(error::ProxyError::UnexpectedEof("auth"))?;
    let _ready = client
        .read_frame()
        .await?
        .ok_or(error::ProxyError::UnexpectedEof("ready"))?;
    let query = frame::RawFrame::from_payload(b'Q', b"SELECT 1\0", lim)?;
    client.write_frame(&query).await?;
    let _cc = client
        .read_frame()
        .await?
        .ok_or(error::ProxyError::UnexpectedEof("cc"))?;
    let _ready2 = client
        .read_frame()
        .await?
        .ok_or(error::ProxyError::UnexpectedEof("ready2"))?;
    client
        .write_encode(&pgwire_core::frontend::TerminateFrame)
        .await?;

    Ok(())
}

#[tokio::test]
async fn upstream_tls_modes_verify_chain_and_hostname() {
    // Require succeeds without verifying the self-signed test CA.
    let (up, task) = spawn_mock_tls_pg(true, false).await;
    let rt = start_proxy_with_tls(
        up,
        tls::TlsPolicy::new().with_upstream(tls::UpstreamTls::require("localhost").unwrap()),
    )
    .await;
    run_plain_client_query(rt.proxy_addr()).await.unwrap();
    rt.shutdown().await.unwrap();
    task.await.unwrap();

    // VerifyFull succeeds with matching CA and SAN hostname.
    let (up, task) = spawn_mock_tls_pg(true, false).await;
    let rt = start_proxy_with_tls(
        up,
        tls::TlsPolicy::new()
            .with_upstream(tls::UpstreamTls::verify_full_pem_bytes("localhost", CA_PEM).unwrap()),
    )
    .await;
    run_plain_client_query(rt.proxy_addr()).await.unwrap();
    rt.shutdown().await.unwrap();
    task.await.unwrap();

    // VerifyFull fails on wrong hostname, while VerifyCa passes!
    let (up, task) = spawn_mock_tls_pg(true, false).await;
    let rt = start_proxy_with_tls(
        up,
        tls::TlsPolicy::new().with_upstream(
            tls::UpstreamTls::verify_full_pem_bytes("wrong.example", CA_PEM).unwrap(),
        ),
    )
    .await;
    let err = run_plain_client_query(rt.proxy_addr()).await.unwrap_err();
    assert!(matches!(err, error::ProxyError::UnexpectedEof(_)));
    rt.shutdown().await.unwrap();
    task.await.unwrap();

    let (up, task) = spawn_mock_tls_pg(true, false).await;
    let rt = start_proxy_with_tls(
        up,
        tls::TlsPolicy::new()
            .with_upstream(tls::UpstreamTls::verify_ca_pem_bytes("wrong.example", CA_PEM).unwrap()),
    )
    .await;
    run_plain_client_query(rt.proxy_addr()).await.unwrap();
    rt.shutdown().await.unwrap();
    task.await.unwrap();

    // Untrusted CA fails both VerifyCa and VerifyFull.
    for upstream_tls in [
        tls::UpstreamTls::verify_ca_pem_bytes("localhost", OTHER_CA_PEM).unwrap(),
        tls::UpstreamTls::verify_full_pem_bytes("localhost", OTHER_CA_PEM).unwrap(),
    ] {
        let (up, task) = spawn_mock_tls_pg(true, false).await;
        let rt = start_proxy_with_tls(up, tls::TlsPolicy::new().with_upstream(upstream_tls)).await;
        let err = run_plain_client_query(rt.proxy_addr()).await.unwrap_err();
        assert!(matches!(err, error::ProxyError::UnexpectedEof(_)));
        rt.shutdown().await.unwrap();
        task.await.unwrap();
    }
}

#[tokio::test]
async fn upstream_ssl_decline_returns_upstream_tls_refused() {
    let (up, task) = spawn_mock_tls_pg(false, false).await;
    let lim = limits::FrameLimits::default();
    let tcp = TcpStream::connect(up).await.unwrap();
    let mut stream = FramedStream::new(tcp, lim);

    let err = stream.request_upstream_ssl().await.unwrap_err();
    assert!(matches!(err, error::ProxyError::UpstreamTlsRefused));
    task.await.unwrap();
}

#[tokio::test]
async fn client_tls_terminates_declines_double_upgrade_and_forwards_queries() {
    let (up, task) = spawn_mock_tls_pg(false, false).await;
    let rt = start_proxy_with_tls(
        up,
        tls::TlsPolicy::new().with_client(tls::ClientTls::Terminate(test_server_tls())),
    )
    .await;
    let lim = limits::FrameLimits::default();

    // Reconfigure upstream to plaintext by using spawn_mock_tls_pg with plain startup.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain_up = listener.local_addr().unwrap();
    let plain_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut s = FramedStream::new(tcp, lim);
        let _ = s.read_startup().await.unwrap().unwrap();
        s.write_frame(&auth_ok_frame(lim)).await.unwrap();
        s.write_frame(&ready_idle_frame(lim)).await.unwrap();
        let q = s.read_frame().await.unwrap().unwrap();
        assert_eq!(q.tag(), b'Q');
        s.write_frame(&command_complete_frame(lim, "SELECT 1"))
            .await
            .unwrap();
        s.write_frame(&ready_idle_frame(lim)).await.unwrap();
        let _ = s.read_frame().await;
    });

    rt.shutdown().await.unwrap();
    drop(task);

    let rt = start_proxy_with_tls(
        plain_up,
        tls::TlsPolicy::new().with_client(tls::ClientTls::Terminate(test_server_tls())),
    )
    .await;

    let mut tcp = TcpStream::connect(rt.proxy_addr()).await.unwrap();
    let ssl_req = wire::Encode::encode_to_bytes(&frame::SslRequest, lim).unwrap();
    tcp.write_all(&ssl_req).await.unwrap();
    tcp.flush().await.unwrap();
    let mut byte = [0u8; 1];
    tcp.read_exact(&mut byte).await.unwrap();
    assert_eq!(byte[0], b'S');

    let connector = test_client_connector(CA_PEM);
    let server_name = ServerName::try_from("localhost").unwrap();
    let tls_stream = connector.connect(server_name, tcp).await.unwrap();
    let mut client = FramedStream::from_transport(
        transport::TransportStream::UpstreamTls(Box::new(tls_stream)),
        lim,
    );

    // Second SSLRequest inside the TLS tunnel must be declined ('N')!
    let err = client.request_upstream_ssl().await.unwrap_err();
    assert!(matches!(err, error::ProxyError::UpstreamTlsRefused));

    // Continue with StartupMessage and query over the terminated TLS session.
    client
        .write_bytes(&startup_bytes(lim, "pgsim:1"))
        .await
        .unwrap();
    let _auth = client.read_frame().await.unwrap().unwrap();
    let _ready = client.read_frame().await.unwrap().unwrap();
    let query = frame::RawFrame::from_payload(b'Q', b"SELECT 1\0", lim).unwrap();
    client.write_frame(&query).await.unwrap();
    let cc = client.read_frame().await.unwrap().unwrap();
    assert_eq!(cc.tag(), backend::BE_COMMAND_COMPLETE);
    let _ready2 = client.read_frame().await.unwrap().unwrap();
    client
        .write_encode(&pgwire_core::frontend::TerminateFrame)
        .await
        .unwrap();

    rt.shutdown().await.unwrap();
    plain_task.await.unwrap();
}

#[tokio::test]
async fn client_tls_rejects_scram_sha_256_plus_and_allows_fallback() {
    let lim = limits::FrameLimits::default();
    let (up_plus, task_plus) = spawn_mock_tls_pg(true, true).await;
    let rt_plus = start_proxy_with_tls(
        up_plus,
        tls::TlsPolicy::new()
            .with_upstream(tls::UpstreamTls::require("localhost").unwrap())
            .with_client(tls::ClientTls::Terminate(test_server_tls())),
    )
    .await;

    // Attempt SCRAM-SHA-256-PLUS: proxy drops connection before forwarding.
    let mut tcp = TcpStream::connect(rt_plus.proxy_addr()).await.unwrap();
    let ssl_req = wire::Encode::encode_to_bytes(&frame::SslRequest, lim).unwrap();
    tcp.write_all(&ssl_req).await.unwrap();
    let mut byte = [0u8; 1];
    tcp.read_exact(&mut byte).await.unwrap();
    assert_eq!(byte[0], b'S');

    let tls_stream = test_client_connector(CA_PEM)
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    let mut client = FramedStream::from_transport(
        transport::TransportStream::UpstreamTls(Box::new(tls_stream)),
        lim,
    );
    client
        .write_bytes(&startup_bytes(lim, "pgsim:1"))
        .await
        .unwrap();
    let sasl = client.read_frame().await.unwrap().unwrap();
    assert_eq!(sasl.tag(), backend::BE_AUTHENTICATION);

    let plus_init =
        frame::RawFrame::from_payload(b'p', b"SCRAM-SHA-256-PLUS\0\x00\x00\x00\x05p=tls", lim)
            .unwrap();
    client.write_frame(&plus_init).await.unwrap();
    // Proxy terminates the handshake on ChannelBindingUnsupported (EOF or reset).
    let next = client.read_frame().await;
    assert!(matches!(next, Ok(None) | Err(error::ProxyError::Io(_))));
    rt_plus.shutdown().await.unwrap();
    task_plus.await.unwrap();

    // Now verify SCRAM-SHA-256 fallback succeeds over the same TLS setup.
    let (up_ok, task_ok) = spawn_mock_tls_pg(true, true).await;
    let rt_ok = start_proxy_with_tls(
        up_ok,
        tls::TlsPolicy::new()
            .with_upstream(tls::UpstreamTls::require("localhost").unwrap())
            .with_client(tls::ClientTls::Terminate(test_server_tls())),
    )
    .await;

    let mut tcp = TcpStream::connect(rt_ok.proxy_addr()).await.unwrap();
    tcp.write_all(&ssl_req).await.unwrap();
    tcp.read_exact(&mut byte).await.unwrap();
    assert_eq!(byte[0], b'S');
    let tls_stream = test_client_connector(CA_PEM)
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    let mut client = FramedStream::from_transport(
        transport::TransportStream::UpstreamTls(Box::new(tls_stream)),
        lim,
    );
    client
        .write_bytes(&startup_bytes(lim, "pgsim:1"))
        .await
        .unwrap();
    let _sasl = client.read_frame().await.unwrap().unwrap();
    let plain_init =
        frame::RawFrame::from_payload(b'p', b"SCRAM-SHA-256\0\x00\x00\x00\x03n,,", lim).unwrap();
    client.write_frame(&plain_init).await.unwrap();
    let auth_ok = client.read_frame().await.unwrap().unwrap();
    assert_eq!(auth_ok.tag(), backend::BE_AUTHENTICATION);
    let ready = client.read_frame().await.unwrap().unwrap();
    assert_eq!(ready.tag(), backend::BE_READY_FOR_QUERY);
    client
        .write_encode(&pgwire_core::frontend::TerminateFrame)
        .await
        .unwrap();
    rt_ok.shutdown().await.unwrap();
    task_ok.await.unwrap();
}

#[tokio::test]
async fn abort_with_rst_over_tls_resets_peer() {
    let lim = limits::FrameLimits::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let acceptor = test_server_acceptor();

    let server_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls_stream = acceptor.accept(tcp).await.unwrap();
        let framed = FramedStream::from_transport(
            transport::TransportStream::ClientTls(Box::new(tls_stream)),
            lim,
        );
        framed.abort_with_rst().unwrap();
    });

    let tcp = TcpStream::connect(addr).await.unwrap();
    let tls_stream = test_client_connector(CA_PEM)
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    let mut client = FramedStream::from_transport(
        transport::TransportStream::UpstreamTls(Box::new(tls_stream)),
        lim,
    );

    let mut buf = BytesMut::zeroed(16);
    let res = timeout(Duration::from_secs(2), client.read_frame())
        .await
        .unwrap();
    buf.clear();
    match res {
        Err(error::ProxyError::Io(err)) => assert_eq!(err.kind(), ErrorKind::ConnectionReset),
        other => panic!("expected ConnectionReset over TLS, got {other:?}"),
    }

    server_task.await.unwrap();
}

#[tokio::test]
async fn control_pg_connect_with_tls_works_against_mock_tls_server() {
    let (up, task) = spawn_mock_tls_pg(true, false).await;
    let endpoint = config::UpstreamEndpoint::parse(&format!(
        "postgres://postgres@127.0.0.1:{}/postgres",
        up.port()
    ))
    .unwrap();
    let upstream_tls = tls::UpstreamTls::verify_full_pem_bytes("localhost", CA_PEM).unwrap();

    let control = pg_control::ControlPg::connect_with_tls(&endpoint, &upstream_tls)
        .await
        .unwrap();
    assert!(!control.client().is_closed());
    drop(control);
    task.await.unwrap();
}

// Verify broker can be constructed with TLS policy without panicking.
#[test]
fn proxy_config_defaults_to_plaintext_tls_policy() {
    let up =
        config::UpstreamEndpoint::parse("postgres://postgres@127.0.0.1:5432/postgres").unwrap();
    let cfg = config::ProxyConfig::new("127.0.0.1:0".parse().unwrap(), up);
    assert_eq!(cfg.tls, tls::TlsPolicy::default());
    let _ = broker::BrokerConfig::new(cfg, ids::Seed(0), policy::ExplorationMode::Pct);
}
