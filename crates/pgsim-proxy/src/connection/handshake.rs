//! Startup handshake, SSL/GSS negotiation decline, out-of-band `CancelRequest` forwarding,
//! unmanaged bidirectional pass-through, and authenticated `Session` establishment.

use std::net::SocketAddr;

use pgsim_core::ids;
use pgwire_core::{backend, error as wire_error, frame, frontend, handshake, session};
use tokio::{io::copy_bidirectional, net::TcpStream};

use super as connection;
use crate::{config, error, transport};

/// Split client/backend socket halves and established protocol session returned after auth.
pub(super) struct AuthenticatedConnection {
    pub(super) worker: ids::WorkerId,
    pub(super) sockets: connection::ProxySockets,
    pub(super) session: session::Session,
}

/// Terminal outcome of [`HandshakeHandler::run`].
pub(super) enum HandshakeOutcome {
    /// Connection closed or finished auth without entering steady state.
    Done,
    /// Managed worker connection authenticated and ready for scheduled proxying.
    Authenticated(Box<AuthenticatedConnection>),
}

/// Performs startup negotiation and dispatches cancel requests, pass-throughs, or managed auth.
pub(super) struct HandshakeHandler {
    config: config::ProxyConfig,
    upstream_addr: SocketAddr,
}

impl HandshakeHandler {
    pub(super) const fn new(config: config::ProxyConfig, upstream_addr: SocketAddr) -> Self {
        Self {
            config,
            upstream_addr,
        }
    }

    pub(super) async fn run(
        self,
        client_tcp: TcpStream,
    ) -> Result<HandshakeOutcome, error::ProxyError> {
        let mut client = transport::FramedStream::new(client_tcp, self.config.frame_limits);

        let Some((startup_packet, authenticating)) = self.negotiate_startup(&mut client).await?
        else {
            return Ok(HandshakeOutcome::Done);
        };

        let worker_id = authenticating
            .application_name()
            .and_then(ids::WorkerId::parse_application_name);

        let Some(worker) = worker_id else {
            self.run_passthrough(client, &startup_packet).await?;
            return Ok(HandshakeOutcome::Done);
        };

        self.authenticate(worker, client, &startup_packet, authenticating)
            .await
    }

    async fn negotiate_startup(
        &self,
        client: &mut transport::FramedStream,
    ) -> Result<Option<(frame::StartupPacket, handshake::Authenticating)>, error::ProxyError> {
        let mut hs = handshake::Handshake::new(self.config.frame_limits);

        loop {
            let Some(packet) = client.read_startup().await? else {
                return Ok(None);
            };

            match hs.step(&packet)? {
                handshake::HandshakeStep::OutOfBandCancel(_cancel) => {
                    self.forward_cancel_request(&packet).await?;
                    return Ok(None);
                }
                handshake::HandshakeStep::DeclineNegotiation { next, .. } => {
                    client.write_ssl_decline().await?;
                    hs = next;
                }
                handshake::HandshakeStep::Authenticate(auth) => {
                    return Ok(Some((packet, auth)));
                }
                _ => {
                    return Err(error::ProxyError::Wire(
                        wire_error::WireError::InvalidProtocolState {
                            phase: "Handshake",
                            event: "StartupPacket",
                        },
                    ));
                }
            }
        }
    }

    async fn forward_cancel_request(
        &self,
        packet: &frame::StartupPacket,
    ) -> Result<(), error::ProxyError> {
        let mut backend = transport::FramedStream::new(
            TcpStream::connect(self.upstream_addr).await?,
            self.config.frame_limits,
        );

        backend.write_bytes(packet.as_wire_bytes()).await?;

        Ok(())
    }

    async fn run_passthrough(
        &self,
        client: transport::FramedStream,
        startup_packet: &frame::StartupPacket,
    ) -> Result<(), error::ProxyError> {
        let mut backend_tcp = TcpStream::connect(self.upstream_addr).await?;
        let _ = backend_tcp.set_nodelay(true);

        let (mut client_tcp, leftover) = client.into_parts();
        tokio::io::AsyncWriteExt::write_all(&mut backend_tcp, startup_packet.as_wire_bytes())
            .await?;

        if !leftover.is_empty() {
            tokio::io::AsyncWriteExt::write_all(&mut backend_tcp, &leftover).await?;
        }

        tokio::io::AsyncWriteExt::flush(&mut backend_tcp).await?;
        let _ = copy_bidirectional(&mut client_tcp, &mut backend_tcp).await?;

        Ok(())
    }

    async fn authenticate(
        &self,
        worker: ids::WorkerId,
        client: transport::FramedStream,
        startup_packet: &frame::StartupPacket,
        mut authenticating: handshake::Authenticating,
    ) -> Result<HandshakeOutcome, error::ProxyError> {
        let mut backend = transport::FramedStream::new(
            TcpStream::connect(self.upstream_addr).await?,
            self.config.frame_limits,
        );

        backend.write_bytes(startup_packet.as_wire_bytes()).await?;

        let mut client_halves = connection::FramedHalves::from_stream(client);
        let mut backend_halves = connection::FramedHalves::from_stream(backend);

        let active_session = loop {
            tokio::select! {
                be = backend_halves.reader.read_frame() => {
                    let Some(frame) = be? else {
                        return Ok(HandshakeOutcome::Done);
                    };

                    let version = authenticating.protocol_version();
                    let view = backend::BackendView::decode(&frame, version)?;
                    let step = authenticating.on_backend(&view)?;
                    client_halves.writer.write_frame(&frame).await?;

                    match step {
                        handshake::AuthStep::Continue(next) => authenticating = next,
                        handshake::AuthStep::Ready(session) => break session,
                        handshake::AuthStep::Failed { .. } => return Ok(HandshakeOutcome::Done),
                        _ => {
                            return Err(error::ProxyError::Wire(
                                wire_error::WireError::InvalidProtocolState {
                                    phase: "Authenticating",
                                    event: "BackendMessage",
                                },
                            ));
                        }
                    }
                }
                fe = client_halves.reader.read_frame() => {
                    let Some(frame) = fe? else {
                        return Ok(HandshakeOutcome::Done);
                    };

                    let view = frontend::FrontendView::decode(&frame)?;
                    let step = authenticating.on_frontend(&view)?;
                    backend_halves.writer.write_frame(&frame).await?;

                    match step {
                        handshake::AuthFrontendStep::Continue(next) => authenticating = next,
                        handshake::AuthFrontendStep::Terminated => {
                            return Ok(HandshakeOutcome::Done);
                        }
                        _ => {
                            return Err(error::ProxyError::Wire(
                                wire_error::WireError::InvalidProtocolState {
                                    phase: "Authenticating",
                                    event: "FrontendMessage",
                                },
                            ));
                        }
                    }
                }
            }
        };

        Ok(HandshakeOutcome::Authenticated(Box::new(
            AuthenticatedConnection {
                worker,
                sockets: connection::ProxySockets {
                    client: client_halves,
                    backend: backend_halves,
                },
                session: active_session,
            },
        )))
    }
}
