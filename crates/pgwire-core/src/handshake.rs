//! Typestate handshake and authentication phases preceding an active [`session::Session`].
//!
//! `NegotiateProtocolVersion` is accepted solely during [`Authenticating`] and rejected once
//! transitioned into [`session::Session`].

use bytes::BytesMut;

use crate::{backend, cancel, error, frame, frontend, limits, session, sqlstate, version};

/// Controls how [`Handshake`] responds to a client `SSLRequest` packet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SslPolicy {
    /// Reply with `b'N'` and remain in plaintext startup negotiation.
    #[default]
    Decline,
    /// Reply with `b'S'` and transition the caller to TLS termination with a post-upgrade
    /// [`Handshake`] that declines any subsequent `SSLRequest`.
    Accept,
}

/// Whether the server advertised `SCRAM-SHA-256-PLUS` during SASL negotiation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ChannelBindingNotice {
    /// `SCRAM-SHA-256-PLUS` was not advertised.
    None,
    /// `SCRAM-SHA-256-PLUS` was advertised (out of boundary for MITM proxy mode).
    ScramSha256Plus,
}

/// Initial connection state awaiting `StartupMessage`, `SSLRequest`, `GSSENCRequest`, or
/// `CancelRequest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handshake {
    limits: limits::FrameLimits,
    ssl_policy: SslPolicy,
}

impl Handshake {
    /// Creates a new [`Handshake`] enforcing `limits` with [`SslPolicy::Decline`].
    #[must_use]
    pub const fn new(limits: limits::FrameLimits) -> Self {
        Self::with_ssl_policy(limits, SslPolicy::Decline)
    }

    /// Creates a new [`Handshake`] enforcing `limits` and the given [`SslPolicy`].
    #[must_use]
    pub const fn with_ssl_policy(limits: limits::FrameLimits, ssl_policy: SslPolicy) -> Self {
        Self { limits, ssl_policy }
    }

    /// Returns the configured [`limits::FrameLimits`].
    #[must_use]
    pub const fn limits(&self) -> limits::FrameLimits {
        self.limits
    }

    /// Returns the configured [`SslPolicy`].
    #[must_use]
    pub const fn ssl_policy(&self) -> SslPolicy {
        self.ssl_policy
    }

    /// Decodes one untagged startup packet from `src` under [`Self::limits`].
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if direct TLS is detected or startup framing is invalid.
    pub fn decode(
        &self,
        src: &mut BytesMut,
    ) -> Result<Option<frame::StartupPacket>, error::WireError> {
        frame::StartupPacket::decode(src, self.limits)
    }

    /// Advances the handshake state machine for a decoded [`frame::StartupPacket`].
    ///
    /// When [`Self::ssl_policy`] is [`SslPolicy::Accept`], the first `SSLRequest` returns
    /// [`HandshakeStep::UpgradeTls`] carrying a post-upgrade [`Handshake`] initialized with
    /// [`SslPolicy::Decline`] so repeated `SSLRequest` frames cannot loop.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if the startup packet cannot be processed.
    pub fn step(self, packet: &frame::StartupPacket) -> Result<HandshakeStep, error::WireError> {
        match packet.as_view() {
            frame::StartupView::CancelRequest(req) => Ok(HandshakeStep::OutOfBandCancel(req)),
            frame::StartupView::SslRequest => match self.ssl_policy {
                SslPolicy::Accept => Ok(HandshakeStep::UpgradeTls {
                    response: frame::SslResponse::Accept,
                    next: Self::new(self.limits),
                }),
                SslPolicy::Decline => Ok(HandshakeStep::DeclineNegotiation {
                    response: frame::SslResponse::Decline,
                    next: self,
                }),
            },
            frame::StartupView::GssEncRequest => Ok(HandshakeStep::DeclineNegotiation {
                response: frame::SslResponse::Decline,
                next: self,
            }),
            frame::StartupView::Startup {
                version, params, ..
            } => Ok(HandshakeStep::Authenticate(Authenticating {
                limits: self.limits,
                version,
                backend_key: None,
                application_name: params.application_name().map(str::to_owned),
                channel_binding: ChannelBindingNotice::None,
            })),
        }
    }
}

/// Outcome of stepping [`Handshake`] with an initial startup packet.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HandshakeStep {
    /// Out-of-band `CancelRequest` to forward immediately without entering the scheduler.
    OutOfBandCancel(cancel::CancelRequest),
    /// Reply with `response` (`b'N'`) and remain in [`Handshake`].
    DeclineNegotiation {
        /// Single-byte response to send back to the client.
        response: frame::SslResponse,
        /// Continuation handshake state.
        next: Handshake,
    },
    /// Reply with `response` (`b'S'`), upgrade the transport to TLS, and continue startup using
    /// `next` (which always declines any subsequent `SSLRequest`).
    UpgradeTls {
        /// Single-byte acceptance response (`b'S'`) to write before the TLS handshake.
        response: frame::SslResponse,
        /// Post-upgrade handshake state configured with [`SslPolicy::Decline`].
        next: Handshake,
    },
    /// Transitioned into authentication with the requested protocol version family.
    Authenticate(Authenticating),
}

/// Authentication phase prior to the server's initial `ReadyForQuery` (`'Z'`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authenticating {
    limits: limits::FrameLimits,
    version: version::ProtocolVersion,
    backend_key: Option<cancel::BackendKey>,
    application_name: Option<String>,
    channel_binding: ChannelBindingNotice,
}

impl Authenticating {
    /// Decodes one tagged PostgreSQL v3 frame from `src` under [`Self::limits`].
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if the frame header violates bounds.
    pub fn decode_frame(
        &self,
        src: &mut BytesMut,
    ) -> Result<Option<frame::RawFrame>, error::WireError> {
        frame::RawFrame::decode(src, self.limits)
    }

    /// Returns the configured [`limits::FrameLimits`].
    #[must_use]
    pub const fn limits(&self) -> limits::FrameLimits {
        self.limits
    }

    /// Returns the active negotiated [`version::ProtocolVersion`].
    #[must_use]
    pub const fn protocol_version(&self) -> version::ProtocolVersion {
        self.version
    }

    /// Returns the backend key once reported by `BackendKeyData`.
    #[must_use]
    pub const fn backend_key(&self) -> Option<&cancel::BackendKey> {
        self.backend_key.as_ref()
    }

    /// Returns the client's `application_name` startup parameter, if present.
    #[must_use]
    pub fn application_name(&self) -> Option<&str> {
        self.application_name.as_deref()
    }

    /// Returns whether the server advertised `SCRAM-SHA-256-PLUS`.
    #[must_use]
    pub const fn channel_binding(&self) -> ChannelBindingNotice {
        self.channel_binding
    }

    /// Returns `true` when the server advertised `SCRAM-SHA-256-PLUS` and `msg` selects it in a
    /// `SASLInitialResponse`.
    #[must_use]
    pub fn selects_channel_binding(&self, msg: &frontend::FrontendView<'_>) -> bool {
        self.channel_binding == ChannelBindingNotice::ScramSha256Plus
            && msg.selects_scram_sha_256_plus()
    }

    /// Advances authentication state for a decoded frontend message.
    ///
    /// Only `Password` and `Terminate` are permitted during authentication.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidProtocolState`] for any other frontend message.
    pub fn on_frontend(
        self,
        msg: &frontend::FrontendView<'_>,
    ) -> Result<AuthFrontendStep, error::WireError> {
        match msg {
            frontend::FrontendView::Password { .. } => Ok(AuthFrontendStep::Continue(self)),
            frontend::FrontendView::Terminate => Ok(AuthFrontendStep::Terminated),
            _ => Err(error::WireError::InvalidProtocolState {
                phase: error::ProtocolPhase::Authenticating,
                event: error::ProtocolEvent::from_frontend(msg),
            }),
        }
    }

    /// Advances authentication state for a decoded backend message.
    ///
    /// `NegotiateProtocolVersion` is accepted solely in this state and updates
    /// [`Self::protocol_version`]. The first `ReadyForQuery` promotes this state into an active
    /// [`session::Session`].
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidProtocolState`] for post-auth messages.
    pub fn on_backend(
        mut self,
        msg: &backend::BackendView<'_>,
    ) -> Result<AuthStep, error::WireError> {
        match msg {
            backend::BackendView::NegotiateProtocolVersion {
                newest_minor_version,
                ..
            } => {
                self.version = self.version.negotiate(*newest_minor_version);

                Ok(AuthStep::Continue(self))
            }
            backend::BackendView::Authentication(auth) => {
                if let backend::Authentication::Sasl(mechs) = auth
                    && mechs.offers_scram_sha_256_plus()
                {
                    self.channel_binding = ChannelBindingNotice::ScramSha256Plus;
                }

                Ok(AuthStep::Continue(self))
            }
            backend::BackendView::BackendKeyData(key) => {
                self.backend_key = Some(key.clone());

                Ok(AuthStep::Continue(self))
            }
            backend::BackendView::ReadyForQuery { status } => {
                let info = session::SessionInfo::new(
                    self.limits,
                    self.version,
                    self.backend_key,
                    self.application_name,
                    self.channel_binding,
                );

                Ok(AuthStep::Ready(session::Session::from_auth(info, *status)))
            }
            backend::BackendView::ErrorResponse(fields) => Ok(AuthStep::Failed {
                sqlstate: fields.sqlstate(),
            }),
            backend::BackendView::NoticeResponse(_)
            | backend::BackendView::NotificationResponse { .. }
            | backend::BackendView::ParameterStatus { .. }
            | backend::BackendView::Other { .. } => Ok(AuthStep::Continue(self)),
            _ => Err(error::WireError::InvalidProtocolState {
                phase: error::ProtocolPhase::Authenticating,
                event: error::ProtocolEvent::from_backend(msg),
            }),
        }
    }
}

/// Outcome of handling a frontend message during [`Authenticating`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuthFrontendStep {
    /// Stay in authentication with the updated state.
    Continue(Authenticating),
    /// Client terminated the connection before authentication completed.
    Terminated,
}

/// Outcome of handling a backend message during [`Authenticating`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuthStep {
    /// Stay in authentication with the updated state.
    Continue(Authenticating),
    /// Authentication succeeded and the server sent its initial `ReadyForQuery`.
    Ready(session::Session),
    /// Authentication failed with `ErrorResponse`.
    Failed {
        /// Validated SQLSTATE code if present and well-formed.
        sqlstate: Option<sqlstate::SqlState>,
    },
}
