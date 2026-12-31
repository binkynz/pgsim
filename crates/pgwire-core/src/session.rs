//! Active post-authentication session typestate tracker.
//!
//! Guarantees:
//! - [`Session::tx_status`] changes **only** on backend [`backend::BackendView::ReadyForQuery`]
//!   while active; terminal transitions (`Terminate` or `CopyBothResponse`) discard exchange state
//!   and reset [`Session::tx_status`] to [`backend::TransactionStatus::Idle`].
//! - Async backend messages (`NotificationResponse`, `NoticeResponse`, `ParameterStatus`) never
//!   mutate [`Session::exchange`] or [`Session::tx_status`].
//! - [`Session::pending_ready_for_queries`], [`Pipeline::depth`], and
//!   [`Pipeline::in_flight_syncs`] never exceed [`limits::FrameLimits::max_pipeline_depth`].
//! - `NegotiateProtocolVersion`, `Authentication`, and `BackendKeyData` are rejected in
//!   [`Session`].
//! - `CopyBothResponse` and `Terminate` transition [`Session`] to a terminal phase; subsequent
//!   calls to [`Session::on_frontend`] or [`Session::on_backend`] return
//!   [`error::WireError::InvalidProtocolState`].

use std::{collections::VecDeque, num::NonZeroUsize};

use bytes::BytesMut;

use crate::{
    backend, cancel, command_tag, error, frame, frontend, handshake, limits, sqlstate, version,
};

/// Immutable post-authentication session metadata captured during handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInfo {
    limits: limits::FrameLimits,
    version: version::ProtocolVersion,
    backend_key: Option<cancel::BackendKey>,
    application_name: Option<String>,
    channel_binding: handshake::ChannelBindingNotice,
}

impl SessionInfo {
    pub(crate) fn new(
        limits: limits::FrameLimits,
        version: version::ProtocolVersion,
        backend_key: Option<cancel::BackendKey>,
        application_name: Option<String>,
        channel_binding: handshake::ChannelBindingNotice,
    ) -> Self {
        Self {
            limits,
            version,
            backend_key,
            application_name,
            channel_binding,
        }
    }

    /// Returns the configured [`limits::FrameLimits`].
    #[must_use]
    pub const fn limits(&self) -> limits::FrameLimits {
        self.limits
    }

    /// Returns the negotiated [`version::ProtocolVersion`].
    #[must_use]
    pub const fn version(&self) -> version::ProtocolVersion {
        self.version
    }

    /// Returns the backend key reported during authentication, if any.
    #[must_use]
    pub const fn backend_key(&self) -> Option<&cancel::BackendKey> {
        self.backend_key.as_ref()
    }

    /// Returns the client's `application_name` startup parameter, if present.
    #[must_use]
    pub fn application_name(&self) -> Option<&str> {
        self.application_name.as_deref()
    }

    /// Returns whether the server advertised `SCRAM-SHA-256-PLUS` during auth.
    #[must_use]
    pub const fn channel_binding(&self) -> handshake::ChannelBindingNotice {
        self.channel_binding
    }
}

/// Active sub-state of a simple query (`'Q'`) exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SimpleState {
    /// Executing the simple query.
    Running,
    /// Streaming `COPY FROM STDIN` data from client to server.
    CopyIn,
    /// Streaming `COPY TO STDOUT` data from server to client.
    CopyOut,
}

/// Active sub-state of an extended-query pipeline exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PipelineState {
    /// Extended-query messages are buffered or executing.
    Active,
    /// Backend paused portal execution via `PortalSuspended` (`'s'`).
    PortalSuspended,
    /// Streaming `COPY FROM STDIN` data from client to server inside a pipeline.
    CopyIn,
    /// Backend reported `ErrorResponse` during extended `COPY FROM STDIN`; client `Sync` or
    /// `CopyDone`/`CopyFail` may recover.
    CopyInAborted,
    /// Streaming `COPY TO STDOUT` data from server to client inside a pipeline.
    CopyOut,
}

/// Tracked extended-query pipeline counters and sub-state.
///
/// Both `depth` and `in_flight_syncs` are bounded by [`limits::FrameLimits::max_pipeline_depth`].
/// Because `depth` resets only on `Sync`, chunked-fetch loops exceeding `max_pipeline_depth`
/// messages must send `Sync` periodically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Pipeline {
    depth: usize,
    in_flight_syncs: usize,
    state: PipelineState,
}

impl Pipeline {
    /// Returns the count of extended-query messages received since the last `Sync`.
    #[must_use]
    pub const fn depth(&self) -> usize {
        self.depth
    }

    /// Returns the count of frontend `Sync` messages awaiting backend `ReadyForQuery`.
    #[must_use]
    pub const fn in_flight_syncs(&self) -> usize {
        self.in_flight_syncs
    }

    /// Returns the active [`PipelineState`].
    #[must_use]
    pub const fn state(&self) -> PipelineState {
        self.state
    }
}

/// Active protocol exchange state inside [`Session`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Exchange {
    /// Ready for the next simple query or extended-query pipeline.
    Idle,
    /// Executing a simple query (`'Q'`).
    Simple(SimpleState),
    /// One or more extended-query messages are buffered or in flight.
    Extended(Pipeline),
}

impl Exchange {
    const fn phase(self) -> error::ProtocolPhase {
        match self {
            Self::Idle => error::ProtocolPhase::Idle,
            Self::Simple(SimpleState::Running) => error::ProtocolPhase::SimpleQuery,
            Self::Simple(SimpleState::CopyIn) => error::ProtocolPhase::SimpleCopyIn,
            Self::Simple(SimpleState::CopyOut) => error::ProtocolPhase::SimpleCopyOut,
            Self::Extended(p) => match p.state {
                PipelineState::Active => error::ProtocolPhase::ExtendedPipeline,
                PipelineState::PortalSuspended => error::ProtocolPhase::PortalSuspended,
                PipelineState::CopyIn => error::ProtocolPhase::ExtendedCopyIn,
                PipelineState::CopyInAborted => error::ProtocolPhase::ExtendedCopyInAborted,
                PipelineState::CopyOut => error::ProtocolPhase::ExtendedCopyOut,
            },
        }
    }
}

/// Whether a `ReadyForQuery` completed all in-flight work on the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum UnitCompletion {
    /// Additional pipelined simple queries, syncs, or unsynced extended messages remain in flight.
    InProgress,
    /// The session returned to [`Exchange::Idle`].
    Completed,
}

/// Whether a frontend extended-query message closed a pipeline sync boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SyncBoundary {
    /// Non-`Sync` extended-query message.
    NotSynced,
    /// `Sync` message resetting [`Pipeline::depth`] and incrementing [`Pipeline::in_flight_syncs`].
    Synced,
}

/// Pure wire-protocol classification of an extended-query frontend message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExtendedOp {
    /// `Parse` (`'P'`).
    Parse,
    /// `Bind` (`'B'`).
    Bind,
    /// `Describe` (`'D'`).
    Describe,
    /// `Execute` (`'E'`).
    Execute,
    /// `Close` (`'C'`).
    Close,
    /// `Flush` (`'H'`).
    Flush,
    /// `Sync` (`'S'`).
    Sync,
}

/// Outcome of advancing [`Session`] with a frontend or backend message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SessionTransition<E> {
    /// Session remains active with the emitted event.
    Continue(E),
    /// Backend entered streaming replication `COPY BOTH`; proxy must bypass scheduling.
    BypassCopyBoth,
    /// Client sent `Terminate` (`'X'`).
    Terminated,
}

/// Event emitted by [`Session::on_frontend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FrontendEvent {
    /// Simple `Query` (`'Q'`) started.
    SimpleQuery,
    /// Extended-query message processed.
    Extended {
        /// Protocol operation classification.
        op: ExtendedOp,
        /// Whether the message was a `Sync` boundary.
        synced: SyncBoundary,
    },
    /// `CopyData` forwarded during `COPY FROM STDIN`.
    CopyData,
    /// `CopyDone` or `CopyFail` ended `COPY FROM STDIN`.
    CopyEnded,
    /// Unparsed/other frontend frame passed through.
    PassThrough,
}

/// Event emitted by [`Session::on_backend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BackendEvent {
    /// Asynchronous message (`NotificationResponse`, `NoticeResponse`, `ParameterStatus`).
    Async,
    /// `CommandComplete` (`'C'`).
    CommandComplete {
        /// Classified command kind.
        kind: command_tag::CommandKind,
        /// Server-authoritative transaction status prior to the following `ReadyForQuery`.
        tx_status_before: backend::TransactionStatus,
    },
    /// `ReadyForQuery` (`'Z'`) — the sole mutator of [`Session::tx_status`].
    ReadyForQuery {
        /// New server-authoritative transaction status.
        status: backend::TransactionStatus,
        /// Whether all in-flight work completed.
        unit: UnitCompletion,
    },
    /// `EmptyQueryResponse` (`'I'`).
    EmptyQueryResponse,
    /// `ParseComplete` (`'1'`).
    ParseComplete,
    /// `BindComplete` (`'2'`).
    BindComplete,
    /// `CloseComplete` (`'3'`).
    CloseComplete,
    /// `PortalSuspended` (`'s'`).
    PortalSuspended,
    /// `CopyInResponse` (`'G'`) started `COPY FROM STDIN`.
    CopyInStarted,
    /// `CopyOutResponse` (`'H'`) started `COPY TO STDOUT`.
    CopyOutStarted,
    /// `ErrorResponse` (`'E'`).
    Error {
        /// Validated SQLSTATE code if present and well-formed.
        sqlstate: Option<sqlstate::SqlState>,
    },
    /// Any other valid in-progress backend message.
    Progress,
}

/// Queued exchange awaiting a backend `ReadyForQuery` (`'Z'`), owning its live sub-state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueuedExchange {
    Simple(SimpleState),
    Extended(PipelineState),
}

/// Trailing extended-query messages received without a terminating `Sync`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnsyncedExtended {
    Empty,
    Pending {
        depth: NonZeroUsize,
        /// Sub-state used when `queued` is empty; once a `Sync` is queued, the front
        /// [`QueuedExchange::Extended`] entry owns the active head sub-state.
        state: PipelineState,
    },
}

impl UnsyncedExtended {
    const fn depth(self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Pending { depth, .. } => depth.get(),
        }
    }

    const fn is_empty(self) -> bool {
        matches!(self, Self::Empty)
    }
}

/// Live post-authentication exchange state cleared on terminal transitions.
///
/// The active exchange head is derived directly from `queued.front()`, falling back to
/// `unsynced` when the queue is empty so queue contents and sub-state cannot disagree.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ActiveExchange {
    tx_status: backend::TransactionStatus,
    queued: VecDeque<QueuedExchange>,
    unsynced: UnsyncedExtended,
}

/// Post-authentication lifecycle state of a [`Session`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum SessionState {
    Active(ActiveExchange),
    BypassCopyBoth,
    Terminated,
}

/// Post-authentication session tracking server-authoritative transaction status and exchange state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    info: SessionInfo,
    state: SessionState,
}

impl Session {
    pub(crate) fn from_auth(info: SessionInfo, tx_status: backend::TransactionStatus) -> Self {
        Self {
            info,
            state: SessionState::Active(ActiveExchange {
                tx_status,
                queued: VecDeque::new(),
                unsynced: UnsyncedExtended::Empty,
            }),
        }
    }

    /// Returns immutable post-authentication session metadata.
    #[must_use]
    pub const fn info(&self) -> &SessionInfo {
        &self.info
    }

    /// Returns the server-authoritative [`backend::TransactionStatus`].
    ///
    /// Returns [`backend::TransactionStatus::Idle`] after a terminal transition (`Terminate` or
    /// `CopyBothResponse`) because terminal states discard active exchange state.
    #[must_use]
    pub const fn tx_status(&self) -> backend::TransactionStatus {
        match &self.state {
            SessionState::Active(active) => active.tx_status,
            SessionState::BypassCopyBoth | SessionState::Terminated => {
                backend::TransactionStatus::Idle
            }
        }
    }

    /// Returns the number of queued exchanges awaiting a backend `ReadyForQuery`.
    #[must_use]
    pub fn pending_ready_for_queries(&self) -> usize {
        match &self.state {
            SessionState::Active(active) => active.queued.len(),
            SessionState::BypassCopyBoth | SessionState::Terminated => 0,
        }
    }

    /// Returns the number of unsynced extended-query messages received since the last `Sync`.
    #[must_use]
    pub const fn unsynced_depth(&self) -> usize {
        match &self.state {
            SessionState::Active(active) => active.unsynced.depth(),
            SessionState::BypassCopyBoth | SessionState::Terminated => 0,
        }
    }

    /// Returns the current [`Exchange`] state.
    ///
    /// After a terminal transition (`Terminate` or `CopyBothResponse`), active exchange state is
    /// discarded, subsequent calls to [`Self::on_frontend`] and [`Self::on_backend`] fail with
    /// [`error::WireError::InvalidProtocolState`], and this method returns [`Exchange::Idle`].
    #[must_use]
    pub fn exchange(&self) -> Exchange {
        match &self.state {
            SessionState::Active(active) => active.exchange(),
            SessionState::BypassCopyBoth | SessionState::Terminated => Exchange::Idle,
        }
    }

    /// Decodes one tagged PostgreSQL v3 frame from `src` under the session's frame limits.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if the frame header violates bounds.
    pub fn decode_frame(
        &self,
        src: &mut BytesMut,
    ) -> Result<Option<frame::RawFrame>, error::WireError> {
        frame::RawFrame::decode(src, self.info.limits)
    }

    /// Advances session state for a decoded frontend message.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::PipelineTooDeep`] if a simple query, extended-query message, or
    /// `Sync` would exceed [`limits::MaxPipelineDepth`], or
    /// [`error::WireError::InvalidProtocolState`] if the session is already terminated/bypassed or
    /// the message is invalid in the current [`Exchange`].
    pub fn on_frontend(
        &mut self,
        msg: &frontend::FrontendView<'_>,
    ) -> Result<SessionTransition<FrontendEvent>, error::WireError> {
        let max_depth = self.info.limits.max_pipeline_depth.get();
        let active = self.ensure_active_mut(error::ProtocolEvent::from_frontend(msg))?;

        if matches!(msg, frontend::FrontendView::Terminate) {
            self.state = SessionState::Terminated;
            return Ok(SessionTransition::Terminated);
        }

        let event = active.on_frontend(msg, max_depth)?;

        Ok(SessionTransition::Continue(event))
    }

    /// Advances session state for a decoded backend message.
    ///
    /// Asynchronous messages (`NotificationResponse`, `NoticeResponse`, `ParameterStatus`) never
    /// alter [`Self::exchange`] or [`Self::tx_status`]. While active, only `ReadyForQuery` mutates
    /// [`Self::tx_status`]; terminal `CopyBothResponse` resets [`Self::tx_status`] to
    /// [`backend::TransactionStatus::Idle`]. `NegotiateProtocolVersion`, `Authentication`, and
    /// `BackendKeyData` are rejected after authentication.
    ///
    /// During `Extended(CopyIn)`, `ErrorResponse` transitions to `CopyInAborted` so concurrent
    /// in-flight `CopyData`/`CopyDone`/`CopyFail` frames remain valid, while also permitting a
    /// client `Sync` to recover per the PostgreSQL COPY error-recovery protocol.
    ///
    /// During `CopyOut`, PostgreSQL sends `ErrorResponse` without `CopyDone` on mid-COPY errors,
    /// so `ErrorResponse` transitions `CopyOut` back to running (permitting `Sync` in extended
    /// mode or `ReadyForQuery` in simple mode).
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidProtocolState`] if the session is already
    /// terminated/bypassed or a restricted message arrives outside a valid [`Exchange`] state.
    pub fn on_backend(
        &mut self,
        msg: &backend::BackendView<'_>,
    ) -> Result<SessionTransition<BackendEvent>, error::WireError> {
        let active = self.ensure_active_mut(error::ProtocolEvent::from_backend(msg))?;
        let Some(event) = active.on_backend(msg)? else {
            self.state = SessionState::BypassCopyBoth;
            return Ok(SessionTransition::BypassCopyBoth);
        };

        Ok(SessionTransition::Continue(event))
    }

    const fn ensure_active_mut(
        &mut self,
        event: error::ProtocolEvent,
    ) -> Result<&mut ActiveExchange, error::WireError> {
        match &mut self.state {
            SessionState::Active(active) => Ok(active),
            SessionState::BypassCopyBoth => Err(error::WireError::InvalidProtocolState {
                phase: error::ProtocolPhase::BypassCopyBoth,
                event,
            }),
            SessionState::Terminated => Err(error::WireError::InvalidProtocolState {
                phase: error::ProtocolPhase::Terminated,
                event,
            }),
        }
    }
}

impl ActiveExchange {
    fn head_phase(&self) -> error::ProtocolPhase {
        self.exchange().phase()
    }

    fn exchange(&self) -> Exchange {
        match self.queued.front().copied() {
            Some(QueuedExchange::Simple(state)) => Exchange::Simple(state),
            Some(QueuedExchange::Extended(state)) => Exchange::Extended(Pipeline {
                depth: self.unsynced.depth(),
                in_flight_syncs: self
                    .queued
                    .iter()
                    .filter(|kind| matches!(kind, QueuedExchange::Extended(_)))
                    .count(),
                state,
            }),
            None => match self.unsynced {
                UnsyncedExtended::Empty => Exchange::Idle,
                UnsyncedExtended::Pending { depth, state } => Exchange::Extended(Pipeline {
                    depth: depth.get(),
                    in_flight_syncs: 0,
                    state,
                }),
            },
        }
    }

    fn on_frontend(
        &mut self,
        msg: &frontend::FrontendView<'_>,
        max_depth: usize,
    ) -> Result<FrontendEvent, error::WireError> {
        let event = error::ProtocolEvent::from_frontend(msg);

        match msg {
            frontend::FrontendView::Password { .. } => {
                Err(error::WireError::InvalidProtocolState {
                    phase: self.head_phase(),
                    event: error::ProtocolEvent::Password,
                })
            }
            frontend::FrontendView::Query { .. } | frontend::FrontendView::FunctionCall { .. } => {
                self.on_simple_query(event, max_depth)
            }
            frontend::FrontendView::Parse { .. } => {
                self.on_extended_message(ExtendedOp::Parse, event, max_depth)
            }
            frontend::FrontendView::Bind { .. } => {
                self.on_extended_message(ExtendedOp::Bind, event, max_depth)
            }
            frontend::FrontendView::Describe { .. } => {
                self.on_extended_message(ExtendedOp::Describe, event, max_depth)
            }
            frontend::FrontendView::Execute { .. } => {
                self.on_extended_message(ExtendedOp::Execute, event, max_depth)
            }
            frontend::FrontendView::Close { .. } => {
                self.on_extended_message(ExtendedOp::Close, event, max_depth)
            }
            frontend::FrontendView::Flush => {
                self.on_extended_message(ExtendedOp::Flush, event, max_depth)
            }
            frontend::FrontendView::Sync => self.on_sync(max_depth),
            frontend::FrontendView::CopyData { .. } => self.on_frontend_copy_data(),
            frontend::FrontendView::CopyDone | frontend::FrontendView::CopyFail { .. } => {
                self.on_frontend_copy_end(event)
            }
            frontend::FrontendView::Other { .. } | frontend::FrontendView::Terminate => {
                Ok(FrontendEvent::PassThrough)
            }
        }
    }

    fn on_backend(
        &mut self,
        msg: &backend::BackendView<'_>,
    ) -> Result<Option<BackendEvent>, error::WireError> {
        let event = match msg {
            backend::BackendView::NotificationResponse { .. }
            | backend::BackendView::NoticeResponse(_)
            | backend::BackendView::ParameterStatus { .. } => BackendEvent::Async,
            backend::BackendView::NegotiateProtocolVersion { .. }
            | backend::BackendView::Authentication(_)
            | backend::BackendView::BackendKeyData(_) => {
                return Err(error::WireError::InvalidProtocolState {
                    phase: self.head_phase(),
                    event: error::ProtocolEvent::from_backend(msg),
                });
            }
            // The ONLY place tx_status is mutated.
            backend::BackendView::ReadyForQuery { status } => self.on_ready_for_query(*status)?,
            backend::BackendView::CommandComplete(tag) => BackendEvent::CommandComplete {
                kind: tag.kind(),
                tx_status_before: self.tx_status,
            },
            backend::BackendView::EmptyQueryResponse => BackendEvent::EmptyQueryResponse,
            backend::BackendView::ParseComplete => BackendEvent::ParseComplete,
            backend::BackendView::BindComplete => BackendEvent::BindComplete,
            backend::BackendView::CloseComplete => BackendEvent::CloseComplete,
            backend::BackendView::ErrorResponse(fields) => self.on_error_response(fields),
            backend::BackendView::PortalSuspended => self.on_portal_suspended()?,
            backend::BackendView::CopyInResponse(_)
            | backend::BackendView::CopyOutResponse(_)
            | backend::BackendView::CopyBothResponse(_)
            | backend::BackendView::CopyData { .. }
            | backend::BackendView::CopyDone => return self.on_backend_copy(msg),
            backend::BackendView::NoData
            | backend::BackendView::RowDescription { .. }
            | backend::BackendView::ParameterDescription { .. }
            | backend::BackendView::DataRow { .. }
            | backend::BackendView::Other { .. } => BackendEvent::Progress,
        };

        Ok(Some(event))
    }

    fn on_simple_query(
        &mut self,
        event: error::ProtocolEvent,
        max_depth: usize,
    ) -> Result<FrontendEvent, error::WireError> {
        let allowed = self.unsynced.is_empty()
            && matches!(
                self.queued.front(),
                None | Some(
                    QueuedExchange::Simple(SimpleState::Running)
                        | QueuedExchange::Extended(PipelineState::Active)
                )
            );

        if !allowed {
            return Err(error::WireError::InvalidProtocolState {
                phase: self.head_phase(),
                event,
            });
        }

        if self.queued.len() >= max_depth {
            return Err(error::WireError::PipelineTooDeep {
                depth: self.queued.len().saturating_add(1),
                limit: max_depth,
            });
        }

        self.queued
            .push_back(QueuedExchange::Simple(SimpleState::Running));

        Ok(FrontendEvent::SimpleQuery)
    }

    fn on_extended_message(
        &mut self,
        op: ExtendedOp,
        event: error::ProtocolEvent,
        max_depth: usize,
    ) -> Result<FrontendEvent, error::WireError> {
        let current_depth = self.unsynced.depth();
        if current_depth >= max_depth {
            return Err(error::WireError::PipelineTooDeep {
                depth: current_depth.saturating_add(1),
                limit: max_depth,
            });
        }

        let Some(next_depth) = NonZeroUsize::new(current_depth.saturating_add(1)) else {
            return Err(error::WireError::LengthOverflow);
        };

        // Keep an in-flight Simple(Running) head intact while buffering trailing extended messages
        // behind it; once its ReadyForQuery arrives, the head transitions to Extended.
        match self.queued.front_mut() {
            Some(QueuedExchange::Simple(SimpleState::Running)) => {
                self.unsynced = UnsyncedExtended::Pending {
                    depth: next_depth,
                    state: PipelineState::Active,
                };
            }
            Some(QueuedExchange::Extended(
                state @ (PipelineState::Active | PipelineState::PortalSuspended),
            )) => {
                *state = PipelineState::Active;
                self.unsynced = UnsyncedExtended::Pending {
                    depth: next_depth,
                    state: PipelineState::Active,
                };
            }
            None if matches!(
                self.unsynced,
                UnsyncedExtended::Empty
                    | UnsyncedExtended::Pending {
                        state: PipelineState::Active | PipelineState::PortalSuspended,
                        ..
                    }
            ) =>
            {
                self.unsynced = UnsyncedExtended::Pending {
                    depth: next_depth,
                    state: PipelineState::Active,
                };
            }
            _ => {
                return Err(error::WireError::InvalidProtocolState {
                    phase: self.head_phase(),
                    event,
                });
            }
        }

        Ok(FrontendEvent::Extended {
            op,
            synced: SyncBoundary::NotSynced,
        })
    }

    fn on_sync(&mut self, max_depth: usize) -> Result<FrontendEvent, error::WireError> {
        let allowed = match self.queued.front().copied() {
            Some(QueuedExchange::Simple(SimpleState::Running)) => true,
            Some(QueuedExchange::Extended(
                PipelineState::Active
                | PipelineState::PortalSuspended
                | PipelineState::CopyInAborted,
            )) => true,
            None => matches!(
                self.unsynced,
                UnsyncedExtended::Empty
                    | UnsyncedExtended::Pending {
                        state: PipelineState::Active
                            | PipelineState::PortalSuspended
                            | PipelineState::CopyInAborted,
                        ..
                    }
            ),
            _ => false,
        };

        if !allowed {
            return Err(error::WireError::InvalidProtocolState {
                phase: self.head_phase(),
                event: error::ProtocolEvent::Sync,
            });
        }

        if self.queued.len() >= max_depth {
            return Err(error::WireError::PipelineTooDeep {
                depth: self.queued.len().saturating_add(1),
                limit: max_depth,
            });
        }

        if let Some(QueuedExchange::Extended(state)) = self.queued.front_mut() {
            *state = PipelineState::Active;
        }

        self.queued
            .push_back(QueuedExchange::Extended(PipelineState::Active));
        self.unsynced = UnsyncedExtended::Empty;

        Ok(FrontendEvent::Extended {
            op: ExtendedOp::Sync,
            synced: SyncBoundary::Synced,
        })
    }

    fn on_frontend_copy_data(&self) -> Result<FrontendEvent, error::WireError> {
        let allowed = match self.queued.front().copied() {
            Some(QueuedExchange::Simple(SimpleState::CopyIn)) => true,
            Some(QueuedExchange::Extended(
                PipelineState::CopyIn | PipelineState::CopyInAborted,
            )) => true,
            None => matches!(
                self.unsynced,
                UnsyncedExtended::Pending {
                    state: PipelineState::CopyIn | PipelineState::CopyInAborted,
                    ..
                }
            ),
            _ => false,
        };

        if allowed {
            return Ok(FrontendEvent::CopyData);
        }

        Err(error::WireError::InvalidProtocolState {
            phase: self.head_phase(),
            event: error::ProtocolEvent::CopyData,
        })
    }

    fn on_frontend_copy_end(
        &mut self,
        event: error::ProtocolEvent,
    ) -> Result<FrontendEvent, error::WireError> {
        match self.queued.front_mut() {
            Some(QueuedExchange::Simple(state @ SimpleState::CopyIn)) => {
                *state = SimpleState::Running;
            }
            Some(QueuedExchange::Extended(
                state @ (PipelineState::CopyIn | PipelineState::CopyInAborted),
            )) => {
                *state = PipelineState::Active;
            }
            None => match &mut self.unsynced {
                UnsyncedExtended::Pending {
                    state: state @ (PipelineState::CopyIn | PipelineState::CopyInAborted),
                    ..
                } => {
                    *state = PipelineState::Active;
                }
                _ => {
                    return Err(error::WireError::InvalidProtocolState {
                        phase: self.head_phase(),
                        event,
                    });
                }
            },
            _ => {
                return Err(error::WireError::InvalidProtocolState {
                    phase: self.head_phase(),
                    event,
                });
            }
        }

        Ok(FrontendEvent::CopyEnded)
    }

    fn on_ready_for_query(
        &mut self,
        status: backend::TransactionStatus,
    ) -> Result<BackendEvent, error::WireError> {
        if self.queued.pop_front().is_none() {
            return Err(error::WireError::InvalidProtocolState {
                phase: self.head_phase(),
                event: error::ProtocolEvent::ReadyForQuery,
            });
        }

        self.tx_status = status;
        let unit = if self.queued.is_empty() && self.unsynced.is_empty() {
            UnitCompletion::Completed
        } else {
            UnitCompletion::InProgress
        };

        Ok(BackendEvent::ReadyForQuery { status, unit })
    }

    fn on_error_response(&mut self, fields: &backend::ErrorFields<'_>) -> BackendEvent {
        match self.queued.front_mut() {
            Some(QueuedExchange::Extended(state @ PipelineState::CopyIn)) => {
                *state = PipelineState::CopyInAborted;
            }
            Some(QueuedExchange::Extended(state @ PipelineState::CopyOut)) => {
                *state = PipelineState::Active;
            }
            Some(QueuedExchange::Simple(state @ SimpleState::CopyOut)) => {
                *state = SimpleState::Running;
            }
            None => match &mut self.unsynced {
                UnsyncedExtended::Pending {
                    state: state @ PipelineState::CopyIn,
                    ..
                } => *state = PipelineState::CopyInAborted,
                UnsyncedExtended::Pending {
                    state: state @ PipelineState::CopyOut,
                    ..
                } => *state = PipelineState::Active,
                _ => {}
            },
            _ => {}
        }

        BackendEvent::Error {
            sqlstate: fields.sqlstate(),
        }
    }

    fn on_portal_suspended(&mut self) -> Result<BackendEvent, error::WireError> {
        match self.queued.front_mut() {
            Some(QueuedExchange::Extended(state @ PipelineState::Active)) => {
                *state = PipelineState::PortalSuspended;
                return Ok(BackendEvent::PortalSuspended);
            }
            None => {
                if let UnsyncedExtended::Pending {
                    state: state @ PipelineState::Active,
                    ..
                } = &mut self.unsynced
                {
                    *state = PipelineState::PortalSuspended;
                    return Ok(BackendEvent::PortalSuspended);
                }
            }
            _ => {}
        }

        Err(error::WireError::InvalidProtocolState {
            phase: self.head_phase(),
            event: error::ProtocolEvent::PortalSuspended,
        })
    }

    fn on_backend_copy(
        &mut self,
        msg: &backend::BackendView<'_>,
    ) -> Result<Option<BackendEvent>, error::WireError> {
        match msg {
            backend::BackendView::CopyInResponse(_) => {
                self.enter_copy_state(
                    SimpleState::CopyIn,
                    PipelineState::CopyIn,
                    error::ProtocolEvent::CopyInResponse,
                )?;
                Ok(Some(BackendEvent::CopyInStarted))
            }
            backend::BackendView::CopyOutResponse(_) => {
                self.enter_copy_state(
                    SimpleState::CopyOut,
                    PipelineState::CopyOut,
                    error::ProtocolEvent::CopyOutResponse,
                )?;
                Ok(Some(BackendEvent::CopyOutStarted))
            }
            backend::BackendView::CopyBothResponse(_) => {
                let allowed = match self.queued.front().copied() {
                    Some(QueuedExchange::Simple(SimpleState::Running)) => true,
                    Some(QueuedExchange::Extended(PipelineState::Active)) => true,
                    None => matches!(
                        self.unsynced,
                        UnsyncedExtended::Pending {
                            state: PipelineState::Active,
                            ..
                        }
                    ),
                    _ => false,
                };

                if allowed {
                    return Ok(None);
                }

                Err(error::WireError::InvalidProtocolState {
                    phase: self.head_phase(),
                    event: error::ProtocolEvent::CopyBothResponse,
                })
            }
            backend::BackendView::CopyData { .. } => {
                let allowed = match self.queued.front().copied() {
                    Some(QueuedExchange::Simple(SimpleState::CopyOut)) => true,
                    Some(QueuedExchange::Extended(PipelineState::CopyOut)) => true,
                    None => matches!(
                        self.unsynced,
                        UnsyncedExtended::Pending {
                            state: PipelineState::CopyOut,
                            ..
                        }
                    ),
                    _ => false,
                };

                if allowed {
                    return Ok(Some(BackendEvent::Progress));
                }

                Err(error::WireError::InvalidProtocolState {
                    phase: self.head_phase(),
                    event: error::ProtocolEvent::CopyData,
                })
            }
            backend::BackendView::CopyDone => {
                match self.queued.front_mut() {
                    Some(QueuedExchange::Simple(state @ SimpleState::CopyOut)) => {
                        *state = SimpleState::Running;
                    }
                    Some(QueuedExchange::Extended(state @ PipelineState::CopyOut)) => {
                        *state = PipelineState::Active;
                    }
                    None => match &mut self.unsynced {
                        UnsyncedExtended::Pending {
                            state: state @ PipelineState::CopyOut,
                            ..
                        } => *state = PipelineState::Active,
                        _ => {
                            return Err(error::WireError::InvalidProtocolState {
                                phase: self.head_phase(),
                                event: error::ProtocolEvent::CopyDone,
                            });
                        }
                    },
                    _ => {
                        return Err(error::WireError::InvalidProtocolState {
                            phase: self.head_phase(),
                            event: error::ProtocolEvent::CopyDone,
                        });
                    }
                }

                Ok(Some(BackendEvent::Progress))
            }
            _ => Err(error::WireError::InvalidProtocolState {
                phase: self.head_phase(),
                event: error::ProtocolEvent::from_backend(msg),
            }),
        }
    }

    fn enter_copy_state(
        &mut self,
        simple: SimpleState,
        extended: PipelineState,
        event: error::ProtocolEvent,
    ) -> Result<(), error::WireError> {
        match self.queued.front_mut() {
            Some(QueuedExchange::Simple(state @ SimpleState::Running)) => {
                *state = simple;
            }
            Some(QueuedExchange::Extended(state @ PipelineState::Active)) => {
                *state = extended;
            }
            None => match &mut self.unsynced {
                UnsyncedExtended::Pending {
                    state: state @ PipelineState::Active,
                    ..
                } => *state = extended,
                _ => {
                    return Err(error::WireError::InvalidProtocolState {
                        phase: self.head_phase(),
                        event,
                    });
                }
            },
            _ => {
                return Err(error::WireError::InvalidProtocolState {
                    phase: self.head_phase(),
                    event,
                });
            }
        }

        Ok(())
    }
}
