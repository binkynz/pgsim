//! Execution of server-authoritative SQLSTATE faults, `SO_LINGER(0)` TCP RSTs on ambiguous
//! commits, clean client disconnects, and shared commit-site / backend-frame dispatch helpers.

use std::collections::VecDeque;

use pgsim_core::fault;
use pgwire_core::{frame, frontend, wire};

use super::pipeline;
use crate::{broker, connection, error, transport};

/// Terminal or continuation result returned by [`inject_sqlstate_extended`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExtendedFaultOutcome {
    /// Injection finished (or stopped at `Flush`) and the connection loop may continue.
    Continue,
    /// Client reached EOF, sent `Terminate`, or shutdown was signaled before a boundary.
    Terminate,
    /// Backend closed cleanly while draining an internal barrier.
    BackendClosed,
    /// An earlier pipelined unit triggered an ambiguous-commit RST fault.
    AbortWithRst,
    /// An earlier pipelined unit triggered a disconnect fault.
    Disconnect,
    /// An earlier pipelined unit entered streaming replication `COPY BOTH`.
    BypassCopyBoth,
}

/// Action returned by [`apply_commit_site_action`] after evaluating a commit fault site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CommitResolution {
    /// Buffered frames were forwarded and the step (if any) was completed.
    Continue,
    /// Abort the client socket with `SO_LINGER(0)` TCP RST after server-authoritative commit.
    AbortWithRst,
    /// Disconnect client and terminate backend cleanly.
    Disconnect,
}

/// Which barrier [`drain_until_barrier`] awaits before returning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainBarrier {
    InternalSync,
    InjectedSwallow,
}

impl DrainBarrier {
    const fn is_satisfied(self, drain: pipeline::DrainSignal) -> bool {
        matches!(
            (self, drain),
            (
                Self::InternalSync,
                pipeline::DrainSignal::InternalSyncDrained
            ) | (
                Self::InjectedSwallow,
                pipeline::DrainSignal::InjectedSwallowed
            )
        )
    }
}

/// Backend frame outcome buffered while a prior commit boundary awaits broker evaluation.
pub(super) enum PendingBackendItem {
    Continue {
        frame: frame::RawFrame,
        emit: pipeline::FrameEmit,
        disposition: Option<pipeline::UnitDisposition>,
    },
    CommitSite(pipeline::CommitSiteEvent),
    BypassCopyBoth(frame::RawFrame),
    Disconnect,
}

/// Borrowed I/O and control state used during extended-query SQLSTATE fault injection.
pub(super) struct ExtendedFaultIo<'a> {
    pub(super) peer: connection::PeerIdentity,
    pub(super) control: &'a mut connection::SessionControl,
    pub(super) sockets: &'a mut connection::ProxySockets,
    pub(super) pipeline: &'a mut pipeline::ConnectionPipeline,
}

/// Boundary reached while draining an extended-query pipeline after a faulted `Execute`.
enum DrainOutcome {
    Sync(Vec<frame::RawFrame>),
    Flush(Vec<frame::RawFrame>),
    Stop,
    BackendClosed,
    AbortWithRst,
    Disconnect,
    BypassCopyBoth,
}

/// Injects a server-authoritative `DO $$ ... RAISE EXCEPTION ... $$` query on a simple query
/// boundary.
pub(super) async fn inject_sqlstate_simple(
    sql: &'static str,
    pipe: &mut pipeline::ConnectionPipeline,
    backend_writer: &mut transport::FramedWriter,
    wait_probe: pipeline::WaitProbe,
) -> Result<(), error::ProxyError> {
    let wire_sql = wire::WireStr::new(sql)?;
    let query = frontend::SimpleQuery::new(wire_sql);
    pipe.commit_injected_query(
        wire_sql,
        pipeline::StepOwnership::BrokerGranted,
        pipeline::RfqDisposition::Forward,
        wait_probe,
    )?;

    backend_writer.write_encode(&query).await
}

/// Injects a server-authoritative SQLSTATE inside an extended-query pipeline while preserving
/// already-sent and pipelined `Parse`/`Describe(Statement)`/`Close` frames.
pub(super) async fn inject_sqlstate_extended(
    sql: &'static str,
    io: &mut ExtendedFaultIo<'_>,
    wait_probe: pipeline::WaitProbe,
) -> Result<ExtendedFaultOutcome, error::ProxyError> {
    let (preserved, rfq_disposition) = match drain_to_pipeline_boundary(io).await? {
        DrainOutcome::Sync(frames) => (frames, pipeline::RfqDisposition::Forward),
        DrainOutcome::Flush(frames) => (frames, pipeline::RfqDisposition::Swallow),
        DrainOutcome::Stop => return Ok(ExtendedFaultOutcome::Terminate),
        DrainOutcome::BackendClosed => return Ok(ExtendedFaultOutcome::BackendClosed),
        DrainOutcome::AbortWithRst => return Ok(ExtendedFaultOutcome::AbortWithRst),
        DrainOutcome::Disconnect => return Ok(ExtendedFaultOutcome::Disconnect),
        DrainOutcome::BypassCopyBoth => return Ok(ExtendedFaultOutcome::BypassCopyBoth),
    };

    if let Some(early) = forward_preserved_frames(io, &preserved).await? {
        return Ok(early);
    }

    if let Some(early) = send_and_drain_internal_sync(io).await? {
        return Ok(early);
    }

    let wire_sql = wire::WireStr::new(sql)?;
    let query = frontend::SimpleQuery::new(wire_sql);
    io.pipeline.commit_injected_query(
        wire_sql,
        pipeline::StepOwnership::BrokerGranted,
        rfq_disposition,
        wait_probe,
    )?;
    io.sockets.backend.writer.write_encode(&query).await?;

    if matches!(rfq_disposition, pipeline::RfqDisposition::Swallow)
        && let Some(early) = drain_until_barrier(io, DrainBarrier::InjectedSwallow).await?
    {
        return Ok(early);
    }

    Ok(ExtendedFaultOutcome::Continue)
}

/// Emits a `SO_LINGER(0)` TCP RST on the client socket after server-authoritative
/// `CommandComplete`.
pub(super) fn emit_ambiguous_commit_rst(
    client: connection::FramedHalves,
) -> Result<(), error::ProxyError> {
    client.abort_with_rst()
}

/// Drops both client socket halves to simulate a disconnect fault.
pub(super) fn emit_disconnect(client: connection::FramedHalves) {
    drop(client);
}

/// Emits frames produced by [`pipeline::ConnectionPipeline::on_backend`] onto `client_writer`.
pub(super) async fn emit_frames(
    client_writer: &mut transport::FramedWriter,
    emit: pipeline::FrameEmit,
    current: &frame::RawFrame,
) -> Result<(), error::ProxyError> {
    match emit {
        pipeline::FrameEmit::None => Ok(()),
        pipeline::FrameEmit::Current => client_writer.write_frame(current).await,
        pipeline::FrameEmit::FlushThenCurrent(frames) => {
            for pending in frames {
                client_writer.write_frame(&pending).await?;
            }
            client_writer.write_frame(current).await
        }
        pipeline::FrameEmit::FlushOnly(frames) => {
            for pending in frames {
                client_writer.write_frame(&pending).await?;
            }
            Ok(())
        }
    }
}

/// Emits `emit` onto `client_writer` after reporting `disposition` to the broker.
///
/// Reporting completion before forwarding `ReadyForQuery` prevents a client that immediately
/// closes its socket on an injected SQLSTATE from racing ahead of step metadata recording and
/// `pg_locks` capture.
pub(super) async fn apply_backend_continue(
    peer: Option<connection::PeerIdentity>,
    broker: &broker::BrokerHandle,
    client_writer: &mut transport::FramedWriter,
    current: &frame::RawFrame,
    emit: pipeline::FrameEmit,
    disposition: Option<pipeline::UnitDisposition>,
) -> Result<(), error::ProxyError> {
    match disposition {
        Some(pipeline::UnitDisposition::BrokerGranted(completion)) => {
            if let Some(peer) = peer
                && let Err(err) = broker
                    .complete_step(peer.conn, peer.worker, completion)
                    .await
                && !(broker.is_stopping() && matches!(err, error::ProxyError::BrokerClosed))
            {
                return Err(err);
            }
        }
        Some(pipeline::UnitDisposition::Ungranted(signals)) => {
            broker.record_wire_signals(signals).await;
        }
        None => {}
    }

    emit_frames(client_writer, emit, current).await
}

/// Applies the broker's fault decision for a [`pipeline::CommitSiteEvent`].
pub(super) async fn apply_commit_site_action(
    peer: Option<connection::PeerIdentity>,
    broker: &broker::BrokerHandle,
    client_writer: &mut transport::FramedWriter,
    pipeline: &mut pipeline::ConnectionPipeline,
    event: pipeline::CommitSiteEvent,
    action: fault::FaultAction,
) -> Result<CommitResolution, error::ProxyError> {
    let (_site, pass_through_frames, disposition) = event.into_parts();

    match action {
        fault::FaultAction::PassThrough => {
            match disposition {
                pipeline::UnitDisposition::BrokerGranted(completion) => {
                    if let Some(peer) = peer
                        && let Err(err) = broker
                            .complete_step(peer.conn, peer.worker, completion)
                            .await
                        && !(broker.is_stopping() && matches!(err, error::ProxyError::BrokerClosed))
                    {
                        return Err(err);
                    }
                }
                pipeline::UnitDisposition::Ungranted(signals) if !signals.is_empty() => {
                    broker.record_wire_signals(signals).await;
                }
                pipeline::UnitDisposition::Ungranted(_) => {}
            }

            for pending in pass_through_frames {
                client_writer.write_frame(&pending).await?;
            }

            Ok(CommitResolution::Continue)
        }
        fault::FaultAction::RstAfterCommandComplete => {
            record_aborted_disposition(broker, disposition).await;
            pipeline.clear_units();
            Ok(CommitResolution::AbortWithRst)
        }
        fault::FaultAction::DisconnectAndTerminate => {
            record_aborted_disposition(broker, disposition).await;
            pipeline.clear_units();
            Ok(CommitResolution::Disconnect)
        }
        fault::FaultAction::InjectSqlState(_) => Err(error::ProxyError::UnexpectedFaultAction {
            site: "commit_boundary",
            action: "InjectSqlState".to_owned(),
        }),
        other => Err(error::ProxyError::UnexpectedFaultAction {
            site: "commit_boundary",
            action: format!("{other:?}"),
        }),
    }
}

async fn record_aborted_disposition(
    broker: &broker::BrokerHandle,
    disposition: pipeline::UnitDisposition,
) {
    let signals = match disposition {
        pipeline::UnitDisposition::BrokerGranted(completion) => completion.wire_signals,
        pipeline::UnitDisposition::Ungranted(signals) => signals,
    };

    if !signals.is_empty() {
        broker.record_wire_signals(signals).await;
    }
}

/// Records wire signals from buffered backend items that will not be forwarded on exit or abort.
pub(super) async fn record_pending_wire_signals(
    broker: &broker::BrokerHandle,
    pending: &mut VecDeque<PendingBackendItem>,
) {
    while let Some(item) = pending.pop_front() {
        match item {
            PendingBackendItem::Continue {
                disposition: Some(disp),
                ..
            } => {
                record_aborted_disposition(broker, disp).await;
            }
            PendingBackendItem::CommitSite(event) => {
                let (_site, _frames, disp) = event.into_parts();
                record_aborted_disposition(broker, disp).await;
            }
            PendingBackendItem::Continue {
                disposition: None, ..
            }
            | PendingBackendItem::BypassCopyBoth(_)
            | PendingBackendItem::Disconnect => {}
        }
    }
}

/// Single-step result of popping and processing the head item of a deferred backend queue.
pub(super) enum PendingItemStep {
    /// A buffered `Continue` frame was forwarded (and its broker disposition recorded).
    Continued,
    /// A commit boundary awaiting broker fault evaluation.
    CommitSite(pipeline::CommitSiteEvent),
    /// A terminal or bypass frame completed draining early.
    Early(ExtendedFaultOutcome),
}

/// Pops the front item from `pending`, forwarding normal frames and handling terminal
/// `BypassCopyBoth`/`Disconnect` items (flushing remaining buffered wire signals).
pub(super) async fn drain_next_pending_item(
    peer: Option<connection::PeerIdentity>,
    control: &connection::SessionControl,
    client_writer: &mut transport::FramedWriter,
    pending: &mut VecDeque<PendingBackendItem>,
) -> Result<Option<PendingItemStep>, error::ProxyError> {
    let Some(item) = pending.pop_front() else {
        return Ok(None);
    };

    match item {
        PendingBackendItem::Continue {
            frame,
            emit,
            disposition,
        } => {
            apply_backend_continue(
                peer,
                &control.broker,
                client_writer,
                &frame,
                emit,
                disposition,
            )
            .await?;
            Ok(Some(PendingItemStep::Continued))
        }
        PendingBackendItem::CommitSite(event) => Ok(Some(PendingItemStep::CommitSite(event))),
        PendingBackendItem::BypassCopyBoth(frame) => {
            client_writer.write_frame(&frame).await?;
            record_pending_wire_signals(&control.broker, pending).await;
            Ok(Some(PendingItemStep::Early(
                ExtendedFaultOutcome::BypassCopyBoth,
            )))
        }
        PendingBackendItem::Disconnect => {
            record_pending_wire_signals(&control.broker, pending).await;
            Ok(Some(PendingItemStep::Early(
                ExtendedFaultOutcome::Disconnect,
            )))
        }
    }
}

/// Decodes one backend frame through `pipeline` and enqueues it onto `pending`, reporting any
/// [`pipeline::DrainSignal`] observed on normal `Continue` frames.
fn push_buffered_backend_frame(
    pipeline: &mut pipeline::ConnectionPipeline,
    be_frame: frame::RawFrame,
    pending: &mut VecDeque<PendingBackendItem>,
) -> Result<pipeline::DrainSignal, error::ProxyError> {
    match pipeline.on_backend(&be_frame)? {
        pipeline::BackendOutcome::Continue {
            emit,
            disposition,
            drain,
        } => {
            // Defer forwarding and broker completion until preceding commit sites finish
            // evaluating so wire order and RST semantics stay intact.
            pending.push_back(PendingBackendItem::Continue {
                frame: be_frame,
                emit,
                disposition,
            });
            Ok(drain)
        }
        pipeline::BackendOutcome::CommitSite(nested) => {
            pending.push_back(PendingBackendItem::CommitSite(*nested));
            Ok(pipeline::DrainSignal::None)
        }
        pipeline::BackendOutcome::BypassCopyBoth => {
            pending.push_back(PendingBackendItem::BypassCopyBoth(be_frame));
            Ok(pipeline::DrainSignal::None)
        }
        pipeline::BackendOutcome::Disconnect => {
            pending.push_back(PendingBackendItem::Disconnect);
            Ok(pipeline::DrainSignal::None)
        }
    }
}

/// Shared FIFO buffer and evaluation latch for deferred backend items arriving during or behind
/// commit-site fault evaluation.
pub(super) struct DeferredBackend {
    pending: VecDeque<PendingBackendItem>,
    evaluating: bool,
}

impl DeferredBackend {
    pub(super) const fn new() -> Self {
        Self {
            pending: VecDeque::new(),
            evaluating: false,
        }
    }

    pub(super) fn with_initial(item: PendingBackendItem) -> Self {
        Self {
            pending: VecDeque::from([item]),
            evaluating: false,
        }
    }

    pub(super) fn should_defer(&self) -> bool {
        self.evaluating || !self.pending.is_empty()
    }

    pub(super) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(super) fn is_idle(&self) -> bool {
        !self.evaluating && self.pending.is_empty()
    }

    pub(super) const fn set_evaluating(&mut self, evaluating: bool) {
        self.evaluating = evaluating;
    }

    pub(super) fn push_back(&mut self, item: PendingBackendItem) {
        self.pending.push_back(item);
    }

    pub(super) fn push_front(&mut self, item: PendingBackendItem) {
        self.pending.push_front(item);
    }

    pub(super) async fn record_wire_signals(&mut self, broker: &broker::BrokerHandle) {
        record_pending_wire_signals(broker, &mut self.pending).await;
    }

    pub(super) async fn drain_next(
        &mut self,
        peer: Option<connection::PeerIdentity>,
        control: &connection::SessionControl,
        client_writer: &mut transport::FramedWriter,
    ) -> Result<Option<PendingItemStep>, error::ProxyError> {
        drain_next_pending_item(peer, control, client_writer, &mut self.pending).await
    }
}

/// Processes one or more [`pipeline::CommitSiteEvent`]s against the broker before forwarding
/// buffered frames, continuously buffering subsequent backend frames in FIFO order and watching
/// shutdown while awaiting broker fault evaluation.
async fn handle_commit_site(
    io: &mut ExtendedFaultIo<'_>,
    initial_site: pipeline::CommitSiteEvent,
    barrier: DrainBarrier,
) -> Result<(bool, Option<ExtendedFaultOutcome>), error::ProxyError> {
    let mut deferred = DeferredBackend::with_initial(PendingBackendItem::CommitSite(initial_site));
    let mut drained = false;

    while let Some(step) = deferred
        .drain_next(Some(io.peer), io.control, &mut io.sockets.client.writer)
        .await?
    {
        match step {
            PendingItemStep::Continued => {}
            PendingItemStep::Early(outcome) => return Ok((drained, Some(outcome))),
            PendingItemStep::CommitSite(event) => {
                deferred.set_evaluating(true);
                let wait_res = wait_for_commit_eval(
                    io,
                    event.site(),
                    barrier,
                    &mut drained,
                    &mut deferred.pending,
                )
                .await;
                deferred.set_evaluating(false);

                let action = match wait_res? {
                    CommitEvalWait::Action(action) => action,
                    CommitEvalWait::Early(outcome) => {
                        let (_site, _frames, disposition) = event.into_parts();
                        record_aborted_disposition(&io.control.broker, disposition).await;
                        deferred.record_wire_signals(&io.control.broker).await;
                        return Ok((drained, Some(outcome)));
                    }
                };

                let resolution = apply_commit_site_action(
                    Some(io.peer),
                    &io.control.broker,
                    &mut io.sockets.client.writer,
                    io.pipeline,
                    event,
                    action,
                )
                .await?;

                match resolution {
                    CommitResolution::Continue => {}
                    CommitResolution::AbortWithRst => {
                        deferred.record_wire_signals(&io.control.broker).await;
                        return Ok((drained, Some(ExtendedFaultOutcome::AbortWithRst)));
                    }
                    CommitResolution::Disconnect => {
                        deferred.record_wire_signals(&io.control.broker).await;
                        return Ok((drained, Some(ExtendedFaultOutcome::Disconnect)));
                    }
                }
            }
        }
    }

    Ok((drained, None))
}

enum CommitEvalWait {
    Action(fault::FaultAction),
    Early(ExtendedFaultOutcome),
}

async fn wait_for_commit_eval(
    io: &mut ExtendedFaultIo<'_>,
    site: pipeline::FaultSiteContext,
    barrier: DrainBarrier,
    drained: &mut bool,
    pending: &mut VecDeque<PendingBackendItem>,
) -> Result<CommitEvalWait, error::ProxyError> {
    if io.control.is_stopping() {
        return Ok(CommitEvalWait::Early(ExtendedFaultOutcome::Terminate));
    }

    let broker = io.control.broker.clone();
    let eval_fut = broker.evaluate_site(
        io.peer.worker,
        site.kind,
        site.sql_fingerprint,
        site.isolation,
        fault::TxControlSite::Regular,
    );
    tokio::pin!(eval_fut);

    loop {
        tokio::select! {
            biased;

            () = io.control.wait_shutdown() => {
                return Ok(CommitEvalWait::Early(ExtendedFaultOutcome::Terminate));
            }
            be_res = io.sockets.backend.reader.read_frame() => {
                let Some(be_frame) = be_res? else {
                    return Ok(CommitEvalWait::Early(ExtendedFaultOutcome::BackendClosed));
                };
                let signal = push_buffered_backend_frame(io.pipeline, be_frame, pending)?;
                if barrier.is_satisfied(signal) {
                    *drained = true;
                }
            }
            res = &mut eval_fut => {
                return Ok(CommitEvalWait::Action(res?));
            }
        }
    }
}

enum DrainStep {
    Continue { drained: bool },
    CommitSite(Box<pipeline::CommitSiteEvent>),
    Early(ExtendedFaultOutcome),
}

async fn step_backend_frame_in_drain(
    io: &mut ExtendedFaultIo<'_>,
    be_frame: &frame::RawFrame,
    barrier: DrainBarrier,
) -> Result<DrainStep, error::ProxyError> {
    match io.pipeline.on_backend(be_frame)? {
        pipeline::BackendOutcome::Continue {
            emit,
            disposition,
            drain,
        } => {
            apply_backend_continue(
                Some(io.peer),
                &io.control.broker,
                &mut io.sockets.client.writer,
                be_frame,
                emit,
                disposition,
            )
            .await?;

            Ok(DrainStep::Continue {
                drained: barrier.is_satisfied(drain),
            })
        }
        pipeline::BackendOutcome::CommitSite(site) => Ok(DrainStep::CommitSite(site)),
        pipeline::BackendOutcome::BypassCopyBoth => {
            io.sockets.client.writer.write_frame(be_frame).await?;
            Ok(DrainStep::Early(ExtendedFaultOutcome::BypassCopyBoth))
        }
        pipeline::BackendOutcome::Disconnect => {
            Ok(DrainStep::Early(ExtendedFaultOutcome::Disconnect))
        }
    }
}

async fn send_and_drain_internal_sync(
    io: &mut ExtendedFaultIo<'_>,
) -> Result<Option<ExtendedFaultOutcome>, error::ProxyError> {
    io.pipeline.commit_internal_sync()?;
    io.sockets
        .backend
        .writer
        .write_encode(&frontend::SyncFrame)
        .await?;

    drain_until_barrier(io, DrainBarrier::InternalSync).await
}

async fn drain_until_barrier(
    io: &mut ExtendedFaultIo<'_>,
    barrier: DrainBarrier,
) -> Result<Option<ExtendedFaultOutcome>, error::ProxyError> {
    loop {
        if io.control.is_stopping() {
            return Ok(Some(ExtendedFaultOutcome::Terminate));
        }

        let be_frame = tokio::select! {
            biased;

            () = io.control.wait_shutdown() => {
                return Ok(Some(ExtendedFaultOutcome::Terminate));
            }
            res = io.sockets.backend.reader.read_frame() => {
                match res? {
                    Some(f) => f,
                    None => return Ok(Some(ExtendedFaultOutcome::BackendClosed)),
                }
            }
        };

        let (done, early) = apply_one_backend_frame_in_drain(io, &be_frame, barrier).await?;
        if let Some(outcome) = early {
            return Ok(Some(outcome));
        }
        if done {
            return Ok(None);
        }
    }
}

async fn apply_one_backend_frame_in_drain(
    io: &mut ExtendedFaultIo<'_>,
    be_frame: &frame::RawFrame,
    barrier: DrainBarrier,
) -> Result<(bool, Option<ExtendedFaultOutcome>), error::ProxyError> {
    match step_backend_frame_in_drain(io, be_frame, barrier).await? {
        DrainStep::Continue { drained } => Ok((drained, None)),
        DrainStep::CommitSite(site) => handle_commit_site(io, *site, barrier).await,
        DrainStep::Early(outcome) => Ok((false, Some(outcome))),
    }
}

async fn drain_to_pipeline_boundary(
    io: &mut ExtendedFaultIo<'_>,
) -> Result<DrainOutcome, error::ProxyError> {
    let mut preserved = Vec::new();

    loop {
        if io.control.is_stopping() {
            return Ok(DrainOutcome::Stop);
        }

        let next_frame = tokio::select! {
            biased;

            () = io.control.wait_shutdown() => {
                return Ok(DrainOutcome::Stop);
            }
            be_res = io.sockets.backend.reader.read_frame() => {
                let Some(be_frame) = be_res? else {
                    return Ok(DrainOutcome::BackendClosed);
                };
                if let Some(early) =
                    apply_one_backend_frame_in_drain(io, &be_frame, DrainBarrier::InternalSync)
                        .await?
                        .1
                {
                    return Ok(map_early_to_drain(early));
                }
                continue;
            }
            fe_res = io.sockets.client.reader.read_frame() => {
                match fe_res? {
                    Some(f) => f,
                    None => return Ok(DrainOutcome::Stop),
                }
            }
        };

        let next_view = frontend::FrontendView::decode(&next_frame)?;
        match next_view {
            frontend::FrontendView::Sync => return Ok(DrainOutcome::Sync(preserved)),
            frontend::FrontendView::Flush => return Ok(DrainOutcome::Flush(preserved)),
            frontend::FrontendView::Terminate => return Ok(DrainOutcome::Stop),
            frontend::FrontendView::Parse { .. }
            | frontend::FrontendView::Close { .. }
            | frontend::FrontendView::Describe {
                kind: frontend::TargetKind::Statement,
                ..
            } => {
                preserved.push(next_frame);
            }
            frontend::FrontendView::Bind { .. }
            | frontend::FrontendView::Describe {
                kind: frontend::TargetKind::Portal,
                ..
            }
            | frontend::FrontendView::Execute { .. }
            | frontend::FrontendView::Query { .. }
            | frontend::FrontendView::FunctionCall { .. }
            | frontend::FrontendView::Password { .. }
            | frontend::FrontendView::CopyData { .. }
            | frontend::FrontendView::CopyDone
            | frontend::FrontendView::CopyFail { .. }
            | frontend::FrontendView::Other { .. } => {}
            _ => {
                tracing::warn!(
                    tag = next_frame.tag(),
                    "dropping unrecognized frontend frame during extended fault drain"
                );
            }
        }
    }
}

const fn map_early_to_drain(outcome: ExtendedFaultOutcome) -> DrainOutcome {
    match outcome {
        ExtendedFaultOutcome::BackendClosed => DrainOutcome::BackendClosed,
        ExtendedFaultOutcome::AbortWithRst => DrainOutcome::AbortWithRst,
        ExtendedFaultOutcome::Disconnect => DrainOutcome::Disconnect,
        ExtendedFaultOutcome::BypassCopyBoth => DrainOutcome::BypassCopyBoth,
        ExtendedFaultOutcome::Continue | ExtendedFaultOutcome::Terminate => DrainOutcome::Stop,
    }
}

async fn forward_preserved_frames(
    io: &mut ExtendedFaultIo<'_>,
    frames: &[frame::RawFrame],
) -> Result<Option<ExtendedFaultOutcome>, error::ProxyError> {
    for raw in frames {
        let view = frontend::FrontendView::decode(raw)?;
        loop {
            match io.pipeline.commit_preserved_frontend(&view)? {
                pipeline::PreservedApplyOutcome::Applied => {
                    io.sockets.backend.writer.write_frame(raw).await?;
                    break;
                }
                pipeline::PreservedApplyOutcome::NeedsSync => {
                    if let Some(early) = send_and_drain_internal_sync(io).await? {
                        return Ok(Some(early));
                    }
                }
                pipeline::PreservedApplyOutcome::BypassCopyBoth => {
                    return Ok(Some(ExtendedFaultOutcome::BypassCopyBoth));
                }
                pipeline::PreservedApplyOutcome::Terminated => {
                    return Ok(Some(ExtendedFaultOutcome::Terminate));
                }
            }
        }
    }

    Ok(None)
}

#[cfg(test)]
mod tests;
