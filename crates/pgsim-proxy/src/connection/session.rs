//! Single-task `tokio::select!` managed connection driver owning [`pipeline::ConnectionPipeline`],
//! paired client/backend framed halves, broker handle, and shutdown signal.
//!
//! While awaiting `broker.request_step(...)` or `broker.evaluate_site(...)`, a nested
//! `tokio::select!` continues draining `sockets.backend.reader.read_frame()` through
//! [`pipeline::ConnectionPipeline::on_backend`] so async `NotificationResponse`/`NoticeResponse`/
//! `ParameterStatus`/`FATAL` frames never stall in kernel buffers.

use std::{collections::VecDeque, future::Future};

use pgsim_core::fault;
use pgwire_core::{frame, frontend};
use tokio::{
    io::{AsyncWriteExt, copy_bidirectional},
    time::{Instant, sleep_until},
};
use tracing::Instrument as _;

use super as connection;
use super::{faults, handshake, pipeline};
use crate::{broker, config, error};

/// Terminal disposition describing how the managed connection loop exited.
enum ShutdownDisposition {
    Clean,
    AbortWithRst,
    BypassCopyBoth,
    Error(error::ProxyError),
}

/// Control action produced inside the main loop.
enum LoopAction {
    Continue,
    Stop(ShutdownDisposition),
}

/// Controls how deferred commit boundaries are handled while waiting on a broker future.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitDrainMode {
    /// Drain queued commit boundaries before polling the broker future (used for `request_step`).
    DrainDeferred,
    /// Leave nested commit boundaries queued to avoid recursive evaluation (used for `evaluate_site`).
    DeferNested,
}

/// Outcome of polling a broker future while keeping the backend reader drained.
enum PollStep<T> {
    Ready(T),
    DrainDeferred,
    Stop(ShutdownDisposition),
}

/// Outcome of waiting for a broker future while keeping the backend reader drained.
enum BrokerWait<T> {
    Ready(T),
    Stop(ShutdownDisposition),
}

/// Whether a commit boundary is currently awaiting broker fault evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitEvalState {
    Idle,
    Evaluating,
}

/// Single-task driver for one authenticated managed worker connection.
pub(super) struct ManagedConnection {
    peer: connection::PeerIdentity,
    timings: connection::WaitPollTimings,
    control: connection::SessionControl,
    sockets: connection::ProxySockets,
    pipeline: pipeline::ConnectionPipeline,
    deferred_backend: VecDeque<faults::PendingBackendItem>,
    eval_state: CommitEvalState,
    probe_deadline: Option<Instant>,
}

impl ManagedConnection {
    /// Registers this connection (and optional backend PID) with the broker and prepares the
    /// connection loop.
    pub(super) async fn start(
        config: &config::ProxyConfig,
        broker: broker::BrokerHandle,
        parts: handshake::AuthenticatedConnection,
    ) -> Result<Self, error::ProxyError> {
        let pipeline = pipeline::ConnectionPipeline::new(parts.session);
        let conn = broker
            .attach_connection(parts.worker, pipeline.backend_pid())
            .await?;

        Ok(Self {
            peer: connection::PeerIdentity {
                conn,
                worker: parts.worker,
            },
            timings: connection::WaitPollTimings::from_config(config),
            control: connection::SessionControl::new(broker),
            sockets: parts.sockets,
            pipeline,
            deferred_backend: VecDeque::new(),
            eval_state: CommitEvalState::Idle,
            probe_deadline: None,
        })
    }

    /// Runs the single-task `tokio::select!` loop until EOF, fault abort, `COPY BOTH`, or error.
    pub(super) async fn run(mut self) -> Result<(), error::ProxyError> {
        let span = tracing::debug_span!(
            "conn",
            conn = %self.peer.conn,
            worker = %self.peer.worker
        );

        async move {
            let disposition = self.drive_loop().await;

            faults::record_pending_wire_signals(&self.control.broker, &mut self.deferred_backend)
                .await;
            for signals in self.pipeline.drain_wire_signals() {
                self.control.broker.record_wire_signals(signals).await;
            }

            if matches!(disposition, ShutdownDisposition::BypassCopyBoth) {
                return self.finish_copy_both().await;
            }

            self.teardown_backend(disposition).await
        }
        .instrument(span)
        .await
    }

    async fn drive_loop(&mut self) -> ShutdownDisposition {
        loop {
            if self.control.is_stopping() {
                return ShutdownDisposition::Clean;
            }

            if !self.deferred_backend.is_empty() {
                match self.drain_deferred_backend().await {
                    Ok(LoopAction::Continue) => continue,
                    Ok(LoopAction::Stop(disp)) => return disp,
                    Err(err) => return ShutdownDisposition::Error(err),
                }
            }

            let probe_deadline = self.sync_probe_deadline();

            let action = tokio::select! {
                biased;

                () = self.control.wait_shutdown() => {
                    return ShutdownDisposition::Clean;
                }
                be_res = self.sockets.backend.reader.read_frame() => {
                    match be_res {
                        Ok(Some(be_frame)) => self.handle_backend_frame(be_frame).await,
                        Ok(None) => Ok(LoopAction::Stop(ShutdownDisposition::Clean)),
                        Err(err) => Err(err),
                    }
                }
                () = sleep_until(probe_deadline.unwrap_or_else(Instant::now)), if probe_deadline.is_some() => {
                    self.probe_deadline = None;
                    self.poll_lock_wait().await;
                    Ok(LoopAction::Continue)
                }
                fe_res = self.sockets.client.reader.read_frame() => {
                    match fe_res {
                        Ok(Some(fe_frame)) => self.handle_frontend_frame(&fe_frame).await,
                        Ok(None) => Ok(LoopAction::Stop(ShutdownDisposition::Clean)),
                        Err(err) => Err(err),
                    }
                }
            };

            match action {
                Ok(LoopAction::Continue) => {}
                Ok(LoopAction::Stop(disp)) => return disp,
                Err(err) => return ShutdownDisposition::Error(err),
            }
        }
    }

    async fn handle_frontend_frame(
        &mut self,
        frame: &frame::RawFrame,
    ) -> Result<LoopAction, error::ProxyError> {
        let view = frontend::FrontendView::decode(frame)?;
        let plan = self.pipeline.plan_frontend(&view);

        match plan {
            pipeline::FrontendPlan::Terminated => {
                let _ = self.pipeline.commit_frontend(
                    &view,
                    pipeline::FrontendPlan::Terminated,
                    pipeline::StepOwnership::Ungranted,
                    pipeline::WaitProbe::Disarmed,
                )?;
                self.sockets.backend.writer.write_frame(frame).await?;
                Ok(LoopAction::Stop(ShutdownDisposition::Clean))
            }
            pipeline::FrontendPlan::PassThrough | pipeline::FrontendPlan::ExtendedSync => {
                self.commit_and_forward(&view, plan, frame, pipeline::StepOwnership::Ungranted)
                    .await
            }
            pipeline::FrontendPlan::Injectable(injectable) => {
                self.handle_injectable_frontend(view, injectable, frame)
                    .await
            }
        }
    }

    async fn commit_and_forward(
        &mut self,
        view: &frontend::FrontendView<'_>,
        plan: pipeline::FrontendPlan,
        frame: &frame::RawFrame,
        ownership: pipeline::StepOwnership,
    ) -> Result<LoopAction, error::ProxyError> {
        let wait_probe = match view {
            frontend::FrontendView::Query { .. } | frontend::FrontendView::Execute { .. } => {
                self.wait_probe()
            }
            _ => pipeline::WaitProbe::Disarmed,
        };

        match self
            .pipeline
            .commit_frontend(view, plan, ownership, wait_probe)?
        {
            pipeline::FrontendCommitOutcome::Continue => {
                self.sockets.backend.writer.write_frame(frame).await?;
                Ok(LoopAction::Continue)
            }
            pipeline::FrontendCommitOutcome::BypassCopyBoth => {
                self.sockets.backend.writer.write_frame(frame).await?;
                Ok(LoopAction::Stop(ShutdownDisposition::BypassCopyBoth))
            }
            pipeline::FrontendCommitOutcome::Terminated => {
                self.sockets.backend.writer.write_frame(frame).await?;
                Ok(LoopAction::Stop(ShutdownDisposition::Clean))
            }
        }
    }

    async fn handle_injectable_frontend(
        &mut self,
        view: frontend::FrontendView<'_>,
        injectable: pipeline::InjectablePlan,
        frame: &frame::RawFrame,
    ) -> Result<LoopAction, error::ProxyError> {
        if matches!(
            injectable.batch_grant(),
            pipeline::ExtendedBatchGrant::NotHeld
        ) {
            let broker = self.control.broker.clone();
            let step_fut = broker.request_step(
                self.peer.conn,
                self.peer.worker,
                self.pipeline.backend_pid(),
            );
            match self.wait_for_step_with_drain(step_fut).await {
                BrokerWait::Ready(Ok(())) => {}
                BrokerWait::Ready(Err(error::ProxyError::BrokerClosed))
                    if self.control.is_stopping() =>
                {
                    return Ok(LoopAction::Stop(ShutdownDisposition::Clean));
                }
                BrokerWait::Ready(Err(err)) => return Err(err),
                BrokerWait::Stop(disp) => return Ok(LoopAction::Stop(disp)),
            }
        }

        // Recompute isolation against the latest pipeline state after any prior unit drained
        // while awaiting `request_step`.
        let fresh_isolation = self.pipeline.isolation_for_plan(&injectable);
        let broker = self.control.broker.clone();
        let eval_fut = broker.evaluate_site(
            self.peer.worker,
            fault::SiteKind::ExecutableQuery,
            injectable.sql_fingerprint(),
            fresh_isolation,
            injectable.tx_control(),
        );
        tokio::pin!(eval_fut);
        let action = match self
            .poll_broker_with_drain(CommitDrainMode::DeferNested, eval_fut)
            .await
        {
            PollStep::Ready(res) => res?,
            PollStep::DrainDeferred => return Ok(LoopAction::Continue),
            PollStep::Stop(disp) => return Ok(LoopAction::Stop(disp)),
        };

        // Drain any prior commit sites and buffered frames captured during evaluate_site before
        // executing a fault or forwarding a new unit so responses remain strictly ordered.
        if !self.deferred_backend.is_empty()
            && let LoopAction::Stop(disp) = self.drain_deferred_backend().await?
        {
            return Ok(LoopAction::Stop(disp));
        }

        match action {
            fault::FaultAction::PassThrough => {
                let ownership = injectable.pass_through_ownership();
                self.commit_and_forward(
                    &view,
                    pipeline::FrontendPlan::Injectable(injectable),
                    frame,
                    ownership,
                )
                .await
            }
            fault::FaultAction::InjectSqlState(sqlstate_fault) => {
                let unit_kind = injectable.unit_kind();
                drop(injectable);
                self.execute_sqlstate_fault(unit_kind, sqlstate_fault.sql())
                    .await
            }
            fault::FaultAction::DisconnectAndTerminate => {
                Ok(LoopAction::Stop(ShutdownDisposition::Clean))
            }
            fault::FaultAction::RstAfterCommandComplete => {
                Err(error::ProxyError::UnexpectedFaultAction {
                    site: "executable_query",
                    action: "RstAfterCommandComplete".to_owned(),
                })
            }
            other => Err(error::ProxyError::UnexpectedFaultAction {
                site: "executable_query",
                action: format!("{other:?}"),
            }),
        }
    }

    async fn execute_sqlstate_fault(
        &mut self,
        unit_kind: pipeline::UnitKind,
        sql: &'static str,
    ) -> Result<LoopAction, error::ProxyError> {
        let wait_probe = self.wait_probe();

        match unit_kind {
            pipeline::UnitKind::Simple => {
                faults::inject_sqlstate_simple(
                    sql,
                    &mut self.pipeline,
                    &mut self.sockets.backend.writer,
                    wait_probe,
                )
                .await?;
                Ok(LoopAction::Continue)
            }
            pipeline::UnitKind::Extended => {
                let mut io = faults::ExtendedFaultIo {
                    peer: self.peer,
                    control: &mut self.control,
                    sockets: &mut self.sockets,
                    pipeline: &mut self.pipeline,
                };
                let outcome = faults::inject_sqlstate_extended(sql, &mut io, wait_probe).await?;
                Ok(map_fault_outcome(outcome))
            }
        }
    }

    /// Awaits `request_step`, draining any deferred commit boundaries so the broker never
    /// deadlocks on an earlier in-flight `COMMIT`.
    async fn wait_for_step_with_drain<F, T>(&mut self, fut: F) -> BrokerWait<T>
    where
        F: Future<Output = T>,
    {
        if self.control.is_stopping() {
            return BrokerWait::Stop(ShutdownDisposition::Clean);
        }

        tokio::pin!(fut);

        loop {
            if !self.deferred_backend.is_empty() {
                match self.drain_deferred_backend().await {
                    Ok(LoopAction::Continue) => {}
                    Ok(LoopAction::Stop(disp)) => return BrokerWait::Stop(disp),
                    Err(err) => return BrokerWait::Stop(ShutdownDisposition::Error(err)),
                }
            }

            match self
                .poll_broker_with_drain(CommitDrainMode::DrainDeferred, fut.as_mut())
                .await
            {
                PollStep::Ready(val) => return BrokerWait::Ready(val),
                PollStep::DrainDeferred => {}
                PollStep::Stop(disp) => return BrokerWait::Stop(disp),
            }
        }
    }

    /// Single shared `tokio::select!` loop polling a broker future while continuously draining
    /// `sockets.backend.reader` and lock-wait probes.
    async fn poll_broker_with_drain<F, T>(
        &mut self,
        mode: CommitDrainMode,
        mut fut: std::pin::Pin<&mut F>,
    ) -> PollStep<T>
    where
        F: Future<Output = T>,
    {
        if self.control.is_stopping() {
            return PollStep::Stop(ShutdownDisposition::Clean);
        }

        loop {
            let probe_deadline = self.sync_probe_deadline();

            tokio::select! {
                biased;

                () = self.control.wait_shutdown() => {
                    return PollStep::Stop(ShutdownDisposition::Clean);
                }
                be_res = self.sockets.backend.reader.read_frame() => {
                    let frame = match be_res {
                        Ok(Some(f)) => f,
                        Ok(None) => return PollStep::Stop(ShutdownDisposition::Clean),
                        Err(err) => return PollStep::Stop(ShutdownDisposition::Error(err)),
                    };
                    match self.handle_backend_frame(frame).await {
                        Ok(LoopAction::Continue) => {
                            if matches!(mode, CommitDrainMode::DrainDeferred)
                                && !self.deferred_backend.is_empty()
                            {
                                return PollStep::DrainDeferred;
                            }
                        }
                        Ok(LoopAction::Stop(disp)) => return PollStep::Stop(disp),
                        Err(err) => return PollStep::Stop(ShutdownDisposition::Error(err)),
                    }
                }
                () = sleep_until(probe_deadline.unwrap_or_else(Instant::now)), if probe_deadline.is_some() => {
                    self.probe_deadline = None;
                    self.poll_lock_wait().await;
                }
                val = &mut fut => {
                    return PollStep::Ready(val);
                }
            }
        }
    }

    async fn handle_backend_frame(
        &mut self,
        frame: frame::RawFrame,
    ) -> Result<LoopAction, error::ProxyError> {
        let must_defer =
            self.eval_state == CommitEvalState::Evaluating || !self.deferred_backend.is_empty();

        match self.pipeline.on_backend(&frame)? {
            pipeline::BackendOutcome::Continue {
                emit, disposition, ..
            } => {
                if must_defer {
                    self.deferred_backend
                        .push_back(faults::PendingBackendItem::Continue {
                            frame,
                            emit,
                            disposition,
                        });
                    return Ok(LoopAction::Continue);
                }

                faults::apply_backend_continue(
                    self.peer,
                    &self.control.broker,
                    &mut self.sockets.client.writer,
                    &frame,
                    emit,
                    disposition,
                )
                .await?;
                Ok(LoopAction::Continue)
            }
            pipeline::BackendOutcome::CommitSite(site) => {
                self.deferred_backend
                    .push_back(faults::PendingBackendItem::CommitSite(*site));
                Ok(LoopAction::Continue)
            }
            pipeline::BackendOutcome::BypassCopyBoth => {
                if must_defer {
                    self.deferred_backend
                        .push_back(faults::PendingBackendItem::BypassCopyBoth(frame));
                    return Ok(LoopAction::Continue);
                }

                self.sockets.client.writer.write_frame(&frame).await?;
                Ok(LoopAction::Stop(ShutdownDisposition::BypassCopyBoth))
            }
            pipeline::BackendOutcome::Disconnect => {
                if must_defer {
                    self.deferred_backend
                        .push_back(faults::PendingBackendItem::Disconnect);
                    return Ok(LoopAction::Continue);
                }

                Ok(LoopAction::Stop(ShutdownDisposition::Clean))
            }
        }
    }

    async fn drain_deferred_backend(&mut self) -> Result<LoopAction, error::ProxyError> {
        while let Some(item) = self.deferred_backend.pop_front() {
            match item {
                faults::PendingBackendItem::Continue {
                    frame,
                    emit,
                    disposition,
                } => {
                    faults::apply_backend_continue(
                        self.peer,
                        &self.control.broker,
                        &mut self.sockets.client.writer,
                        &frame,
                        emit,
                        disposition,
                    )
                    .await?;
                }
                faults::PendingBackendItem::CommitSite(site) => {
                    if let LoopAction::Stop(disp) = self.resolve_commit_site(site).await? {
                        return Ok(LoopAction::Stop(disp));
                    }
                }
                faults::PendingBackendItem::BypassCopyBoth(frame) => {
                    self.sockets.client.writer.write_frame(&frame).await?;
                    faults::record_pending_wire_signals(
                        &self.control.broker,
                        &mut self.deferred_backend,
                    )
                    .await;
                    return Ok(LoopAction::Stop(ShutdownDisposition::BypassCopyBoth));
                }
                faults::PendingBackendItem::Disconnect => {
                    faults::record_pending_wire_signals(
                        &self.control.broker,
                        &mut self.deferred_backend,
                    )
                    .await;
                    return Ok(LoopAction::Stop(ShutdownDisposition::Clean));
                }
            }
        }

        Ok(LoopAction::Continue)
    }

    async fn resolve_commit_site(
        &mut self,
        event: pipeline::CommitSiteEvent,
    ) -> Result<LoopAction, error::ProxyError> {
        let site = event.site();
        let broker = self.control.broker.clone();
        let eval_fut = broker.evaluate_site(
            self.peer.worker,
            site.kind,
            site.sql_fingerprint,
            site.isolation,
            fault::TxControlSite::Regular,
        );
        tokio::pin!(eval_fut);

        self.eval_state = CommitEvalState::Evaluating;
        let wait_outcome = self
            .poll_broker_with_drain(CommitDrainMode::DeferNested, eval_fut)
            .await;
        self.eval_state = CommitEvalState::Idle;

        let action = match wait_outcome {
            PollStep::Ready(res) => res?,
            PollStep::DrainDeferred => return Ok(LoopAction::Continue),
            PollStep::Stop(disp) => {
                self.deferred_backend
                    .push_front(faults::PendingBackendItem::CommitSite(event));
                return Ok(LoopAction::Stop(disp));
            }
        };

        let resolution = faults::apply_commit_site_action(
            self.peer,
            &self.control.broker,
            &mut self.sockets.client.writer,
            &mut self.pipeline,
            event,
            action,
        )
        .await?;

        Ok(match resolution {
            faults::CommitResolution::Continue => LoopAction::Continue,
            faults::CommitResolution::AbortWithRst => {
                faults::record_pending_wire_signals(
                    &self.control.broker,
                    &mut self.deferred_backend,
                )
                .await;
                LoopAction::Stop(ShutdownDisposition::AbortWithRst)
            }
            faults::CommitResolution::Disconnect => {
                faults::record_pending_wire_signals(
                    &self.control.broker,
                    &mut self.deferred_backend,
                )
                .await;
                LoopAction::Stop(ShutdownDisposition::Clean)
            }
        })
    }

    fn sync_probe_deadline(&mut self) -> Option<Instant> {
        match self.pipeline.armed_poll_delay() {
            Some(delay) => {
                if self.probe_deadline.is_none() {
                    self.probe_deadline = Some(Instant::now() + delay);
                }
                self.probe_deadline
            }
            None => {
                self.probe_deadline = None;
                None
            }
        }
    }

    async fn poll_lock_wait(&mut self) {
        let Some(pid) = self.pipeline.backend_pid() else {
            self.pipeline.disarm_probe();
            return;
        };

        match self
            .control
            .broker
            .observe_blocked(self.peer.conn, self.peer.worker, pid)
            .await
        {
            Ok(
                broker::ObserveBlockedOutcome::Blocked | broker::ObserveBlockedOutcome::Unblocked,
            ) => {
                self.pipeline.set_poll_delay(self.timings.poll_interval);
            }
            Ok(broker::ObserveBlockedOutcome::Deadlock(_)) | Err(_) => {
                self.pipeline.disarm_probe();
            }
        }
    }

    const fn wait_probe(&self) -> pipeline::WaitProbe {
        if self.pipeline.backend_pid().is_some() {
            pipeline::WaitProbe::Armed {
                next_delay: self.timings.observation_delay,
            }
        } else {
            pipeline::WaitProbe::Disarmed
        }
    }

    async fn finish_copy_both(self) -> Result<(), error::ProxyError> {
        let (mut c_tcp, c_buf) = self.sockets.client.reunite()?.into_parts();
        let (mut b_tcp, b_buf) = self.sockets.backend.reunite()?.into_parts();

        if !c_buf.is_empty() {
            b_tcp.write_all(&c_buf).await?;
        }
        if !b_buf.is_empty() {
            c_tcp.write_all(&b_buf).await?;
        }

        let _ = copy_bidirectional(&mut c_tcp, &mut b_tcp).await;

        let _ = self
            .control
            .broker
            .detach_connection(self.peer.conn, self.peer.worker)
            .await;

        Ok(())
    }

    async fn teardown_backend(
        self,
        disposition: ShutdownDisposition,
    ) -> Result<(), error::ProxyError> {
        drop(self.sockets.backend);

        let rst_res = if matches!(disposition, ShutdownDisposition::AbortWithRst) {
            faults::emit_ambiguous_commit_rst(self.sockets.client)
        } else {
            faults::emit_disconnect(self.sockets.client);
            Ok(())
        };

        let teardown_res = match self.pipeline.backend_pid() {
            Some(pid) => {
                self.control
                    .broker
                    .teardown_and_terminate(self.peer.conn, self.peer.worker, pid)
                    .await
            }
            None => {
                self.control
                    .broker
                    .detach_connection(self.peer.conn, self.peer.worker)
                    .await
            }
        };
        if let Err(err) = teardown_res {
            let shutting_down = self.control.is_stopping();
            if !(shutting_down && matches!(err, error::ProxyError::BrokerClosed)) {
                return Err(err);
            }
        }

        rst_res?;

        if let ShutdownDisposition::Error(err) = disposition {
            return Err(err);
        }

        Ok(())
    }
}

const fn map_fault_outcome(outcome: faults::ExtendedFaultOutcome) -> LoopAction {
    match outcome {
        faults::ExtendedFaultOutcome::Continue => LoopAction::Continue,
        faults::ExtendedFaultOutcome::Terminate
        | faults::ExtendedFaultOutcome::BackendClosed
        | faults::ExtendedFaultOutcome::Disconnect => LoopAction::Stop(ShutdownDisposition::Clean),
        faults::ExtendedFaultOutcome::AbortWithRst => {
            LoopAction::Stop(ShutdownDisposition::AbortWithRst)
        }
        faults::ExtendedFaultOutcome::BypassCopyBoth => {
            LoopAction::Stop(ShutdownDisposition::BypassCopyBoth)
        }
    }
}

#[cfg(test)]
mod tests;
