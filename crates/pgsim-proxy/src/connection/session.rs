//! Single-task `tokio::select!` managed connection driver owning [`pipeline::ConnectionPipeline`],
//! paired client/backend framed halves, broker handle, and shutdown signal.
//!
//! While awaiting `broker.request_step(...)` or `broker.evaluate_site(...)`, a nested
//! `tokio::select!` continues draining `sockets.backend.reader.read_frame()` through
//! [`pipeline::ConnectionPipeline::on_backend`] so async `NotificationResponse`/`NoticeResponse`/
//! `ParameterStatus`/`FATAL` frames never stall in kernel buffers.

use std::{collections::VecDeque, future::Future};

use pgsim_core::{fault, ids};
use pgwire_core::{frame, frontend};
use tokio::{
    io::{AsyncWriteExt, copy_bidirectional},
    time::{Instant, sleep_until},
};
use tracing::Instrument as _;

use super::{faults, handshake, pipeline};
use crate::{broker, config, connection, error};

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

/// Outcome of waiting for a broker future while keeping the backend reader drained.
enum BrokerWait<T> {
    Ready(T),
    Stop(ShutdownDisposition),
}

/// Outcome of polling `request_step` while breaking out when deferred commit boundaries arrive.
enum StepPoll<T> {
    Ready(T),
    DrainDeferred,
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
    conn: ids::ConnectionId,
    binding: broker::ConnectionBinding,
    attribution: config::AttributionMode,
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
        let pid = pipeline.backend_pid();
        let (conn, binding) = match parts.binding {
            handshake::AuthenticatedBinding::Bound(worker) => {
                let conn = broker.attach_connection(worker, pid).await?;
                (conn, broker::ConnectionBinding::Bound(worker))
            }
            handshake::AuthenticatedBinding::Unbound => {
                let conn = broker.attach_unbound(pid).await?;
                (conn, broker::ConnectionBinding::Unbound)
            }
            handshake::AuthenticatedBinding::AutoAssign => {
                let (conn, worker) = broker.attach_auto_assigned(pid).await?;
                (conn, broker::ConnectionBinding::Bound(worker))
            }
        };

        Ok(Self {
            conn,
            binding,
            attribution: config.attribution,
            timings: connection::WaitPollTimings::from_config(config),
            control: connection::SessionControl::new(broker),
            sockets: parts.sockets,
            pipeline,
            deferred_backend: VecDeque::new(),
            eval_state: CommitEvalState::Idle,
            probe_deadline: None,
        })
    }

    const fn bound_peer(&self) -> Option<connection::PeerIdentity> {
        match self.binding {
            broker::ConnectionBinding::Bound(worker) => Some(connection::PeerIdentity {
                conn: self.conn,
                worker,
            }),
            broker::ConnectionBinding::Unbound => None,
        }
    }

    async fn apply_pending_binding(&mut self) -> Result<(), error::ProxyError> {
        if !self.pipeline.is_idle()
            || !self.deferred_backend.is_empty()
            || self.eval_state != CommitEvalState::Idle
        {
            return Ok(());
        }

        let pending = self.pipeline.take_pending_binding_if_idle();
        if self.attribution != config::AttributionMode::DynamicSession {
            return Ok(());
        }

        let pipeline::PendingAppNameBinding::Rebind(target) = pending else {
            return Ok(());
        };

        if target == self.binding {
            return Ok(());
        }

        self.control
            .broker
            .rebind_connection(self.conn, target)
            .await?;
        self.binding = target;

        Ok(())
    }

    /// Runs the single-task `tokio::select!` loop until EOF, fault abort, `COPY BOTH`, or error.
    pub(super) async fn run(mut self) -> Result<(), error::ProxyError> {
        let initial_worker = self.binding.worker().map(|w| w.0);
        let span = tracing::debug_span!("conn", conn = %self.conn, ?initial_worker);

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
                    Ok(LoopAction::Continue) => {
                        if let Err(err) = self.apply_pending_binding().await {
                            return ShutdownDisposition::Error(err);
                        }
                        continue;
                    }
                    Ok(LoopAction::Stop(disp)) => return disp,
                    Err(err) => return ShutdownDisposition::Error(err),
                }
            }

            if let Err(err) = self.apply_pending_binding().await {
                return ShutdownDisposition::Error(err);
            }

            let probe_deadline = self.sync_probe_deadline();

            let action = tokio::select! {
                biased;

                () = self.control.wait_shutdown() => {
                    return ShutdownDisposition::Clean;
                }
                be_res = self.sockets.backend.reader.read_frame() => {
                    match be_res {
                        Ok(Some(be_frame)) => {
                            let res = self.handle_backend_frame(be_frame).await;
                            if matches!(res, Ok(LoopAction::Continue)) {
                                self.apply_pending_binding().await.map(|()| LoopAction::Continue)
                            } else {
                                res
                            }
                        }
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
                let _ = self.pipeline.commit_terminate()?;
                self.sockets.backend.writer.write_frame(frame).await?;
                Ok(LoopAction::Stop(ShutdownDisposition::Clean))
            }
            pipeline::FrontendPlan::ExtendedSync => {
                let outcome = self.pipeline.commit_extended_sync()?;
                self.write_frontend_outcome(outcome, frame).await
            }
            pipeline::FrontendPlan::PassThrough => {
                let outcome = self.pipeline.commit_passthrough(&view)?;
                self.write_frontend_outcome(outcome, frame).await
            }
            pipeline::FrontendPlan::Injectable(injectable) => {
                self.handle_injectable_frontend(injectable, frame).await
            }
        }
    }

    async fn write_frontend_outcome(
        &mut self,
        outcome: pipeline::FrontendCommitOutcome,
        frame: &frame::RawFrame,
    ) -> Result<LoopAction, error::ProxyError> {
        self.sockets.backend.writer.write_frame(frame).await?;

        Ok(match outcome {
            pipeline::FrontendCommitOutcome::Continue => LoopAction::Continue,
            pipeline::FrontendCommitOutcome::BypassCopyBoth => {
                LoopAction::Stop(ShutdownDisposition::BypassCopyBoth)
            }
            pipeline::FrontendCommitOutcome::Terminated => {
                LoopAction::Stop(ShutdownDisposition::Clean)
            }
        })
    }

    async fn handle_injectable_frontend(
        &mut self,
        injectable: pipeline::InjectablePlan<'_>,
        frame: &frame::RawFrame,
    ) -> Result<LoopAction, error::ProxyError> {
        let Some(peer) = self.bound_peer() else {
            // Unbound connections in DynamicSession mode bypass scheduling, lock observation,
            // and fault injection while preserving pipeline framing and ParameterStatus tracking.
            let outcome = self.pipeline.commit_injectable(
                injectable,
                pipeline::StepOwnership::Ungranted,
                pipeline::WaitProbe::Disarmed,
            )?;
            return self.write_frontend_outcome(outcome, frame).await;
        };

        if matches!(
            injectable.batch_grant(),
            pipeline::ExtendedBatchGrant::NotHeld
        ) {
            let broker = self.control.broker.clone();
            let step_fut = broker.request_step(peer.conn, peer.worker, self.pipeline.backend_pid());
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
            peer.worker,
            fault::SiteKind::ExecutableQuery,
            injectable.sql_fingerprint(),
            fresh_isolation,
            injectable.tx_control(),
        );
        tokio::pin!(eval_fut);
        let action = match self.poll_broker_deferring_nested(eval_fut).await {
            BrokerWait::Ready(res) => res?,
            BrokerWait::Stop(disp) => return Ok(LoopAction::Stop(disp)),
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
                let wait_probe = self.wait_probe();
                let outcome = self
                    .pipeline
                    .commit_injectable(injectable, ownership, wait_probe)?;
                self.write_frontend_outcome(outcome, frame).await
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
                let Some(peer) = self.bound_peer() else {
                    return Err(error::ProxyError::SessionClosed {
                        detail: "cannot inject extended SQLSTATE fault on unbound connection",
                    });
                };
                let mut io = faults::ExtendedFaultIo {
                    peer,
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

            match self.poll_broker_until_deferred(fut.as_mut()).await {
                StepPoll::Ready(val) => return BrokerWait::Ready(val),
                StepPoll::DrainDeferred => {}
                StepPoll::Stop(disp) => return BrokerWait::Stop(disp),
            }
        }
    }

    /// Polls a broker fault-evaluation future while buffering nested commit boundaries without
    /// breaking out early, making `DrainDeferred` unrepresentable at call sites.
    async fn poll_broker_deferring_nested<F, T>(
        &mut self,
        mut fut: std::pin::Pin<&mut F>,
    ) -> BrokerWait<T>
    where
        F: Future<Output = T>,
    {
        if self.control.is_stopping() {
            return BrokerWait::Stop(ShutdownDisposition::Clean);
        }

        loop {
            match self.poll_broker_step(fut.as_mut(), false).await {
                StepPoll::Ready(val) => return BrokerWait::Ready(val),
                StepPoll::DrainDeferred => {}
                StepPoll::Stop(disp) => return BrokerWait::Stop(disp),
            }
        }
    }

    /// Polls `request_step` while returning [`StepPoll::DrainDeferred`] as soon as a deferred
    /// commit boundary enters `self.deferred_backend`.
    async fn poll_broker_until_deferred<F, T>(&mut self, fut: std::pin::Pin<&mut F>) -> StepPoll<T>
    where
        F: Future<Output = T>,
    {
        if self.control.is_stopping() {
            return StepPoll::Stop(ShutdownDisposition::Clean);
        }

        self.poll_broker_step(fut, true).await
    }

    async fn poll_broker_step<F, T>(
        &mut self,
        mut fut: std::pin::Pin<&mut F>,
        break_on_deferred: bool,
    ) -> StepPoll<T>
    where
        F: Future<Output = T>,
    {
        loop {
            let probe_deadline = self.sync_probe_deadline();

            tokio::select! {
                biased;

                () = self.control.wait_shutdown() => {
                    return StepPoll::Stop(ShutdownDisposition::Clean);
                }
                be_res = self.sockets.backend.reader.read_frame() => {
                    let frame = match be_res {
                        Ok(Some(f)) => f,
                        Ok(None) => return StepPoll::Stop(ShutdownDisposition::Clean),
                        Err(err) => return StepPoll::Stop(ShutdownDisposition::Error(err)),
                    };
                    match self.handle_backend_frame(frame).await {
                        Ok(LoopAction::Continue) => {
                            if break_on_deferred && !self.deferred_backend.is_empty() {
                                return StepPoll::DrainDeferred;
                            }
                        }
                        Ok(LoopAction::Stop(disp)) => return StepPoll::Stop(disp),
                        Err(err) => return StepPoll::Stop(ShutdownDisposition::Error(err)),
                    }
                }
                () = sleep_until(probe_deadline.unwrap_or_else(Instant::now)), if probe_deadline.is_some() => {
                    self.probe_deadline = None;
                    self.poll_lock_wait().await;
                }
                val = &mut fut => {
                    return StepPoll::Ready(val);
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
                    self.bound_peer(),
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
        let peer = self.bound_peer();

        while let Some(step) = faults::drain_next_pending_item(
            peer,
            &self.control,
            &mut self.sockets.client.writer,
            &mut self.deferred_backend,
        )
        .await?
        {
            match step {
                faults::PendingItemStep::Continued => {}
                faults::PendingItemStep::CommitSite(site) => {
                    if let LoopAction::Stop(disp) = self.resolve_commit_site(site).await? {
                        return Ok(LoopAction::Stop(disp));
                    }
                }
                faults::PendingItemStep::Early(outcome) => {
                    return Ok(map_fault_outcome(outcome));
                }
            }
        }

        Ok(LoopAction::Continue)
    }

    async fn resolve_commit_site(
        &mut self,
        event: pipeline::CommitSiteEvent,
    ) -> Result<LoopAction, error::ProxyError> {
        let Some(peer) = self.bound_peer() else {
            // Unbound connections never evaluate fault rules or inject commit faults.
            let resolution = faults::apply_commit_site_action(
                None,
                &self.control.broker,
                &mut self.sockets.client.writer,
                &mut self.pipeline,
                event,
                fault::FaultAction::PassThrough,
            )
            .await?;

            return Ok(match resolution {
                faults::CommitResolution::Continue => LoopAction::Continue,
                faults::CommitResolution::AbortWithRst => {
                    LoopAction::Stop(ShutdownDisposition::AbortWithRst)
                }
                faults::CommitResolution::Disconnect => {
                    LoopAction::Stop(ShutdownDisposition::Clean)
                }
            });
        };

        let site = event.site();
        let broker = self.control.broker.clone();
        let eval_fut = broker.evaluate_site(
            peer.worker,
            site.kind,
            site.sql_fingerprint,
            site.isolation,
            fault::TxControlSite::Regular,
        );
        tokio::pin!(eval_fut);

        self.eval_state = CommitEvalState::Evaluating;
        let wait_outcome = self.poll_broker_deferring_nested(eval_fut).await;
        self.eval_state = CommitEvalState::Idle;

        let action = match wait_outcome {
            BrokerWait::Ready(res) => res?,
            BrokerWait::Stop(disp) => {
                self.deferred_backend
                    .push_front(faults::PendingBackendItem::CommitSite(event));
                return Ok(LoopAction::Stop(disp));
            }
        };

        let resolution = faults::apply_commit_site_action(
            Some(peer),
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
        let Some(peer) = self.bound_peer() else {
            self.pipeline.disarm_probe();
            return;
        };

        let Some(pid) = self.pipeline.backend_pid() else {
            self.pipeline.disarm_probe();
            return;
        };

        match self
            .control
            .broker
            .observe_blocked(peer.conn, peer.worker, pid)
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

        let flush_res = async {
            if !c_buf.is_empty() {
                b_tcp.write_all(&c_buf).await?;
            }
            if !b_buf.is_empty() {
                c_tcp.write_all(&b_buf).await?;
            }
            let _ = copy_bidirectional(&mut c_tcp, &mut b_tcp).await;

            Ok::<(), error::ProxyError>(())
        }
        .await;

        let _ = self.control.broker.detach_connection(self.conn).await;

        flush_res
    }

    async fn teardown_backend(
        self,
        disposition: ShutdownDisposition,
    ) -> Result<(), error::ProxyError> {
        drop(self.sockets.backend);

        let teardown_res = match (self.binding, self.pipeline.backend_pid()) {
            (broker::ConnectionBinding::Bound(worker), Some(pid)) => {
                self.control
                    .broker
                    .teardown_and_terminate(self.conn, worker, pid)
                    .await
            }
            _ => self.control.broker.detach_connection(self.conn).await,
        };

        let rst_res = if matches!(disposition, ShutdownDisposition::AbortWithRst) {
            faults::emit_ambiguous_commit_rst(self.sockets.client)
        } else {
            faults::emit_disconnect(self.sockets.client);
            Ok(())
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
