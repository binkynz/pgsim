//! Non-blocking background executor running out-of-band PostgreSQL control queries inside a
//! [`tokio::task::JoinSet`] so teardown polling never blocks `Status` or `Shutdown`.

use std::{sync::Arc, time::Duration};

use pgsim_core::{ids, policy::dpor::dependence};
use pgwire_core::cancel;
use tokio::{sync::oneshot, task::JoinSet};

use crate::{error, pg_control};

/// Side-effect emitted synchronously by [`super::state::BrokerState`] for [`ControlExecutor`].
pub(super) enum BrokerEffect {
    /// Query `pg_blocking_pids(pid)` for an in-flight connection probe.
    PollBlockingPids {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        dispatch_step: ids::StepIndex,
        reply: oneshot::Sender<Result<super::ObserveBlockedOutcome, error::ProxyError>>,
    },
    /// Query `pg_blocking_pids()` across all live PIDs of a blocked worker being drained.
    DrainWaiter {
        worker: ids::WorkerId,
        targets: Vec<(ids::ConnectionId, cancel::BackendPid)>,
        delay: Duration,
    },
    /// Query `pg_locks` (`step_locks`) before finalizing a completing step.
    CaptureStepLocks {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        step: ids::StepIndex,
        completion: super::StepCompletion,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    /// Terminate a PostgreSQL backend and wait until it leaves `pg_stat_activity`.
    TerminateBackend {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    /// Stop the broker event loop after current synchronous transitions complete.
    Stop,
}

/// Completed asynchronous control-plane result fed back synchronously into
/// [`super::state::BrokerState`].
pub(super) enum ControlEvent {
    BlockingPidsPolled {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        pid: cancel::BackendPid,
        dispatch_step: ids::StepIndex,
        result: Result<Vec<cancel::BackendPid>, error::ProxyError>,
        reply: oneshot::Sender<Result<super::ObserveBlockedOutcome, error::ProxyError>>,
    },
    DrainWaiterPolled {
        worker: ids::WorkerId,
        result: Result<
            Vec<(
                ids::ConnectionId,
                cancel::BackendPid,
                Vec<cancel::BackendPid>,
            )>,
            error::ProxyError,
        >,
    },
    StepLocksCaptured {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        step: ids::StepIndex,
        completion: super::StepCompletion,
        snapshot: dependence::AccessFootprint,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    TerminateFinished {
        conn: ids::ConnectionId,
        worker: ids::WorkerId,
        result: Result<(), error::ProxyError>,
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    TaskPanicked(tokio::task::JoinError),
}

/// Owns a [`JoinSet<ControlEvent>`] executing PostgreSQL control queries concurrently.
pub(super) struct ControlExecutor<C> {
    control: Arc<C>,
    teardown_timeout: Duration,
    teardown_poll_interval: Duration,
    in_flight_terminates: usize,
    tasks: JoinSet<ControlEvent>,
}

impl<C> ControlExecutor<C>
where
    C: pg_control::ControlBackend + 'static,
{
    pub(super) fn new(
        control: Arc<C>,
        teardown_timeout: Duration,
        teardown_poll_interval: Duration,
    ) -> Self {
        Self {
            control,
            teardown_timeout,
            teardown_poll_interval,
            in_flight_terminates: 0,
            tasks: JoinSet::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    pub(super) const fn has_in_flight_terminates(&self) -> bool {
        self.in_flight_terminates > 0
    }

    /// Spawns a non-`Stop` effect into the internal `JoinSet`.
    pub(super) fn spawn(&mut self, effect: BrokerEffect) {
        match effect {
            BrokerEffect::PollBlockingPids {
                conn,
                worker,
                pid,
                dispatch_step,
                reply,
            } => {
                let control = Arc::clone(&self.control);

                self.tasks.spawn(async move {
                    let result = control.blocking_pids(pid).await;

                    ControlEvent::BlockingPidsPolled {
                        conn,
                        worker,
                        pid,
                        dispatch_step,
                        result,
                        reply,
                    }
                });
            }
            BrokerEffect::DrainWaiter {
                worker,
                targets,
                delay,
            } => {
                let control = Arc::clone(&self.control);

                self.tasks.spawn(async move {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }

                    let result = Self::fetch_drain_blockers(&*control, worker, &targets).await;

                    ControlEvent::DrainWaiterPolled { worker, result }
                });
            }
            BrokerEffect::CaptureStepLocks {
                conn,
                worker,
                step,
                completion,
                reply,
            } => {
                let control = Arc::clone(&self.control);

                self.tasks.spawn(async move {
                    let snapshot = Self::capture_snapshot(&*control, worker, completion.pid).await;

                    ControlEvent::StepLocksCaptured {
                        conn,
                        worker,
                        step,
                        completion,
                        snapshot,
                        reply,
                    }
                });
            }
            BrokerEffect::TerminateBackend {
                conn,
                worker,
                pid,
                reply,
            } => {
                let control = Arc::clone(&self.control);
                let timeout = self.teardown_timeout;
                let poll_interval = self.teardown_poll_interval;
                self.in_flight_terminates = self.in_flight_terminates.saturating_add(1);

                self.tasks.spawn(async move {
                    let result = control
                        .terminate_and_wait(pid, timeout, poll_interval)
                        .await;

                    ControlEvent::TerminateFinished {
                        conn,
                        worker,
                        result,
                        reply,
                    }
                });
            }
            BrokerEffect::Stop => {}
        }
    }

    pub(super) async fn next_event(&mut self) -> Option<ControlEvent> {
        loop {
            match self.tasks.join_next().await? {
                Ok(event) => {
                    if matches!(event, ControlEvent::TerminateFinished { .. }) {
                        self.in_flight_terminates = self.in_flight_terminates.saturating_sub(1);
                    }
                    return Some(event);
                }
                Err(join_err) if join_err.is_cancelled() => continue,
                Err(join_err) => {
                    tracing::error!(%join_err, "control executor task panicked");
                    return Some(ControlEvent::TaskPanicked(join_err));
                }
            }
        }
    }

    pub(super) async fn abort_all(&mut self) {
        self.tasks.abort_all();

        while self.tasks.join_next().await.is_some() {}
        self.in_flight_terminates = 0;
    }

    async fn fetch_drain_blockers(
        control: &C,
        worker: ids::WorkerId,
        targets: &[(ids::ConnectionId, cancel::BackendPid)],
    ) -> Result<
        Vec<(
            ids::ConnectionId,
            cancel::BackendPid,
            Vec<cancel::BackendPid>,
        )>,
        error::ProxyError,
    > {
        let mut results = Vec::with_capacity(targets.len());

        for &(conn, pid) in targets {
            match control.blocking_pids(pid).await {
                Ok(raw) => results.push((conn, pid, raw)),
                Err(err) => {
                    tracing::error!(worker = %worker, pid = %pid, %err, "drain poll failed");
                    return Err(error::ProxyError::DrainPollFailed {
                        worker,
                        pid,
                        source: Arc::new(err),
                    });
                }
            }
        }

        Ok(results)
    }

    async fn capture_snapshot(
        control: &C,
        worker: ids::WorkerId,
        pid: Option<cancel::BackendPid>,
    ) -> dependence::AccessFootprint {
        let Some(pid) = pid else {
            return dependence::AccessFootprint::opaque();
        };

        match control.step_locks(pid).await {
            Ok(snapshot) => dependence::AccessFootprint::from_relation_and_advisory_locks(
                snapshot.relations,
                snapshot.advisory,
            ),
            Err(err) => {
                tracing::warn!(
                    worker = %worker,
                    pid = %pid,
                    %err,
                    "step_locks query failed; falling back to opaque footprint"
                );

                dependence::AccessFootprint::opaque()
            }
        }
    }
}
