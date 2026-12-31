//! Non-blocking background executor running out-of-band PostgreSQL control queries inside a
//! [`tokio::task::JoinSet`] so teardown polling never blocks `Status` or `Shutdown`.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pgsim_core::{clock, effect, ids, policy::dpor::dependence};
use pgwire_core::cancel;
use tokio::{sync::oneshot, task::JoinSet};

use crate::{error, pg_control};

/// Reply target satisfied once [`BrokerEffect::SyncVirtualClock`] completes.
pub(super) enum SyncClockReply {
    Caller {
        now: clock::SimTimestamp,
        reply: oneshot::Sender<Result<clock::SimTimestamp, error::ProxyError>>,
    },
    StepComplete {
        reply: oneshot::Sender<Result<(), error::ProxyError>>,
    },
    ExternalStepComplete {
        outcome: effect::ExternalStepOutcome,
        reply: oneshot::Sender<Result<effect::ExternalStepOutcome, error::ProxyError>>,
    },
}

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
    /// Update PostgreSQL `pgsim_clock.now()` / `clock_timestamp()` to `now`.
    SyncVirtualClock {
        now: clock::SimTimestamp,
        reply: SyncClockReply,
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
    VirtualClockSynced {
        result: Result<(), error::ProxyError>,
        reply: SyncClockReply,
    },
    TaskPanicked(tokio::task::JoinError),
}

/// RAII guard keeping `in_flight_terminates` accurate even if a terminate task panics or is
/// aborted.
struct InFlightTerminateGuard(Arc<AtomicUsize>);

impl InFlightTerminateGuard {
    /// Increments `counter` and returns a guard that decrements it on drop.
    fn enter(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(counter))
    }
}

impl Drop for InFlightTerminateGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Owns a [`JoinSet<ControlEvent>`] executing PostgreSQL control queries concurrently.
pub(super) struct ControlExecutor<C> {
    control: Arc<C>,
    teardown_timeout: Duration,
    teardown_poll_interval: Duration,
    in_flight_terminates: Arc<AtomicUsize>,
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
            in_flight_terminates: Arc::new(AtomicUsize::new(0)),
            tasks: JoinSet::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    pub(super) fn has_in_flight_terminates(&self) -> bool {
        self.in_flight_terminates.load(Ordering::Acquire) > 0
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
                let terminate_guard = InFlightTerminateGuard::enter(&self.in_flight_terminates);

                self.tasks.spawn(async move {
                    let _terminate_guard = terminate_guard;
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
            BrokerEffect::SyncVirtualClock { now, reply } => {
                let control = Arc::clone(&self.control);

                self.tasks.spawn(async move {
                    let result = control.sync_virtual_clock(now).await;

                    ControlEvent::VirtualClockSynced { result, reply }
                });
            }
            BrokerEffect::Stop => {}
        }
    }

    pub(super) async fn next_event(&mut self) -> Option<ControlEvent> {
        loop {
            match self.tasks.join_next().await? {
                Ok(event) => return Some(event),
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

#[cfg(test)]
mod tests {
    use pgsim_core::fault;

    use super::*;

    struct PanicTerminateControl;

    impl pg_control::ControlBackend for PanicTerminateControl {
        fn doctor(
            &self,
        ) -> pg_control::BoxFuture<'_, Result<pg_control::DoctorReport, error::ProxyError>>
        {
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
        ) -> pg_control::BoxFuture<'_, Result<pg_control::LockSnapshot, error::ProxyError>>
        {
            Box::pin(async { Ok(pg_control::LockSnapshot::default()) })
        }

        fn terminate_and_wait(
            &self,
            _pid: cancel::BackendPid,
            _timeout: Duration,
            _poll_interval: Duration,
        ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
            Box::pin(async {
                panic!("simulated terminate_and_wait panic");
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
            _now: clock::SimTimestamp,
        ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn panicked_terminate_task_decrements_in_flight_terminates_to_zero() {
        let mut exec = ControlExecutor::new(
            Arc::new(PanicTerminateControl),
            Duration::from_millis(50),
            Duration::from_millis(5),
        );
        let (reply_tx, _reply_rx) = oneshot::channel();

        exec.spawn(BrokerEffect::TerminateBackend {
            conn: ids::ConnectionId(1),
            worker: ids::WorkerId(1),
            pid: cancel::BackendPid(42),
            reply: reply_tx,
        });
        assert!(exec.has_in_flight_terminates());

        let event = exec.next_event().await;
        assert!(matches!(event, Some(ControlEvent::TaskPanicked(_))));
        assert!(!exec.has_in_flight_terminates());
        assert_eq!(exec.in_flight_terminates.load(Ordering::Acquire), 0);
    }
}
