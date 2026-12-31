use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use pgsim_core::{choice, coordinator, error as core_error, fault, ids, observer, policy, trace};
use pgwire_core::{backend, cancel};
use tokio::sync::oneshot;

use super::*;
use crate::{error, test_support};

const TEST_WAIT_TIMEOUT: Duration = Duration::from_secs(1);
const TEST_RESPONSIVE_TIMEOUT: Duration = Duration::from_millis(200);
const TEST_QUIESCENCE_LONG_TIMEOUT: Duration = Duration::from_secs(5);
const TEST_QUIESCENCE_SHORT_TIMEOUT: Duration = Duration::from_millis(20);
const TEST_QUIESCENCE_PAST_DEADLINE: Duration = Duration::from_millis(25);
const TEST_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(17);
const TEST_DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(5);
const TEST_DRAIN_DELAY: Duration = Duration::from_millis(20);
const TEST_DRAIN_DELAY_MIN_ELAPSED: Duration = Duration::from_millis(15);
const TEST_TERMINATE_FAIL_DELAY: Duration = Duration::from_millis(10);
const TEST_TERMINATE_SIBLING_DELAY: Duration = Duration::from_millis(40);

fn idle_completion(pid: Option<cancel::BackendPid>) -> StepCompletion {
    StepCompletion {
        pid,
        tx_status: backend::TransactionStatus::Idle,
        tx_transition: StepTxTransition::Normal,
        wire_signals: UnitWireSignals::default(),
        sql_fingerprint: None,
    }
}

#[tokio::test]
async fn broker_exits_when_external_handles_drop() {
    let (broker, handle) = test_support::make_broker(Arc::new(test_support::StubControl::new()));
    let task = tokio::spawn(broker.run());
    drop(handle);

    let out = tokio::time::timeout(TEST_WAIT_TIMEOUT, task)
        .await
        .expect("broker should exit when all handles drop")
        .unwrap();
    assert!(out.outcome.is_ok());
}

#[tokio::test]
async fn teardown_failure_preserves_exact_error_variant() {
    let control = Arc::new(test_support::StubControl::with_fail_teardown(true));
    let (broker, handle) = test_support::make_broker(control);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(101);

    let task = tokio::spawn(broker.run());
    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    handle.register_worker(w2).await.unwrap();

    let err = handle
        .teardown_and_terminate(c1, w1, pid1)
        .await
        .unwrap_err();
    assert!(matches!(err, error::ProxyError::TeardownTimeout { .. }));

    let broker_err = task.await.unwrap().outcome.unwrap_err();
    assert!(
        matches!(broker_err, error::ProxyError::TeardownTimeout { .. }),
        "expected exact TeardownTimeout preserved, got {broker_err:?}"
    );
}

#[tokio::test]
async fn dropped_step_grant_receiver_does_not_deadlock_sibling() {
    let (_shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, _shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);

    let c1 = state.test_attach(w1, None);
    let c2 = state.test_attach(w2, None);

    let (tx1, rx1) = oneshot::channel();
    drop(rx1);
    let (tx2, rx2) = oneshot::channel();

    state.test_enqueue_waiter(c1, w1, None, tx1);
    state.test_enqueue_waiter(c2, w2, None, tx2);
    let _ = state.test_pump();

    assert!(rx2.await.unwrap().is_ok());
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );
}

#[tokio::test]
async fn sibling_connection_and_pending_done_prevent_premature_done() {
    let control = Arc::new(test_support::StubControl::new());
    let (broker, handle) = test_support::make_broker(control);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid_a = cancel::BackendPid(201);
    let pid_b = cancel::BackendPid(202);

    let task = tokio::spawn(broker.run());
    let c_a = handle.attach_connection(w1, Some(pid_a)).await.unwrap();
    let c_b = handle.attach_connection(w1, Some(pid_b)).await.unwrap();
    handle.register_worker(w2).await.unwrap();

    handle.mark_done(w1).await.unwrap();
    assert_ne!(
        handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::Done)
    );

    handle.detach_connection(c_a).await.unwrap();
    assert_ne!(
        handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::Done)
    );

    let w2_step = {
        let h = handle.clone();
        let c_w2 = h.attach_connection(w2, None).await.unwrap();
        tokio::spawn(async move { h.request_step(c_w2, w2, None).await })
    };
    handle.detach_connection(c_b).await.unwrap();

    assert_eq!(
        handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::Done)
    );
    tokio::time::timeout(TEST_WAIT_TIMEOUT, w2_step)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    handle.shutdown().await.unwrap();
    task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn drain_waiter_polls_blocking_pids_and_emits_wakeup() {
    let obs = test_support::RecordingObserver::default();
    let control = Arc::new(test_support::StubControl::new());
    let (broker, handle) =
        test_support::make_broker_with_observer(Arc::clone(&control), obs.clone());
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(301);
    let pid2 = cancel::BackendPid(302);

    let task = tokio::spawn(broker.run());
    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    let c2 = handle.attach_connection(w2, Some(pid2)).await.unwrap();

    handle.request_step(c2, w2, Some(pid2)).await.unwrap();
    *control.blocking_pids.lock().unwrap() = vec![pid1];
    assert_eq!(
        handle.observe_blocked(c2, w2, pid2).await.unwrap(),
        ObserveBlockedOutcome::Blocked
    );

    *control.blocking_pids.lock().unwrap() = Vec::new();
    handle.teardown_and_terminate(c1, w1, pid1).await.unwrap();

    tokio::time::timeout(TEST_WAIT_TIMEOUT, async {
        loop {
            if handle.status().await.unwrap().workers.get(&w2)
                == Some(&coordinator::WorkerState::Runnable)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("w2 should be drained and kept Runnable while its PG step is still active");

    // Once w2's unblocked PostgreSQL step finishes, complete_step records it and parks w2.
    handle
        .complete_step(c2, w2, idle_completion(Some(pid2)))
        .await
        .unwrap();
    assert_eq!(
        handle.status().await.unwrap().workers.get(&w2),
        Some(&coordinator::WorkerState::Parked)
    );

    handle.shutdown().await.unwrap();
    let outcome = task.await.unwrap().outcome.unwrap();
    assert!(control.blocking_calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        outcome
            .trace
            .events()
            .iter()
            .filter(
                |e| matches!(e, trace::TraceEvent::WakeupObserved { worker, .. } if *worker == w2)
            )
            .count(),
        1
    );
    assert_eq!(
        outcome
            .trace
            .events()
            .iter()
            .filter(|e| matches!(e, trace::TraceEvent::Step { worker, .. } if *worker == w2))
            .count(),
        1
    );
    assert_eq!(obs.snapshot(), outcome.trace.events());
}

#[tokio::test]
async fn drain_poll_error_preserves_drain_poll_failed_variant() {
    let control = Arc::new(test_support::StubControl::new());
    let (broker, handle) = test_support::make_broker(Arc::clone(&control));
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(601);
    let pid2 = cancel::BackendPid(602);

    let task = tokio::spawn(broker.run());
    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    let c2 = handle.attach_connection(w2, Some(pid2)).await.unwrap();

    handle.request_step(c2, w2, Some(pid2)).await.unwrap();
    *control.blocking_pids.lock().unwrap() = vec![pid1];
    assert_eq!(
        handle.observe_blocked(c2, w2, pid2).await.unwrap(),
        ObserveBlockedOutcome::Blocked
    );

    control.fail_blocking.store(true, Ordering::SeqCst);
    handle.teardown_and_terminate(c1, w1, pid1).await.unwrap();

    let err = tokio::time::timeout(TEST_WAIT_TIMEOUT, task)
        .await
        .expect("broker should stop immediately on drain poll failure")
        .unwrap()
        .outcome
        .unwrap_err();
    assert!(matches!(err, error::ProxyError::DrainPollFailed { .. }));
}

#[tokio::test]
async fn status_and_shutdown_stay_responsive_during_slow_teardown() {
    let (stub, entered, release) = test_support::StubControl::gated();
    let (broker, handle) = test_support::make_broker(Arc::new(stub));
    let w1 = ids::WorkerId(1);
    let pid1 = cancel::BackendPid(777);

    let task = tokio::spawn(broker.run());
    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();

    let teardown = {
        let h = handle.clone();
        tokio::spawn(async move { h.teardown_and_terminate(c1, w1, pid1).await })
    };

    tokio::time::timeout(TEST_WAIT_TIMEOUT, entered.notified())
        .await
        .expect("teardown should enter ControlExecutor");

    // Status must answer immediately even while terminate_and_wait is blocked!
    let status = tokio::time::timeout(TEST_RESPONSIVE_TIMEOUT, handle.status())
        .await
        .expect("status must not be blocked by in-flight teardown")
        .unwrap();
    assert_eq!(
        status.workers.get(&w1),
        Some(&coordinator::WorkerState::Terminating)
    );

    release.notify_waiters();
    teardown.await.unwrap().unwrap();
    handle.shutdown().await.unwrap();
    task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn schedule_diverged_preserves_policy_and_drains_teardown() {
    let control = Arc::new(test_support::StubControl::new());
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Scripted,
    );
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(901);
    let coord = coordinator::Coordinator::with_observer(
        policy::scripted::Scripted::new(vec![w2]),
        observer::Noop,
    );
    let (broker, handle) = SimBroker::new(cfg, coord, fault::NoFaults, control);
    let mut shutdown_rx = handle.subscribe_shutdown();
    let task = tokio::spawn(broker.run());

    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();

    let step_err = handle.request_step(c1, w1, Some(pid1)).await.unwrap_err();
    assert!(matches!(
        step_err,
        error::ProxyError::Core(core_error::CoreError::ScheduleDiverged {
            expected: Some(w),
        }) if w == w2
    ));

    assert_eq!(*shutdown_rx.borrow_and_update(), ShutdownSignal::Stopping);

    let choice_err = handle
        .choose(w1, choice::ChoiceDomain::new(2).unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        choice_err,
        error::ProxyError::Core(core_error::CoreError::ScheduleDiverged { .. })
    ));

    // Teardown still executes while draining so live PostgreSQL backends never leak.
    handle.teardown_and_terminate(c1, w1, pid1).await.unwrap();

    handle.shutdown().await.unwrap();
    let run_out = tokio::time::timeout(TEST_WAIT_TIMEOUT, task)
        .await
        .expect("broker should terminate after shutdown in draining mode")
        .unwrap();
    assert!(matches!(
        run_out.outcome.unwrap_err(),
        error::ProxyError::Core(core_error::CoreError::ScheduleDiverged {
            expected: Some(w),
        }) if w == w2
    ));
    let _recovered_policy: policy::scripted::Scripted = run_out.policy;
}

#[tokio::test]
async fn sleep_set_pruned_preserves_dpor_policy_on_exit() {
    let control = Arc::new(test_support::StubControl::new());
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(911);
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap())
        .with_max_steps(std::num::NonZeroUsize::new(1).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let (broker, handle) = SimBroker::new(cfg, coord, fault::NoFaults, control);
    let task = tokio::spawn(broker.run());

    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    handle.register_worker(w2).await.unwrap();

    handle.request_step(c1, w1, Some(pid1)).await.unwrap();
    handle
        .complete_step(c1, w1, idle_completion(Some(pid1)))
        .await
        .unwrap();

    let err = handle.request_step(c1, w1, Some(pid1)).await.unwrap_err();
    assert!(matches!(
        err,
        error::ProxyError::Core(core_error::CoreError::MaxStepsExceeded { max_steps: 1 })
    ));

    handle.teardown_and_terminate(c1, w1, pid1).await.unwrap();
    handle.shutdown().await.unwrap();

    let run_out = task.await.unwrap();
    assert!(matches!(
        run_out.outcome.unwrap_err(),
        error::ProxyError::Core(core_error::CoreError::MaxStepsExceeded { max_steps: 1 })
    ));
    let trace = run_out.policy.build_trace(&[]);
    assert_eq!(trace.steps().len(), 1);
    assert_eq!(trace.steps()[0].worker, w1);
}

#[tokio::test]
async fn choice_diverged_drains_teardown_and_fails_broker_on_shutdown() {
    let control = Arc::new(test_support::StubControl::new());
    let (broker, handle) = test_support::make_broker(control);
    let broker = broker.with_choice_oracle(choice::ScriptedChoices::new(Vec::new()));
    let w1 = ids::WorkerId(1);
    let pid1 = cancel::BackendPid(921);
    let d2 = choice::ChoiceDomain::new(2).unwrap();
    let mut shutdown_rx = handle.subscribe_shutdown();
    let task = tokio::spawn(broker.run());

    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    let err = handle.choose(w1, d2).await.unwrap_err();
    assert!(matches!(
        err,
        error::ProxyError::Core(core_error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(0),
        })
    ));
    assert_eq!(*shutdown_rx.borrow_and_update(), ShutdownSignal::Stopping);

    handle.teardown_and_terminate(c1, w1, pid1).await.unwrap();
    handle.shutdown().await.unwrap();

    let broker_err = task.await.unwrap().outcome.unwrap_err();
    assert!(matches!(
        broker_err,
        error::ProxyError::Core(core_error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(0),
        })
    ));
}

#[tokio::test]
async fn do_choose_rejects_done_worker_without_advancing_oracle() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let d2 = choice::ChoiceDomain::new(2).unwrap();

    state.test_ensure_registered(w1);
    state.test_mark_done(w1).unwrap();

    let err = state.test_choose(w1, d2).unwrap_err();
    assert!(matches!(
        err,
        error::ProxyError::Core(core_error::CoreError::InvalidWorkerState { .. })
    ));
}

#[tokio::test]
async fn dropped_waiter_does_not_record_phantom_dpor_pick() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);

    let c1 = state.test_attach(w1, None);
    let c2 = state.test_attach(w2, None);

    let (tx1, rx1) = oneshot::channel();
    drop(rx1);
    let (tx2, rx2) = oneshot::channel();
    state.test_enqueue_waiter(c1, w1, None, tx1);
    state.test_enqueue_waiter(c2, w2, None, tx2);
    let _ = state.test_pump();

    assert!(rx2.await.unwrap().is_ok());
    let trace = state.test_policy().build_trace(&[]);
    assert_eq!(trace.steps().len(), 1);
    assert_eq!(trace.steps()[0].worker, w2);
}

#[tokio::test]
async fn terminate_active_sibling_releases_in_flight_while_idle_sibling_preserves_it() {
    let control = Arc::new(test_support::StubControl::new());
    let (broker, handle) = test_support::make_broker(control);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid_active = cancel::BackendPid(931);
    let pid_idle = cancel::BackendPid(932);
    let pid_w2 = cancel::BackendPid(933);

    let task = tokio::spawn(broker.run());
    let c_active = handle
        .attach_connection(w1, Some(pid_active))
        .await
        .unwrap();
    let c_idle = handle.attach_connection(w1, Some(pid_idle)).await.unwrap();
    let c_w2 = handle.attach_connection(w2, Some(pid_w2)).await.unwrap();

    handle
        .request_step(c_active, w1, Some(pid_active))
        .await
        .unwrap();

    let w2_step = {
        let h = handle.clone();
        tokio::spawn(async move { h.request_step(c_w2, w2, Some(pid_w2)).await })
    };
    tokio::task::yield_now().await;

    handle
        .teardown_and_terminate(c_idle, w1, pid_idle)
        .await
        .unwrap();
    assert_eq!(
        handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::InFlight)
    );
    assert!(!w2_step.is_finished());

    handle
        .teardown_and_terminate(c_active, w1, pid_active)
        .await
        .unwrap();
    tokio::time::timeout(TEST_WAIT_TIMEOUT, w2_step)
        .await
        .expect("w2 should be unblocked once active sibling PID terminates")
        .unwrap()
        .unwrap();

    handle.shutdown().await.unwrap();
    task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn external_observer_and_outcome_trace_match_one_to_one() {
    let obs = test_support::RecordingObserver::default();
    let control = Arc::new(test_support::StubControl::new());
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let w1 = ids::WorkerId(1);
    let pid1 = cancel::BackendPid(801);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        obs.clone(),
    );
    let plan = fault::FaultPlan::single(
        fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::SerializationFailure,
        },
        fault::FaultPolicy::permissive(),
    );
    let (broker, handle) = SimBroker::new(cfg, coord, plan, control);
    let task = tokio::spawn(broker.run());

    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    handle.request_step(c1, w1, Some(pid1)).await.unwrap();
    let action = handle
        .evaluate_site(
            w1,
            fault::SiteKind::ExecutableQuery,
            None,
            None,
            fault::TxControlSite::Regular,
        )
        .await
        .unwrap();
    assert_eq!(
        action.fault_kind(),
        Some(fault::FaultKind::SerializationFailure)
    );
    handle
        .complete_step(c1, w1, idle_completion(Some(pid1)))
        .await
        .unwrap();
    handle.teardown_and_terminate(c1, w1, pid1).await.unwrap();
    handle.shutdown().await.unwrap();

    let outcome = task.await.unwrap().outcome.unwrap();
    assert_eq!(obs.snapshot(), outcome.trace.events());
}

#[tokio::test]
async fn done_pending_completes_when_last_terminating_conn_finishes_after_sibling_detach() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let pid_a = cancel::BackendPid(1101);

    let conn_a = state.test_attach(w1, Some(pid_a));
    let conn_b = state.test_attach(w1, None);
    state.test_mark_done(w1).unwrap();

    // Start terminating conn_a while conn_b is still live -> worker stays Parked.
    let (term_tx, term_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::TeardownAndTerminate {
            conn: conn_a,
            worker: w1,
            pid: pid_a,
            reply: term_tx,
        },
    ));
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );

    // Detach conn_b while conn_a is still terminating.
    let (detach_tx, detach_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::DetachConnection {
            conn: conn_b,
            reply: detach_tx,
        },
    ));
    detach_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );

    // Finish terminating conn_a -> done_pending must be consumed and worker transitions to Done.
    let _ = state.handle_control_event(effects::ControlEvent::TerminateFinished {
        conn: conn_a,
        worker: w1,
        result: Ok(()),
        reply: term_tx_reply(),
    });
    drop(term_rx);
    assert_eq!(state.worker_state(w1), Some(coordinator::WorkerState::Done));
}

fn term_tx_reply() -> oneshot::Sender<Result<(), error::ProxyError>> {
    let (tx, _rx) = oneshot::channel();
    tx
}

#[tokio::test]
async fn stale_blocking_poll_and_drain_pid_reuse_are_ignored() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(1201);
    let pid2 = cancel::BackendPid(1202);

    let c1 = state.test_attach(w1, Some(pid1));
    let c2 = state.test_attach(w2, Some(pid2));

    let (tx1, rx1) = oneshot::channel();
    state.test_enqueue_waiter(c1, w1, Some(pid1), tx1);
    let _ = state.test_pump();
    rx1.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );

    // Late poll from a previous step (step 99 != active step 0) must be ignored.
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c1,
        worker: w1,
        pid: pid1,
        dispatch_step: ids::StepIndex(99),
        result: Ok(vec![pid2]),
        reply: reply_tx,
    });
    assert_eq!(
        reply_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Unblocked
    );
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );

    // Enqueueing a waiter with a PID already owned by c1 preserves the pid_index bijection.
    let c1_reused = state.test_attach(w1, None);
    let (reuse_tx, _reuse_rx) = oneshot::channel();
    state.test_enqueue_waiter(c1_reused, w1, Some(pid1), reuse_tx);
    state.assert_invariants();

    // Mark w2 blocked on w1, then deliver a drain poll for a detached/reused (c2, pid1).
    let (c2_step_tx, _c2_step_rx) = oneshot::channel();
    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::DetachConnection {
            conn: c1,
            reply: c2_step_tx,
        },
    ));
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c2,
        worker: w2,
        pid: pid2,
        dispatch_step: ids::StepIndex(99),
        result: Ok(vec![pid1]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Unblocked
    );
}

#[test]
fn clone_fatal_preserves_teardown_and_drain_variants() {
    let inner = Arc::new(error::ProxyError::BrokerClosed);
    let drain = Arc::new(error::ProxyError::DrainPollFailed {
        worker: ids::WorkerId(1),
        pid: cancel::BackendPid(42),
        source: Arc::clone(&inner),
    });
    let cloned_drain = error::ProxyError::clone_fatal(&drain);
    assert!(matches!(
        cloned_drain,
        error::ProxyError::DrainPollFailed {
            worker: ids::WorkerId(1),
            pid: cancel::BackendPid(42),
            ..
        }
    ));
    assert!(cloned_drain.is_fatal_teardown());

    const SAMPLE_TEARDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(10);

    let timeout_err = Arc::new(error::ProxyError::TeardownTimeout {
        pid: cancel::BackendPid(42),
        timeout: SAMPLE_TEARDOWN_TIMEOUT,
    });
    let cloned_timeout = error::ProxyError::clone_fatal(&timeout_err);
    assert!(matches!(
        cloned_timeout,
        error::ProxyError::TeardownTimeout { .. }
    ));
    assert!(cloned_timeout.is_fatal_teardown());
    let _ = inner;
}

#[tokio::test]
async fn control_executor_panic_fails_broker_with_task_join() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let panicked = tokio::spawn(async { panic!("boom") }).await.unwrap_err();
    let effects = state.handle_control_event(effects::ControlEvent::TaskPanicked(panicked));
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, effects::BrokerEffect::Stop))
    );
    let out = state.into_run_output();
    assert!(matches!(out.outcome, Err(error::ProxyError::TaskJoin(_))));
}

#[tokio::test]
async fn finish_drain_waiter_does_not_overwrite_in_flight_or_park_unblocked_step() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(501);
    let pid2 = cancel::BackendPid(502);
    let c1 = state.test_attach(w1, Some(pid1));
    let c2 = state.test_attach(w2, Some(pid2));

    let (w1_tx, w1_rx) = oneshot::channel();
    state.test_enqueue_waiter(c1, w1, Some(pid1), w1_tx);
    let _ = state.test_pump();
    assert!(w1_rx.await.unwrap().is_ok());
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );

    // Late DrainWaiterPolled for an InFlight worker must not overwrite InFlight -> Runnable.
    let _ = state.handle_control_event(effects::ControlEvent::DrainWaiterPolled {
        worker: w1,
        result: Ok(vec![(c1, pid1, Vec::new())]),
    });
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );

    // Mark w1 blocked on w2, then unblock via DrainWaiterPolled with a waiting w2.
    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c1,
        worker: w1,
        pid: pid1,
        dispatch_step: ids::StepIndex::ZERO,
        result: Ok(vec![pid2]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Blocked
    );
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Blocked)
    );

    let (w2_tx, mut w2_rx) = oneshot::channel();
    state.test_enqueue_waiter(c2, w2, Some(pid2), w2_tx);
    let _ = state.handle_control_event(effects::ControlEvent::DrainWaiterPolled {
        worker: w1,
        result: Ok(vec![(c1, pid1, Vec::new())]),
    });
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Runnable)
    );
    assert!(
        w2_rx.try_recv().is_err(),
        "w2 must not run concurrently while unblocked w1 step is still active"
    );

    // Completing w1's still-running step must be recorded and then grant w2.
    let (done_tx, done_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn: c1,
        worker: w1,
        completion: idle_completion(Some(pid1)),
        reply: done_tx,
    }));
    done_rx.await.unwrap().unwrap();
    assert!(w2_rx.await.unwrap().is_ok());
}

#[tokio::test]
async fn detach_blocked_conn_with_live_sibling_clears_wait_state() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(601);
    let pid2 = cancel::BackendPid(602);
    let c1 = state.test_attach(w1, Some(pid1));
    let _c1_sibling = state.test_attach(w1, None);
    let _c2 = state.test_attach(w2, Some(pid2));

    let (w1_tx, w1_rx) = oneshot::channel();
    state.test_enqueue_waiter(c1, w1, Some(pid1), w1_tx);
    let _ = state.test_pump();
    assert!(w1_rx.await.unwrap().is_ok());

    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c1,
        worker: w1,
        pid: pid1,
        dispatch_step: ids::StepIndex::ZERO,
        result: Ok(vec![pid2]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Blocked
    );

    let (detach_tx, detach_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::DetachConnection {
            conn: c1,
            reply: detach_tx,
        },
    ));
    detach_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );
}

#[tokio::test]
async fn blocking_poll_ignored_while_capture_step_locks_in_flight() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = Duration::ZERO;
    let cfg = BrokerConfig::new(proxy_cfg, ids::Seed(1), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(701);
    let pid2 = cancel::BackendPid(702);
    let c1 = state.test_attach(w1, Some(pid1));
    let _c2 = state.test_attach(w2, Some(pid2));

    let (w1_tx, w1_rx) = oneshot::channel();
    state.test_enqueue_waiter(c1, w1, Some(pid1), w1_tx);
    let _ = state.test_pump();
    assert!(w1_rx.await.unwrap().is_ok());

    let (done_tx, _done_rx) = oneshot::channel();
    let spawned = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn: c1,
        worker: w1,
        completion: idle_completion(Some(pid1)),
        reply: done_tx,
    }));
    assert!(
        spawned
            .iter()
            .any(|e| matches!(e, effects::BrokerEffect::CaptureStepLocks { .. }))
    );

    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c1,
        worker: w1,
        pid: pid1,
        dispatch_step: ids::StepIndex::ZERO,
        result: Ok(vec![pid2]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Unblocked
    );
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );
}

#[tokio::test]
async fn step_metadata_preserves_blocked_by_before_wakeup_clears_edges() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(801);
    let pid2 = cancel::BackendPid(802);
    let c1 = state.test_attach(w1, Some(pid1));
    let _c2 = state.test_attach(w2, Some(pid2));

    let (w1_tx, w1_rx) = oneshot::channel();
    state.test_enqueue_waiter(c1, w1, Some(pid1), w1_tx);
    let _ = state.test_pump();
    assert!(w1_rx.await.unwrap().is_ok());

    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c1,
        worker: w1,
        pid: pid1,
        dispatch_step: ids::StepIndex::ZERO,
        result: Ok(vec![pid2]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Blocked
    );
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Blocked)
    );

    let (done_tx, done_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn: c1,
        worker: w1,
        completion: idle_completion(Some(pid1)),
        reply: done_tx,
    }));
    done_rx.await.unwrap().unwrap();

    let out = state.into_run_output().outcome.unwrap();
    let step_meta = out.trace.events().iter().find_map(|ev| match ev {
        trace::TraceEvent::Step {
            worker,
            meta: Some(meta),
            ..
        } if *worker == w1 => Some(meta),
        _ => None,
    });
    let meta = step_meta.expect("expected StepMetadata on completed blocked worker step");
    assert_eq!(meta.blocked_by, vec![w2]);
}

#[tokio::test]
async fn step_quiescence_waits_for_second_worker_and_records_both_enabled() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_LONG_TIMEOUT;
    let cfg = BrokerConfig::new(
        proxy_cfg,
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let c1 = state.test_attach(w1, None);
    let c2 = state.test_attach(w2, None);

    // W1 arrives first: broker must wait for W2 and arm an arrival deadline.
    let (tx1, mut rx1) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c1,
        worker: w1,
        pid: None,
        reply: tx1,
    }));
    assert!(
        rx1.try_recv().is_err(),
        "W1 must wait for non-parked sibling W2 in WaitAndRelationLocks mode"
    );
    assert!(state.arrival_deadline().is_some());

    // W2 arrives before timeout: deadline clears immediately and both are enabled.
    let (tx2, _rx2) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c2,
        worker: w2,
        pid: None,
        reply: tx2,
    }));
    assert!(state.arrival_deadline().is_none());
    assert!(rx1.try_recv().is_ok());

    let trace = state.test_policy().build_trace(&[]);
    assert_eq!(trace.steps().len(), 1);
    let enabled: Vec<ids::WorkerId> = trace.steps()[0].enabled.iter().copied().collect();
    assert_eq!(enabled, vec![w1, w2]);
}

#[tokio::test]
async fn step_quiescence_does_not_wait_for_explicitly_parked_worker() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_LONG_TIMEOUT;
    let cfg = BrokerConfig::new(
        proxy_cfg,
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let c1 = state.test_attach(w1, None);
    let _c2 = state.test_attach(w2, None);

    let (park_tx, park_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Parked {
        worker: w2,
        reply: park_tx,
    }));
    park_rx.await.unwrap().unwrap();

    let (tx1, mut rx1) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c1,
        worker: w1,
        pid: None,
        reply: tx1,
    }));
    assert!(state.arrival_deadline().is_none());
    assert!(rx1.try_recv().unwrap().is_ok());

    // Unparking W2 clears explicit park, so subsequent step waits again.
    let (done_tx, done_rx) = oneshot::channel();
    let effects = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn: c1,
        worker: w1,
        completion: idle_completion(None),
        reply: done_tx,
    }));
    for effect in effects {
        if let effects::BrokerEffect::CaptureStepLocks {
            conn,
            worker,
            step,
            completion,
            reply,
        } = effect
        {
            let _ = state.handle_control_event(effects::ControlEvent::StepLocksCaptured {
                conn,
                worker,
                step,
                completion,
                snapshot: policy::dpor::dependence::AccessFootprint::empty(),
                reply,
            });
        }
    }
    done_rx.await.unwrap().unwrap();

    let (unpark_tx, unpark_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(
        handle::LifecycleCmd::Unparked {
            worker: w2,
            reply: unpark_tx,
        },
    ));
    unpark_rx.await.unwrap().unwrap();

    let (tx1_b, mut rx1_b) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c1,
        worker: w1,
        pid: None,
        reply: tx1_b,
    }));
    assert!(state.arrival_deadline().is_some());
    assert!(rx1_b.try_recv().is_err());
}

#[tokio::test]
async fn step_quiescence_times_out_for_stalled_non_parked_worker() {
    let control = Arc::new(test_support::StubControl::new());
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_SHORT_TIMEOUT;
    let cfg = BrokerConfig::new(
        proxy_cfg,
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let (broker, handle) = SimBroker::new(cfg, coord, fault::NoFaults, control);
    let task = tokio::spawn(broker.run());
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let c1 = handle.attach_connection(w1, None).await.unwrap();
    handle.register_worker(w2).await.unwrap();

    tokio::time::timeout(TEST_WAIT_TIMEOUT, handle.request_step(c1, w1, None))
        .await
        .expect("W1 must proceed after step_arrival_timeout when W2 stalls")
        .unwrap();

    handle.shutdown().await.unwrap();
    let out = task.await.unwrap();
    out.outcome.unwrap();
    let trace = out.policy.build_trace(&[]);
    assert_eq!(trace.steps().len(), 1);
    assert_eq!(trace.steps()[0].worker, w1);
}

#[tokio::test]
async fn step_quiescence_does_not_wait_for_done_or_blocked_worker() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_LONG_TIMEOUT;
    let cfg = BrokerConfig::new(
        proxy_cfg,
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let pid1 = cancel::BackendPid(1401);
    let pid2 = cancel::BackendPid(1402);

    let c1 = state.test_attach(w1, Some(pid1));
    let c2 = state.test_attach(w2, Some(pid2));
    state.test_ensure_registered(w3);

    // Mark W3 Done immediately.
    state.test_mark_done(w3).unwrap();

    // Grant W2 first (with W1 explicitly parked so W2 proceeds without delay).
    let (park_tx, park_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Parked {
        worker: w1,
        reply: park_tx,
    }));
    park_rx.await.unwrap().unwrap();

    let (tx2, rx2) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c2,
        worker: w2,
        pid: Some(pid2),
        reply: tx2,
    }));
    assert!(rx2.await.unwrap().is_ok());

    // Mark W2 Blocked on W1 so scheduler can dispatch W1 without waiting for W2 or W3.
    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c2,
        worker: w2,
        pid: pid2,
        dispatch_step: ids::StepIndex::ZERO,
        result: Ok(vec![pid1]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Blocked
    );
    assert_eq!(
        state.worker_state(w2),
        Some(coordinator::WorkerState::Blocked)
    );

    // W1 requests a step: neither Done W3 nor Blocked W2 should delay it.
    let (tx1, mut rx1) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c1,
        worker: w1,
        pid: Some(pid1),
        reply: tx1,
    }));
    assert!(state.arrival_deadline().is_none());
    assert!(rx1.try_recv().unwrap().is_ok());
}

#[tokio::test]
async fn step_quiescence_wakes_immediately_when_sibling_parks_or_marks_done_pending() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_LONG_TIMEOUT;
    let cfg = BrokerConfig::new(
        proxy_cfg,
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let c1 = state.test_attach(w1, None);
    let _c2 = state.test_attach(w2, None);

    let (tx1, mut rx1) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c1,
        worker: w1,
        pid: None,
        reply: tx1,
    }));
    assert!(state.arrival_deadline().is_some());
    assert!(rx1.try_recv().is_err());

    // W2 marks Done while still having a live connection (done_pending = true): W1 proceeds immediately.
    let (done_tx, done_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Done {
        worker: w2,
        reply: done_tx,
    }));
    done_rx.await.unwrap().unwrap();
    assert!(state.arrival_deadline().is_none());
    assert!(rx1.try_recv().unwrap().is_ok());
}

#[tokio::test]
async fn disconnect_without_mark_done_parks_worker_and_allows_retry_checkpoint_and_choose() {
    let control = Arc::new(test_support::StubControl::new());
    let (broker, handle) = test_support::make_broker(control);
    let w1 = ids::WorkerId(1);
    let pid1 = cancel::BackendPid(1501);
    let pid2 = cancel::BackendPid(1502);

    let task = tokio::spawn(broker.run());
    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    handle.request_step(c1, w1, Some(pid1)).await.unwrap();
    handle
        .complete_step(c1, w1, idle_completion(Some(pid1)))
        .await
        .unwrap();

    // Closing/RSTing w1's sole connection without mark_done() must park w1, not finalize to Done.
    handle.teardown_and_terminate(c1, w1, pid1).await.unwrap();
    assert_eq!(
        handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::Parked)
    );

    // Reconnecting on the same WorkerId allows checkpoint() and choose() and keeps scheduling intact.
    let c2 = handle.attach_connection(w1, Some(pid2)).await.unwrap();
    handle
        .checkpoint(w1, trace::CheckpointLabel::new("attempt_2").unwrap())
        .await
        .unwrap();
    let chosen = handle
        .choose(w1, choice::ChoiceDomain::new(2).unwrap())
        .await
        .unwrap();
    assert!(chosen.get() < 2);
    handle.request_step(c2, w1, Some(pid2)).await.unwrap();
    handle
        .complete_step(c2, w1, idle_completion(Some(pid2)))
        .await
        .unwrap();

    // Explicit mark_done() followed by teardown transitions w1 to terminal Done.
    handle.mark_done(w1).await.unwrap();
    handle.teardown_and_terminate(c2, w1, pid2).await.unwrap();
    assert_eq!(
        handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::Done)
    );

    handle.shutdown().await.unwrap();
    task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn should_wait_for_arrival_fails_fast_on_exhausted_strict_script() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_LONG_TIMEOUT;
    let cfg = BrokerConfig::new(proxy_cfg, ids::Seed(1), policy::ExplorationMode::Scripted);
    let coord = coordinator::Coordinator::with_observer(
        policy::scripted::Scripted::new(Vec::new()),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let c1 = state.test_attach(w1, None);
    let _c2 = state.test_attach(w2, None);

    let (tx1, mut rx1) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c1,
        worker: w1,
        pid: None,
        reply: tx1,
    }));

    assert!(
        state.arrival_deadline().is_none(),
        "exhausted strict script must not arm step quiescence deadline"
    );
    let err = rx1.try_recv().unwrap().unwrap_err();
    assert!(matches!(
        err,
        error::ProxyError::Core(core_error::CoreError::ScheduleDiverged { expected: None })
    ));
}

#[tokio::test]
async fn should_wait_for_arrival_skips_strict_prefix_when_expected_worker_is_done_pending() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.timings.prefix_arrival_timeout = TEST_QUIESCENCE_LONG_TIMEOUT;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_LONG_TIMEOUT;
    let cfg = BrokerConfig::new(proxy_cfg, ids::Seed(1), policy::ExplorationMode::Scripted);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let coord = coordinator::Coordinator::with_observer(
        policy::scripted::Scripted::new(vec![w1, w2]),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);

    let _c1 = state.test_attach(w1, Some(cancel::BackendPid(1201)));
    let c2 = state.test_attach(w2, None);
    state.test_mark_done(w1).unwrap();

    let (tx2, mut rx2) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c2,
        worker: w2,
        pid: None,
        reply: tx2,
    }));

    assert!(
        state.arrival_deadline().is_none(),
        "done_pending expected strict worker must not arm prefix arrival deadline"
    );
    let err = rx2.try_recv().unwrap().unwrap_err();
    assert!(matches!(
        err,
        error::ProxyError::Core(core_error::CoreError::ScheduleDiverged { expected: Some(w) })
            if w == w1
    ));
}

#[tokio::test(start_paused = true)]
async fn broker_run_drains_ready_request_step_before_elapsed_arrival_timeout() {
    let control = Arc::new(test_support::StubControl::new());
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    proxy_cfg.timings.step_arrival_timeout = TEST_QUIESCENCE_SHORT_TIMEOUT;
    let cfg = BrokerConfig::new(
        proxy_cfg,
        ids::Seed(1),
        policy::ExplorationMode::BoundedExhaustive,
    );
    let dpor_cfg = policy::dpor::DporConfig::new(std::num::NonZeroUsize::new(4).unwrap());
    let coord = coordinator::Coordinator::with_observer(
        policy::dpor::DporPolicy::new(dpor_cfg),
        observer::Noop,
    );
    let (broker, handle) = SimBroker::new(cfg, coord, fault::NoFaults, control);
    // Drive `broker.run()` manually so we can advance past the deadline while W2's RequestStep is
    // already queued in `cmd_rx` before the broker polls its `select!` loop again.
    let mut broker_fut = Box::pin(broker.run());
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let h1 = handle.clone();
    let attach1 = tokio::spawn(async move { h1.attach_connection(w1, None).await });
    let h2 = handle.clone();
    let attach2 = tokio::spawn(async move { h2.attach_connection(w2, None).await });
    tokio::task::yield_now().await;
    assert!(broker_fut.as_mut().poll(&mut cx).is_pending());
    let c1 = attach1.await.unwrap().unwrap();
    let c2 = attach2.await.unwrap().unwrap();

    // W1 arrives and arms the 20ms step_arrival_timeout.
    let h1 = handle.clone();
    let w1_step = tokio::spawn(async move { h1.request_step(c1, w1, None).await });
    tokio::task::yield_now().await;
    assert!(broker_fut.as_mut().poll(&mut cx).is_pending());

    // Advance mock time past the deadline without polling `broker_fut`, then queue W2 in `cmd_rx`.
    tokio::time::advance(TEST_QUIESCENCE_PAST_DEADLINE).await;
    let h2 = handle.clone();
    let w2_step = tokio::spawn(async move { h2.request_step(c2, w2, None).await });
    tokio::task::yield_now().await;

    // On the next poll, both `sleep_until(deadline)` and `cmd_rx.recv()` are ready; biased select
    // must drain W2 before firing the elapsed arrival timeout.
    assert!(broker_fut.as_mut().poll(&mut cx).is_pending());
    let task = tokio::spawn(broker_fut);

    w1_step.await.unwrap().unwrap();
    handle
        .complete_step(c1, w1, idle_completion(None))
        .await
        .unwrap();
    w2_step.await.unwrap().unwrap();
    handle
        .complete_step(c2, w2, idle_completion(None))
        .await
        .unwrap();

    handle.shutdown().await.unwrap();
    let out = task.await.unwrap();
    out.outcome.unwrap();
    let trace = out.policy.build_trace(&[]);
    let enabled: Vec<ids::WorkerId> = trace.steps()[0].enabled.iter().copied().collect();
    assert_eq!(enabled, vec![w1, w2]);
}

#[tokio::test]
async fn drain_waiter_repoll_uses_lock_poll_interval_delay() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let pid1 = cancel::BackendPid(101);
    let pid2 = cancel::BackendPid(102);
    let pid3 = cancel::BackendPid(103);

    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.timings.lock_poll_interval = TEST_LOCK_POLL_INTERVAL;
    let cfg = BrokerConfig::new(proxy_cfg, ids::Seed(1), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let c1 = state.test_attach(w1, Some(pid1));
    let c2 = state.test_attach(w2, Some(pid2));
    let _c3 = state.test_attach(w3, Some(pid3));

    let (w1_tx, w1_rx) = oneshot::channel();
    state.test_enqueue_waiter(c1, w1, Some(pid1), w1_tx);
    let _ = state.test_pump();
    assert!(w1_rx.await.unwrap().is_ok());

    let (obs_tx, _obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c1,
        worker: w1,
        pid: pid1,
        dispatch_step: ids::StepIndex::ZERO,
        result: Ok(vec![pid2]),
        reply: obs_tx,
    });

    // Complete w2's step and run TeardownAndTerminate + TerminateFinished so w1 enters drain_queue.
    let (w2_tx, w2_rx) = oneshot::channel();
    state.test_enqueue_waiter(c2, w2, Some(pid2), w2_tx);
    let _ = state.test_pump();
    assert!(w2_rx.await.unwrap().is_ok());

    let (done_tx, done_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn: c2,
        worker: w2,
        completion: idle_completion(Some(pid2)),
        reply: done_tx,
    }));
    assert!(done_rx.await.unwrap().is_ok());

    let (term_tx, term_rx) = oneshot::channel();
    let term_emitted = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::TeardownAndTerminate {
            conn: c2,
            worker: w2,
            pid: pid2,
            reply: term_tx,
        },
    ));
    let term_reply = term_emitted
        .into_iter()
        .find_map(|eff| match eff {
            effects::BrokerEffect::TerminateBackend { reply, .. } => Some(reply),
            _ => None,
        })
        .expect("expected TerminateBackend effect");
    let emitted = state.handle_control_event(effects::ControlEvent::TerminateFinished {
        conn: c2,
        worker: w2,
        result: Ok(()),
        reply: term_reply,
    });
    assert!(term_rx.await.unwrap().is_ok());

    let initial_delay = emitted.iter().find_map(|eff| match eff {
        effects::BrokerEffect::DrainWaiter { worker, delay, .. } if *worker == w1 => Some(*delay),
        _ => None,
    });
    assert_eq!(initial_delay, Some(Duration::ZERO));

    // Re-polling the same queued waiter with delayed_drain_worker == Some(w1) uses
    // lock_poll_interval instead of Duration::ZERO.
    let delayed_emitted = state.test_repump_with_drain_delay(w1);
    let repoll_delay = delayed_emitted.iter().find_map(|eff| match eff {
        effects::BrokerEffect::DrainWaiter { worker, delay, .. } if *worker == w1 => Some(*delay),
        _ => None,
    });
    assert_eq!(repoll_delay, Some(TEST_LOCK_POLL_INTERVAL));

    // Re-blocked DrainWaiterPolled on live worker w3 removes w1 from the drain queue (no tight loop).
    let emitted = state.handle_control_event(effects::ControlEvent::DrainWaiterPolled {
        worker: w1,
        result: Ok(vec![(c1, pid1, vec![pid3])]),
    });
    assert!(
        !emitted.iter().any(
            |eff| matches!(eff, effects::BrokerEffect::DrainWaiter { worker, .. } if *worker == w1)
        ),
        "re-blocked waiter must not immediately re-emit DrainWaiter in a tight loop"
    );

    // ControlExecutor must honor non-zero DrainWaiter delays.
    let control = Arc::new(test_support::StubControl::new());
    let mut executor =
        effects::ControlExecutor::new(control, TEST_WAIT_TIMEOUT, TEST_DRAIN_POLL_INTERVAL);
    let started = tokio::time::Instant::now();
    executor.spawn(effects::BrokerEffect::DrainWaiter {
        worker: w1,
        targets: vec![(c1, pid1)],
        delay: TEST_DRAIN_DELAY,
    });
    let event = executor
        .next_event()
        .await
        .expect("expected DrainWaiterPolled");
    assert!(
        matches!(event, effects::ControlEvent::DrainWaiterPolled { worker, .. } if worker == w1)
    );
    assert!(
        started.elapsed() >= TEST_DRAIN_DELAY_MIN_ELAPSED,
        "ControlExecutor did not honor DrainWaiter delay: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn terminate_failure_drains_sibling_terminate_tasks() {
    use std::sync::atomic::AtomicBool;

    struct SiblingTerminateControl {
        fail_pid: cancel::BackendPid,
        sibling_finished: Arc<AtomicBool>,
    }

    impl pg_control::ControlBackend for SiblingTerminateControl {
        fn doctor(
            &self,
        ) -> pg_control::BoxFuture<'_, Result<pg_control::DoctorReport, error::ProxyError>>
        {
            Box::pin(async {
                Ok(pg_control::DoctorReport {
                    checks: Vec::new(),
                    detected_isolation: fault::IsolationLevel::ReadCommitted,
                })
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
            pid: cancel::BackendPid,
            timeout: Duration,
            _poll_interval: Duration,
        ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
            let fail_pid = self.fail_pid;
            let sibling_finished = Arc::clone(&self.sibling_finished);
            Box::pin(async move {
                if pid == fail_pid {
                    tokio::time::sleep(TEST_TERMINATE_FAIL_DELAY).await;
                    Err(error::ProxyError::TeardownTimeout { pid, timeout })
                } else {
                    tokio::time::sleep(TEST_TERMINATE_SIBLING_DELAY).await;
                    sibling_finished.store(true, Ordering::SeqCst);
                    Ok(())
                }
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
            _now: pgsim_core::clock::SimTimestamp,
        ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
            Box::pin(async { Ok(()) })
        }
    }

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(201);
    let pid2 = cancel::BackendPid(202);
    let sibling_finished = Arc::new(AtomicBool::new(false));
    let control = Arc::new(SiblingTerminateControl {
        fail_pid: pid1,
        sibling_finished: Arc::clone(&sibling_finished),
    });

    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Scripted,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::scripted::Scripted::new(Vec::new()),
        observer::Noop,
    );
    let (broker, handle) = SimBroker::new(cfg, coord, fault::NoFaults, control);
    let broker_task = tokio::spawn(broker.run());

    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    let c2 = handle.attach_connection(w2, Some(pid2)).await.unwrap();

    let h1 = handle.clone();
    let t1 = tokio::spawn(async move { h1.teardown_and_terminate(c1, w1, pid1).await });
    let h2 = handle.clone();
    let t2 = tokio::spawn(async move { h2.teardown_and_terminate(c2, w2, pid2).await });

    assert!(t1.await.unwrap().is_err());
    assert!(
        t2.await.unwrap().is_ok(),
        "sibling terminate_and_wait must be allowed to complete"
    );
    assert!(sibling_finished.load(Ordering::SeqCst));

    let out = broker_task.await.unwrap();
    assert!(out.outcome.is_err());
}

#[tokio::test]
async fn reconnect_during_termination_unblocks_and_dispatches_waiter() {
    struct GatedTerminateControl {
        gate_pid: cancel::BackendPid,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl pg_control::ControlBackend for GatedTerminateControl {
        fn doctor(
            &self,
        ) -> pg_control::BoxFuture<'_, Result<pg_control::DoctorReport, error::ProxyError>>
        {
            Box::pin(async {
                Ok(pg_control::DoctorReport {
                    checks: Vec::new(),
                    detected_isolation: fault::IsolationLevel::ReadCommitted,
                })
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
            pid: cancel::BackendPid,
            _timeout: Duration,
            _poll_interval: Duration,
        ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
            let gate_pid = self.gate_pid;
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            Box::pin(async move {
                if pid == gate_pid {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(())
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
            _now: pgsim_core::clock::SimTimestamp,
        ) -> pg_control::BoxFuture<'_, Result<(), error::ProxyError>> {
            Box::pin(async { Ok(()) })
        }
    }

    let w1 = ids::WorkerId(1);
    let pid1 = cancel::BackendPid(301);
    let pid2 = cancel::BackendPid(302);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let control = Arc::new(GatedTerminateControl {
        gate_pid: pid1,
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let (broker, handle) = SimBroker::new(cfg, coord, fault::NoFaults, control);
    let task = tokio::spawn(broker.run());

    let c1 = handle.attach_connection(w1, Some(pid1)).await.unwrap();
    let h_term = handle.clone();
    let term_task = tokio::spawn(async move { h_term.teardown_and_terminate(c1, w1, pid1).await });

    // Hold TerminateBackend(conn1) mid-flight so w1 is in WorkerState::Terminating.
    tokio::time::timeout(TEST_WAIT_TIMEOUT, entered.notified())
        .await
        .expect("terminate_and_wait should start");
    assert_eq!(
        handle.status().await.unwrap().workers.get(&w1),
        Some(&coordinator::WorkerState::Terminating)
    );

    // Reconnect on conn2 and request a step while conn1 is still terminating.
    let c2 = handle.attach_connection(w1, Some(pid2)).await.unwrap();
    let h_step = handle.clone();
    let step_task = tokio::spawn(async move { h_step.request_step(c2, w1, Some(pid2)).await });
    tokio::time::timeout(TEST_WAIT_TIMEOUT, async {
        loop {
            if handle.status().await.unwrap().queued_waiters.get(&w1) == Some(&1) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("conn2 RequestStep should enqueue while conn1 is terminating");
    assert!(
        !step_task.is_finished(),
        "conn2 must wait until conn1 teardown completes"
    );

    // Release conn1 teardown -> w1 must exit Terminating and dispatch conn2 promptly.
    release.notify_one();
    tokio::time::timeout(TEST_WAIT_TIMEOUT, term_task)
        .await
        .expect("teardown should complete")
        .unwrap()
        .unwrap();
    tokio::time::timeout(TEST_WAIT_TIMEOUT, step_task)
        .await
        .expect("conn2 step must be dispatched immediately after teardown")
        .unwrap()
        .unwrap();

    handle
        .complete_step(c2, w1, idle_completion(Some(pid2)))
        .await
        .unwrap();
    handle.detach_connection(c2).await.unwrap();
    handle.mark_done(w1).await.unwrap();
    handle.shutdown().await.unwrap();
    task.await.unwrap().outcome.unwrap();
}

#[tokio::test]
async fn reconnect_during_termination_preserves_done_pending_and_finalizes_on_detach() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let pid1 = cancel::BackendPid(1201);
    let pid2 = cancel::BackendPid(1202);

    // Case 1: reconnect during termination, mark_done while conn1 terminates, finish conn1,
    // then detach conn2 -> worker must run cleanly to Done instead of wedging in Terminating.
    let c1 = state.test_attach(w1, Some(pid1));
    let (term_tx, term_rx) = oneshot::channel();
    let effects = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::TeardownAndTerminate {
            conn: c1,
            worker: w1,
            pid: pid1,
            reply: term_tx,
        },
    ));
    let term_reply = effects
        .into_iter()
        .find_map(|e| match e {
            effects::BrokerEffect::TerminateBackend { reply, .. } => Some(reply),
            _ => None,
        })
        .expect("expected TerminateBackend effect");
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Terminating)
    );

    let c2 = state.test_attach(w1, Some(pid2));
    state.test_mark_done(w1).unwrap();
    let _ = state.handle_control_event(effects::ControlEvent::TerminateFinished {
        conn: c1,
        worker: w1,
        result: Ok(()),
        reply: term_reply,
    });
    term_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );

    let (detach_tx, detach_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::DetachConnection {
            conn: c2,
            reply: detach_tx,
        },
    ));
    detach_rx.await.unwrap().unwrap();
    assert_eq!(state.worker_state(w1), Some(coordinator::WorkerState::Done));
}

#[tokio::test]
async fn mark_parked_guards_active_capturing_and_stale_lock_capture_rejected() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.lock_observation = config::LockObservationMode::WaitAndRelationLocks;
    let cfg = BrokerConfig::new(proxy_cfg, ids::Seed(1), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let pid1 = cancel::BackendPid(1301);
    let c1 = state.test_attach(w1, Some(pid1));

    let (req_tx, req_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c1,
        worker: w1,
        pid: Some(pid1),
        reply: req_tx,
    }));
    req_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );

    // Explicitly parking while InFlight must not wipe the active step token or transition to Parked.
    let (park_tx, park_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Parked {
        worker: w1,
        reply: park_tx,
    }));
    park_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );

    // Complete step enters CapturingLocks. A stale StepLocksCaptured for wrong step is ignored.
    let (comp_tx, comp_rx) = oneshot::channel();
    let effects = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn: c1,
        worker: w1,
        completion: idle_completion(Some(pid1)),
        reply: comp_tx,
    }));
    let capture_step = effects
        .into_iter()
        .find_map(|e| match e {
            effects::BrokerEffect::CaptureStepLocks { step, reply, .. } => Some((step, reply)),
            _ => None,
        })
        .expect("expected CaptureStepLocks effect");
    // Explicitly parking while CapturingLocks must leave the worker InFlight and keep the
    // capture token valid.
    let (park_cap_tx, park_cap_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Parked {
        worker: w1,
        reply: park_cap_tx,
    }));
    park_cap_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );
    let wrong_step = ids::StepIndex(capture_step.0.get() + 99);
    let (stale_tx, stale_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::StepLocksCaptured {
        conn: c1,
        worker: w1,
        step: wrong_step,
        completion: idle_completion(Some(pid1)),
        snapshot: policy::dpor::dependence::AccessFootprint::empty(),
        reply: stale_tx,
    });
    stale_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::InFlight)
    );

    // Valid StepLocksCaptured completes the step cleanly.
    let _ = state.handle_control_event(effects::ControlEvent::StepLocksCaptured {
        conn: c1,
        worker: w1,
        step: capture_step.0,
        completion: idle_completion(Some(pid1)),
        snapshot: policy::dpor::dependence::AccessFootprint::empty(),
        reply: capture_step.1,
    });
    comp_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );
}

#[tokio::test]
async fn observe_blocked_empty_clears_blocked_and_sibling_terminate_enqueues_drain() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(1401);
    let pid1_idle = cancel::BackendPid(1402);
    let pid2 = cancel::BackendPid(1403);

    let c1 = state.test_attach(w1, Some(pid1));
    let _c1_idle = state.test_attach(w1, Some(pid1_idle));
    let c2 = state.test_attach(w2, Some(pid2));

    // Grant step to w2 and block it on w1.
    let (req_tx, req_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c2,
        worker: w2,
        pid: Some(pid2),
        reply: req_tx,
    }));
    req_rx.await.unwrap().unwrap();
    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c2,
        worker: w2,
        pid: pid2,
        dispatch_step: ids::StepIndex(0),
        result: Ok(vec![pid1]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Blocked
    );
    assert_eq!(
        state.worker_state(w2),
        Some(coordinator::WorkerState::Blocked)
    );

    // Terminate c1 while c1_idle remains live -> w2 must be enqueued for drain polling.
    let (term_tx, term_rx) = oneshot::channel();
    let start_effects = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::TeardownAndTerminate {
            conn: c1,
            worker: w1,
            pid: pid1,
            reply: term_tx,
        },
    ));
    let term_reply = start_effects
        .into_iter()
        .find_map(|e| match e {
            effects::BrokerEffect::TerminateBackend { reply, .. } => Some(reply),
            _ => None,
        })
        .expect("expected TerminateBackend effect");
    let effects = state.handle_control_event(effects::ControlEvent::TerminateFinished {
        conn: c1,
        worker: w1,
        result: Ok(()),
        reply: term_reply,
    });
    term_rx.await.unwrap().unwrap();
    assert!(
        effects.iter().any(
            |e| matches!(e, effects::BrokerEffect::DrainWaiter { worker, .. } if *worker == w2)
        ),
        "terminating holder connection with live sibling must enqueue blocked waiter for drain poll"
    );

    // Empty BlockingPidsPolled while Blocked must clear Blocked -> Runnable (conn stays Active).
    let (unblock_tx, unblock_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c2,
        worker: w2,
        pid: pid2,
        dispatch_step: ids::StepIndex(0),
        result: Ok(Vec::new()),
        reply: unblock_tx,
    });
    assert_eq!(
        unblock_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Unblocked
    );
    assert_eq!(
        state.worker_state(w2),
        Some(coordinator::WorkerState::Runnable)
    );

    // While conn2 remains Active and w2 is Runnable, a subsequent lock wait on the same step
    // must still be accepted by ObserveBlocked + BlockingPidsPolled and re-enter Blocked.
    let (re_obs_tx, re_obs_rx) = oneshot::channel();
    let re_obs_effects = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::ObserveBlocked {
            conn: c2,
            worker: w2,
            pid: pid2,
            reply: re_obs_tx,
        },
    ));
    let (re_step, re_reply) = re_obs_effects
        .into_iter()
        .find_map(|e| match e {
            effects::BrokerEffect::PollBlockingPids {
                dispatch_step,
                reply,
                ..
            } => Some((dispatch_step, reply)),
            _ => None,
        })
        .expect("expected PollBlockingPids effect while Runnable with active connection");
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c2,
        worker: w2,
        pid: pid2,
        dispatch_step: re_step,
        result: Ok(vec![pid1_idle]),
        reply: re_reply,
    });
    assert_eq!(
        re_obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Blocked
    );
    assert_eq!(
        state.worker_state(w2),
        Some(coordinator::WorkerState::Blocked)
    );
}

#[tokio::test]
async fn unbound_connection_is_invisible_and_rebind_enforces_safe_boundaries() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid = cancel::BackendPid(2100);

    let conn = state.test_attach_unbound(Some(pid));
    assert_eq!(state.test_worker_for_pid(pid), None);
    assert!(state.worker_state(w1).is_none());
    state.assert_invariants();

    // Unbound -> Bound(w1) registers w1 and exposes pid_index under w1.
    state
        .test_rebind(conn, ConnectionBinding::Bound(w1))
        .unwrap();
    assert_eq!(state.test_worker_for_pid(pid), Some(w1));
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );
    state.assert_invariants();

    // Rebinding while holding an active step token is rejected with RebindWhileActive.
    let (req_tx, req_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn,
        worker: w1,
        pid: Some(pid),
        reply: req_tx,
    }));
    req_rx.await.unwrap().unwrap();
    assert!(matches!(
        state.test_rebind(conn, ConnectionBinding::Unbound),
        Err(error::ProxyError::RebindWhileActive { conn: c }) if c == conn
    ));
    assert!(matches!(
        state.test_rebind(conn, ConnectionBinding::Bound(w2)),
        Err(error::ProxyError::RebindWhileActive { conn: c }) if c == conn
    ));
    assert!(state.worker_state(w2).is_none());

    // Complete step, then rebind Bound(w1) -> Unbound -> Bound(w2).
    let (comp_tx, comp_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn,
        worker: w1,
        completion: idle_completion(Some(pid)),
        reply: comp_tx,
    }));
    comp_rx.await.unwrap().unwrap();

    state.test_rebind(conn, ConnectionBinding::Unbound).unwrap();
    assert_eq!(state.test_worker_for_pid(pid), None);
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );
    state.assert_invariants();

    state
        .test_rebind(conn, ConnectionBinding::Bound(w2))
        .unwrap();
    assert_eq!(state.test_worker_for_pid(pid), Some(w2));
    assert_eq!(
        state.worker_state(w2),
        Some(coordinator::WorkerState::Parked)
    );
    state.assert_invariants();

    // Cleanly detaching an unbound connection touches no worker state.
    state.test_rebind(conn, ConnectionBinding::Unbound).unwrap();
    state.test_detach(conn).unwrap();
    assert_eq!(state.test_worker_for_pid(pid), None);
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );
    assert_eq!(
        state.worker_state(w2),
        Some(coordinator::WorkerState::Parked)
    );
    assert!(matches!(
        state.test_rebind(conn, ConnectionBinding::Bound(w1)),
        Err(error::ProxyError::SessionClosed { .. })
    ));
    state.assert_invariants();
}

#[tokio::test]
async fn auto_assign_skips_taken_ids_and_respects_disconnect_policy() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    proxy_cfg.attribution = config::AttributionMode::AutoAssign(config::AutoAssignConfig::new(
        ids::WorkerId(1),
        config::DisconnectPolicy::MarkDone,
    ));
    let cfg = BrokerConfig::new(proxy_cfg, ids::Seed(1), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);

    // Pre-register explicit worker 2; auto-assign must mint 1 then skip 2 and mint 3.
    state.test_ensure_registered(ids::WorkerId(2));
    let (c1, w1) = state
        .test_attach_auto_assigned(Some(cancel::BackendPid(3001)))
        .unwrap();

    // Test KeepRegistered with a second broker state configured directly via AttributionMode.
    let (shutdown_tx2, _shutdown_rx2) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut keep_proxy_cfg = test_support::default_proxy_config();
    keep_proxy_cfg.attribution = config::AttributionMode::AutoAssign(
        config::AutoAssignConfig::new(ids::WorkerId(3), config::DisconnectPolicy::KeepRegistered),
    );
    let keep_cfg = BrokerConfig::new(keep_proxy_cfg, ids::Seed(1), policy::ExplorationMode::Pct);
    let keep_coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut keep_state =
        state::BrokerState::new(keep_cfg, keep_coord, fault::NoFaults, shutdown_tx2);
    let (c3, w3) = keep_state
        .test_attach_auto_assigned(Some(cancel::BackendPid(3003)))
        .unwrap();

    // Also verify the first broker skips pre-registered worker 2 and mints 3.
    let (_c1_next, w1_next) = state
        .test_attach_auto_assigned(Some(cancel::BackendPid(3004)))
        .unwrap();
    assert_eq!(w1_next, ids::WorkerId(3));

    assert_eq!(w1, ids::WorkerId(1));
    assert_eq!(w3, ids::WorkerId(3));

    // MarkDone worker transitions to Done on terminate completion.
    let (term_tx, term_rx) = oneshot::channel();
    let effects = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::TeardownAndTerminate {
            conn: c1,
            worker: w1,
            pid: cancel::BackendPid(3001),
            reply: term_tx,
        },
    ));
    let term_reply = effects
        .into_iter()
        .find_map(|e| match e {
            effects::BrokerEffect::TerminateBackend { reply, .. } => Some(reply),
            _ => None,
        })
        .unwrap();
    let _ = state.handle_control_event(effects::ControlEvent::TerminateFinished {
        conn: c1,
        worker: w1,
        result: Ok(()),
        reply: term_reply,
    });
    term_rx.await.unwrap().unwrap();
    assert_eq!(state.worker_state(w1), Some(coordinator::WorkerState::Done));

    // KeepRegistered worker stays Parked on detach.
    keep_state.test_detach(c3).unwrap();
    assert_eq!(
        keep_state.worker_state(w3),
        Some(coordinator::WorkerState::Parked)
    );
    keep_state.assert_invariants();
}

#[tokio::test]
async fn auto_assign_reports_exhaustion_at_u32_max() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut proxy_cfg = test_support::default_proxy_config();
    let last_cfg =
        config::AutoAssignConfig::new(ids::WorkerId(u32::MAX), config::DisconnectPolicy::MarkDone);
    proxy_cfg.attribution = config::AttributionMode::AutoAssign(last_cfg);
    let cfg = BrokerConfig::new(proxy_cfg, ids::Seed(1), policy::ExplorationMode::Pct);
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);

    let (_conn, assigned) = state
        .test_attach_auto_assigned(Some(cancel::BackendPid(4001)))
        .unwrap();
    assert_eq!(assigned, ids::WorkerId(u32::MAX));
    assert!(matches!(
        state.test_attach_auto_assigned(Some(cancel::BackendPid(4002))),
        Err(error::ProxyError::WorkerIdExhausted { first_worker }) if first_worker == ids::WorkerId(u32::MAX)
    ));
}

#[tokio::test]
async fn done_pending_completes_and_releases_locks_when_last_conn_rebinds_unbound() {
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(1),
        policy::ExplorationMode::Pct,
    );
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let pid1 = cancel::BackendPid(4101);
    let pid2 = cancel::BackendPid(4102);

    let c1 = state.test_attach(w1, Some(pid1));
    let c2 = state.test_attach(w2, Some(pid2));

    // Block w2 on w1 so releasing w1's holder lock edges produces a DrainWaiter effect.
    let (req_tx, req_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::RequestStep {
        conn: c2,
        worker: w2,
        pid: Some(pid2),
        reply: req_tx,
    }));
    req_rx.await.unwrap().unwrap();
    let (obs_tx, obs_rx) = oneshot::channel();
    let _ = state.handle_control_event(effects::ControlEvent::BlockingPidsPolled {
        conn: c2,
        worker: w2,
        pid: pid2,
        dispatch_step: ids::StepIndex(0),
        result: Ok(vec![pid1]),
        reply: obs_tx,
    });
    assert_eq!(
        obs_rx.await.unwrap().unwrap(),
        ObserveBlockedOutcome::Blocked
    );

    // Worker calls done() before its last connection rebinds to Unbound.
    let (done_tx, done_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(handle::LifecycleCmd::Done {
        worker: w1,
        reply: done_tx,
    }));
    done_rx.await.unwrap().unwrap();
    assert_eq!(
        state.worker_state(w1),
        Some(coordinator::WorkerState::Parked)
    );

    // Rebinding the last connection to Unbound must consume done_pending, finalize w1 to Done,
    // and release its holder lock edges so w2 is drained.
    let (rebind_tx, rebind_rx) = oneshot::channel();
    let effects = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::RebindConnection {
            conn: c1,
            target: ConnectionBinding::Unbound,
            reply: rebind_tx,
        },
    ));
    rebind_rx.await.unwrap().unwrap();
    assert_eq!(state.worker_state(w1), Some(coordinator::WorkerState::Done));
    assert_eq!(state.test_worker_for_pid(pid1), None);
    assert!(
        effects.iter().any(
            |e| matches!(e, effects::BrokerEffect::DrainWaiter { worker, .. } if *worker == w2)
        ),
        "rebind finalization must release lock-graph holder edges and drain blocked waiter w2"
    );
    state.assert_invariants();

    // AutoAssigned(MarkDone) also finalizes when its last connection rebinds to Unbound.
    let (shutdown_tx2, _shutdown_rx2) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let mut auto_proxy_cfg = test_support::default_proxy_config();
    auto_proxy_cfg.attribution = config::AttributionMode::AutoAssign(
        config::AutoAssignConfig::new(ids::WorkerId(1), config::DisconnectPolicy::MarkDone),
    );
    let auto_cfg = BrokerConfig::new(auto_proxy_cfg, ids::Seed(1), policy::ExplorationMode::Pct);
    let auto_coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut auto_state =
        state::BrokerState::new(auto_cfg, auto_coord, fault::NoFaults, shutdown_tx2);
    let (c3, w3) = auto_state
        .test_attach_auto_assigned(Some(cancel::BackendPid(4103)))
        .unwrap();
    auto_state
        .test_rebind(c3, ConnectionBinding::Unbound)
        .unwrap();
    assert_eq!(
        auto_state.worker_state(w3),
        Some(coordinator::WorkerState::Done)
    );
    auto_state.assert_invariants();
}

#[tokio::test]
async fn detach_and_terminate_db_conn_preserve_pending_external_waiter() {
    let (_shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
    let label = trace::EffectLabel::new("charge_stripe").unwrap();
    let cfg = BrokerConfig::new(
        test_support::default_proxy_config(),
        ids::Seed(5),
        policy::ExplorationMode::Pct,
    )
    .with_external_faults(pgsim_core::effect::ExternalFaultPlan::new(vec![
        pgsim_core::effect::ScheduledExternalFault {
            worker: ids::WorkerId(1),
            occurrence: ids::SiteIndex(0),
            label: Some(label.clone()),
            fault: pgsim_core::effect::ExternalFault::AmbiguousOutcome,
        },
    ]));
    let coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::Noop,
    );
    let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, _shutdown_tx);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let c1 = state.test_attach(w1, Some(cancel::BackendPid(5001)));
    let c2 = state.test_attach(w2, Some(cancel::BackendPid(5002)));

    // Keep w2 actively holding a step so w1's DB and External waiters stay queued behind it.
    let (w2_tx, w2_rx) = oneshot::channel();
    state.test_enqueue_waiter(c2, w2, Some(cancel::BackendPid(5002)), w2_tx);
    let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(
        handle::LifecycleCmd::Unparked {
            worker: w2,
            reply: oneshot::channel().0,
        },
    ));
    let _ = state.test_pump();
    assert!(w2_rx.await.unwrap().is_ok());

    let (db_tx, mut db_rx) = oneshot::channel();
    let (ext_tx, ext_rx) = oneshot::channel();

    // Enqueue a DB waiter followed by an External waiter on w1.
    state.test_enqueue_waiter(c1, w1, Some(cancel::BackendPid(5001)), db_tx);
    let emitted = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::External {
        worker: w1,
        label,
        reply: ext_tx,
    }));
    assert!(emitted.is_empty());

    // Detach c1: ONLY the queued Database waiter must be cancelled; External must stay queued.
    let _ = state.handle_cmd(handle::BrokerCmd::Control(
        handle::ControlCmd::DetachConnection {
            conn: c1,
            reply: oneshot::channel().0,
        },
    ));
    assert!(matches!(
        db_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));

    // Complete w2's step so the broker dispatches w1's surviving External waiter.
    let (complete_tx, complete_rx) = oneshot::channel();
    let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::CompleteStep {
        conn: c2,
        worker: w2,
        completion: idle_completion(Some(cancel::BackendPid(5002))),
        reply: complete_tx,
    }));
    complete_rx.await.unwrap().unwrap();

    let outcome = ext_rx
        .await
        .expect("external waiter must not be dropped when DB conn detaches")
        .expect("external step must succeed");
    assert_eq!(
        outcome,
        pgsim_core::effect::ExternalStepOutcome::InjectFault {
            fault: pgsim_core::effect::ExternalFault::AmbiguousOutcome
        }
    );
    state.assert_invariants();
}

#[tokio::test]
async fn closed_external_and_database_waiters_park_worker_instead_of_stalling_in_flight() {
    let label = trace::EffectLabel::new("stripe:charge").unwrap();

    // Case 1: closed StepWaiter::External discovered inside complete_external_step (after
    // coordinator.next_decision transitioned w1 to InFlight) must park w1 and let w2 proceed.
    {
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
        let cfg = BrokerConfig::new(
            test_support::default_proxy_config(),
            ids::Seed(7),
            policy::ExplorationMode::Pct,
        );
        let coord = coordinator::Coordinator::with_observer(
            policy::round_robin::RoundRobin::new(),
            observer::Noop,
        );
        let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let c2 = state.test_attach(w2, Some(cancel::BackendPid(6002)));
        let (hold_tx, hold_rx) = oneshot::channel();
        state.test_enqueue_waiter(c2, w2, Some(cancel::BackendPid(6002)), hold_tx);
        let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(
            handle::LifecycleCmd::Unparked {
                worker: w2,
                reply: oneshot::channel().0,
            },
        ));
        let _ = state.test_pump();
        assert!(hold_rx.await.unwrap().is_ok());

        let (ext_tx, ext_rx) = oneshot::channel();
        let _ = state.handle_cmd(handle::BrokerCmd::Step(handle::StepCmd::External {
            worker: w1,
            label: label.clone(),
            reply: ext_tx,
        }));
        // Release w2 without pumping so we drive next_decision + grant_step_to across the
        // receiver-drop window.
        state.test_detach(c2).unwrap();
        let decision = state.test_next_decision().unwrap();
        let coordinator::Decision::Step { step, worker } = decision else {
            panic!("expected Step decision for w1, got {decision:?}");
        };
        assert_eq!(worker, w1);
        assert_eq!(
            state.worker_state(w1),
            Some(coordinator::WorkerState::InFlight)
        );
        drop(ext_rx);

        assert!(state.test_grant_step(step, w1));
        assert_eq!(
            state.worker_state(w1),
            Some(coordinator::WorkerState::Parked)
        );

        let c2b = state.test_attach(w2, Some(cancel::BackendPid(6003)));
        let (w2_next_tx, w2_next_rx) = oneshot::channel();
        state.test_enqueue_waiter(c2b, w2, Some(cancel::BackendPid(6003)), w2_next_tx);
        let _ = state.test_pump();
        assert!(
            w2_next_rx.await.unwrap().is_ok(),
            "w2 must progress after w1 closed external waiter is parked"
        );
        state.assert_invariants();
    }

    // Case 2: closed StepWaiter::Database discovered inside grant_step_to (after
    // coordinator.next_decision transitioned w1 to InFlight) must park w1 and let w2 proceed.
    {
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(ShutdownSignal::Running);
        let cfg = BrokerConfig::new(
            test_support::default_proxy_config(),
            ids::Seed(8),
            policy::ExplorationMode::Pct,
        );
        let coord = coordinator::Coordinator::with_observer(
            policy::round_robin::RoundRobin::new(),
            observer::Noop,
        );
        let mut state = state::BrokerState::new(cfg, coord, fault::NoFaults, shutdown_tx);
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let c1 = state.test_attach(w1, Some(cancel::BackendPid(6101)));
        let c2 = state.test_attach(w2, Some(cancel::BackendPid(6102)));

        let (hold_tx, hold_rx) = oneshot::channel();
        state.test_enqueue_waiter(c2, w2, Some(cancel::BackendPid(6102)), hold_tx);
        let _ = state.handle_cmd(handle::BrokerCmd::Lifecycle(
            handle::LifecycleCmd::Unparked {
                worker: w2,
                reply: oneshot::channel().0,
            },
        ));
        let _ = state.test_pump();
        assert!(hold_rx.await.unwrap().is_ok());

        let (db_tx, db_rx) = oneshot::channel();
        state.test_enqueue_waiter(c1, w1, Some(cancel::BackendPid(6101)), db_tx);
        state.test_detach(c2).unwrap();
        let decision = state.test_next_decision().unwrap();
        let coordinator::Decision::Step { step, worker } = decision else {
            panic!("expected Step decision for w1, got {decision:?}");
        };
        assert_eq!(worker, w1);
        assert_eq!(
            state.worker_state(w1),
            Some(coordinator::WorkerState::InFlight)
        );
        drop(db_rx);

        assert!(state.test_grant_step(step, w1));
        assert_eq!(
            state.worker_state(w1),
            Some(coordinator::WorkerState::Parked)
        );

        let c2b = state.test_attach(w2, Some(cancel::BackendPid(6103)));
        let (w2_next_tx, w2_next_rx) = oneshot::channel();
        state.test_enqueue_waiter(c2b, w2, Some(cancel::BackendPid(6103)), w2_next_tx);
        let _ = state.test_pump();
        assert!(
            w2_next_rx.await.unwrap().is_ok(),
            "w2 must progress after w1 closed database waiter is parked"
        );
        state.assert_invariants();
    }
}
