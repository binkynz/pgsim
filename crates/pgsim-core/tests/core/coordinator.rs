use pgsim_core::{coordinator, error, ids, lock_graph, observer, policy, trace};

fn ne(workers: impl IntoIterator<Item = ids::WorkerId>) -> coordinator::NonEmptyWorkers {
    coordinator::NonEmptyWorkers::new(workers).unwrap()
}

#[test]
fn teardown_barrier_and_cascade_drain_priority() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);

    let tee = observer::Tee::new(observer::TraceRecorder::new(), observer::Noop);
    let mut coord =
        coordinator::Coordinator::with_observer(policy::round_robin::RoundRobin::new(), tee);

    coord.register_worker(w1).unwrap();
    coord.register_worker(w2).unwrap();
    coord.register_worker(w3).unwrap();

    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w2,
            blockers: ne([w1]),
        })
        .unwrap();
    coord.mark_terminating(w1).unwrap();

    let decision = coord.next_decision().unwrap();
    assert_eq!(decision, coordinator::Decision::AwaitTeardown(ne([w1])));

    coord.mark_terminated(w1).unwrap();
    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::DrainWaiter { worker: w2 }
    );

    coord.record_wakeup_ready(w2).unwrap();
    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::Step {
            step: ids::StepIndex(0),
            worker: w2,
        }
    );
    coord.complete_step(w2).unwrap();
    coord.mark_done(w2).unwrap();

    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::Step {
            step: ids::StepIndex(1),
            worker: w3,
        }
    );
    coord.complete_step(w3).unwrap();
    coord.mark_done(w3).unwrap();
    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::AllDone
    );

    let (_, tee) = coord.into_parts();
    let trace = tee
        .first()
        .build_trace(
            ids::Seed(1),
            policy::ExplorationMode::Pct,
            vec![w1, w2, w3],
            vec![],
        )
        .unwrap();

    assert_eq!(trace.to_scripted_steps(), vec![w2, w3]);
}

#[test]
fn detects_deadlock_and_quiescent_deadlock() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let mut coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());

    coord.register_worker(w1).unwrap();
    coord.register_worker(w2).unwrap();

    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w1,
            blockers: ne([w2]),
        })
        .unwrap();
    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w2,
            blockers: ne([w1]),
        })
        .unwrap();

    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::Deadlock(lock_graph::WaitCycle::new(vec![w1, w2]).unwrap())
    );

    coord.mark_runnable(w1).unwrap();
    coord.mark_parked(w1).unwrap();
    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w2,
            blockers: ne([w1]),
        })
        .unwrap();

    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::QuiescentDeadlock(ne([w1, w2]))
    );
}

#[test]
fn rejects_duplicate_unknown_and_illegal_transitions() {
    let w1 = ids::WorkerId(1);
    let w9 = ids::WorkerId(9);
    let mut coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());

    coord.register_worker(w1).unwrap();
    assert_eq!(
        coord.register_worker(w1),
        Err(error::CoreError::DuplicateWorker(w1))
    );
    assert_eq!(
        coord.complete_step(w9),
        Err(error::CoreError::UnknownWorker(w9))
    );
    assert_eq!(
        coord.mark_terminated(w1),
        Err(error::CoreError::InvalidWorkerState {
            worker: w1,
            state: coordinator::WorkerState::Runnable,
            action: coordinator::WorkerAction::MarkTerminated,
        })
    );
}

#[test]
fn rejects_invalid_policy_choice_without_mutating_state() {
    struct BogusPolicy(ids::WorkerId);

    impl policy::Policy for BogusPolicy {
        fn exploration_mode(&self) -> policy::ExplorationMode {
            policy::ExplorationMode::Scripted
        }

        fn on_worker_registered(&mut self, _worker: ids::WorkerId) {}

        fn pick(
            &mut self,
            _step: ids::StepIndex,
            _runnable: &coordinator::NonEmptyWorkers,
            _last_worker: Option<ids::WorkerId>,
        ) -> Result<ids::WorkerId, error::CoreError> {
            Ok(self.0)
        }
    }

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let mut coord = coordinator::Coordinator::new(BogusPolicy(w2));

    coord.register_worker(w1).unwrap();
    assert_eq!(
        coord.next_decision(),
        Err(error::CoreError::InvalidPolicyChoice { worker: w2 })
    );
    assert_eq!(
        coord.worker_state(w1),
        Some(coordinator::WorkerState::Runnable)
    );
    assert_eq!(coord.worker_state(w2), None);
}

#[test]
fn mark_blocked_clears_drain_and_validates_blockers() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let mut coord = coordinator::Coordinator::new(policy::round_robin::RoundRobin::new());

    coord.register_worker(w1).unwrap();
    coord.register_worker(w2).unwrap();
    coord.register_worker(w3).unwrap();

    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w2,
            blockers: ne([w1]),
        })
        .unwrap();
    coord.mark_done(w1).unwrap();

    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::DrainWaiter { worker: w2 }
    );
    assert_eq!(
        coord.record_wakeup_reblocked(lock_graph::BlockerObservation {
            waiter: w2,
            blockers: ne([w1]),
        }),
        Err(error::CoreError::InvalidWorkerState {
            worker: w1,
            state: coordinator::WorkerState::Done,
            action: coordinator::WorkerAction::RecordWakeupReblocked,
        })
    );

    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w2,
            blockers: ne([w3]),
        })
        .unwrap();
    assert!(coord.drain_queue().is_empty());

    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w3,
            blockers: ne([w2]),
        })
        .unwrap();
    assert_eq!(
        coord.next_decision().unwrap(),
        coordinator::Decision::Deadlock(lock_graph::WaitCycle::new(vec![w2, w3]).unwrap())
    );
}

#[test]
fn deadlock_observed_emits_once_until_resolved_and_reformed() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let mut coord = coordinator::Coordinator::with_observer(
        policy::round_robin::RoundRobin::new(),
        observer::TraceRecorder::new(),
    );

    coord.register_worker(w1).unwrap();
    coord.register_worker(w2).unwrap();
    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w1,
            blockers: ne([w2]),
        })
        .unwrap();
    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w2,
            blockers: ne([w1]),
        })
        .unwrap();

    let expected =
        coordinator::Decision::Deadlock(lock_graph::WaitCycle::new(vec![w1, w2]).unwrap());
    assert_eq!(coord.next_decision().unwrap(), expected);
    assert_eq!(coord.next_decision().unwrap(), expected);
    assert_eq!(
        coord.observe_deadlock(),
        Some(lock_graph::WaitCycle::new(vec![w1, w2]).unwrap())
    );

    let deadlock_count = |c: &coordinator::Coordinator<_, observer::TraceRecorder>| {
        c.observer()
            .events()
            .iter()
            .filter(|e| matches!(e, trace::TraceEvent::DeadlockObserved { .. }))
            .count()
    };
    assert_eq!(deadlock_count(&coord), 1);

    // Resolve and immediately re-form the same cycle before calling next_decision().
    coord.mark_runnable(w1).unwrap();
    coord
        .mark_blocked(lock_graph::BlockerObservation {
            waiter: w1,
            blockers: ne([w2]),
        })
        .unwrap();

    assert_eq!(coord.next_decision().unwrap(), expected);
    assert_eq!(deadlock_count(&coord), 2);
}

#[test]
fn non_empty_workers_rejects_empty_slice() {
    assert_eq!(
        coordinator::NonEmptyWorkers::new([]),
        Err(error::CoreError::EmptyWorkerSet)
    );
}

#[test]
fn pct_spin_poller_yields_within_budget_for_two_and_three_workers() {
    let estimated = ids::EstimatedSteps::new(18).unwrap();
    let yield_budget = ids::YieldBudget::new(3).unwrap();

    for workers in [2_u32, 3_u32] {
        for seed in [1_u64, 7, 42] {
            for bound in [0_u32, 2, 6, 18] {
                let config = policy::pct::PctConfig::with_params(
                    ids::Seed(seed),
                    ids::PreemptionBound(bound),
                    estimated,
                    yield_budget,
                );
                let mut coord = coordinator::Coordinator::new(policy::pct::Pct::new(config));

                for id in 0..workers {
                    coord.register_worker(ids::WorkerId(id)).unwrap();
                }

                let mut run_worker = None;
                let mut run_len = 0usize;

                for _ in 0..18 {
                    if let coordinator::Decision::Step { worker, .. } =
                        coord.next_decision().unwrap()
                    {
                        if run_worker == Some(worker) {
                            run_len += 1;
                        } else {
                            run_worker = Some(worker);
                            run_len = 1;
                        }

                        assert!(
                            run_len <= yield_budget.get(),
                            "worker {worker:?} exceeded yield budget {yield_budget:?} (workers={workers}, seed={seed}, bound={bound})"
                        );
                        coord.complete_step(worker).unwrap();
                    }
                }
            }
        }
    }
}

#[test]
fn coordinator_records_checkpoints_and_step_metadata() {
    let w1 = ids::WorkerId(1);
    let policy = policy::round_robin::RoundRobin::new();
    let recorder = observer::TraceRecorder::new();
    let mut coord = coordinator::Coordinator::with_observer(policy, recorder);

    coord.register_worker(w1).unwrap();
    let label = trace::CheckpointLabel::new("phase_one").unwrap();
    coord.record_checkpoint(w1, label.clone()).unwrap();

    // Empty metadata normalizes to None.
    coord
        .complete_step_with_meta(w1, Some(trace::StepMetadata::new()))
        .unwrap();

    let mut meta = trace::StepMetadata::new();
    meta.sql_fingerprint = Some(trace::SqlFingerprint::from_sql("SELECT 1"));
    coord
        .complete_step_with_meta(w1, Some(meta.clone()))
        .unwrap();

    coord.mark_done(w1).unwrap();
    assert!(matches!(
        coord.record_checkpoint(w1, label.clone()),
        Err(error::CoreError::InvalidWorkerState {
            action: coordinator::WorkerAction::RecordCheckpoint,
            ..
        })
    ));

    let events = coord.observer().events();
    assert_eq!(events.len(), 3);
    assert!(matches!(
        &events[0],
        trace::TraceEvent::Checkpoint { step, worker, label: l }
            if *step == ids::StepIndex(0) && *worker == w1 && *l == label
    ));
    assert!(matches!(
        &events[1],
        trace::TraceEvent::Step { step, worker, meta: None }
            if *step == ids::StepIndex(0) && *worker == w1
    ));
    assert!(matches!(
        &events[2],
        trace::TraceEvent::Step { step, worker, meta: Some(m) }
            if *step == ids::StepIndex(1) && *worker == w1 && *m == meta
    ));
}
