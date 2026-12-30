use pgsim_core::{coordinator, error, ids, policy};

#[test]
fn round_robin_cycles_sorted_workers() {
    let mut rr = policy::round_robin::RoundRobin::new();
    let runnable =
        coordinator::NonEmptyWorkers::new([ids::WorkerId(1), ids::WorkerId(3), ids::WorkerId(5)])
            .unwrap();

    let picks: Vec<_> = (0..5)
        .map(|s| policy::Policy::pick(&mut rr, ids::StepIndex(s), &runnable, None).unwrap())
        .collect();

    assert_eq!(
        picks,
        vec![
            ids::WorkerId(1),
            ids::WorkerId(3),
            ids::WorkerId(5),
            ids::WorkerId(1),
            ids::WorkerId(3),
        ]
    );
}

#[test]
fn scripted_strict_and_fallback_modes() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let runnable = coordinator::NonEmptyWorkers::new([w1, w2]).unwrap();

    let mut strict = policy::scripted::Scripted::new(vec![w2, ids::WorkerId(9)]);

    assert_eq!(
        policy::Policy::pick(&mut strict, ids::StepIndex(0), &runnable, None),
        Ok(w2)
    );
    assert_eq!(
        policy::Policy::pick(&mut strict, ids::StepIndex(1), &runnable, None),
        Err(error::CoreError::ScheduleDiverged {
            expected: Some(ids::WorkerId(9)),
        })
    );

    let mut with_rr =
        policy::scripted::Scripted::with_fallback(vec![w2], policy::round_robin::RoundRobin::new());

    assert_eq!(
        policy::Policy::pick(&mut with_rr, ids::StepIndex(0), &runnable, None),
        Ok(w2)
    );
    assert_eq!(
        policy::Policy::pick(&mut with_rr, ids::StepIndex(1), &runnable, Some(w2)),
        Ok(w1)
    );
}

#[test]
fn pct_is_deterministic_and_yields_spin_poller() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let runnable = coordinator::NonEmptyWorkers::new([w1, w2]).unwrap();

    let config = policy::pct::PctConfig::with_params(
        ids::Seed(99),
        ids::PreemptionBound::ZERO,
        ids::EstimatedSteps::new(32).unwrap(),
        ids::YieldBudget::new(3).unwrap(),
    );

    let mut a = policy::pct::Pct::new(config);
    let mut b = policy::pct::Pct::new(config);

    policy::Policy::on_worker_registered(&mut a, w1);
    policy::Policy::on_worker_registered(&mut a, w2);
    policy::Policy::on_worker_registered(&mut b, w1);
    policy::Policy::on_worker_registered(&mut b, w2);

    let mut history_a = Vec::new();
    let mut history_b = Vec::new();
    let mut last_a = None;
    let mut last_b = None;

    for step in 0..8 {
        let step_id = ids::StepIndex(step);
        let pa = policy::Policy::pick(&mut a, step_id, &runnable, last_a).unwrap();
        let pb = policy::Policy::pick(&mut b, step_id, &runnable, last_b).unwrap();

        policy::Policy::on_step_completed(&mut a, step_id, pa);
        policy::Policy::on_step_completed(&mut b, step_id, pb);
        history_a.push(pa);
        history_b.push(pb);
        last_a = Some(pa);
        last_b = Some(pb);
    }

    assert_eq!(history_a, history_b);

    let first = history_a[0];

    assert_eq!(history_a[0..3], [first, first, first]);
    assert_ne!(history_a[3], first);
}

#[test]
fn pct_yield_budget_holds_when_change_point_coincides_with_two_workers() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let runnable = coordinator::NonEmptyWorkers::new([w1, w2]).unwrap();

    for seed in 0..16 {
        let config = policy::pct::PctConfig::with_params(
            ids::Seed(seed),
            ids::PreemptionBound(12),
            ids::EstimatedSteps::new(12).unwrap(),
            ids::YieldBudget::new(2).unwrap(),
        );
        let mut pct = policy::pct::Pct::new(config);

        policy::Policy::on_worker_registered(&mut pct, w1);
        policy::Policy::on_worker_registered(&mut pct, w2);

        let mut last = None;
        let mut run_len = 0usize;

        for step in 0..12 {
            let step_id = ids::StepIndex(step);
            let picked = policy::Policy::pick(&mut pct, step_id, &runnable, last).unwrap();

            if last == Some(picked) {
                run_len += 1;
            } else {
                run_len = 1;
            }

            assert!(
                run_len <= 2,
                "seed {seed} step {step}: worker {picked} ran {run_len} times consecutively"
            );

            policy::Policy::on_step_completed(&mut pct, step_id, picked);
            last = Some(picked);
        }
    }
}

#[test]
fn pct_samples_exact_change_point_count() {
    let config = policy::pct::PctConfig::with_params(
        ids::Seed(7),
        ids::PreemptionBound(5),
        ids::EstimatedSteps::new(5).unwrap(),
        ids::YieldBudget::DEFAULT,
    );
    let pct = policy::pct::Pct::new(config);

    assert_eq!(pct.change_points().len(), 5);
    assert!(
        pct.change_points()
            .iter()
            .all(|&p| (1..=5).contains(&p.get()))
    );
}
