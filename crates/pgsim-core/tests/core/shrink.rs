use std::collections::BTreeSet;

use pgsim_core::{choice, fault, ids, shrink};

#[test]
fn ddmin_minimizes_subset_and_terminates_on_flaky_oracle() {
    let mut dd = shrink::ddmin::Ddmin::new(vec![1, 2, 3, 4, 5, 6]);

    let result = loop {
        match dd.next_step() {
            shrink::ddmin::DdminStep::Evaluate(candidate) => {
                let outcome = if candidate.contains(&2) && candidate.contains(&5) {
                    shrink::TestOutcome::ReproducesFailure
                } else {
                    shrink::TestOutcome::PassedOrIrrelevant
                };

                dd.record_outcome(outcome);
            }
            shrink::ddmin::DdminStep::Done(min) => break min,
            other => panic!("unexpected ddmin step: {other:?}"),
        }
    };

    assert_eq!(result, vec![2, 5]);

    let mut flaky = shrink::ddmin::Ddmin::new(vec![1, 2, 3, 4, 5]);
    let mut toggle = false;
    let mut steps = 0usize;

    loop {
        match flaky.next_step() {
            shrink::ddmin::DdminStep::Evaluate(_) => {
                steps += 1;
                toggle = !toggle;
                flaky.record_outcome(if toggle {
                    shrink::TestOutcome::ReproducesFailure
                } else {
                    shrink::TestOutcome::PassedOrIrrelevant
                });
                assert!(steps < 100);
            }
            shrink::ddmin::DdminStep::Done(_) => break,
            other => panic!("unexpected ddmin step: {other:?}"),
        }
    }
}

#[test]
fn four_stage_shrinker_minimizes_workers_faults_preemptions_and_choices() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let d3 = choice::ChoiceDomain::new(3).unwrap();

    let f1 = fault::ScheduledFault {
        worker: w1,
        site_index: ids::SiteIndex(0),
        kind: fault::FaultKind::DeadlockDetected,
    };
    let f2 = fault::ScheduledFault {
        worker: w2,
        site_index: ids::SiteIndex(0),
        kind: fault::FaultKind::LockNotAvailable,
    };
    let p1 = shrink::PreemptionPoint {
        step: ids::StepIndex(1),
        next_worker: w2,
    };
    let p2 = shrink::PreemptionPoint {
        step: ids::StepIndex(2),
        next_worker: w3,
    };
    let c1 = choice::ChoiceDecision::new(choice::ChoiceIndex(0), w1, d3, choice::ChoiceValue(1))
        .unwrap();
    let c2 = choice::ChoiceDecision::new(choice::ChoiceIndex(1), w2, d3, choice::ChoiceValue(2))
        .unwrap();

    let initial = shrink::ShrinkCandidate::new(
        BTreeSet::from([w1, w2, w3]),
        vec![f1, f2.clone()],
        vec![p1, p2],
    )
    .unwrap()
    .with_choices(vec![c1, c2]);

    // Backwards-compatible serde without `choices` field.
    let legacy_json = r#"{"workers":[1,2],"faults":[],"preemptions":[]}"#;
    let legacy: shrink::ShrinkCandidate = serde_json::from_str(legacy_json).unwrap();

    assert!(legacy.choices().is_empty());

    let orphan_fault = r#"{"workers":[1],"faults":[{"worker":9,"site_index":0,"kind":"disconnect"}],"preemptions":[],"choices":[]}"#;

    assert!(serde_json::from_str::<shrink::ShrinkCandidate>(orphan_fault).is_err());

    let unknown_field = r#"{"workers":[1],"faults":[],"preemptions":[],"choices":[],"extra":true}"#;

    assert!(serde_json::from_str::<shrink::ShrinkCandidate>(unknown_field).is_err());

    let report = shrink::ScenarioShrinker::run(initial, |candidate| {
        if candidate.faults().contains(&f2)
            && candidate.preemptions().contains(&p1)
            && candidate.choices().contains(&c2)
        {
            shrink::TestOutcome::ReproducesFailure
        } else {
            shrink::TestOutcome::PassedOrIrrelevant
        }
    });

    assert_eq!(report.minimal.workers(), &BTreeSet::from([w2]));
    assert_eq!(report.minimal.faults(), &[f2]);
    assert_eq!(report.minimal.preemptions(), &[p1]);
    assert_eq!(report.minimal.choices(), &[c2]);
    assert_eq!(report.initial_size, 9);
    assert_eq!(report.final_size, 4);
}
