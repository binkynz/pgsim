use pgsim_core::{choice, error, ids, policy, trace};

use crate::common;

#[test]
fn choice_newtypes_validate_bounds_and_serde() {
    assert_eq!(
        choice::ChoiceDomain::new(0),
        Err(error::CoreError::EmptyChoiceDomain)
    );

    let domain = choice::ChoiceDomain::new(3).unwrap();

    assert_eq!(domain.len(), 3);
    assert_eq!(domain.get(), 3);
    assert_eq!(
        choice::ChoiceValue::new(3, domain),
        Err(error::CoreError::ChoiceOutOfBounds {
            value: 3,
            domain_len: 3,
        })
    );

    let val = choice::ChoiceValue::new(2, domain).unwrap();

    assert_eq!(val.get(), 2);
    assert_eq!(val.to_string(), "2");
    assert_eq!(choice::ChoiceIndex::ZERO.get(), 0);
    assert_eq!(choice::ChoiceIndex::from(4).get(), 4);
    assert_eq!(choice::ChoiceIndex(4).to_string(), "4");
    assert_eq!(
        choice::ChoiceIndex(u32::MAX).next(),
        Err(error::CoreError::ChoiceIndexOverflow)
    );

    let decision =
        choice::ChoiceDecision::new(choice::ChoiceIndex::ZERO, ids::WorkerId(7), domain, val)
            .unwrap();
    let json = serde_json::to_string(&decision).unwrap();
    let decoded: choice::ChoiceDecision = serde_json::from_str(&json).unwrap();

    assert_eq!(decoded, decision);

    let zero_domain: Result<choice::ChoiceDomain, _> = serde_json::from_str("0");

    assert!(zero_domain.is_err());

    let oob_decision: Result<choice::ChoiceDecision, _> =
        serde_json::from_str(r#"{"index":0,"worker":7,"domain_len":3,"value":3}"#);

    assert!(oob_decision.is_err());

    let unknown_decision_field: Result<choice::ChoiceDecision, _> =
        serde_json::from_str(r#"{"index":0,"worker":7,"domain_len":3,"value":1,"extra":true}"#);

    assert!(unknown_decision_field.is_err());

    let unknown_draw_field: Result<choice::ChoiceDraw, _> =
        serde_json::from_str(r#"{"domain":3,"value":1,"extra":true}"#);

    assert!(unknown_draw_field.is_err());

    let defaults = choice::ChoiceBounds::default();

    assert_eq!(defaults.max_depth, choice::DEFAULT_MAX_CHOICE_DEPTH);
    assert_eq!(defaults.max_runs, choice::DEFAULT_MAX_CHOICE_RUNS);
}

#[test]
fn seeded_choices_are_deterministic_and_in_bounds() {
    let w1 = ids::WorkerId(1);
    let domain = choice::ChoiceDomain::new(5).unwrap();
    let mut a = choice::SeededChoices::new(ids::Seed(1234));
    let mut b = choice::SeededChoices::new(ids::Seed(1234));
    let mut c = choice::SeededChoices::new(ids::Seed(9999));

    let seq_a: Vec<_> = (0..16)
        .map(|_| choice::ChoiceOracle::choose(&mut a, w1, domain).unwrap())
        .collect();
    let seq_b: Vec<_> = (0..16)
        .map(|_| choice::ChoiceOracle::choose(&mut b, w1, domain).unwrap())
        .collect();
    let seq_c: Vec<_> = (0..16)
        .map(|_| choice::ChoiceOracle::choose(&mut c, w1, domain).unwrap())
        .collect();

    assert_eq!(seq_a, seq_b);
    assert_ne!(seq_a, seq_c);
    assert!(seq_a.iter().all(|v| v.get() < domain.len()));

    let unit = choice::ChoiceDomain::new(1).unwrap();

    assert_eq!(
        choice::ChoiceOracle::choose(&mut a, w1, unit).unwrap(),
        choice::ChoiceValue(0)
    );
}

#[test]
fn choice_tree_exhausts_fixed_and_data_dependent_branches() {
    let w0 = ids::WorkerId(0);
    let mut fixed = choice::ChoiceTree::new(choice::ChoiceBounds::new(3, common::nz(64)));
    let mut seen = Vec::new();

    while let Some(mut tape) = fixed.next_tape() {
        let a = choice::ChoiceOracle::choose(&mut tape, w0, choice::ChoiceDomain::new(2).unwrap())
            .unwrap()
            .get();
        let b = choice::ChoiceOracle::choose(&mut tape, w0, choice::ChoiceDomain::new(3).unwrap())
            .unwrap()
            .get();

        fixed.record_run(&tape);
        seen.push((a, b));
    }

    assert_eq!(seen, vec![(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (1, 2)]);
    assert_eq!(fixed.runs_started(), 6);
    assert_eq!(fixed.pending_count(), 0);

    // Data-dependent tree: first choice 0 has 1 follow-up option; first choice 1 has 3.
    let mut dynamic = choice::ChoiceTree::new(choice::ChoiceBounds::new(4, common::nz(64)));
    let mut dyn_seen = Vec::new();

    while let Some(mut tape) = dynamic.next_tape() {
        let first =
            choice::ChoiceOracle::choose(&mut tape, w0, choice::ChoiceDomain::new(2).unwrap())
                .unwrap()
                .get();
        let second_len = if first == 0 { 1 } else { 3 };
        let second = choice::ChoiceOracle::choose(
            &mut tape,
            w0,
            choice::ChoiceDomain::new(second_len).unwrap(),
        )
        .unwrap()
        .get();

        dynamic.record_run(&tape);
        dyn_seen.push((first, second));
    }

    assert_eq!(dyn_seen, vec![(0, 0), (1, 0), (1, 1), (1, 2)]);
}

#[test]
fn choice_tree_respects_depth_and_run_caps() {
    let w0 = ids::WorkerId(0);

    let mut zero_depth = choice::ChoiceTree::new(choice::ChoiceBounds::new(0, common::nz(10)));
    let mut tape = zero_depth.next_tape().unwrap();
    let v0 =
        choice::ChoiceOracle::choose(&mut tape, w0, choice::ChoiceDomain::new(4).unwrap()).unwrap();

    assert_eq!(v0, choice::ChoiceValue(0));
    assert_eq!(tape.divergence_depth(), 0);
    assert!(tape.prefix().is_empty());
    zero_depth.record_run(&tape);
    assert!(zero_depth.next_tape().is_none());
    assert_eq!(zero_depth.runs_started(), 1);

    let mut capped = choice::ChoiceTree::new(choice::ChoiceBounds::new(2, common::nz(2)));

    for _ in 0..2 {
        let mut t = capped.next_tape().unwrap();
        let _ = choice::ChoiceOracle::choose(&mut t, w0, choice::ChoiceDomain::new(3).unwrap())
            .unwrap();

        capped.record_run(&t);
    }

    assert!(capped.next_tape().is_none());
    assert_eq!(capped.runs_started(), 2);
}

#[test]
fn scripted_choices_and_tape_detect_divergence() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let d2 = choice::ChoiceDomain::new(2).unwrap();
    let d3 = choice::ChoiceDomain::new(3).unwrap();

    let decisions = vec![
        choice::ChoiceDecision::new(choice::ChoiceIndex(0), w1, d2, choice::ChoiceValue(1))
            .unwrap(),
        choice::ChoiceDecision::new(choice::ChoiceIndex(1), w2, d3, choice::ChoiceValue(2))
            .unwrap(),
    ];

    let mut ok = choice::ScriptedChoices::new(decisions.clone());

    assert_eq!(ok.remaining(), 2);
    assert_eq!(
        choice::ChoiceOracle::choose(&mut ok, w1, d2).unwrap(),
        choice::ChoiceValue(1)
    );
    assert_eq!(
        choice::ChoiceOracle::choose(&mut ok, w2, d3).unwrap(),
        choice::ChoiceValue(2)
    );
    assert_eq!(ok.consumed(), 2);
    assert_eq!(ok.remaining(), 0);
    assert_eq!(
        choice::ChoiceOracle::choose(&mut ok, w1, d2),
        Err(error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(2)
        })
    );

    let mut wrong_worker = choice::ScriptedChoices::new(decisions.clone());

    assert_eq!(
        choice::ChoiceOracle::choose(&mut wrong_worker, w2, d2),
        Err(error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(0)
        })
    );

    let mut wrong_domain = choice::ScriptedChoices::new(decisions);

    assert_eq!(
        choice::ChoiceOracle::choose(&mut wrong_domain, w1, d3),
        Err(error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(0)
        })
    );

    let mut bad_tape = choice::ChoiceTape::new(vec![choice::ChoiceValue(5)], 0).unwrap();

    assert_eq!(
        choice::ChoiceOracle::choose(&mut bad_tape, w1, d2),
        Err(error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(0)
        })
    );
}

#[test]
fn sparse_choices_preserves_original_indices_and_detects_divergence() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let d2 = choice::ChoiceDomain::new(2).unwrap();
    let d4 = choice::ChoiceDomain::new(4).unwrap();
    let retained = vec![
        choice::ChoiceDecision::new(choice::ChoiceIndex(1), w1, d4, choice::ChoiceValue(3))
            .unwrap(),
    ];

    let mut oracle = choice::SparseChoices::new(&retained);
    assert_eq!(
        choice::ChoiceOracle::choose(&mut oracle, w1, d2).unwrap(),
        choice::ChoiceValue(0)
    );
    assert_eq!(
        choice::ChoiceOracle::choose(&mut oracle, w1, d4).unwrap(),
        choice::ChoiceValue(3)
    );
    assert_eq!(
        choice::ChoiceOracle::choose(&mut oracle, w1, d2).unwrap(),
        choice::ChoiceValue(0)
    );

    let mut wrong_worker = choice::SparseChoices::new(&retained);
    assert_eq!(
        choice::ChoiceOracle::choose(&mut wrong_worker, w1, d2).unwrap(),
        choice::ChoiceValue(0)
    );
    assert_eq!(
        choice::ChoiceOracle::choose(&mut wrong_worker, w2, d4),
        Err(error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(1)
        })
    );

    let mut wrong_domain = choice::SparseChoices::new(&retained);
    assert_eq!(
        choice::ChoiceOracle::choose(&mut wrong_domain, w1, d2).unwrap(),
        choice::ChoiceValue(0)
    );
    assert_eq!(
        choice::ChoiceOracle::choose(&mut wrong_domain, w1, d2),
        Err(error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(1)
        })
    );
}

#[test]
fn trace_choice_made_round_trips_and_validates() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let domain = choice::ChoiceDomain::new(4).unwrap();
    let decision =
        choice::ChoiceDecision::new(choice::ChoiceIndex(0), w1, domain, choice::ChoiceValue(3))
            .unwrap();

    let tr = trace::Trace::new(
        ids::Seed(7),
        policy::ExplorationMode::BoundedExhaustive,
        vec![w1, w2],
        vec![],
        vec![
            trace::TraceEvent::ChoiceMade {
                step: ids::StepIndex(0),
                decision,
            },
            trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w1,
                meta: None,
            },
        ],
    )
    .unwrap();

    let json = tr.to_json().unwrap();
    assert!(
        json.contains("\"domain_len\": 4"),
        "expected domain_len key in:\n{json}"
    );
    let parsed = trace::Trace::from_json(&json).unwrap();

    assert_eq!(parsed, tr);
    assert_eq!(parsed.to_choice_decisions(), vec![decision]);

    assert!(
        trace::Trace::from_json(
            r#"{"format_version":1,"seed":7,"mode":"bounded_exhaustive","workers":[1],"faults":[],"events":[{"type":"choice_made","step":0,"index":0,"worker":1,"domain":3,"value":1}]}"#
        )
        .is_err()
    );

    assert!(
        trace::Trace::from_json(
            r#"{"format_version":1,"seed":7,"mode":"bounded_exhaustive","workers":[1],"faults":[],"events":[{"type":"choice_made","step":0,"index":0,"worker":1,"domain_len":0,"value":0}]}"#
        )
        .is_err()
    );

    assert!(
        trace::Trace::from_json(
            r#"{"format_version":1,"seed":7,"mode":"bounded_exhaustive","workers":[1],"faults":[],"events":[{"type":"choice_made","step":0,"index":0,"worker":1,"domain_len":3,"value":3}]}"#
        )
        .is_err()
    );

    // Reject duplicate / non-sequential ChoiceMade indices.
    let d2 = choice::ChoiceDomain::new(2).unwrap();
    assert_eq!(
        trace::Trace::new(
            ids::Seed(7),
            policy::ExplorationMode::BoundedExhaustive,
            vec![w1],
            vec![],
            vec![
                trace::TraceEvent::ChoiceMade {
                    step: ids::StepIndex(0),
                    decision: choice::ChoiceDecision::new(
                        choice::ChoiceIndex(0),
                        w1,
                        d2,
                        choice::ChoiceValue(0),
                    )
                    .unwrap(),
                },
                trace::TraceEvent::ChoiceMade {
                    step: ids::StepIndex(1),
                    decision: choice::ChoiceDecision::new(
                        choice::ChoiceIndex(0),
                        w1,
                        d2,
                        choice::ChoiceValue(1),
                    )
                    .unwrap(),
                },
            ],
        ),
        Err(error::CoreError::ChoiceDiverged {
            index: choice::ChoiceIndex(0),
        })
    );
    assert_eq!(
        choice::ChoiceTape::new(vec![choice::ChoiceValue(0)], 2),
        Err(error::CoreError::InvalidChoiceDivergenceDepth {
            divergence_depth: 2,
            prefix_len: 1,
        })
    );
}
