#[cfg(kani)]
use pgsim_core::error;
use pgsim_core::{choice, ids};

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(2)]
fn verify_choice_domain_and_value_bounds() {
    let len: usize = kani::any();
    let value: usize = kani::any();

    match choice::ChoiceDomain::new(len) {
        Ok(domain) => {
            assert!(len >= 1);
            assert_eq!(domain.len(), len);
            assert_eq!(domain.get(), len);

            match choice::ChoiceValue::new(value, domain) {
                Ok(v) => {
                    assert!(v.get() < domain.len());
                    assert_eq!(v.get(), value);
                }
                Err(_) => {
                    assert!(value >= domain.len());
                }
            }
        }
        Err(_) => {
            assert_eq!(len, 0);
        }
    }
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(6)]
fn verify_choice_tape_respects_domain_bounds() {
    let d_len: usize = kani::any();
    kani::assume(d_len >= 1 && d_len <= 4);

    let forced: usize = kani::any();
    kani::assume(forced <= 5);

    let domain = choice::ChoiceDomain::new(d_len).unwrap();
    let mut tape = choice::ChoiceTape::new(vec![choice::ChoiceValue(forced)], 0).unwrap();
    let worker = ids::WorkerId(0);

    match choice::ChoiceOracle::choose(&mut tape, worker, domain) {
        Ok(val) => {
            assert!(forced < d_len);
            assert_eq!(val.get(), forced);
            assert!(val.get() < domain.len());
            assert_eq!(tape.observed().len(), 1);

            let fallback = choice::ChoiceOracle::choose(&mut tape, worker, domain).unwrap();

            assert_eq!(fallback.get(), 0);
            assert!(fallback.get() < domain.len());
            assert_eq!(tape.observed().len(), 2);
        }
        Err(err) => {
            assert!(forced >= d_len);
            assert_eq!(
                err,
                error::CoreError::ChoiceDiverged {
                    index: choice::ChoiceIndex::ZERO,
                }
            );
            assert!(tape.observed().is_empty());

            let retry = choice::ChoiceOracle::choose(&mut tape, worker, domain);

            assert_eq!(
                retry,
                Err(error::CoreError::ChoiceDiverged {
                    index: choice::ChoiceIndex::ZERO,
                })
            );
            assert!(tape.observed().is_empty());
        }
    }
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(8)]
fn verify_choice_tree_respects_max_depth_and_max_runs() {
    let max_depth: usize = kani::any();
    let max_runs: usize = kani::any();
    kani::assume(max_depth <= 2);
    kani::assume((1..=4).contains(&max_runs));
    let max_runs_nz = std::num::NonZeroUsize::new(max_runs).unwrap();

    let worker = ids::WorkerId(0);
    let first_domain = choice::ChoiceDomain::new(2).unwrap();
    let d1 = choice::ChoiceDomain::new(1).unwrap();
    let d2 = choice::ChoiceDomain::new(2).unwrap();
    let mut tree = choice::ChoiceTree::new(choice::ChoiceBounds::new(max_depth, max_runs_nz));
    let mut executed = 0usize;
    let mut seen: [(usize, usize); 4] = [(usize::MAX, usize::MAX); 4];

    while let Some(mut tape) = tree.next_tape() {
        let first = choice::ChoiceOracle::choose(&mut tape, worker, first_domain)
            .unwrap()
            .get();
        // Data-dependent second domain: 0 -> [0], 1 -> [0, 1].
        let second_domain = if first == 0 { d1 } else { d2 };
        let second = choice::ChoiceOracle::choose(&mut tape, worker, second_domain)
            .unwrap()
            .get();

        assert!(first < first_domain.len());
        assert!(second < second_domain.len());

        for prev in &seen[..executed] {
            assert_ne!(*prev, (first, second));
        }

        seen[executed] = (first, second);
        executed += 1;
        assert!(executed <= max_runs);

        tree.record_run(&tape);
    }

    assert_eq!(tree.runs_started(), executed);
    assert!(tree.runs_started() <= max_runs);

    if max_depth == 0 {
        assert_eq!(executed, 1);
    } else if max_depth == 1 {
        let expected = 2usize.min(max_runs);

        assert_eq!(executed, expected);
    } else {
        // Total distinct leaves of the data-dependent tree: (0,0), (1,0), (1,1).
        let expected = 3usize.min(max_runs);

        assert_eq!(executed, expected);
    }
}

fn check_fallback_choices(seed_raw: u64, diverge_kind: u8) {
    use choice::ChoiceOracle as _;

    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let d2 = match choice::ChoiceDomain::new(2) {
        Ok(d) => d,
        Err(_) => return,
    };
    let d3 = match choice::ChoiceDomain::new(3) {
        Ok(d) => d,
        Err(_) => return,
    };
    let seed = ids::Seed(seed_raw);
    let decisions = match (
        choice::ChoiceDecision::new(choice::ChoiceIndex(0), w1, d2, choice::ChoiceValue(1)),
        choice::ChoiceDecision::new(choice::ChoiceIndex(1), w1, d3, choice::ChoiceValue(2)),
    ) {
        (Ok(a), Ok(b)) => vec![a, b],
        _ => return,
    };

    let mut fallback = choice::FallbackChoices::new(decisions, seed);
    let mut expected_seeded = choice::SeededChoices::new(seed);

    // Draw 0 always replays the recorded script strictly.
    assert_eq!(fallback.choose(w1, d2), Ok(choice::ChoiceValue(1)));

    // Draw 1 diverges on worker mismatch, domain mismatch, or script exhaustion after replay.
    match diverge_kind % 3 {
        0 => {
            // Worker mismatch at draw 1.
            assert_eq!(fallback.choose(w2, d3), expected_seeded.choose(w2, d3));
        }
        1 => {
            // Domain mismatch at draw 1.
            assert_eq!(fallback.choose(w1, d2), expected_seeded.choose(w1, d2));
        }
        _ => {
            // Replay draw 1, then diverge on script exhaustion at draw 2.
            assert_eq!(fallback.choose(w1, d3), Ok(choice::ChoiceValue(2)));
            assert_eq!(fallback.choose(w1, d3), expected_seeded.choose(w1, d3));
        }
    }

    // Subsequent draws stay permanently on SeededChoices without reverting.
    assert_eq!(fallback.choose(w1, d2), expected_seeded.choose(w1, d2));
    assert_eq!(fallback.choose(w1, d3), expected_seeded.choose(w1, d3));
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(6)]
fn verify_fallback_choices_replays_then_falls_back_permanently() {
    let seed_raw: u64 = kani::any();
    let diverge_kind: u8 = kani::any();

    check_fallback_choices(seed_raw, diverge_kind);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_choices_smoke() {
        for seed in [0u64, 7, 42, u64::MAX] {
            for kind in 0u8..3u8 {
                check_fallback_choices(seed, kind);
            }
        }
    }
}
