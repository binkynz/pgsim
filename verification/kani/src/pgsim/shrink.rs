use pgsim_core::shrink;

#[kani::proof]
#[kani::unwind(18)]
fn verify_ddmin_terminates_under_arbitrary_oracle() {
    let len: usize = kani::any();
    kani::assume(len <= 3);

    let mut items = Vec::new();
    for idx in 0..len {
        items.push(idx as u8);
    }

    let mut dd = shrink::ddmin::Ddmin::new(items);
    let mut iterations = 0usize;

    loop {
        assert!(iterations <= 15);
        match dd.next_step() {
            shrink::ddmin::DdminStep::Evaluate(_) => {
                let outcome = if kani::any() {
                    shrink::TestOutcome::ReproducesFailure
                } else {
                    shrink::TestOutcome::PassedOrIrrelevant
                };
                dd.record_outcome(outcome);
                iterations += 1;
            }
            shrink::ddmin::DdminStep::Done(min) => {
                assert!(min.len() <= len);
                break;
            }
            _ => unreachable!(),
        }
    }
}
