//! Bounded verification harnesses for [`pgsim_core::shrink::ShrinkSchedulePolicy::Sticky`].

use std::collections::BTreeMap;

use pgsim_core::{coordinator, ids, policy::Policy as _, shrink};

fn check_sticky_pick(
    runnable_mask: u8,
    step_raw: u64,
    first_worker_idx: Option<u8>,
    last_worker_idx: Option<u8>,
    override_worker_idx: Option<u8>,
) {
    let workers: Vec<ids::WorkerId> = (0u8..3u8)
        .filter(|i| (runnable_mask & (1u8 << i)) != 0)
        .map(|i| ids::WorkerId(u32::from(i) + 1))
        .collect();

    let Ok(runnable) = coordinator::NonEmptyWorkers::new(workers) else {
        return;
    };

    let step = ids::StepIndex(step_raw);
    let first_worker = first_worker_idx.map(|i| ids::WorkerId(u32::from(i % 3) + 1));
    let last_worker = last_worker_idx.map(|i| ids::WorkerId(u32::from(i % 3) + 1));
    let mut overrides = BTreeMap::new();

    if let Some(ov_idx) = override_worker_idx {
        overrides.insert(step, ids::WorkerId(u32::from(ov_idx % 3) + 1));
    }

    let mut policy = shrink::ShrinkSchedulePolicy::Sticky {
        first_worker,
        preemption_overrides: overrides.clone(),
    };

    let picked = policy.pick(step, &runnable, last_worker);
    assert!(picked.is_ok());

    let Ok(chosen) = picked else {
        return;
    };

    assert!(runnable.contains(chosen));

    let expected = if let Some(&ov) = overrides.get(&step)
        && runnable.contains(ov)
    {
        ov
    } else if let Some(last) = last_worker
        && runnable.contains(last)
    {
        last
    } else if step == ids::StepIndex(0)
        && let Some(first) = first_worker
        && runnable.contains(first)
    {
        first
    } else {
        runnable.first()
    };

    assert_eq!(chosen, expected);
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(6)]
fn verify_sticky_policy_pick_priority_and_membership() {
    let runnable_mask: u8 = kani::any();
    let step_raw: u64 = kani::any();
    let first_opt: Option<u8> = kani::any();
    let last_opt: Option<u8> = kani::any();
    let ov_opt: Option<u8> = kani::any();
    kani::assume((1..=0b111).contains(&runnable_mask));
    kani::assume(step_raw <= 2);
    if let Some(i) = first_opt {
        kani::assume(i < 3);
    }
    if let Some(i) = last_opt {
        kani::assume(i < 3);
    }
    if let Some(i) = ov_opt {
        kani::assume(i < 3);
    }

    check_sticky_pick(runnable_mask, step_raw, first_opt, last_opt, ov_opt);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sticky_policy_exhaustive_small_smoke() {
        let opts = [None, Some(0), Some(1), Some(2)];

        for mask in 1u8..=0b111u8 {
            for step in 0u64..=2u64 {
                for first in opts {
                    for last in opts {
                        for ov in opts {
                            check_sticky_pick(mask, step, first, last, ov);
                        }
                    }
                }
            }
        }
    }
}
