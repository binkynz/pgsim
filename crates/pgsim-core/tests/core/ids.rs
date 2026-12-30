use pgsim_core::{error, ids};
use rand_chacha::rand_core::Rng;

#[test]
fn seed_produces_identical_streams() {
    let mut a = ids::Seed::from(42).into_rng();
    let mut b = ids::Seed(42).into_rng();

    assert_eq!(a.next_u64(), b.next_u64());
    assert_eq!(a.next_u64(), b.next_u64());
    assert_eq!(ids::Seed(42).to_string(), "42");
}

#[test]
fn worker_application_name_round_trips_strictly() {
    let worker = ids::WorkerId::from(7);
    let name = worker.application_name();

    assert_eq!(name, "pgsim:7");
    assert_eq!(ids::WorkerId::parse_application_name(&name), Some(worker));
    assert_eq!(ids::WorkerId::parse_application_name("pgsim:"), None);
    assert_eq!(ids::WorkerId::parse_application_name("pgsim:+7"), None);
    assert_eq!(ids::WorkerId::parse_application_name("pgsim:7a"), None);
    assert_eq!(ids::WorkerId::parse_application_name("other:7"), None);
    assert_eq!(
        ids::WorkerId::parse_application_name("pgsim:99999999999999999"),
        None
    );
    assert_eq!(worker.to_string(), "w7");
}

#[test]
fn step_and_site_indices_check_overflow() {
    assert_eq!(ids::StepIndex::ZERO.next(), Ok(ids::StepIndex(1)));
    assert_eq!(
        ids::StepIndex(u64::MAX).next(),
        Err(error::CoreError::StepOverflow)
    );

    assert_eq!(ids::SiteIndex::ZERO.next(), Ok(ids::SiteIndex(1)));
    assert_eq!(
        ids::SiteIndex(u32::MAX).next(),
        Err(error::CoreError::SiteOverflow)
    );
}

#[test]
fn nonzero_bounds_validate_and_reject_zero() {
    assert_eq!(
        ids::YieldBudget::new(0),
        Err(error::CoreError::InvalidYieldBudget { value: 0 })
    );
    assert_eq!(ids::YieldBudget::DEFAULT.get(), ids::DEFAULT_YIELD_BUDGET);
    assert_eq!(usize::from(ids::YieldBudget::try_from(4).unwrap()), 4);

    assert_eq!(
        ids::EstimatedSteps::new(0),
        Err(error::CoreError::InvalidEstimatedSteps { value: 0 })
    );
    assert_eq!(
        ids::EstimatedSteps::DEFAULT.get(),
        ids::DEFAULT_ESTIMATED_STEPS
    );
    assert_eq!(u64::from(ids::EstimatedSteps::try_from(12).unwrap()), 12);

    assert_eq!(ids::PreemptionBound::ZERO.get(), 0);
    assert_eq!(
        ids::PreemptionBound::DEFAULT.get(),
        ids::DEFAULT_PREEMPTION_BOUND
    );
}
