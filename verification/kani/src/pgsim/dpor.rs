use std::num::NonZeroUsize;

use pgsim_core::{
    coordinator, ids,
    policy::dpor::{self, dependence},
};

#[cfg(kani)]
fn mode_from_index(idx: u8) -> dependence::PgLockMode {
    match idx {
        0 => dependence::PgLockMode::AccessShare,
        1 => dependence::PgLockMode::RowShare,
        2 => dependence::PgLockMode::RowExclusive,
        3 => dependence::PgLockMode::ShareUpdateExclusive,
        4 => dependence::PgLockMode::Share,
        5 => dependence::PgLockMode::ShareRowExclusive,
        6 => dependence::PgLockMode::Exclusive,
        _ => dependence::PgLockMode::AccessExclusive,
    }
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(4)]
fn verify_pg_lock_conflict_symmetry_and_pure_read_commutativity() {
    let a_idx: u8 = kani::any();
    let b_idx: u8 = kani::any();
    kani::assume(a_idx < 8 && b_idx < 8);

    let a = mode_from_index(a_idx);
    let b = mode_from_index(b_idx);

    assert_eq!(a.table_lock_conflicts(b), b.table_lock_conflicts(a));
    assert_eq!(a.data_conflicts(b), b.data_conflicts(a));

    if a.is_pure_read() && b.is_pure_read() {
        assert!(!a.data_conflicts(b));
        assert!(!a.table_lock_conflicts(b));
    } else {
        assert!(a.data_conflicts(b));
    }

    if a.table_lock_conflicts(b) {
        assert!(a.data_conflicts(b));
    }
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(6)]
fn verify_access_footprint_symmetry_monotonicity_and_opaque() {
    let r1: u32 = kani::any();
    let r2: u32 = kani::any();
    let r3: u32 = kani::any();
    kani::assume(r1 <= 2 && r2 <= 2 && r3 <= 2);

    let m1_idx: u8 = kani::any();
    let m2_idx: u8 = kani::any();
    let m3_idx: u8 = kani::any();
    kani::assume(m1_idx < 8 && m2_idx < 8 && m3_idx < 8);

    let m1 = mode_from_index(m1_idx);
    let m2 = mode_from_index(m2_idx);
    let m3 = mode_from_index(m3_idx);

    let mut a = dependence::AccessFootprint::empty();
    let mut b = dependence::AccessFootprint::empty();

    a.record_lock(dependence::RelationOid(r1), m1);
    b.record_lock(dependence::RelationOid(r2), m2);

    let conflict_ab = a.conflicts_with(&b);

    assert_eq!(conflict_ab, b.conflicts_with(&a));

    // Monotonicity: adding another lock or merging can only preserve or introduce conflicts.
    let mut a_ext = a.clone();

    a_ext.record_lock(dependence::RelationOid(r3), m3);

    if conflict_ab {
        assert!(a_ext.conflicts_with(&b));
    }

    let mut c = dependence::AccessFootprint::empty();

    c.record_lock(dependence::RelationOid(r3), m3);

    let mut a_merged = a.clone();

    a_merged.merge(&c);

    assert_eq!(a_merged.conflicts_with(&b), b.conflicts_with(&a_merged));

    if conflict_ab || c.conflicts_with(&b) {
        assert!(a_merged.conflicts_with(&b));
    }

    let empty = dependence::AccessFootprint::empty();
    let opaque = dependence::AccessFootprint::opaque();

    assert!(opaque.conflicts_with(&empty));
    assert!(empty.conflicts_with(&opaque));
    assert!(opaque.conflicts_with(&opaque));
    assert!(opaque.conflicts_with(&a));
    assert!(a.conflicts_with(&opaque));

    let mut absorbed = a.clone();

    absorbed.merge(&opaque);
    assert!(absorbed.is_opaque());
    assert!(absorbed.conflicts_with(&empty));
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(6)]
fn verify_advisory_lock_conflict_symmetry_and_canonical_footprint() {
    let c1: u32 = kani::any();
    let o1: u32 = kani::any();
    let c2: u32 = kani::any();
    let o2: u32 = kani::any();
    kani::assume(c1 <= 1 && o1 <= 1 && c2 <= 1 && o2 <= 1);

    let s1: i16 = kani::any();
    let s2: i16 = kani::any();
    kani::assume(s1 == 1 || s1 == 2);
    kani::assume(s2 == 1 || s2 == 2);

    let m1_idx: u8 = kani::any();
    let m2_idx: u8 = kani::any();
    kani::assume(m1_idx < 8 && m2_idx < 8);

    let m1 = if m1_idx % 2 == 0 {
        dependence::AdvisoryLockMode::Share
    } else {
        dependence::AdvisoryLockMode::Exclusive
    };
    let m2 = if m2_idx % 2 == 0 {
        dependence::AdvisoryLockMode::Share
    } else {
        dependence::AdvisoryLockMode::Exclusive
    };

    // Mode-level conflict symmetry and Share+Share commutativity.
    assert_eq!(m1.conflicts(m2), m2.conflicts(m1));
    if matches!(m1, dependence::AdvisoryLockMode::Share)
        && matches!(m2, dependence::AdvisoryLockMode::Share)
    {
        assert!(!m1.conflicts(m2));
    } else {
        assert!(m1.conflicts(m2));
    }

    let k1 = dependence::AdvisoryLockKey::from_pg_locks(c1, o1, s1).unwrap();
    let k2 = dependence::AdvisoryLockKey::from_pg_locks(c2, o2, s2).unwrap();

    let rel_lock = dependence::RelationLock {
        relation: dependence::RelationOid(0),
        mode: dependence::PgLockMode::AccessShare,
        grant: dependence::LockGrantState::Granted,
    };
    let rel_only = dependence::AccessFootprint::from_locks([rel_lock]);
    let canonical = dependence::AccessFootprint::from_relation_and_advisory_locks(
        [rel_lock],
        std::iter::empty(),
    );

    assert_eq!(rel_only, canonical);

    let mut a = dependence::AccessFootprint::empty();
    let mut b = dependence::AccessFootprint::empty();

    a.record_advisory_lock(k1, m1);
    b.record_advisory_lock(k2, m2);

    assert_eq!(a.conflicts_with(&b), b.conflicts_with(&a));

    if k1 == k2 {
        assert_eq!(a.conflicts_with(&b), m1.conflicts(m2));
    } else {
        assert!(!a.conflicts_with(&b));
    }

    // Disjoint advisory and relation footprints do not conflict.
    assert!(!a.conflicts_with(&rel_only));
    assert!(!rel_only.conflicts_with(&a));

    // Observed (relations) + Observed (advisory) merge stays symmetric and preserves conflicts.
    let mut merged = rel_only.clone();

    merged.merge(&a);
    assert_eq!(merged.conflicts_with(&b), b.conflicts_with(&merged));
    assert_eq!(merged.conflicts_with(&b), a.conflicts_with(&b));
    assert_ne!(merged, rel_only);

    // Opaque absorption.
    let empty = dependence::AccessFootprint::empty();
    let opaque = dependence::AccessFootprint::opaque();

    assert!(opaque.conflicts_with(&a));
    assert!(a.conflicts_with(&opaque));
    merged.merge(&opaque);
    assert!(merged.is_opaque());
    assert!(merged.conflicts_with(&empty));
}

/// Verifies that an over-preemption-bound race backtrack does not suppress ancestor fallback
/// backtracking in [`dpor::DporExplorer`].
fn check_unschedulable_backtrack_triggers_ancestor_fallback(bound_raw: u32) {
    use pgsim_core::policy::Policy as _;

    let Some(max_runs) = NonZeroUsize::new(4) else {
        return;
    };
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let w3 = ids::WorkerId(3);
    let cfg =
        dpor::DporConfig::new(max_runs).with_max_preemptions(Some(ids::PreemptionBound(bound_raw)));
    let mut explorer = dpor::DporExplorer::new(cfg);

    let Some(mut run) = explorer.next_run() else {
        return;
    };
    let (Ok(e0), Ok(e12), Ok(e3)) = (
        coordinator::NonEmptyWorkers::new([w1, w2, w3]),
        coordinator::NonEmptyWorkers::new([w2, w3]),
        coordinator::NonEmptyWorkers::new([w3]),
    ) else {
        return;
    };

    let mut read_r0 = dependence::AccessFootprint::empty();
    read_r0.record_lock(
        dependence::RelationOid(0),
        dependence::PgLockMode::AccessShare,
    );
    let mut write_r1 = dependence::AccessFootprint::empty();
    write_r1.record_lock(
        dependence::RelationOid(1),
        dependence::PgLockMode::AccessExclusive,
    );

    // Record trace [w1, w2, w2, w3] where step 2 (w2) races with step 3 (w3) on rel 1.
    // Because `w1` is not enabled at [w1] (`e12 = [w2, w3]`), only the switch w2 -> w3 at step 3
    // counts as a preemption (cost 1):
    // - bound == 0: direct backtrack [w1, w2, w3] is over budget, so fallback schedules ancestor
    //   [w1, w3] (cost 0).
    // - bound >= 1: direct backtrack [w1, w2, w3] is schedulable (cost 1 <= bound).
    assert_eq!(run.pick(ids::StepIndex(0), &e0, None), Ok(w1));
    run.record_step_access(ids::StepIndex(0), w1, read_r0.clone());

    assert_eq!(run.pick(ids::StepIndex(1), &e12, Some(w1)), Ok(w2));
    run.record_step_access(ids::StepIndex(1), w2, read_r0);

    assert_eq!(run.pick(ids::StepIndex(2), &e12, Some(w2)), Ok(w2));
    run.record_step_access(ids::StepIndex(2), w2, write_r1.clone());

    assert_eq!(run.pick(ids::StepIndex(3), &e3, Some(w2)), Ok(w3));
    run.record_step_access(ids::StepIndex(3), w3, write_r1);

    explorer.finish_run(run.build_trace(&[]));
    assert_eq!(explorer.runs_completed(), 1);

    let next_run = explorer.next_run();
    assert!(
        next_run.is_some(),
        "expected fallback or direct backtrack run for bound={bound_raw}"
    );
    let Some(mut next_run) = next_run else {
        return;
    };

    if bound_raw == 0 {
        assert_eq!(next_run.pick(ids::StepIndex(0), &e0, None), Ok(w1));
        assert_eq!(next_run.pick(ids::StepIndex(1), &e12, Some(w1)), Ok(w3));
    } else {
        assert_eq!(next_run.pick(ids::StepIndex(0), &e0, None), Ok(w1));
        assert_eq!(next_run.pick(ids::StepIndex(1), &e12, Some(w1)), Ok(w2));
        assert_eq!(next_run.pick(ids::StepIndex(2), &e12, Some(w2)), Ok(w3));
    }
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(8)]
fn verify_dpor_unschedulable_backtrack_does_not_suppress_fallback() {
    let bound_raw: u32 = kani::any();
    kani::assume(bound_raw <= 2);

    check_unschedulable_backtrack_triggers_ancestor_fallback(bound_raw);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dpor_fallback_smoke() {
        for bound in 0..=2 {
            check_unschedulable_backtrack_triggers_ancestor_fallback(bound);
        }
    }
}
