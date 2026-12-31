//! Bounded verification harnesses for [`pgsim_core::fault::FaultSet`].

use pgsim_core::{error, fault};

const ALL_BITS: u8 = 0x7f;

fn fault_set_from_mask(mask: u8) -> Option<fault::FaultSet> {
    let masked = mask & ALL_BITS;
    if masked == 0 {
        return None;
    }

    let kinds = fault::FaultKind::ALL
        .iter()
        .copied()
        .enumerate()
        .filter(|(idx, _)| (masked & (1u8 << idx)) != 0)
        .map(|(_, kind)| kind);

    fault::FaultSet::try_from_iter(kinds).ok()
}

fn check_fault_set_invariants(a_raw: u8, b_raw: u8, c_raw: u8) {
    assert_eq!(
        fault::FaultSet::try_from_iter([]),
        Err(error::CoreError::EmptyFaultSet)
    );
    assert_eq!(fault::FaultSet::ALL.len(), fault::FaultKind::ALL.len());
    assert!(!fault::FaultSet::ALL.is_empty());

    let Some(a) = fault_set_from_mask(a_raw) else {
        return;
    };
    assert!(!a.is_empty());
    assert!(a.len() <= fault::FaultKind::ALL.len());

    // ExactSizeIterator, FusedIterator, and canonical FaultKind::ALL ordering.
    let mut iter = a.iter();
    let expected_len = a.len();
    let mut prev_pos: Option<usize> = None;

    for yielded in 0..expected_len {
        let (lo, hi) = iter.size_hint();
        assert_eq!(lo, expected_len - yielded);
        assert_eq!(hi, Some(expected_len - yielded));

        let kind = iter.next();
        assert!(kind.is_some());
        if let Some(k) = kind {
            assert!(a.contains(k));
            let pos = fault::FaultKind::ALL.iter().position(|x| *x == k);
            assert!(pos.is_some());
            if let (Some(prev), Some(curr)) = (prev_pos, pos) {
                assert!(prev < curr);
            }
            prev_pos = pos;
        }
    }

    assert_eq!(iter.size_hint(), (0, Some(0)));
    assert_eq!(iter.next(), None);
    assert_eq!(iter.next(), None);

    // Idempotence and ALL absorption.
    #[allow(clippy::eq_op)]
    let a_union_a = a | a;
    assert_eq!(a_union_a, a);
    assert_eq!(a | fault::FaultSet::ALL, fault::FaultSet::ALL);
    assert_eq!(fault::FaultSet::ALL | a, fault::FaultSet::ALL);

    // All 4 BitOr impls: FaultKind|FaultKind, FaultKind|FaultSet, FaultSet|FaultKind, FaultSet|FaultSet.
    let k1 = fault::FaultKind::ALL[usize::from(b_raw) % fault::FaultKind::ALL.len()];
    let k2 = fault::FaultKind::ALL[usize::from(c_raw) % fault::FaultKind::ALL.len()];

    assert_eq!(k1 | k2, k2 | k1);
    #[allow(clippy::eq_op)]
    let k1_union_k1 = k1 | k1;
    assert_eq!(k1_union_k1, fault::FaultSet::only(k1));
    assert_eq!(k1 | a, a | k1);
    assert_eq!(k1 | fault::FaultSet::ALL, fault::FaultSet::ALL);
    assert_eq!(fault::FaultSet::ALL | k1, fault::FaultSet::ALL);

    if let Some(b) = fault_set_from_mask(b_raw) {
        assert_eq!(a | b, b | a);
        assert_eq!(a | k1 | b, a | (k1 | b));

        if let Some(c) = fault_set_from_mask(c_raw) {
            assert_eq!((a | b) | c, a | (b | c));
        }
    }
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(10)]
fn verify_fault_set_bitmask_algebra_and_iter() {
    let a: u8 = kani::any();
    let b: u8 = kani::any();
    let c: u8 = kani::any();
    kani::assume(a <= ALL_BITS && b <= ALL_BITS && c <= ALL_BITS);

    check_fault_set_invariants(a, b, c);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_set_exhaustive_bitmask_smoke() {
        for a in 0..=ALL_BITS {
            check_fault_set_invariants(a, a ^ 0x55, a.rotate_left(1) & ALL_BITS);
        }
    }
}
