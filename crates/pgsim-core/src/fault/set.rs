//! Non-empty deterministic bitset of [`fault::FaultKind`] values.

use std::{iter::FusedIterator, num::NonZeroU8, ops::BitOr};

use serde::{Deserialize, Serialize};

use crate::{error, fault};

/// Bitmask covering every built-in [`fault::FaultKind`] variant.
const ALL_BITS: u8 = fault::FaultKind::AmbiguousCommit.bit()
    | fault::FaultKind::SerializationFailure.bit()
    | fault::FaultKind::DeadlockDetected.bit()
    | fault::FaultKind::LockNotAvailable.bit()
    | fault::FaultKind::StatementTimeout.bit()
    | fault::FaultKind::ReadOnlyTransaction.bit()
    | fault::FaultKind::Disconnect.bit();

/// Guaranteed non-empty, zero-allocation, deterministic set of [`fault::FaultKind`] values.
///
/// Combine fault kinds with `|` (`FaultKind::AmbiguousCommit | FaultKind::Disconnect`), pass a
/// single [`fault::FaultKind`] via `Into<FaultSet>`, use [`Self::ALL`], or validate dynamic
/// collections with [`Self::try_from_iter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "Vec<fault::FaultKind>", into = "Vec<fault::FaultKind>")]
pub struct FaultSet(NonZeroU8);

impl FaultSet {
    /// Set containing all built-in [`fault::FaultKind`] variants.
    pub const ALL: Self = match NonZeroU8::new(ALL_BITS) {
        Some(bits) => Self(bits),
        None => panic!("ALL_BITS is non-zero"),
    };

    /// Creates a singleton set containing only `kind`.
    #[must_use]
    pub const fn only(kind: fault::FaultKind) -> Self {
        match NonZeroU8::new(kind.bit()) {
            Some(bits) => Self(bits),
            // Unreachable: every `FaultKind::bit()` returns a single non-zero bit.
            None => Self::ALL,
        }
    }

    /// Returns the union of `self` and `other`.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        let combined = self.0.get() | other.0.get();

        match NonZeroU8::new(combined) {
            Some(bits) => Self(bits),
            // Unreachable: `self.0` and `other.0` are both non-zero.
            None => Self::ALL,
        }
    }

    /// Returns `true` when `kind` is a member of this set.
    #[must_use]
    pub const fn contains(self, kind: fault::FaultKind) -> bool {
        (self.0.get() & kind.bit()) != 0
    }

    /// Returns the number of fault kinds in this set (always `>= 1`).
    #[must_use]
    pub const fn len(self) -> usize {
        self.0.get().count_ones() as usize
    }

    /// Always returns `false` because [`FaultSet`] is guaranteed non-empty.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        false
    }

    /// Builds a [`FaultSet`] from an iterator, rejecting empty iterators.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::EmptyFaultSet`] if `kinds` yields no elements.
    pub fn try_from_iter(
        kinds: impl IntoIterator<Item = fault::FaultKind>,
    ) -> Result<Self, error::CoreError> {
        let mut bits = 0u8;

        for kind in kinds {
            bits |= kind.bit();
        }

        let nz = NonZeroU8::new(bits).ok_or(error::CoreError::EmptyFaultSet)?;

        Ok(Self(nz))
    }

    /// Iterates over the contained fault kinds in canonical [`fault::FaultKind::ALL`] order
    /// without allocating.
    #[must_use]
    pub const fn iter(self) -> FaultSetIter {
        FaultSetIter {
            remaining: self.0.get(),
            next_index: 0,
        }
    }

    /// Collects the contained fault kinds in canonical [`fault::FaultKind::ALL`] order.
    #[must_use]
    pub fn to_vec(self) -> Vec<fault::FaultKind> {
        self.iter().collect()
    }
}

impl From<fault::FaultKind> for FaultSet {
    fn from(kind: fault::FaultKind) -> Self {
        Self::only(kind)
    }
}

impl TryFrom<Vec<fault::FaultKind>> for FaultSet {
    type Error = error::CoreError;

    fn try_from(kinds: Vec<fault::FaultKind>) -> Result<Self, Self::Error> {
        Self::try_from_iter(kinds)
    }
}

impl From<FaultSet> for Vec<fault::FaultKind> {
    fn from(set: FaultSet) -> Self {
        set.to_vec()
    }
}

impl BitOr<fault::FaultKind> for fault::FaultKind {
    type Output = FaultSet;

    fn bitor(self, rhs: fault::FaultKind) -> Self::Output {
        FaultSet::only(self).union(FaultSet::only(rhs))
    }
}

impl BitOr<FaultSet> for fault::FaultKind {
    type Output = FaultSet;

    fn bitor(self, rhs: FaultSet) -> Self::Output {
        FaultSet::only(self).union(rhs)
    }
}

impl BitOr<fault::FaultKind> for FaultSet {
    type Output = FaultSet;

    fn bitor(self, rhs: fault::FaultKind) -> Self::Output {
        self.union(FaultSet::only(rhs))
    }
}

impl BitOr<FaultSet> for FaultSet {
    type Output = FaultSet;

    fn bitor(self, rhs: FaultSet) -> Self::Output {
        self.union(rhs)
    }
}

/// Zero-allocation iterator over a [`FaultSet`] in canonical [`fault::FaultKind::ALL`] order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FaultSetIter {
    remaining: u8,
    next_index: usize,
}

impl Iterator for FaultSetIter {
    type Item = fault::FaultKind;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(&kind) = fault::FaultKind::ALL.get(self.next_index) {
            self.next_index += 1;

            let bit = kind.bit();
            if (self.remaining & bit) != 0 {
                self.remaining &= !bit;
                return Some(kind);
            }
        }

        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining.count_ones() as usize;

        (len, Some(len))
    }
}

impl ExactSizeIterator for FaultSetIter {}

impl FusedIterator for FaultSetIter {}

impl IntoIterator for FaultSet {
    type Item = fault::FaultKind;
    type IntoIter = FaultSetIter;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_set_supports_bitor_try_from_iter_and_serde() {
        let pair = fault::FaultKind::AmbiguousCommit | fault::FaultKind::DeadlockDetected;
        assert_eq!(pair.len(), 2);
        assert!(!pair.is_empty());
        assert!(pair.contains(fault::FaultKind::AmbiguousCommit));
        assert!(pair.contains(fault::FaultKind::DeadlockDetected));
        assert!(!pair.contains(fault::FaultKind::Disconnect));

        let triple = pair | fault::FaultKind::Disconnect;
        assert_eq!(triple.len(), 3);
        assert_eq!(
            (fault::FaultKind::Disconnect | pair),
            triple,
            "BitOr must be commutative"
        );
        assert_eq!(
            FaultSet::try_from_iter([]),
            Err(error::CoreError::EmptyFaultSet)
        );
        assert_eq!(FaultSet::ALL.len(), fault::FaultKind::ALL.len());

        let json = serde_json::to_string(&triple).unwrap();
        let decoded: FaultSet = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, triple);

        let empty_err: Result<FaultSet, _> = serde_json::from_str("[]");
        assert!(empty_err.is_err());
    }

    #[test]
    fn fault_set_iter_is_exact_fused_and_canonical() {
        let set = fault::FaultKind::Disconnect
            | fault::FaultKind::DeadlockDetected
            | fault::FaultKind::AmbiguousCommit;
        let mut iter = set.into_iter();
        assert_eq!(iter.len(), 3);
        assert_eq!(iter.next(), Some(fault::FaultKind::AmbiguousCommit));
        assert_eq!(iter.len(), 2);
        assert_eq!(iter.next(), Some(fault::FaultKind::DeadlockDetected));
        assert_eq!(iter.len(), 1);
        assert_eq!(iter.next(), Some(fault::FaultKind::Disconnect));
        assert_eq!(iter.len(), 0);
        assert_eq!(iter.next(), None);
        assert_eq!(iter.next(), None);
    }
}
