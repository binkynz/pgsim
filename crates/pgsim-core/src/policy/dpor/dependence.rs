//! PostgreSQL relation and advisory lock modes and conservative step access footprints for DPOR.
//!
//! Models the eight PostgreSQL relation-level lock modes from PostgreSQL documentation
//! Table 13.2 (*Conflicting Lock Modes*), plus a stronger data-conflict predicate where only
//! pure `AccessShare` reads commute, and PostgreSQL advisory lock conflict semantics where only
//! two `Share` locks commute on the same advisory key.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    str::FromStr,
};

use serde::{Deserialize, Serialize};

use crate::{error, ids};

/// PostgreSQL table-level lock conflict bitmasks indexed by `PgLockMode::rank`.
///
/// Matches PostgreSQL documentation Table 13.2 (*Conflicting Lock Modes*) exactly:
/// bit `k` is set in `TABLE_CONFLICT_MASK[i]` iff mode `i` conflicts with mode `k`.
const TABLE_CONFLICT_MASK: [u8; 8] = [
    0b1000_0000, // AccessShare: AE
    0b1100_0000, // RowShare: E, AE
    0b1111_0000, // RowExclusive: S, SRE, E, AE
    0b1111_1000, // ShareUpdateExclusive: SUE, S, SRE, E, AE
    0b1110_1100, // Share: RE, SUE, SRE, E, AE
    0b1111_1100, // ShareRowExclusive: RE, SUE, S, SRE, E, AE
    0b1111_1110, // Exclusive: RS, RE, SUE, S, SRE, E, AE
    0b1111_1111, // AccessExclusive: all 8 modes
];

/// PostgreSQL relation OID identifying a table, index, or catalog relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RelationOid(pub u32);

impl RelationOid {
    /// Returns the raw 32-bit relation OID.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl From<u32> for RelationOid {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl fmt::Display for RelationOid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "rel:{}", self.0)
    }
}

/// PostgreSQL's eight lock modes in ascending strength order.
///
/// Relation locks use all eight modes; advisory locks use `Share` and `Exclusive`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PgLockMode {
    /// `AccessShareLock` (`SELECT` without row locking).
    AccessShare,
    /// `RowShareLock` (`SELECT FOR UPDATE` / `FOR SHARE`).
    RowShare,
    /// `RowExclusiveLock` (`INSERT`, `UPDATE`, `DELETE`).
    RowExclusive,
    /// `ShareUpdateExclusiveLock` (`VACUUM`, `ANALYZE`, `CREATE INDEX CONCURRENTLY`).
    ShareUpdateExclusive,
    /// `ShareLock` (`CREATE INDEX`).
    Share,
    /// `ShareRowExclusiveLock` (`CREATE TRIGGER`, `ALTER TABLE` variants).
    ShareRowExclusive,
    /// `ExclusiveLock` (`REFRESH MATERIALIZED VIEW CONCURRENTLY`).
    Exclusive,
    /// `AccessExclusiveLock` (`DROP TABLE`, `TRUNCATE`, `VACUUM FULL`, `ALTER TABLE`).
    AccessExclusive,
}

impl PgLockMode {
    /// Parses a `pg_locks.mode` string into a [`PgLockMode`].
    #[must_use]
    pub fn from_pg_name(name: &str) -> Option<Self> {
        match name {
            "AccessShareLock" => Some(Self::AccessShare),
            "RowShareLock" => Some(Self::RowShare),
            "RowExclusiveLock" => Some(Self::RowExclusive),
            "ShareUpdateExclusiveLock" => Some(Self::ShareUpdateExclusive),
            "ShareLock" => Some(Self::Share),
            "ShareRowExclusiveLock" => Some(Self::ShareRowExclusive),
            "ExclusiveLock" => Some(Self::Exclusive),
            "AccessExclusiveLock" => Some(Self::AccessExclusive),
            _ => None,
        }
    }

    /// Returns the exact `pg_locks.mode` name for this lock mode.
    #[must_use]
    pub const fn pg_name(self) -> &'static str {
        match self {
            Self::AccessShare => "AccessShareLock",
            Self::RowShare => "RowShareLock",
            Self::RowExclusive => "RowExclusiveLock",
            Self::ShareUpdateExclusive => "ShareUpdateExclusiveLock",
            Self::Share => "ShareLock",
            Self::ShareRowExclusive => "ShareRowExclusiveLock",
            Self::Exclusive => "ExclusiveLock",
            Self::AccessExclusive => "AccessExclusiveLock",
        }
    }

    /// Returns `true` iff this mode is a pure read (`AccessShare`).
    #[must_use]
    pub const fn is_pure_read(self) -> bool {
        matches!(self, Self::AccessShare)
    }

    /// Returns whether `self` and `other` conflict in PostgreSQL's 8×8 table-lock matrix.
    #[must_use]
    pub const fn table_lock_conflicts(self, other: Self) -> bool {
        let mask = TABLE_CONFLICT_MASK[self.rank()];

        (mask & (1u8 << other.rank())) != 0
    }

    /// Returns whether `self` and `other` may conflict at the data-ordering level.
    ///
    /// Only two pure `AccessShare` reads commute; every other pair on the same relation conflicts.
    #[must_use]
    pub const fn data_conflicts(self, other: Self) -> bool {
        !(self.is_pure_read() && other.is_pure_read())
    }

    /// Returns whether `self` and `other` conflict as PostgreSQL advisory lock modes.
    ///
    /// For advisory locks, only two `Share` locks commute; `Exclusive` (and conservatively any
    /// other mode) conflicts with every mode on the same [`AdvisoryLockKey`].
    #[must_use]
    pub const fn advisory_conflicts(self, other: Self) -> bool {
        !(matches!(self, Self::Share) && matches!(other, Self::Share))
    }

    const fn rank(self) -> usize {
        match self {
            Self::AccessShare => 0,
            Self::RowShare => 1,
            Self::RowExclusive => 2,
            Self::ShareUpdateExclusive => 3,
            Self::Share => 4,
            Self::ShareRowExclusive => 5,
            Self::Exclusive => 6,
            Self::AccessExclusive => 7,
        }
    }
}

impl fmt::Display for PgLockMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.pg_name())
    }
}

impl FromStr for PgLockMode {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_pg_name(s).ok_or_else(|| error::CoreError::InvalidLockMode { raw: s.to_owned() })
    }
}

/// Whether a PostgreSQL lock entry is currently held or waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum LockGrantState {
    /// Lock is currently granted to the session.
    Granted,
    /// Session is blocked waiting for this lock.
    Waiting,
}

/// Relation lock observation extracted from `pg_locks` or a model transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RelationLock {
    /// Target relation OID.
    pub relation: RelationOid,
    /// Requested or held PostgreSQL lock mode.
    pub mode: PgLockMode,
    /// Whether the lock is granted or waiting.
    pub grant: LockGrantState,
}

/// PostgreSQL advisory lock key triple extracted from `pg_locks`.
///
/// Matches PostgreSQL's `pg_locks` representation:
/// - `pg_advisory_lock(key)` and `pg_advisory_xact_lock(key)` encode `objsubid = 1`,
///   `classid = (key >> 32) as u32`, and `objid = key as u32`.
/// - `pg_advisory_lock(k1, k2)` and `pg_advisory_xact_lock(k1, k2)` encode `objsubid = 2`,
///   `classid = k1 as u32`, and `objid = k2 as u32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AdvisoryLockKey {
    /// High 32-bit key namespace (`pg_locks.classid::oid::int8`).
    pub classid: u32,
    /// Low 32-bit key identifier (`pg_locks.objid::oid::int8`).
    pub objid: u32,
    /// Key form (`pg_locks.objsubid`: `1` for 64-bit key, `2` for two 32-bit keys).
    pub objsubid: i16,
}

impl fmt::Display for AdvisoryLockKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "adv:{}:{}:{}", self.classid, self.objid, self.objsubid)
    }
}

/// Advisory lock observation extracted from `pg_locks` or a model transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AdvisoryLock {
    /// Advisory lock key triple from `pg_locks`.
    pub key: AdvisoryLockKey,
    /// Requested or held PostgreSQL lock mode (`ShareLock` or `ExclusiveLock`).
    pub mode: PgLockMode,
    /// Whether the lock is granted or waiting.
    pub grant: LockGrantState,
}

/// Internal representation of [`AccessFootprint`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum AccessFootprintInner {
    Observed {
        relations: BTreeMap<RelationOid, BTreeSet<PgLockMode>>,
        advisory: BTreeMap<AdvisoryLockKey, BTreeSet<PgLockMode>>,
    },
    Opaque,
}

/// Wire representation matching the JSON encoding of [`AccessFootprint`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum RawAccessFootprint {
    Observed {
        relations: BTreeMap<RelationOid, BTreeSet<PgLockMode>>,
        #[serde(
            default,
            skip_serializing_if = "BTreeMap::is_empty",
            with = "advisory_map_serde"
        )]
        advisory: BTreeMap<AdvisoryLockKey, BTreeSet<PgLockMode>>,
    },
    Opaque,
}

/// Conservative summary of relations, advisory locks, and lock modes accessed by a single
/// execution step.
///
/// Guarantees that every recorded relation and advisory key carries a non-empty lock-mode set.
/// [`Self::opaque`] is a sound fallback that conflicts with every footprint (including
/// [`Self::empty`] and itself).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawAccessFootprint", into = "RawAccessFootprint")]
pub struct AccessFootprint(AccessFootprintInner);

impl From<AccessFootprint> for RawAccessFootprint {
    fn from(footprint: AccessFootprint) -> Self {
        match footprint.0 {
            AccessFootprintInner::Observed {
                relations,
                advisory,
            } => Self::Observed {
                relations,
                advisory,
            },
            AccessFootprintInner::Opaque => Self::Opaque,
        }
    }
}

impl TryFrom<RawAccessFootprint> for AccessFootprint {
    type Error = String;

    fn try_from(raw: RawAccessFootprint) -> Result<Self, Self::Error> {
        match raw {
            RawAccessFootprint::Observed {
                relations,
                advisory,
            } => {
                for (oid, modes) in &relations {
                    if modes.is_empty() {
                        return Err(format!(
                            "relation lock entry {oid} must have a non-empty mode set"
                        ));
                    }
                }

                for (key, modes) in &advisory {
                    if modes.is_empty() {
                        return Err(format!(
                            "advisory lock entry {key} must have a non-empty mode set"
                        ));
                    }
                }

                Ok(Self(AccessFootprintInner::Observed {
                    relations,
                    advisory,
                }))
            }
            RawAccessFootprint::Opaque => Ok(Self(AccessFootprintInner::Opaque)),
        }
    }
}

impl AccessFootprint {
    /// Returns an empty observed footprint touching no relations or advisory locks.
    #[must_use]
    pub const fn empty() -> Self {
        Self(AccessFootprintInner::Observed {
            relations: BTreeMap::new(),
            advisory: BTreeMap::new(),
        })
    }

    /// Builds an observed footprint from an iterator of [`RelationLock`] observations.
    #[must_use]
    pub fn from_locks(locks: impl IntoIterator<Item = RelationLock>) -> Self {
        let mut footprint = Self::empty();

        for lock in locks {
            footprint.record_lock(lock.relation, lock.mode);
        }

        footprint
    }

    /// Builds an observed footprint from iterators of [`RelationLock`] and [`AdvisoryLock`]
    /// observations.
    #[must_use]
    pub fn from_relation_and_advisory_locks(
        relations: impl IntoIterator<Item = RelationLock>,
        advisory: impl IntoIterator<Item = AdvisoryLock>,
    ) -> Self {
        let mut footprint = Self::from_locks(relations);

        for lock in advisory {
            footprint.record_advisory_lock(lock.key, lock.mode);
        }

        footprint
    }

    /// Returns the conservative opaque fallback footprint.
    #[must_use]
    pub const fn opaque() -> Self {
        Self(AccessFootprintInner::Opaque)
    }

    /// Returns the observed relation lock-mode map, or `None` when opaque.
    #[must_use]
    pub const fn relations(&self) -> Option<&BTreeMap<RelationOid, BTreeSet<PgLockMode>>> {
        match &self.0 {
            AccessFootprintInner::Observed { relations, .. } => Some(relations),
            AccessFootprintInner::Opaque => None,
        }
    }

    /// Returns the observed advisory lock-mode map, or `None` when opaque.
    #[must_use]
    pub const fn advisory(&self) -> Option<&BTreeMap<AdvisoryLockKey, BTreeSet<PgLockMode>>> {
        match &self.0 {
            AccessFootprintInner::Observed { advisory, .. } => Some(advisory),
            AccessFootprintInner::Opaque => None,
        }
    }

    /// Records a lock acquisition on `relation` with `mode`.
    ///
    /// Has no effect if this footprint is already opaque.
    pub fn record_lock(&mut self, relation: RelationOid, mode: PgLockMode) {
        if let AccessFootprintInner::Observed { relations, .. } = &mut self.0 {
            relations.entry(relation).or_default().insert(mode);
        }
    }

    /// Records an advisory lock acquisition on `key` with `mode`.
    ///
    /// Has no effect if this footprint is already opaque.
    pub fn record_advisory_lock(&mut self, key: AdvisoryLockKey, mode: PgLockMode) {
        if let AccessFootprintInner::Observed { advisory, .. } = &mut self.0 {
            advisory.entry(key).or_default().insert(mode);
        }
    }

    /// Conservatively unions `other` into `self` (promoting to opaque if either is).
    pub fn merge(&mut self, other: &Self) {
        match (&mut self.0, &other.0) {
            (lhs @ AccessFootprintInner::Observed { .. }, AccessFootprintInner::Opaque) => {
                *lhs = AccessFootprintInner::Opaque;
            }
            (
                AccessFootprintInner::Observed {
                    relations: lhs_rel,
                    advisory: lhs_adv,
                },
                AccessFootprintInner::Observed {
                    relations: rhs_rel,
                    advisory: rhs_adv,
                },
            ) => {
                Self::merge_lock_maps(lhs_rel, rhs_rel);
                Self::merge_lock_maps(lhs_adv, rhs_adv);
            }
            (AccessFootprintInner::Opaque, _) => {}
        }
    }

    /// Returns `true` iff this is an observed footprint with zero recorded relations and advisory
    /// locks.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            AccessFootprintInner::Observed {
                relations,
                advisory,
            } => relations.is_empty() && advisory.is_empty(),
            AccessFootprintInner::Opaque => false,
        }
    }

    /// Returns `true` iff this footprint is opaque.
    #[must_use]
    pub const fn is_opaque(&self) -> bool {
        matches!(self.0, AccessFootprintInner::Opaque)
    }

    /// Returns whether two step footprints may conflict and therefore must not be commuted.
    ///
    /// The relation is symmetric and conservative: an opaque footprint always conflicts with every
    /// footprint, including [`Self::empty`] and itself.
    #[must_use]
    pub fn conflicts_with(&self, other: &Self) -> bool {
        let (
            AccessFootprintInner::Observed {
                relations: lhs_rel,
                advisory: lhs_adv,
            },
            AccessFootprintInner::Observed {
                relations: rhs_rel,
                advisory: rhs_adv,
            },
        ) = (&self.0, &other.0)
        else {
            return true;
        };

        // `data_conflicts` already subsumes `table_lock_conflicts` for every pair.
        Self::lock_maps_conflict(lhs_rel, rhs_rel, PgLockMode::data_conflicts)
            || Self::lock_maps_conflict(lhs_adv, rhs_adv, PgLockMode::advisory_conflicts)
    }

    fn merge_lock_maps<K: Ord + Copy>(
        lhs: &mut BTreeMap<K, BTreeSet<PgLockMode>>,
        rhs: &BTreeMap<K, BTreeSet<PgLockMode>>,
    ) {
        for (&key, modes) in rhs {
            lhs.entry(key).or_default().extend(modes.iter().copied());
        }
    }

    fn lock_maps_conflict<K: Ord>(
        lhs: &BTreeMap<K, BTreeSet<PgLockMode>>,
        rhs: &BTreeMap<K, BTreeSet<PgLockMode>>,
        conflicts: impl Fn(PgLockMode, PgLockMode) -> bool,
    ) -> bool {
        lhs.iter().any(|(key, lhs_modes)| {
            let Some(rhs_modes) = rhs.get(key) else {
                return false;
            };

            lhs_modes
                .iter()
                .any(|&lm| rhs_modes.iter().any(|&rm| conflicts(lm, rm)))
        })
    }
}

/// Serializes `BTreeMap<AdvisoryLockKey, BTreeSet<PgLockMode>>` as sorted entry pairs so JSON and
/// other string-keyed formats round-trip losslessly.
mod advisory_map_serde {
    use std::collections::{BTreeMap, BTreeSet};

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S>(
        map: &BTreeMap<super::AdvisoryLockKey, BTreeSet<super::PgLockMode>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let entries: Vec<(&super::AdvisoryLockKey, &BTreeSet<super::PgLockMode>)> =
            map.iter().collect();

        entries.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<super::AdvisoryLockKey, BTreeSet<super::PgLockMode>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let entries: Vec<(super::AdvisoryLockKey, BTreeSet<super::PgLockMode>)> =
            Vec::deserialize(deserializer)?;

        let mut map = BTreeMap::new();

        for (key, modes) in entries {
            if modes.is_empty() {
                return Err(serde::de::Error::custom(format!(
                    "advisory lock entry {key} must have a non-empty mode set"
                )));
            }

            if map.insert(key, modes).is_some() {
                return Err(serde::de::Error::custom(format!(
                    "duplicate advisory lock entry {key}"
                )));
            }
        }

        Ok(map)
    }
}

/// Access footprint attributed to a specific step and worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepAccessRecord {
    /// Step index associated with the access.
    pub step: ids::StepIndex,
    /// Worker executing the step.
    pub worker: ids::WorkerId,
    /// Observed or opaque access footprint for the step.
    pub access: AccessFootprint,
}
