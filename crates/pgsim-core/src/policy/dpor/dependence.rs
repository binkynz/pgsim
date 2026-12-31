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

use crate::{error, ids, trace};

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

/// PostgreSQL advisory lock mode (`ShareLock` or `ExclusiveLock`).
///
/// Only two `Share` advisory locks commute on the same [`AdvisoryLockKey`]; `Exclusive` conflicts
/// with both `Share` and `Exclusive`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AdvisoryLockMode {
    /// `ShareLock` (`pg_advisory_lock_shared` / `pg_advisory_xact_lock_shared`).
    Share,
    /// `ExclusiveLock` (`pg_advisory_lock` / `pg_advisory_xact_lock`).
    Exclusive,
}

impl AdvisoryLockMode {
    /// Parses a `pg_locks.mode` string into an [`AdvisoryLockMode`].
    #[must_use]
    pub fn from_pg_name(name: &str) -> Option<Self> {
        match name {
            "ShareLock" => Some(Self::Share),
            "ExclusiveLock" => Some(Self::Exclusive),
            _ => None,
        }
    }

    /// Returns the exact `pg_locks.mode` name for this advisory lock mode.
    #[must_use]
    pub const fn pg_name(self) -> &'static str {
        match self {
            Self::Share => "ShareLock",
            Self::Exclusive => "ExclusiveLock",
        }
    }

    /// Converts this advisory lock mode into the corresponding [`PgLockMode`].
    #[must_use]
    pub const fn as_pg_lock_mode(self) -> PgLockMode {
        match self {
            Self::Share => PgLockMode::Share,
            Self::Exclusive => PgLockMode::Exclusive,
        }
    }

    /// Returns whether `self` and `other` conflict on the same [`AdvisoryLockKey`].
    #[must_use]
    pub const fn conflicts(self, other: Self) -> bool {
        !(matches!(self, Self::Share) && matches!(other, Self::Share))
    }
}

impl From<AdvisoryLockMode> for PgLockMode {
    fn from(mode: AdvisoryLockMode) -> Self {
        mode.as_pg_lock_mode()
    }
}

impl fmt::Display for AdvisoryLockMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.pg_name())
    }
}

impl FromStr for AdvisoryLockMode {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_pg_name(s)
            .ok_or_else(|| error::CoreError::InvalidAdvisoryLockMode { raw: s.to_owned() })
    }
}

/// PostgreSQL advisory lock key extracted from `pg_locks`.
///
/// Matches PostgreSQL's `pg_locks` representation:
/// - `pg_advisory_lock(key)` and `pg_advisory_xact_lock(key)` encode `objsubid = 1`,
///   `classid = (key >> 32) as u32`, and `objid = key as u32`.
/// - `pg_advisory_lock(k1, k2)` and `pg_advisory_xact_lock(k1, k2)` encode `objsubid = 2`,
///   `classid = k1 as u32`, and `objid = k2 as u32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "AdvisoryLockKeyWire", into = "AdvisoryLockKeyWire")]
#[non_exhaustive]
pub enum AdvisoryLockKey {
    /// Single 64-bit advisory lock key (`pg_locks.objsubid = 1`).
    BigInt(i64),
    /// Two 32-bit advisory lock keys (`pg_locks.objsubid = 2`).
    Pair(i32, i32),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdvisoryLockKeyWire {
    classid: u32,
    objid: u32,
    objsubid: i16,
}

impl AdvisoryLockKey {
    /// Constructs a validated [`AdvisoryLockKey`] from `pg_locks` columns.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidAdvisoryLockSubid`] when `objsubid` is neither `1` nor
    /// `2`.
    pub const fn from_pg_locks(
        classid: u32,
        objid: u32,
        objsubid: i16,
    ) -> Result<Self, error::CoreError> {
        match objsubid {
            1 => {
                let raw = ((classid as u64) << 32) | (objid as u64);
                Ok(Self::BigInt(raw.cast_signed()))
            }
            2 => Ok(Self::Pair(classid.cast_signed(), objid.cast_signed())),
            _ => Err(error::CoreError::InvalidAdvisoryLockSubid { objsubid }),
        }
    }

    /// Returns the high 32-bit key namespace (`pg_locks.classid`).
    #[must_use]
    pub const fn classid(self) -> u32 {
        match self {
            Self::BigInt(key) => (key.cast_unsigned() >> 32) as u32,
            Self::Pair(k1, _) => k1.cast_unsigned(),
        }
    }

    /// Returns the low 32-bit key identifier (`pg_locks.objid`).
    #[must_use]
    pub const fn objid(self) -> u32 {
        match self {
            Self::BigInt(key) => key.cast_unsigned() as u32,
            Self::Pair(_, k2) => k2.cast_unsigned(),
        }
    }

    /// Returns the `pg_locks.objsubid` tag (`1` for [`Self::BigInt`], `2` for [`Self::Pair`]).
    #[must_use]
    pub const fn objsubid(self) -> i16 {
        match self {
            Self::BigInt(_) => 1,
            Self::Pair(_, _) => 2,
        }
    }
}

impl From<AdvisoryLockKey> for AdvisoryLockKeyWire {
    fn from(key: AdvisoryLockKey) -> Self {
        Self {
            classid: key.classid(),
            objid: key.objid(),
            objsubid: key.objsubid(),
        }
    }
}

impl TryFrom<AdvisoryLockKeyWire> for AdvisoryLockKey {
    type Error = error::CoreError;

    fn try_from(raw: AdvisoryLockKeyWire) -> Result<Self, Self::Error> {
        Self::from_pg_locks(raw.classid, raw.objid, raw.objsubid)
    }
}

impl fmt::Display for AdvisoryLockKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "adv:{}:{}:{}",
            self.classid(),
            self.objid(),
            self.objsubid()
        )
    }
}

/// Advisory lock observation extracted from `pg_locks` or a model transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AdvisoryLock {
    /// Validated advisory lock key from `pg_locks`.
    pub key: AdvisoryLockKey,
    /// Advisory lock mode (`Share` or `Exclusive`).
    pub mode: AdvisoryLockMode,
    /// Whether the lock is granted or waiting.
    pub grant: LockGrantState,
}

/// Internal representation of [`AccessFootprint`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum AccessFootprintInner {
    Observed {
        relations: BTreeMap<RelationOid, BTreeSet<PgLockMode>>,
        advisory: BTreeMap<AdvisoryLockKey, BTreeSet<AdvisoryLockMode>>,
        external_effects: BTreeSet<trace::EffectLabel>,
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
        advisory: BTreeMap<AdvisoryLockKey, BTreeSet<AdvisoryLockMode>>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        external_effects: BTreeSet<trace::EffectLabel>,
    },
    Opaque,
}

/// Conservative summary of relations, advisory locks, external effect labels, and lock modes
/// accessed by a single execution step.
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
                external_effects,
            } => Self::Observed {
                relations,
                advisory,
                external_effects,
            },
            AccessFootprintInner::Opaque => Self::Opaque,
        }
    }
}

impl TryFrom<RawAccessFootprint> for AccessFootprint {
    type Error = error::CoreError;

    fn try_from(raw: RawAccessFootprint) -> Result<Self, Self::Error> {
        match raw {
            RawAccessFootprint::Observed {
                relations,
                advisory,
                external_effects,
            } => {
                for (&oid, modes) in &relations {
                    if modes.is_empty() {
                        return Err(error::CoreError::EmptyRelationLockModes { relation: oid.0 });
                    }
                }

                for (&key, modes) in &advisory {
                    if modes.is_empty() {
                        return Err(error::CoreError::EmptyAdvisoryLockModes {
                            classid: key.classid(),
                            objid: key.objid(),
                            objsubid: key.objsubid(),
                        });
                    }
                }

                Ok(Self(AccessFootprintInner::Observed {
                    relations,
                    advisory,
                    external_effects,
                }))
            }
            RawAccessFootprint::Opaque => Ok(Self(AccessFootprintInner::Opaque)),
        }
    }
}

impl AccessFootprint {
    /// Returns an empty observed footprint touching no relations, advisory locks, or external
    /// effects.
    #[must_use]
    pub const fn empty() -> Self {
        Self(AccessFootprintInner::Observed {
            relations: BTreeMap::new(),
            advisory: BTreeMap::new(),
            external_effects: BTreeSet::new(),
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
    pub const fn advisory(&self) -> Option<&BTreeMap<AdvisoryLockKey, BTreeSet<AdvisoryLockMode>>> {
        match &self.0 {
            AccessFootprintInner::Observed { advisory, .. } => Some(advisory),
            AccessFootprintInner::Opaque => None,
        }
    }

    /// Returns the observed external effect label set, or `None` when opaque.
    #[must_use]
    pub const fn external_effects(&self) -> Option<&BTreeSet<trace::EffectLabel>> {
        match &self.0 {
            AccessFootprintInner::Observed {
                external_effects, ..
            } => Some(external_effects),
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
    pub fn record_advisory_lock(&mut self, key: AdvisoryLockKey, mode: AdvisoryLockMode) {
        if let AccessFootprintInner::Observed { advisory, .. } = &mut self.0 {
            advisory.entry(key).or_default().insert(mode);
        }
    }

    /// Records a cross-service external side-effect label accessed during this step.
    ///
    /// Has no effect if this footprint is already opaque.
    pub fn add_external_effect(&mut self, label: trace::EffectLabel) {
        if let AccessFootprintInner::Observed {
            external_effects, ..
        } = &mut self.0
        {
            external_effects.insert(label);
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
                    external_effects: lhs_ext,
                },
                AccessFootprintInner::Observed {
                    relations: rhs_rel,
                    advisory: rhs_adv,
                    external_effects: rhs_ext,
                },
            ) => {
                Self::merge_lock_maps(lhs_rel, rhs_rel);
                Self::merge_lock_maps(lhs_adv, rhs_adv);
                lhs_ext.extend(rhs_ext.iter().cloned());
            }
            (AccessFootprintInner::Opaque, _) => {}
        }
    }

    /// Returns `true` iff this is an observed footprint with zero recorded relations, advisory
    /// locks, and external effects.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            AccessFootprintInner::Observed {
                relations,
                advisory,
                external_effects,
            } => relations.is_empty() && advisory.is_empty() && external_effects.is_empty(),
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
    /// footprint, including [`Self::empty`] and itself. Two observed steps also conflict whenever
    /// their [`Self::external_effects`] intersect.
    #[must_use]
    pub fn conflicts_with(&self, other: &Self) -> bool {
        let (
            AccessFootprintInner::Observed {
                relations: lhs_rel,
                advisory: lhs_adv,
                external_effects: lhs_ext,
            },
            AccessFootprintInner::Observed {
                relations: rhs_rel,
                advisory: rhs_adv,
                external_effects: rhs_ext,
            },
        ) = (&self.0, &other.0)
        else {
            return true;
        };

        // `data_conflicts` already subsumes `table_lock_conflicts` for every pair.
        Self::lock_maps_conflict(lhs_rel, rhs_rel, PgLockMode::data_conflicts)
            || Self::lock_maps_conflict(lhs_adv, rhs_adv, AdvisoryLockMode::conflicts)
            || !lhs_ext.is_disjoint(rhs_ext)
    }

    fn merge_lock_maps<K: Ord + Copy, M: Ord + Copy>(
        lhs: &mut BTreeMap<K, BTreeSet<M>>,
        rhs: &BTreeMap<K, BTreeSet<M>>,
    ) {
        for (&key, modes) in rhs {
            lhs.entry(key).or_default().extend(modes.iter().copied());
        }
    }

    fn lock_maps_conflict<K: Ord, M: Copy>(
        lhs: &BTreeMap<K, BTreeSet<M>>,
        rhs: &BTreeMap<K, BTreeSet<M>>,
        conflicts: impl Fn(M, M) -> bool,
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

/// Serializes `BTreeMap<AdvisoryLockKey, BTreeSet<AdvisoryLockMode>>` as sorted entry pairs so
/// JSON and other string-keyed formats round-trip losslessly.
mod advisory_map_serde {
    use std::collections::{BTreeMap, BTreeSet};

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S>(
        map: &BTreeMap<super::AdvisoryLockKey, BTreeSet<super::AdvisoryLockMode>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let entries: Vec<(&super::AdvisoryLockKey, &BTreeSet<super::AdvisoryLockMode>)> =
            map.iter().collect();

        entries.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<super::AdvisoryLockKey, BTreeSet<super::AdvisoryLockMode>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let entries: Vec<(super::AdvisoryLockKey, BTreeSet<super::AdvisoryLockMode>)> =
            Vec::deserialize(deserializer)?;

        let mut map = BTreeMap::new();

        for (key, modes) in entries {
            if map.insert(key, modes).is_some() {
                return Err(serde::de::Error::custom(
                    super::error::CoreError::DuplicateAdvisoryLockKey {
                        classid: key.classid(),
                        objid: key.objid(),
                        objsubid: key.objsubid(),
                    },
                ));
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_effects_conflict_iff_labels_intersect() {
        let charge = trace::EffectLabel::new("charge_stripe").unwrap();
        let email = trace::EffectLabel::new("send_email").unwrap();

        let mut fp_a = AccessFootprint::empty();
        assert!(fp_a.is_empty());
        fp_a.add_external_effect(charge.clone());
        assert!(!fp_a.is_empty());
        assert!(
            fp_a.external_effects()
                .is_some_and(|effects| effects.contains(&charge))
        );

        let mut fp_b = AccessFootprint::empty();
        fp_b.add_external_effect(charge.clone());

        let mut fp_c = AccessFootprint::empty();
        fp_c.add_external_effect(email.clone());

        assert!(fp_a.conflicts_with(&fp_b));
        assert!(fp_b.conflicts_with(&fp_a));
        assert!(!fp_a.conflicts_with(&fp_c));
        assert!(!fp_c.conflicts_with(&fp_a));
        assert!(!fp_a.conflicts_with(&AccessFootprint::empty()));

        let mut merged = fp_a.clone();
        merged.merge(&fp_c);
        assert!(merged.conflicts_with(&fp_b));
        assert!(merged.conflicts_with(&fp_c));

        let mut opaque = AccessFootprint::opaque();
        opaque.add_external_effect(charge);
        assert!(opaque.is_opaque());
        assert!(opaque.external_effects().is_none());
        assert!(opaque.conflicts_with(&fp_c));
        assert!(fp_c.conflicts_with(&opaque));

        let json = serde_json::to_string(&merged).unwrap();
        let decoded: AccessFootprint = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, merged);
    }

    #[test]
    fn deserialize_rejects_empty_advisory_lock_modes() {
        let key = AdvisoryLockKey::from_pg_locks(7, 42, 2).unwrap();
        let json = r#"{"observed":{"relations":{},"advisory":[[{"classid":7,"objid":42,"objsubid":2},[]]]}}"#;

        let err = serde_json::from_str::<AccessFootprint>(json).unwrap_err();
        let expected = error::CoreError::EmptyAdvisoryLockModes {
            classid: key.classid(),
            objid: key.objid(),
            objsubid: key.objsubid(),
        };

        assert_eq!(err.to_string(), expected.to_string());
    }

    #[test]
    fn deserialize_rejects_duplicate_advisory_lock_key() {
        let key = AdvisoryLockKey::from_pg_locks(7, 42, 2).unwrap();
        let json = r#"{"observed":{"relations":{},"advisory":[[{"classid":7,"objid":42,"objsubid":2},["share"]],[{"classid":7,"objid":42,"objsubid":2},["exclusive"]]]}}"#;

        let err = serde_json::from_str::<AccessFootprint>(json).unwrap_err();
        let expected = error::CoreError::DuplicateAdvisoryLockKey {
            classid: key.classid(),
            objid: key.objid(),
            objsubid: key.objsubid(),
        };

        assert!(
            err.to_string().starts_with(&expected.to_string()),
            "unexpected error: {err}"
        );
    }
}
