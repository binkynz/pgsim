//! Strongly typed identifiers, counters, seeds, and scheduling bounds.

use std::{
    collections::BTreeMap,
    fmt,
    num::{NonZeroU64, NonZeroUsize},
    str::FromStr,
};

use rand_chacha::{
    ChaCha8Rng,
    rand_core::{Rng, SeedableRng},
};
use serde::{Deserialize, Serialize};

use crate::error;

/// Prefix placed on PostgreSQL `application_name` values so observers can identify workers.
pub const APP_NAME_PREFIX: &str = "pgsim:";

/// Default maximum consecutive steps a single worker may run while another worker is runnable.
///
/// Prevents spin-pollers (`SKIP LOCKED`, `pg_try_advisory_lock`) from starving siblings under
/// strict-priority PCT scheduling.
pub const DEFAULT_YIELD_BUDGET: usize = 16;

/// Default estimated step count used when sampling PCT priority-change points.
pub const DEFAULT_ESTIMATED_STEPS: u64 = 64;

/// Default preemption bound (`d - 1`) for PCT priority-change point sampling.
pub const DEFAULT_PREEMPTION_BOUND: u32 = 2;

/// Explicit 64-bit seed controlling deterministic simulation choices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Seed(pub u64);

impl Seed {
    /// Derives a cross-platform deterministic `ChaCha8Rng` from this seed.
    #[must_use]
    pub fn into_rng(self) -> ChaCha8Rng {
        ChaCha8Rng::seed_from_u64(self.0)
    }
}

impl From<u64> for Seed {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl fmt::Display for Seed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Stable identifier for a logical worker registered with the simulator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct WorkerId(pub u32);

impl WorkerId {
    /// Formats the worker's canonical PostgreSQL `application_name` value.
    #[must_use]
    pub fn application_name(self) -> String {
        format!("{APP_NAME_PREFIX}{}", self.0)
    }

    /// Parses a canonical `pgsim:<u32>` `application_name` back into a [`WorkerId`].
    ///
    /// Rejects missing prefixes, empty suffixes, non-ASCII-digit characters (including leading
    /// signs), and values overflowing `u32`.
    #[must_use]
    pub fn parse_application_name(name: &str) -> Option<Self> {
        let suffix = name.strip_prefix(APP_NAME_PREFIX)?;

        if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }

        let id = suffix.parse::<u32>().ok()?;

        Some(Self(id))
    }
}

impl From<u32> for WorkerId {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl fmt::Display for WorkerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "w{}", self.0)
    }
}

/// Whether a parsed [`WorkerId`] requires a leading `'w'` prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkerPrefix {
    Required,
    Optional,
}

/// Failure reason returned by [`parse_u32_digits`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseU32Error {
    InvalidDigits,
    Overflow,
}

/// Failure reason returned by [`parse_worker_id`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseWorkerIdError {
    MissingPrefix,
    InvalidDigits,
    Overflow,
}

/// Parses a non-empty ASCII-digit string into a `u32` (rejecting signs and whitespace).
pub(crate) fn parse_u32_digits(raw: &str) -> Result<u32, ParseU32Error> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ParseU32Error::InvalidDigits);
    }

    raw.parse::<u32>().map_err(|_| ParseU32Error::Overflow)
}

/// Parses a [`WorkerId`] with either a required or optional leading `'w'` prefix.
pub(crate) fn parse_worker_id(
    raw: &str,
    prefix: WorkerPrefix,
) -> Result<WorkerId, ParseWorkerIdError> {
    let digits = match prefix {
        WorkerPrefix::Required => raw
            .strip_prefix('w')
            .ok_or(ParseWorkerIdError::MissingPrefix)?,
        WorkerPrefix::Optional => raw.strip_prefix('w').unwrap_or(raw),
    };

    let id = parse_u32_digits(digits).map_err(|err| match err {
        ParseU32Error::InvalidDigits => ParseWorkerIdError::InvalidDigits,
        ParseU32Error::Overflow => ParseWorkerIdError::Overflow,
    })?;

    Ok(WorkerId(id))
}

/// Monotonic per-worker [`SiteIndex`] allocator using ordered `BTreeMap` storage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SiteCounter {
    next_indices: BTreeMap<WorkerId, SiteIndex>,
}

impl SiteCounter {
    /// Creates an empty counter with every worker starting at [`SiteIndex::ZERO`].
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            next_indices: BTreeMap::new(),
        }
    }

    /// Returns the current [`SiteIndex`] for `worker` and advances it without wrapping.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if `worker`'s index is already `u32::MAX`.
    pub(crate) fn allocate(&mut self, worker: WorkerId) -> Result<SiteIndex, error::CoreError> {
        let current = self
            .next_indices
            .get(&worker)
            .copied()
            .unwrap_or(SiteIndex::ZERO);
        let next = current.next()?;

        self.next_indices.insert(worker, next);

        Ok(current)
    }
}

/// Stable identifier for an individual proxied PostgreSQL connection belonging to a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ConnectionId(pub u64);

impl ConnectionId {
    /// Constructs a [`ConnectionId`] from a raw monotonic identifier.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw connection identifier.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u64> for ConnectionId {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl fmt::Display for ConnectionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "c{}", self.0)
    }
}

/// Zero-based index of a scheduled decision step within a simulation run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct StepIndex(pub u64);

impl StepIndex {
    /// Initial step index (`0`).
    pub const ZERO: Self = Self(0);

    /// Returns the raw zero-based step number.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Advances the step index by one without wrapping.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::StepOverflow`] if `self.0 == u64::MAX`.
    pub const fn next(self) -> Result<Self, error::CoreError> {
        match self.0.checked_add(1) {
            Some(next) => Ok(Self(next)),
            None => Err(error::CoreError::StepOverflow),
        }
    }
}

impl From<u64> for StepIndex {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl fmt::Display for StepIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Zero-based per-worker index of an observed fault-injection site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SiteIndex(pub u32);

impl SiteIndex {
    /// Initial site index (`0`).
    pub const ZERO: Self = Self(0);

    /// Returns the raw zero-based site index.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Advances the site index by one without wrapping.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if `self.0 == u32::MAX`.
    pub const fn next(self) -> Result<Self, error::CoreError> {
        match self.0.checked_add(1) {
            Some(next) => Ok(Self(next)),
            None => Err(error::CoreError::SiteOverflow),
        }
    }
}

impl From<u32> for SiteIndex {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl fmt::Display for SiteIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Non-zero consecutive-step yield budget preventing spin-poller starvation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "usize", into = "usize")]
pub struct YieldBudget(NonZeroUsize);

impl YieldBudget {
    /// Default yield budget ([`DEFAULT_YIELD_BUDGET`]).
    pub const DEFAULT: Self = Self(NonZeroUsize::MIN.saturating_add(DEFAULT_YIELD_BUDGET - 1));

    /// Constructs a validated non-zero yield budget.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidYieldBudget`] if `value == 0`.
    pub const fn new(value: usize) -> Result<Self, error::CoreError> {
        match NonZeroUsize::new(value) {
            Some(nz) => Ok(Self(nz)),
            None => Err(error::CoreError::InvalidYieldBudget { value }),
        }
    }

    /// Returns the non-zero budget value.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }
}

impl Default for YieldBudget {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl From<NonZeroUsize> for YieldBudget {
    fn from(value: NonZeroUsize) -> Self {
        Self(value)
    }
}

impl FromStr for YieldBudget {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parsed =
            s.parse::<usize>()
                .map_err(|err| error::CoreError::InvalidYieldBudgetParse {
                    raw: s.to_owned(),
                    reason: err.to_string(),
                })?;

        Self::new(parsed)
    }
}

impl TryFrom<usize> for YieldBudget {
    type Error = error::CoreError;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<YieldBudget> for usize {
    fn from(value: YieldBudget) -> Self {
        value.get()
    }
}

impl fmt::Display for YieldBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for YieldBudget {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("YieldBudget")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        NonZeroUsize::json_schema(generator)
    }
}

/// Non-zero estimated run length used by PCT when sampling priority-change points.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct EstimatedSteps(NonZeroU64);

impl EstimatedSteps {
    /// Default estimated step count ([`DEFAULT_ESTIMATED_STEPS`]).
    pub const DEFAULT: Self = Self(NonZeroU64::MIN.saturating_add(DEFAULT_ESTIMATED_STEPS - 1));

    /// Constructs a validated non-zero estimated step count.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidEstimatedSteps`] if `value == 0`.
    pub const fn new(value: u64) -> Result<Self, error::CoreError> {
        match NonZeroU64::new(value) {
            Some(nz) => Ok(Self(nz)),
            None => Err(error::CoreError::InvalidEstimatedSteps { value }),
        }
    }

    /// Returns the non-zero estimated step count.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

impl Default for EstimatedSteps {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<u64> for EstimatedSteps {
    type Error = error::CoreError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<EstimatedSteps> for u64 {
    fn from(value: EstimatedSteps) -> Self {
        value.get()
    }
}

impl fmt::Display for EstimatedSteps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for EstimatedSteps {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("EstimatedSteps")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        NonZeroU64::json_schema(generator)
    }
}

/// Number of priority-change points (preemptions) sampled by PCT.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PreemptionBound(pub u32);

impl PreemptionBound {
    /// Default preemption bound ([`DEFAULT_PREEMPTION_BOUND`]).
    pub const DEFAULT: Self = Self(DEFAULT_PREEMPTION_BOUND);

    /// Zero-preemption bound (strict initial priority order unless yield budget fires).
    pub const ZERO: Self = Self(0);

    /// Returns the raw preemption count.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl Default for PreemptionBound {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl From<u32> for PreemptionBound {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl fmt::Display for PreemptionBound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Unbiased rejection sampler returning a uniform integer in `0..upper` (or `0` if `upper <= 1`).
pub(crate) fn sample_u64(rng: &mut ChaCha8Rng, upper: u64) -> u64 {
    if upper <= 1 {
        return 0;
    }

    let threshold = upper.wrapping_neg() % upper;

    loop {
        let raw = rng.next_u64();

        if raw >= threshold {
            return raw % upper;
        }
    }
}

/// Unbiased rejection sampler returning a uniform `usize` in `0..upper` (or `0` if `upper <= 1`).
pub(crate) fn sample_usize(rng: &mut ChaCha8Rng, upper: usize) -> usize {
    let Ok(upper_u64) = u64::try_from(upper) else {
        return 0;
    };

    usize::try_from(sample_u64(rng, upper_u64)).unwrap_or(0)
}

/// Unbiased rejection sampler returning a uniform `u128` in `0..upper` (or `0` if `upper <= 1`).
pub(crate) fn sample_u128(rng: &mut ChaCha8Rng, upper: u128) -> u128 {
    if upper <= 1 {
        return 0;
    }

    let threshold = upper.wrapping_neg() % upper;

    loop {
        let hi = u128::from(rng.next_u64());
        let lo = u128::from(rng.next_u64());
        let raw = (hi << 64) | lo;

        if raw >= threshold {
            return raw % upper;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yield_budget_from_str_distinguishes_zero_and_parse_errors() {
        assert_eq!(
            "0".parse::<YieldBudget>(),
            Err(error::CoreError::InvalidYieldBudget { value: 0 })
        );
        assert!(matches!(
            "abc".parse::<YieldBudget>(),
            Err(error::CoreError::InvalidYieldBudgetParse { raw, .. }) if raw == "abc"
        ));
        assert!(matches!(
            "99999999999999999999999999999".parse::<YieldBudget>(),
            Err(error::CoreError::InvalidYieldBudgetParse { .. })
        ));
        assert_eq!("4".parse::<YieldBudget>().unwrap().get(), 4);
    }
}
