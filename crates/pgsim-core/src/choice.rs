//! Deterministic choice oracles and bounded DFS choice-tree exploration.
//!
//! Models nondeterministic `any()` choices as indexed draws from validated non-empty domains so
//! runs can be enumerated exhaustively within explicit bounds, replayed strictly, and shrunk.

use std::{collections::BTreeMap, fmt, num::NonZeroUsize};

use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

use crate::{error, ids};

/// Default maximum choice decision depth explored by [`ChoiceTree`].
pub const DEFAULT_MAX_CHOICE_DEPTH: usize = 8;

/// Default maximum number of runs yielded by [`ChoiceTree`].
pub const DEFAULT_MAX_CHOICE_RUNS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(256 - 1);

/// Zero-based sequential index of a nondeterministic choice decision within a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ChoiceIndex(pub u32);

impl ChoiceIndex {
    /// Initial choice index (`0`).
    pub const ZERO: Self = Self(0);

    /// Returns the raw zero-based choice index.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Advances the choice index by one without wrapping.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ChoiceIndexOverflow`] if `self.0 == u32::MAX`.
    pub const fn next(self) -> Result<Self, error::CoreError> {
        match self.0.checked_add(1) {
            Some(next) => Ok(Self(next)),
            None => Err(error::CoreError::ChoiceIndexOverflow),
        }
    }
}

impl From<u32> for ChoiceIndex {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl fmt::Display for ChoiceIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Non-zero cardinality of a nondeterministic choice domain (`0..domain.len()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "usize", into = "usize")]
pub struct ChoiceDomain(NonZeroUsize);

impl ChoiceDomain {
    /// Constructs a validated non-empty choice domain of size `len`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::EmptyChoiceDomain`] if `len == 0`.
    pub const fn new(len: usize) -> Result<Self, error::CoreError> {
        match NonZeroUsize::new(len) {
            Some(nz) => Ok(Self(nz)),
            None => Err(error::CoreError::EmptyChoiceDomain),
        }
    }

    /// Returns the number of admissible values in this domain (always `>= 1`).
    #[must_use]
    pub const fn len(self) -> usize {
        self.0.get()
    }

    /// Always returns `false` because [`ChoiceDomain`] cannot be constructed empty.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        false
    }

    /// Returns the raw non-zero domain length.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }
}

impl TryFrom<usize> for ChoiceDomain {
    type Error = error::CoreError;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<ChoiceDomain> for usize {
    fn from(value: ChoiceDomain) -> Self {
        value.get()
    }
}

impl fmt::Display for ChoiceDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ChoiceDomain {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("ChoiceDomain")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        NonZeroUsize::json_schema(generator)
    }
}

/// Value drawn from a choice domain or queued as a forced prefix entry for [`ChoiceTape`].
///
/// Validation against a specific [`ChoiceDomain`] (`0 <= value < domain.len()`) is enforced by
/// [`ChoiceValue::new`], [`ChoiceDraw::new`], and [`ChoiceDecision::new`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ChoiceValue(pub usize);

impl ChoiceValue {
    /// Constructs a validated choice value within `domain`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ChoiceOutOfBounds`] if `value >= domain.len()`.
    pub const fn new(value: usize, domain: ChoiceDomain) -> Result<Self, error::CoreError> {
        if value < domain.len() {
            Ok(Self(value))
        } else {
            Err(error::CoreError::ChoiceOutOfBounds {
                value,
                domain_len: domain.len(),
            })
        }
    }

    /// Returns the raw zero-based choice value.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0
    }
}

impl fmt::Display for ChoiceValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Validated `(domain, value)` pair guaranteeing `value.get() < domain.len()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "RawChoiceDraw", into = "ChoiceDrawWire")]
pub struct ChoiceDraw {
    domain: ChoiceDomain,
    value: ChoiceValue,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawChoiceDraw {
    #[serde(rename = "domain_len", alias = "domain")]
    domain: ChoiceDomain,
    value: ChoiceValue,
}

#[derive(Debug, Serialize)]
#[serde(deny_unknown_fields)]
struct ChoiceDrawWire {
    #[serde(rename = "domain_len")]
    domain: ChoiceDomain,
    value: ChoiceValue,
}

impl From<ChoiceDraw> for ChoiceDrawWire {
    fn from(draw: ChoiceDraw) -> Self {
        Self {
            domain: draw.domain,
            value: draw.value,
        }
    }
}

impl ChoiceDraw {
    /// Returns `Some((value, domain_len))` when `value` falls outside `0..domain.len()`.
    const fn check_out_of_bounds(
        domain: ChoiceDomain,
        value: ChoiceValue,
    ) -> Option<(usize, usize)> {
        if value.get() < domain.len() {
            None
        } else {
            Some((value.get(), domain.len()))
        }
    }

    /// Constructs a validated `(domain, value)` pair enforcing `value.get() < domain.len()`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ChoiceOutOfBounds`] if `value.get() >= domain.len()`.
    pub const fn new(domain: ChoiceDomain, value: ChoiceValue) -> Result<Self, error::CoreError> {
        match Self::check_out_of_bounds(domain, value) {
            None => Ok(Self { domain, value }),
            Some((value, domain_len)) => {
                Err(error::CoreError::ChoiceOutOfBounds { value, domain_len })
            }
        }
    }

    /// Returns the non-empty domain cardinality.
    #[must_use]
    pub const fn domain(self) -> ChoiceDomain {
        self.domain
    }

    /// Returns the validated choice value within `0..domain.len()`.
    #[must_use]
    pub const fn value(self) -> ChoiceValue {
        self.value
    }
}

impl TryFrom<RawChoiceDraw> for ChoiceDraw {
    type Error = error::CoreError;

    fn try_from(raw: RawChoiceDraw) -> Result<Self, Self::Error> {
        Self::new(raw.domain, raw.value)
    }
}

/// Recorded choice decision binding an index, requesting worker, domain, and validated draw.
///
/// Guarantees `value().get() < domain().len()` for every constructed or deserialized instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "RawChoiceDecision", into = "ChoiceDecisionWire")]
pub struct ChoiceDecision {
    index: ChoiceIndex,
    worker: ids::WorkerId,
    draw: ChoiceDraw,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct ChoiceDecisionWire {
    index: ChoiceIndex,
    worker: ids::WorkerId,
    #[serde(rename = "domain_len")]
    domain: ChoiceDomain,
    value: ChoiceValue,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawChoiceDecision {
    index: ChoiceIndex,
    worker: ids::WorkerId,
    #[serde(rename = "domain_len")]
    domain: ChoiceDomain,
    value: ChoiceValue,
}

impl ChoiceDecision {
    /// Constructs a validated choice decision enforcing `value.get() < domain.len()`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ChoiceOutOfBounds`] if `value.get() >= domain.len()`.
    pub const fn new(
        index: ChoiceIndex,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
        value: ChoiceValue,
    ) -> Result<Self, error::CoreError> {
        match ChoiceDraw::check_out_of_bounds(domain, value) {
            None => Ok(Self {
                index,
                worker,
                draw: ChoiceDraw { domain, value },
            }),
            Some((value, domain_len)) => {
                Err(error::CoreError::ChoiceOutOfBounds { value, domain_len })
            }
        }
    }

    /// Constructs a choice decision from a pre-validated [`ChoiceDraw`].
    #[must_use]
    pub const fn from_draw(index: ChoiceIndex, worker: ids::WorkerId, draw: ChoiceDraw) -> Self {
        Self {
            index,
            worker,
            draw,
        }
    }

    /// Returns the sequential zero-based index of this decision.
    #[must_use]
    pub const fn index(self) -> ChoiceIndex {
        self.index
    }

    /// Returns the worker that requested the choice.
    #[must_use]
    pub const fn worker(self) -> ids::WorkerId {
        self.worker
    }

    /// Returns the validated `(domain, value)` draw.
    #[must_use]
    pub const fn draw(self) -> ChoiceDraw {
        self.draw
    }

    /// Returns the non-empty domain cardinality at the decision point.
    #[must_use]
    pub const fn domain(self) -> ChoiceDomain {
        self.draw.domain()
    }

    /// Returns the validated choice value within `0..domain.len()`.
    #[must_use]
    pub const fn value(self) -> ChoiceValue {
        self.draw.value()
    }
}

impl From<ChoiceDecision> for ChoiceDecisionWire {
    fn from(decision: ChoiceDecision) -> Self {
        Self {
            index: decision.index,
            worker: decision.worker,
            domain: decision.domain(),
            value: decision.value(),
        }
    }
}

impl fmt::Display for ChoiceDecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "#{} {} {}/{}",
            self.index,
            self.worker,
            self.value(),
            self.domain()
        )
    }
}

impl TryFrom<RawChoiceDecision> for ChoiceDecision {
    type Error = error::CoreError;

    fn try_from(raw: RawChoiceDecision) -> Result<Self, Self::Error> {
        Self::new(raw.index, raw.worker, raw.domain, raw.value)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ChoiceDecision {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("ChoiceDecision")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        ChoiceDecisionWire::json_schema(generator)
    }
}

/// Explicit exploration limits for [`ChoiceTree`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ChoiceBounds {
    /// Maximum decision index expanded into sibling branches (`0` runs only defaults).
    pub max_depth: usize,
    /// Maximum number of runs yielded by [`ChoiceTree::next_tape`].
    pub max_runs: NonZeroUsize,
}

impl ChoiceBounds {
    /// Creates choice-tree bounds with explicit depth and non-zero run limits.
    #[must_use]
    pub const fn new(max_depth: usize, max_runs: NonZeroUsize) -> Self {
        Self {
            max_depth,
            max_runs,
        }
    }
}

impl Default for ChoiceBounds {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_CHOICE_DEPTH, DEFAULT_MAX_CHOICE_RUNS)
    }
}

/// Deterministic oracle answering `any()` draws for workers.
pub trait ChoiceOracle {
    /// Selects a value in `0..domain.len()` for `worker`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ChoiceIndexOverflow`] if the index space is exhausted, or
    /// [`error::CoreError::ChoiceDiverged`] when a replay oracle cannot satisfy the request.
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError>;
}

impl<T: ChoiceOracle + ?Sized> ChoiceOracle for &mut T {
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError> {
        (**self).choose(worker, domain)
    }
}

impl<T: ChoiceOracle + ?Sized> ChoiceOracle for Box<T> {
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError> {
        (**self).choose(worker, domain)
    }
}

/// Sequential index cursor shared by deterministic [`ChoiceOracle`] implementations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChoiceCursor {
    next_index: Option<ChoiceIndex>,
}

impl ChoiceCursor {
    const fn new() -> Self {
        Self {
            next_index: Some(ChoiceIndex::ZERO),
        }
    }

    fn peek(&self) -> Result<ChoiceIndex, error::CoreError> {
        self.next_index.ok_or(error::CoreError::ChoiceIndexOverflow)
    }

    fn advance(&mut self, current: ChoiceIndex) {
        self.next_index = current.next().ok();
    }
}

/// Seeded deterministic [`ChoiceOracle`] using unbiased rejection sampling over `ChaCha8Rng`.
#[derive(Debug, Clone)]
pub struct SeededChoices {
    rng: ChaCha8Rng,
    cursor: ChoiceCursor,
}

impl SeededChoices {
    /// Creates a seeded oracle derived from `seed`.
    #[must_use]
    pub fn new(seed: ids::Seed) -> Self {
        Self {
            rng: seed.into_rng(),
            cursor: ChoiceCursor::new(),
        }
    }
}

impl ChoiceOracle for SeededChoices {
    fn choose(
        &mut self,
        _worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError> {
        let current = self.cursor.peek()?;
        let value = ids::sample_usize(&mut self.rng, domain.len());

        self.cursor.advance(current);

        Ok(ChoiceValue(value))
    }
}

/// Prefix-replaying and recording [`ChoiceOracle`] driven by [`ChoiceTree`].
///
/// Replays values in `prefix` (validating each against the requested domain), defaults to
/// `ChoiceValue(0)` past the prefix, and records every observed [`ChoiceDecision`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChoiceTape {
    prefix: Vec<ChoiceValue>,
    divergence_depth: usize,
    observed: Vec<ChoiceDecision>,
    cursor: ChoiceCursor,
}

impl ChoiceTape {
    /// Creates a tape replaying `prefix` from a branch starting at `divergence_depth`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidChoiceDivergenceDepth`] if
    /// `divergence_depth > prefix.len()`.
    pub fn new(
        prefix: Vec<ChoiceValue>,
        divergence_depth: usize,
    ) -> Result<Self, error::CoreError> {
        if divergence_depth > prefix.len() {
            return Err(error::CoreError::InvalidChoiceDivergenceDepth {
                divergence_depth,
                prefix_len: prefix.len(),
            });
        }

        Ok(Self::from_validated(prefix, divergence_depth))
    }

    /// Creates a tape replaying `prefix` from the root (`divergence_depth == 0`).
    #[must_use]
    pub fn from_prefix(prefix: Vec<ChoiceValue>) -> Self {
        Self::from_validated(prefix, 0)
    }

    fn from_validated(prefix: Vec<ChoiceValue>, divergence_depth: usize) -> Self {
        debug_assert!(divergence_depth <= prefix.len());

        Self {
            prefix,
            divergence_depth,
            observed: Vec::new(),
            cursor: ChoiceCursor::new(),
        }
    }

    /// Returns a copy of this tape carrying `observed` decisions for [`ChoiceTree::record_run`].
    #[must_use]
    pub fn with_observed(&self, observed: Vec<ChoiceDecision>) -> Self {
        Self {
            prefix: self.prefix.clone(),
            divergence_depth: self.divergence_depth,
            observed,
            cursor: self.cursor,
        }
    }

    /// Returns all choice decisions recorded during this run in emission order.
    #[must_use]
    pub fn observed(&self) -> &[ChoiceDecision] {
        &self.observed
    }

    /// Returns the depth at which this tape diverged from its parent branch.
    #[must_use]
    pub const fn divergence_depth(&self) -> usize {
        self.divergence_depth
    }

    /// Returns the forced prefix values supplied to this tape.
    #[must_use]
    pub fn prefix(&self) -> &[ChoiceValue] {
        &self.prefix
    }
}

impl ChoiceOracle for ChoiceTape {
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError> {
        let current = self.cursor.peek()?;
        let idx = current.get() as usize;

        let value = if let Some(&forced) = self.prefix.get(idx) {
            if forced.get() >= domain.len() {
                return Err(error::CoreError::ChoiceDiverged { index: current });
            }

            forced
        } else {
            ChoiceValue(0)
        };

        let decision = ChoiceDecision::new(current, worker, domain, value)?;

        self.observed.push(decision);
        self.cursor.advance(current);

        Ok(value)
    }
}

/// Strictly replaying [`ChoiceOracle`] checking index, worker, and domain at every draw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptedChoices {
    decisions: Vec<ChoiceDecision>,
    position: usize,
    cursor: ChoiceCursor,
}

impl ScriptedChoices {
    /// Creates a scripted oracle replaying `decisions` in exact order.
    #[must_use]
    pub fn new(decisions: Vec<ChoiceDecision>) -> Self {
        Self {
            decisions,
            position: 0,
            cursor: ChoiceCursor::new(),
        }
    }

    /// Returns the number of scripted decisions consumed so far.
    #[must_use]
    pub const fn consumed(&self) -> usize {
        self.position
    }

    /// Returns the number of unconsumed scripted decisions remaining.
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.decisions.len().saturating_sub(self.position)
    }
}

impl ChoiceOracle for ScriptedChoices {
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError> {
        let current = self.cursor.peek()?;
        let Some(expected) = self.decisions.get(self.position) else {
            return Err(error::CoreError::ChoiceDiverged { index: current });
        };

        if expected.index() != current || expected.worker() != worker || expected.domain() != domain
        {
            return Err(error::CoreError::ChoiceDiverged { index: current });
        }

        let value = expected.value();

        self.position += 1;
        self.cursor.advance(current);

        Ok(value)
    }
}

/// Choice oracle that replays recorded decisions strictly until the first
/// [`error::CoreError::ChoiceDiverged`] (including script exhaustion) and then drops the
/// scripted oracle and delegates that draw and all subsequent draws to [`SeededChoices`].
#[derive(Debug, Clone)]
pub struct FallbackChoices {
    scripted: Option<ScriptedChoices>,
    fallback: SeededChoices,
}

impl FallbackChoices {
    /// Creates a fallback choice oracle replaying `decisions` strictly and delegating to
    /// [`SeededChoices::new`] seeded with `seed` on the first divergence.
    #[must_use]
    pub fn new(decisions: Vec<ChoiceDecision>, seed: ids::Seed) -> Self {
        Self {
            scripted: Some(ScriptedChoices::new(decisions)),
            fallback: SeededChoices::new(seed),
        }
    }
}

impl ChoiceOracle for FallbackChoices {
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError> {
        if let Some(scripted) = &mut self.scripted {
            match scripted.choose(worker, domain) {
                Ok(value) => return Ok(value),
                Err(error::CoreError::ChoiceDiverged { .. }) => {
                    self.scripted = None;
                }
                Err(err) => return Err(err),
            }
        }

        self.fallback.choose(worker, domain)
    }
}

/// Sparse deterministic [`ChoiceOracle`] replaying pinned [`ChoiceDecision`] entries by their
/// original [`ChoiceIndex`] rather than positional offset.
///
/// Unpinned indices default to `ChoiceValue(0)` (so dropping an earlier choice during shrinking
/// leaves later indices aligned). If a pinned index is later requested by a different worker or
/// with a different domain length, returns [`error::CoreError::ChoiceDiverged`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SparseChoices {
    pinned: BTreeMap<ChoiceIndex, ChoiceDecision>,
    cursor: ChoiceCursor,
}

impl SparseChoices {
    /// Builds a sparse oracle pinning each decision at its original [`ChoiceDecision::index`].
    ///
    /// If `choices` contains duplicate indices, later entries overwrite earlier ones.
    #[must_use]
    pub fn new(choices: &[ChoiceDecision]) -> Self {
        let pinned = choices
            .iter()
            .copied()
            .map(|decision| (decision.index(), decision))
            .collect();

        Self {
            pinned,
            cursor: ChoiceCursor::new(),
        }
    }

    /// Returns the pinned choice decisions keyed by original index.
    #[must_use]
    pub const fn pinned(&self) -> &BTreeMap<ChoiceIndex, ChoiceDecision> {
        &self.pinned
    }
}

impl ChoiceOracle for SparseChoices {
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: ChoiceDomain,
    ) -> Result<ChoiceValue, error::CoreError> {
        let current = self.cursor.peek()?;
        let value = match self.pinned.get(&current) {
            Some(expected) => {
                if expected.worker() != worker || expected.domain() != domain {
                    return Err(error::CoreError::ChoiceDiverged { index: current });
                }

                expected.value()
            }
            None => ChoiceValue(0),
        };

        self.cursor.advance(current);

        Ok(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingBranch {
    prefix: Vec<ChoiceValue>,
    divergence_depth: usize,
}

/// Bounded depth-first explorer over data-dependent `any()` choice trees.
///
/// Explores sibling branches in ascending value order up to [`ChoiceBounds::max_depth`] and
/// yields at most [`ChoiceBounds::max_runs`] tapes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChoiceTree {
    bounds: ChoiceBounds,
    stack: Vec<PendingBranch>,
    runs_started: usize,
}

impl ChoiceTree {
    /// Initializes a bounded DFS choice tree seeded with the empty default prefix.
    #[must_use]
    pub fn new(bounds: ChoiceBounds) -> Self {
        Self {
            bounds,
            stack: vec![PendingBranch {
                prefix: Vec::new(),
                divergence_depth: 0,
            }],
            runs_started: 0,
        }
    }

    /// Pops and returns the next unexplored [`ChoiceTape`], or `None` when exhausted or capped.
    #[must_use]
    pub fn next_tape(&mut self) -> Option<ChoiceTape> {
        if self.runs_started >= self.bounds.max_runs.get() {
            return None;
        }

        let branch = self.stack.pop()?;

        self.runs_started += 1;

        Some(ChoiceTape::from_validated(
            branch.prefix,
            branch.divergence_depth,
        ))
    }

    /// Expands sibling branches for decisions observed at or after `tape.divergence_depth()`.
    ///
    /// Expects `tape` to carry the observations from running that branch (where draws at or after
    /// `tape.divergence_depth()` default to `0`).
    pub fn record_run(&mut self, tape: &ChoiceTape) {
        let observed = tape.observed();
        let start = tape.divergence_depth();
        let limit = observed.len().min(self.bounds.max_depth);

        if start >= limit {
            return;
        }

        for idx in start..limit {
            let decision = observed[idx];
            let next_val = decision.value().get().saturating_add(1);
            let domain_len = decision.domain().len();

            if next_val >= domain_len {
                continue;
            }

            let base_prefix: Vec<ChoiceValue> = observed[..idx].iter().map(|d| d.value()).collect();

            for value in (next_val..domain_len).rev() {
                let mut prefix = Vec::with_capacity(idx + 1);

                prefix.extend_from_slice(&base_prefix);
                prefix.push(ChoiceValue(value));

                self.stack.push(PendingBranch {
                    prefix,
                    divergence_depth: idx + 1,
                });
            }
        }
    }

    /// Returns the number of tapes yielded by [`Self::next_tape`] so far.
    #[must_use]
    pub const fn runs_started(&self) -> usize {
        self.runs_started
    }

    /// Returns the number of queued unexplored branches currently on the DFS stack.
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.stack.len()
    }

    /// Returns the configured exploration bounds.
    #[must_use]
    pub const fn bounds(&self) -> ChoiceBounds {
        self.bounds
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_choices_replays_until_divergence_then_uses_seeded_oracle() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let domain = ChoiceDomain::new(4).unwrap();
        let seed = ids::Seed(42);
        let decisions = vec![
            ChoiceDecision::new(ChoiceIndex(0), w1, domain, ChoiceValue(3)).unwrap(),
            ChoiceDecision::new(ChoiceIndex(1), w1, domain, ChoiceValue(2)).unwrap(),
        ];

        let mut oracle = FallbackChoices::new(decisions, seed);
        let mut expected_seeded = SeededChoices::new(seed);

        assert_eq!(oracle.choose(w1, domain).unwrap(), ChoiceValue(3));
        // Diverge on worker mismatch at index 1; falls back permanently to seeded oracle.
        assert_eq!(
            oracle.choose(w2, domain).unwrap(),
            expected_seeded.choose(w2, domain).unwrap()
        );
        // Subsequent draws continue from the seeded oracle even if original worker returns.
        assert_eq!(
            oracle.choose(w1, domain).unwrap(),
            expected_seeded.choose(w1, domain).unwrap()
        );
    }

    #[test]
    fn fallback_choices_falls_back_on_script_exhaustion() {
        let w1 = ids::WorkerId(1);
        let domain = ChoiceDomain::new(3).unwrap();
        let seed = ids::Seed(7);
        let decisions =
            vec![ChoiceDecision::new(ChoiceIndex(0), w1, domain, ChoiceValue(2)).unwrap()];

        let mut oracle = FallbackChoices::new(decisions, seed);
        let mut expected_seeded = SeededChoices::new(seed);

        assert_eq!(oracle.choose(w1, domain).unwrap(), ChoiceValue(2));
        assert_eq!(
            oracle.choose(w1, domain).unwrap(),
            expected_seeded.choose(w1, domain).unwrap()
        );
    }
}
