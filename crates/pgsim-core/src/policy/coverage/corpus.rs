//! Energy-weighted corpus of interesting inputs for wire-coverage-guided search.

use std::{collections::BTreeMap, fmt};

use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

use crate::{choice, fault, ids, observer};

/// Fixed numerator scaling inverse-frequency rarity weights in deterministic integer math.
const RARITY_WEIGHT_SCALE: u128 = 1_000_000;

/// Minimum energy weight assigned to every corpus entry so none starves permanently.
const MIN_ENTRY_ENERGY: u128 = 1;

/// Monotonic identifier assigned to an entry stored in [`Corpus`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CorpusId(pub usize);

impl fmt::Display for CorpusId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "c{}", self.0)
    }
}

/// Complete mutable input defining one coverage-guided simulation run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct EvolutionInput {
    /// Deterministic seed driving PCT priorities and change points.
    pub seed: ids::Seed,
    /// Number of PCT priority-change points sampled for this run.
    pub max_preemptions: ids::PreemptionBound,
    /// Consecutive-step yield budget preventing spin-poller starvation.
    pub yield_budget: ids::YieldBudget,
    /// Scheduled faults injected at observed worker sites.
    pub faults: Vec<fault::ScheduledFault>,
    /// Forced `any()` choice prefix replayed by [`choice::ChoiceTape`].
    pub choice_prefix: Vec<choice::ChoiceValue>,
    /// Optional per-step worker overrides applied ahead of PCT when the target is runnable.
    pub preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId>,
}

impl EvolutionInput {
    /// Creates an [`EvolutionInput`] from explicit schedule, fault, choice, and override values.
    #[must_use]
    pub const fn new(
        seed: ids::Seed,
        max_preemptions: ids::PreemptionBound,
        yield_budget: ids::YieldBudget,
        faults: Vec<fault::ScheduledFault>,
        choice_prefix: Vec<choice::ChoiceValue>,
        preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId>,
    ) -> Self {
        Self {
            seed,
            max_preemptions,
            yield_budget,
            faults,
            choice_prefix,
            preemption_overrides,
        }
    }
}

/// Input retained in [`Corpus`] together with its observed coverage and selection metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CorpusEntry {
    /// Stable identifier within its owning [`Corpus`].
    pub id: CorpusId,
    /// Input executed to produce `features`.
    pub input: EvolutionInput,
    /// Coverage features observed during the run.
    pub features: observer::CoverageSnapshot,
    /// Count of globally novel features discovered when this entry was inserted.
    pub novel_features_found: usize,
    /// Number of times this entry has been selected as a mutation parent.
    pub times_selected: usize,
}

/// Deterministic energy-weighted corpus favoring entries that cover rarer features and have been
/// selected fewer times.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Corpus {
    entries: Vec<CorpusEntry>,
    feature_freq: BTreeMap<observer::CoverageFeature, usize>,
    global_coverage: observer::CoverageSnapshot,
}

impl Corpus {
    /// Creates an empty corpus.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: Vec::new(),
            feature_freq: BTreeMap::new(),
            global_coverage: observer::CoverageSnapshot::new(),
        }
    }

    /// Merges `coverage` into the global feature set and returns the number of newly discovered
    /// global features.
    pub fn merge_global_coverage(&mut self, coverage: &observer::CoverageSnapshot) -> usize {
        self.global_coverage.merge(coverage)
    }

    /// Inserts an entry into the corpus and updates per-feature frequency counters.
    pub fn insert(
        &mut self,
        input: EvolutionInput,
        features: observer::CoverageSnapshot,
        novel_features_found: usize,
    ) -> CorpusId {
        let id = CorpusId(self.entries.len());

        for feature in features.features() {
            let count = self.feature_freq.entry(feature.clone()).or_insert(0);

            *count = count.saturating_add(1);
        }

        let _ = self.global_coverage.merge(&features);

        self.entries.push(CorpusEntry {
            id,
            input,
            features,
            novel_features_found,
            times_selected: 0,
        });

        id
    }

    /// Selects a parent deterministically using rarity- and staleness-weighted energy sampling.
    ///
    /// Increments `times_selected` on the chosen entry.
    pub fn select_parent(&mut self, rng: &mut ChaCha8Rng) -> Option<CorpusId> {
        self.select_weighted(rng, None)
    }

    /// Selects a secondary parent for splicing, excluding `exclude` when other entries exist.
    ///
    /// Increments `times_selected` on the chosen entry.
    pub fn select_secondary_parent(
        &mut self,
        rng: &mut ChaCha8Rng,
        exclude: CorpusId,
    ) -> Option<CorpusId> {
        if self.entries.len() <= 1 {
            return None;
        }

        self.select_weighted(rng, Some(exclude))
    }

    /// Returns the global coverage union across all observed runs.
    #[must_use]
    pub const fn global_coverage(&self) -> &observer::CoverageSnapshot {
        &self.global_coverage
    }

    /// Returns all retained corpus entries in insertion order.
    #[must_use]
    pub fn entries(&self) -> &[CorpusEntry] {
        &self.entries
    }

    /// Returns the corpus entry identified by `id`, if present.
    #[must_use]
    pub fn get(&self, id: CorpusId) -> Option<&CorpusEntry> {
        self.entries.get(id.0)
    }

    /// Returns the number of entries retained in the corpus.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when no entries are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns how many retained entries contain `feature`.
    #[must_use]
    pub fn feature_frequency(&self, feature: &observer::CoverageFeature) -> usize {
        self.feature_freq.get(feature).copied().unwrap_or(0)
    }

    fn select_weighted(
        &mut self,
        rng: &mut ChaCha8Rng,
        exclude: Option<CorpusId>,
    ) -> Option<CorpusId> {
        let mut weights: Vec<(usize, u128)> = Vec::with_capacity(self.entries.len());
        let mut total = 0u128;

        for (idx, entry) in self.entries.iter().enumerate() {
            if exclude == Some(entry.id) {
                continue;
            }

            let energy = self.entry_energy(entry);

            weights.push((idx, energy));
            total = total.saturating_add(energy);
        }

        if weights.is_empty() || total == 0 {
            return None;
        }

        let last_idx = weights.last()?.0;
        let mut draw = ids::sample_u128(rng, total);

        for (idx, energy) in weights {
            if draw < energy {
                let entry = &mut self.entries[idx];

                entry.times_selected = entry.times_selected.saturating_add(1);
                return Some(entry.id);
            }

            draw -= energy;
        }

        let entry = &mut self.entries[last_idx];

        entry.times_selected = entry.times_selected.saturating_add(1);

        Some(entry.id)
    }

    fn entry_energy(&self, entry: &CorpusEntry) -> u128 {
        if entry.features.is_empty() {
            return MIN_ENTRY_ENERGY;
        }

        let rarity_sum = entry
            .features
            .features()
            .iter()
            .fold(0u128, |acc, feature| {
                let freq = self.feature_freq.get(feature).copied().unwrap_or(1).max(1) as u128;

                acc.saturating_add((RARITY_WEIGHT_SCALE / freq).max(1))
            });

        let novelty_boost = 1u128.saturating_add(entry.novel_features_found as u128);
        let staleness_divisor = 1u128.saturating_add(entry.times_selected as u128);
        let scaled = rarity_sum.saturating_mul(novelty_boost) / staleness_divisor;

        scaled.max(MIN_ENTRY_ENERGY)
    }
}

impl IntoIterator for Corpus {
    type Item = CorpusEntry;
    type IntoIter = std::vec::IntoIter<CorpusEntry>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.into_iter()
    }
}

impl<'a> IntoIterator for &'a Corpus {
    type Item = &'a CorpusEntry;
    type IntoIter = std::slice::Iter<'a, CorpusEntry>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}
