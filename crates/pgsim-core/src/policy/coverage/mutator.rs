//! Policy-aware deterministic mutation engine over [`super::EvolutionInput`].

use std::collections::{BTreeMap, BTreeSet};

use rand_chacha::{ChaCha8Rng, rand_core::Rng};
use serde::{Deserialize, Serialize};

use crate::{choice, fault, ids, trace};

/// Mutation operator applied to derive a child [`super::EvolutionInput`] from a corpus parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MutationKind {
    /// Replace the PCT scheduling seed with a fresh pseudorandom seed.
    ReseedSchedule,
    /// Perturb the PCT preemption bound within `0..=max_preemption_bound`.
    PerturbPreemptionBound,
    /// Perturb the spin-poller yield budget within `1..=max_yield_budget`.
    PerturbYieldBudget,
    /// Insert one policy-permitted, site-compatible fault at an observed site.
    AddFault,
    /// Remove one scheduled fault from the input.
    RemoveFault,
    /// Switch an existing scheduled fault to another permitted, compatible fault kind.
    MutateFaultKind,
    /// Flip or extend a forced `any()` choice prefix within observed domain bounds.
    MutateChoicePrefix,
    /// Add, replace, or remove a per-step worker override within observed workers and steps.
    MutatePreemptionOverride,
    /// Splice fields from two corpus parents while enforcing policy and capacity limits.
    SpliceInputs,
}

/// Unary mutation operator that does not require a secondary splice parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SingleMutationKind {
    /// Replace the PCT scheduling seed with a fresh pseudorandom seed.
    ReseedSchedule,
    /// Perturb the PCT preemption bound within `0..=max_preemption_bound`.
    PerturbPreemptionBound,
    /// Perturb the spin-poller yield budget within `1..=max_yield_budget`.
    PerturbYieldBudget,
    /// Insert one policy-permitted, site-compatible fault at an observed site.
    AddFault,
    /// Remove one scheduled fault from the input.
    RemoveFault,
    /// Switch an existing scheduled fault to another permitted, compatible fault kind.
    MutateFaultKind,
    /// Flip or extend a forced `any()` choice prefix within observed domain bounds.
    MutateChoicePrefix,
    /// Add, replace, or remove a per-step worker override within observed workers and steps.
    MutatePreemptionOverride,
}

impl SingleMutationKind {
    /// Returns the corresponding [`MutationKind`] tag.
    #[must_use]
    pub const fn kind(self) -> MutationKind {
        match self {
            Self::ReseedSchedule => MutationKind::ReseedSchedule,
            Self::PerturbPreemptionBound => MutationKind::PerturbPreemptionBound,
            Self::PerturbYieldBudget => MutationKind::PerturbYieldBudget,
            Self::AddFault => MutationKind::AddFault,
            Self::RemoveFault => MutationKind::RemoveFault,
            Self::MutateFaultKind => MutationKind::MutateFaultKind,
            Self::MutateChoicePrefix => MutationKind::MutateChoicePrefix,
            Self::MutatePreemptionOverride => MutationKind::MutatePreemptionOverride,
        }
    }
}

/// Validated mutation operation ensuring splice always carries a secondary parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MutationOp<'a> {
    /// Apply a unary mutation to the base input.
    Single(SingleMutationKind),
    /// Splice fields from the base input and `partner`.
    Splice(&'a super::EvolutionInput),
}

impl MutationOp<'_> {
    /// Returns the corresponding [`MutationKind`] tag.
    #[must_use]
    pub const fn kind(&self) -> MutationKind {
        match self {
            Self::Single(single) => single.kind(),
            Self::Splice(_) => MutationKind::SpliceInputs,
        }
    }
}

/// Unique key identifying a fault site within a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct SiteId {
    worker: ids::WorkerId,
    index: ids::SiteIndex,
}

/// Deduplicated observations accumulated for a single `(SiteId, SiteKind)`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SiteRecord {
    isolation: fault::IsolationLevel,
    sql_fingerprint: Option<trace::SqlFingerprint>,
}

/// Observed runtime universe constraining valid mutations.
///
/// Indexed by [`SiteId`] with a nested per-[`fault::SiteKind`] map so site-ID lookups are
/// logarithmic while preserving distinct isolation tracking across site kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservedUniverse {
    sites: BTreeMap<SiteId, BTreeMap<fault::SiteKind, SiteRecord>>,
    choice_domains: BTreeMap<choice::ChoiceIndex, choice::ChoiceDomain>,
    workers: BTreeSet<ids::WorkerId>,
    max_step: ids::StepIndex,
    default_isolation: fault::IsolationLevel,
}

impl ObservedUniverse {
    const fn new() -> Self {
        Self {
            sites: BTreeMap::new(),
            choice_domains: BTreeMap::new(),
            workers: BTreeSet::new(),
            max_step: ids::StepIndex::ZERO,
            default_isolation: fault::IsolationLevel::ReadCommitted,
        }
    }

    fn observe(&mut self, feedback: &super::RunFeedback) {
        self.default_isolation = feedback.isolation;

        if feedback.final_step > self.max_step {
            self.max_step = feedback.final_step;
        }

        for site in &feedback.observed_sites {
            let id = SiteId {
                worker: site.worker,
                index: site.index,
            };
            let observed_isolation = site.isolation.unwrap_or(feedback.isolation);

            self.sites
                .entry(id)
                .or_default()
                .entry(site.kind)
                .and_modify(|record| {
                    // Keep the strictest (lowest) isolation level seen for this site kind so later
                    // runs under higher isolation never unlock 40001 on sites observed lower.
                    record.isolation = record.isolation.min(observed_isolation);
                    // Preserve the first observed non-empty fingerprint so later runs cannot
                    // silently clobber it.
                    if record.sql_fingerprint.is_none() {
                        record.sql_fingerprint = site.sql_fingerprint;
                    }
                })
                .or_insert(SiteRecord {
                    isolation: observed_isolation,
                    sql_fingerprint: site.sql_fingerprint,
                });
        }

        for decision in &feedback.observed_choices {
            // Keep the narrowest observed domain per index across data-dependent branches so
            // mutations avoid synthesizing values rejected by narrower branches.
            self.choice_domains
                .entry(decision.index())
                .and_modify(|existing| {
                    if decision.domain() < *existing {
                        *existing = decision.domain();
                    }
                })
                .or_insert(decision.domain());
        }

        self.workers
            .extend(feedback.observed_workers.iter().copied());
    }

    fn distinct_site_ids(&self) -> Vec<SiteId> {
        self.sites.keys().copied().collect()
    }
}

/// Deterministic mutation engine constrained by observed sites, choice domains, workers, and
/// fault-gating policy.
///
/// Guarantees generated faults are always both structurally compatible with their observed
/// [`fault::SiteKind`] and permitted by [`fault::FaultPolicy`] under the site's effective
/// [`fault::IsolationLevel`] (preferring per-site [`fault::FaultSite::isolation`] overrides).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mutator {
    config: super::CoverageGuidedConfig,
    universe: ObservedUniverse,
}

impl Mutator {
    /// Initializes a mutator from `config`, defaulting isolation to
    /// [`fault::IsolationLevel::ReadCommitted`] until run feedback updates it.
    #[must_use]
    pub fn new(config: &super::CoverageGuidedConfig) -> Self {
        Self {
            config: config.clone(),
            universe: ObservedUniverse::new(),
        }
    }

    /// Incorporates observed fault sites, choice domains, workers, step horizon, and server
    /// isolation level from a completed run.
    pub fn observe_feedback(&mut self, feedback: &super::RunFeedback) {
        self.universe.observe(feedback);
    }

    /// Selects an applicable [`MutationOp`] deterministically and applies it to `base`.
    pub fn mutate(
        &self,
        rng: &mut ChaCha8Rng,
        base: &super::EvolutionInput,
        splice_partner: Option<&super::EvolutionInput>,
    ) -> (super::EvolutionInput, MutationKind) {
        let applicable = self.applicable_mutations(base, splice_partner);
        let pick = ids::sample_usize(rng, applicable.len());
        let op = applicable[pick];
        let kind = op.kind();
        let child = self.apply_mutation(rng, op, base);

        (child, kind)
    }

    /// Applies a validated [`MutationOp`] deterministically to `base`.
    pub fn apply_mutation(
        &self,
        rng: &mut ChaCha8Rng,
        op: MutationOp<'_>,
        base: &super::EvolutionInput,
    ) -> super::EvolutionInput {
        let mut child = base.clone();

        match op {
            MutationOp::Single(SingleMutationKind::ReseedSchedule) => {
                child.seed = ids::Seed(rng.next_u64());
            }
            MutationOp::Single(SingleMutationKind::PerturbPreemptionBound) => {
                child.max_preemptions = self.sample_preemption_bound(rng, base.max_preemptions);
            }
            MutationOp::Single(SingleMutationKind::PerturbYieldBudget) => {
                child.yield_budget = self.sample_yield_budget(rng, base.yield_budget);
            }
            MutationOp::Single(SingleMutationKind::AddFault) => {
                self.apply_add_fault(rng, &mut child);
            }
            MutationOp::Single(SingleMutationKind::RemoveFault) => {
                self.apply_remove_fault(rng, &mut child);
            }
            MutationOp::Single(SingleMutationKind::MutateFaultKind) => {
                self.apply_mutate_fault_kind(rng, &mut child);
            }
            MutationOp::Single(SingleMutationKind::MutateChoicePrefix) => {
                self.apply_mutate_choice_prefix(rng, &mut child);
            }
            MutationOp::Single(SingleMutationKind::MutatePreemptionOverride) => {
                self.apply_mutate_preemption_override(rng, &mut child);
            }
            MutationOp::Splice(partner) => {
                child = self.apply_splice(rng, base, partner);
            }
        }

        self.sanitize_faults(&mut child.faults);

        child
    }

    /// Returns deduplicated observed fault sites in deterministic key order.
    #[must_use]
    pub fn observed_sites(&self) -> Vec<fault::FaultSite> {
        let mut out = Vec::new();

        for (&id, kinds) in &self.universe.sites {
            for (&kind, record) in kinds {
                out.push(
                    fault::FaultSite::new(id.worker, id.index, kind)
                        .with_fingerprint(record.sql_fingerprint)
                        .with_isolation(Some(record.isolation)),
                );
            }
        }

        out
    }

    /// Returns all observed worker identifiers.
    #[must_use]
    pub const fn observed_workers(&self) -> &BTreeSet<ids::WorkerId> {
        &self.universe.workers
    }

    /// Returns observed choice domains keyed by [`choice::ChoiceIndex`].
    #[must_use]
    pub const fn choice_domains(&self) -> &BTreeMap<choice::ChoiceIndex, choice::ChoiceDomain> {
        &self.universe.choice_domains
    }

    /// Returns the largest completed step index observed so far.
    #[must_use]
    pub const fn max_step(&self) -> ids::StepIndex {
        self.universe.max_step
    }

    /// Returns the active default isolation level used when a site has no override.
    #[must_use]
    pub const fn isolation(&self) -> fault::IsolationLevel {
        self.universe.default_isolation
    }

    /// Returns all configured fault kinds permitted at `site` under its effective isolation level.
    #[must_use]
    pub fn permitted_fault_kinds_for_site(&self, site: &fault::FaultSite) -> Vec<fault::FaultKind> {
        let Some(kinds) = self.config.fault.faults.kinds() else {
            return Vec::new();
        };

        kinds
            .iter()
            .filter(|&kind| self.is_fault_permitted_at_site(kind, site))
            .collect()
    }

    fn is_fault_permitted_at_site(&self, kind: fault::FaultKind, site: &fault::FaultSite) -> bool {
        matches!(
            self.config
                .fault
                .fault_policy
                .permits_at(kind, site, self.universe.default_isolation),
            fault::FaultPermission::Allowed
        )
    }

    fn is_fault_permitted_at_id(&self, kind: fault::FaultKind, id: SiteId) -> bool {
        self.universe.sites.get(&id).is_some_and(|kinds| {
            kinds.iter().any(|(&site_kind, record)| {
                let site = fault::FaultSite::new(id.worker, id.index, site_kind)
                    .with_isolation(Some(record.isolation));

                matches!(
                    self.config.fault.fault_policy.permits_at(
                        kind,
                        &site,
                        self.universe.default_isolation
                    ),
                    fault::FaultPermission::Allowed
                )
            })
        })
    }

    fn permitted_fault_kinds_for_id(&self, id: SiteId) -> Vec<fault::FaultKind> {
        let Some(kinds) = self.config.fault.faults.kinds() else {
            return Vec::new();
        };

        kinds
            .iter()
            .filter(|&kind| self.is_fault_permitted_at_id(kind, id))
            .collect()
    }

    fn sanitize_faults(&self, faults: &mut Vec<fault::ScheduledFault>) {
        let max_faults = self.config.fault.faults.max_per_run();

        if max_faults == 0 {
            faults.clear();
            return;
        }

        let mut seen = BTreeSet::new();

        faults.retain(|scheduled| {
            let id = SiteId {
                worker: scheduled.worker,
                index: scheduled.site_index,
            };

            self.is_fault_permitted_at_id(scheduled.kind, id) && seen.insert(id)
        });
        faults.truncate(max_faults);
    }

    fn eligible_choice_domains(
        &self,
        prefix_len: usize,
    ) -> Vec<(choice::ChoiceIndex, usize, choice::ChoiceDomain)> {
        self.universe
            .choice_domains
            .iter()
            .filter_map(|(&idx, &domain)| {
                let pos = usize::try_from(idx.get()).ok()?;

                (pos <= prefix_len).then_some((idx, pos, domain))
            })
            .collect()
    }

    fn applicable_mutations<'a>(
        &self,
        base: &super::EvolutionInput,
        splice_partner: Option<&'a super::EvolutionInput>,
    ) -> Vec<MutationOp<'a>> {
        let mut ops = vec![
            MutationOp::Single(SingleMutationKind::ReseedSchedule),
            MutationOp::Single(SingleMutationKind::PerturbPreemptionBound),
            MutationOp::Single(SingleMutationKind::PerturbYieldBudget),
        ];

        if base.faults.len() < self.config.fault.faults.max_per_run()
            && !self.addable_sites(base).is_empty()
        {
            ops.push(MutationOp::Single(SingleMutationKind::AddFault));
        }

        if !base.faults.is_empty() {
            ops.push(MutationOp::Single(SingleMutationKind::RemoveFault));

            if !self.mutatable_fault_indices(base).is_empty() {
                ops.push(MutationOp::Single(SingleMutationKind::MutateFaultKind));
            }
        }

        if !self
            .eligible_choice_domains(base.choice_prefix.len())
            .is_empty()
        {
            ops.push(MutationOp::Single(SingleMutationKind::MutateChoicePrefix));
        }

        if !self.universe.workers.is_empty() && self.universe.max_step.get() > 0 {
            ops.push(MutationOp::Single(
                SingleMutationKind::MutatePreemptionOverride,
            ));
        }

        if let Some(partner) = splice_partner {
            ops.push(MutationOp::Splice(partner));
        }

        ops
    }

    fn addable_sites(&self, base: &super::EvolutionInput) -> Vec<(SiteId, Vec<fault::FaultKind>)> {
        self.universe
            .distinct_site_ids()
            .into_iter()
            .filter_map(|id| {
                let already_present = base
                    .faults
                    .iter()
                    .any(|f| f.worker == id.worker && f.site_index == id.index);

                if already_present {
                    return None;
                }

                let kinds = self.permitted_fault_kinds_for_id(id);

                (!kinds.is_empty()).then_some((id, kinds))
            })
            .collect()
    }

    fn mutatable_fault_indices(
        &self,
        base: &super::EvolutionInput,
    ) -> Vec<(usize, Vec<fault::FaultKind>)> {
        base.faults
            .iter()
            .enumerate()
            .filter_map(|(idx, scheduled)| {
                let id = SiteId {
                    worker: scheduled.worker,
                    index: scheduled.site_index,
                };
                let alternatives: Vec<fault::FaultKind> = self
                    .permitted_fault_kinds_for_id(id)
                    .into_iter()
                    .filter(|&kind| kind != scheduled.kind)
                    .collect();

                (!alternatives.is_empty()).then_some((idx, alternatives))
            })
            .collect()
    }

    fn sample_preemption_bound(
        &self,
        rng: &mut ChaCha8Rng,
        current: ids::PreemptionBound,
    ) -> ids::PreemptionBound {
        let upper = u64::from(self.config.schedule.max_preemption_bound.get());

        if upper == 0 {
            return ids::PreemptionBound::ZERO;
        }

        let current_val = u64::from(current.get());
        let next = if current_val <= upper {
            let drawn = ids::sample_u64(rng, upper);
            if drawn >= current_val {
                drawn + 1
            } else {
                drawn
            }
        } else {
            ids::sample_u64(rng, upper + 1)
        };

        ids::PreemptionBound(u32::try_from(next).unwrap_or(0))
    }

    fn sample_yield_budget(
        &self,
        rng: &mut ChaCha8Rng,
        current: ids::YieldBudget,
    ) -> ids::YieldBudget {
        let max_yield = self.config.schedule.max_yield_budget.get();

        if max_yield <= 1 {
            return ids::YieldBudget::new(1).unwrap_or(ids::YieldBudget::DEFAULT);
        }

        let current_val = current.get();
        let value = if (1..=max_yield).contains(&current_val) {
            let candidate = 1 + ids::sample_usize(rng, max_yield - 1);
            if candidate >= current_val {
                candidate + 1
            } else {
                candidate
            }
        } else {
            1 + ids::sample_usize(rng, max_yield)
        };

        ids::YieldBudget::new(value).unwrap_or(current)
    }

    fn apply_add_fault(&self, rng: &mut ChaCha8Rng, child: &mut super::EvolutionInput) {
        if child.faults.len() >= self.config.fault.faults.max_per_run() {
            return;
        }

        let candidates = self.addable_sites(child);

        if candidates.is_empty() {
            return;
        }

        let (id, kinds) = &candidates[ids::sample_usize(rng, candidates.len())];
        let kind = kinds[ids::sample_usize(rng, kinds.len())];

        child.faults.push(fault::ScheduledFault {
            worker: id.worker,
            site_index: id.index,
            kind,
        });
    }

    fn apply_remove_fault(&self, rng: &mut ChaCha8Rng, child: &mut super::EvolutionInput) {
        if child.faults.is_empty() {
            return;
        }

        let idx = ids::sample_usize(rng, child.faults.len());

        child.faults.remove(idx);
    }

    fn apply_mutate_fault_kind(&self, rng: &mut ChaCha8Rng, child: &mut super::EvolutionInput) {
        let candidates = self.mutatable_fault_indices(child);

        if candidates.is_empty() {
            return;
        }

        let (fault_idx, alternatives) = &candidates[ids::sample_usize(rng, candidates.len())];
        let next_kind = alternatives[ids::sample_usize(rng, alternatives.len())];

        child.faults[*fault_idx].kind = next_kind;
    }

    fn apply_mutate_choice_prefix(&self, rng: &mut ChaCha8Rng, child: &mut super::EvolutionInput) {
        let keys = self.eligible_choice_domains(child.choice_prefix.len());

        if keys.is_empty() {
            return;
        }

        let (_choice_idx, pos, domain) = keys[ids::sample_usize(rng, keys.len())];

        if child.choice_prefix.len() <= pos {
            child.choice_prefix.resize(pos + 1, choice::ChoiceValue(0));
        }

        let current = child.choice_prefix[pos].get();
        let next = if domain.len() <= 1 {
            0
        } else if current < domain.len() {
            let drawn = ids::sample_usize(rng, domain.len() - 1);
            if drawn >= current { drawn + 1 } else { drawn }
        } else {
            ids::sample_usize(rng, domain.len())
        };

        child.choice_prefix[pos] = choice::ChoiceValue(next);
    }

    fn apply_mutate_preemption_override(
        &self,
        rng: &mut ChaCha8Rng,
        child: &mut super::EvolutionInput,
    ) {
        if self.universe.workers.is_empty() || self.universe.max_step.get() == 0 {
            return;
        }

        let remove_existing =
            !child.preemption_overrides.is_empty() && ids::sample_usize(rng, 4) == 0;

        if remove_existing {
            let keys: Vec<ids::StepIndex> = child.preemption_overrides.keys().copied().collect();
            let chosen = keys[ids::sample_usize(rng, keys.len())];

            child.preemption_overrides.remove(&chosen);
            return;
        }

        let workers: Vec<ids::WorkerId> = self.universe.workers.iter().copied().collect();
        let step = ids::StepIndex(ids::sample_u64(rng, self.universe.max_step.get()));
        let worker = workers[ids::sample_usize(rng, workers.len())];

        child.preemption_overrides.insert(step, worker);
    }

    fn apply_splice(
        &self,
        rng: &mut ChaCha8Rng,
        primary: &super::EvolutionInput,
        secondary: &super::EvolutionInput,
    ) -> super::EvolutionInput {
        let seed = if ids::sample_usize(rng, 2) == 0 {
            primary.seed
        } else {
            secondary.seed
        };
        let max_preemptions = if ids::sample_usize(rng, 2) == 0 {
            primary.max_preemptions
        } else {
            secondary.max_preemptions
        };
        let yield_budget = if ids::sample_usize(rng, 2) == 0 {
            primary.yield_budget
        } else {
            secondary.yield_budget
        };

        let mut faults = Vec::new();
        let mut seen_sites = BTreeSet::new();

        for scheduled in primary.faults.iter().chain(secondary.faults.iter()) {
            let id = SiteId {
                worker: scheduled.worker,
                index: scheduled.site_index,
            };

            if faults.len() >= self.config.fault.faults.max_per_run() {
                break;
            }

            if !seen_sites.insert(id) {
                continue;
            }

            if self.is_fault_permitted_at_id(scheduled.kind, id) {
                faults.push(scheduled.clone());
            }
        }

        let mut choice_prefix = primary.choice_prefix.clone();
        let min_len = primary
            .choice_prefix
            .len()
            .min(secondary.choice_prefix.len());
        let cut = ids::sample_usize(rng, min_len + 1);

        if cut < secondary.choice_prefix.len() {
            choice_prefix.truncate(cut);
            choice_prefix.extend_from_slice(&secondary.choice_prefix[cut..]);
        }

        let mut preemption_overrides = primary.preemption_overrides.clone();

        for (&step, &worker) in &secondary.preemption_overrides {
            if ids::sample_usize(rng, 2) == 0 {
                preemption_overrides.insert(step, worker);
            }
        }

        super::EvolutionInput {
            seed,
            max_preemptions,
            yield_budget,
            faults,
            choice_prefix,
            preemption_overrides,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observed_universe_does_not_bleed_isolation_across_site_kinds() {
        let cfg = super::super::CoverageGuidedConfig::default();
        let mut mutator = Mutator::new(&cfg);
        let worker = ids::WorkerId(1);
        let index = ids::SiteIndex(0);

        mutator.observe_feedback(&super::super::RunFeedback {
            coverage: crate::observer::CoverageSnapshot::default(),
            observed_sites: vec![
                fault::FaultSite::new(worker, index, fault::SiteKind::ExecutableQuery)
                    .with_isolation(Some(fault::IsolationLevel::ReadCommitted)),
                fault::FaultSite::new(worker, index, fault::SiteKind::CommitBoundary)
                    .with_isolation(Some(fault::IsolationLevel::Serializable)),
            ],
            observed_choices: Vec::new(),
            observed_workers: BTreeSet::from([worker]),
            final_step: ids::StepIndex(1),
            isolation: fault::IsolationLevel::ReadCommitted,
        });

        let query_site = fault::FaultSite::new(worker, index, fault::SiteKind::ExecutableQuery)
            .with_isolation(Some(fault::IsolationLevel::ReadCommitted));
        assert!(
            !mutator
                .permitted_fault_kinds_for_site(&query_site)
                .contains(&fault::FaultKind::SerializationFailure)
        );
        assert!(
            !mutator.is_fault_permitted_at_id(
                fault::FaultKind::SerializationFailure,
                SiteId { worker, index }
            ),
            "Serializable on CommitBoundary must not permit 40001 on ExecutableQuery at same index"
        );
    }
}
