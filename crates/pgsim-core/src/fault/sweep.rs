//! Baseline fault-site filtering, sweep run limits, downsampling strategies, and generation.

use std::{collections::BTreeSet, num::NonZeroUsize};

use serde::{Deserialize, Serialize};

use crate::{fault, ids, trace};

/// Strategy used to downsample candidate faults under [`SweepLimit::Sample`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SamplingStrategy {
    /// Select deterministically evenly spaced indices across the expanded fault list.
    #[default]
    Uniform,
    /// Keep only the first `max_runs` expanded faults in observation order.
    Prefix,
}

/// Cap on the number of single-fault runs emitted by a sweep after filtering and expansion.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum SweepLimit {
    /// Execute every policy-permitted single-fault run matching the site filter.
    #[default]
    Exhaustive,
    /// Downsample to at most `max_runs` single-fault runs using `strategy`.
    Sample {
        /// Guaranteed non-zero maximum number of single-fault runs.
        max_runs: NonZeroUsize,
        /// Deterministic downsampling strategy applied when expanded faults exceed `max_runs`.
        strategy: SamplingStrategy,
    },
}

impl SweepLimit {
    /// Downsamples uniformly to at most `max_runs` single-fault runs.
    #[must_use]
    pub const fn uniform(max_runs: NonZeroUsize) -> Self {
        Self::Sample {
            max_runs,
            strategy: SamplingStrategy::Uniform,
        }
    }

    /// Keeps only the first `max_runs` expanded single-fault runs in observation order.
    #[must_use]
    pub const fn prefix(max_runs: NonZeroUsize) -> Self {
        Self::Sample {
            max_runs,
            strategy: SamplingStrategy::Prefix,
        }
    }
}

/// Whether [`SiteFilter`] excludes or includes pure transaction-control executable queries.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TxControlFilter {
    /// Exclude [`fault::SiteKind::ExecutableQuery`] sites tagged
    /// [`fault::TxControlSite::TxControl`].
    #[default]
    Skip,
    /// Include pure transaction-control [`fault::SiteKind::ExecutableQuery`] sites in sweeps.
    Include,
}

/// Filter restricting which baseline wire sites are targeted by a sweep.
///
/// Empty filter sets match all values. When [`Self::sql_fingerprints`] is non-empty, sites
/// without a recorded fingerprint (`None`) are excluded. By default,
/// [`fault::SiteKind::ExecutableQuery`] sites tagged [`fault::TxControlSite::TxControl`] are
/// skipped; [`fault::SiteKind::CommitBoundary`] and [`fault::SiteKind::AutocommitDml`] sites are
/// never filtered by [`Self::tx_control`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SiteFilter {
    /// Restrict sweep to these workers (empty matches all workers).
    pub workers: BTreeSet<ids::WorkerId>,
    /// Restrict sweep to these wire boundary kinds (empty matches all site kinds).
    pub site_kinds: BTreeSet<fault::SiteKind>,
    /// Restrict sweep to these SQL fingerprints (empty matches all sites including `None`).
    pub sql_fingerprints: BTreeSet<trace::SqlFingerprint>,
    /// Whether pure transaction-control executable queries are excluded from sweeps.
    #[serde(default)]
    pub tx_control: TxControlFilter,
}

impl SiteFilter {
    /// Creates a filter matching all non-transaction-control sites.
    #[must_use]
    pub const fn all() -> Self {
        Self {
            workers: BTreeSet::new(),
            site_kinds: BTreeSet::new(),
            sql_fingerprints: BTreeSet::new(),
            tx_control: TxControlFilter::Skip,
        }
    }

    /// Restricts matched sites to the given workers.
    #[must_use]
    pub fn workers(mut self, workers: impl IntoIterator<Item = impl Into<ids::WorkerId>>) -> Self {
        self.workers = workers.into_iter().map(Into::into).collect();
        self
    }

    /// Restricts matched sites to the given wire boundary kinds.
    #[must_use]
    pub fn site_kinds(mut self, site_kinds: impl IntoIterator<Item = fault::SiteKind>) -> Self {
        self.site_kinds = site_kinds.into_iter().collect();
        self
    }

    /// Adds the redacted fingerprint of `sql` to [`Self::sql_fingerprints`].
    #[must_use]
    pub fn sql(mut self, sql: &str) -> Self {
        self.sql_fingerprints
            .insert(trace::SqlFingerprint::from_sql(sql));
        self
    }

    /// Adds redacted fingerprints for all SQL strings in `queries` to [`Self::sql_fingerprints`].
    #[must_use]
    pub fn sql_list<'a>(mut self, queries: impl IntoIterator<Item = &'a str>) -> Self {
        for sql in queries {
            self.sql_fingerprints
                .insert(trace::SqlFingerprint::from_sql(sql));
        }
        self
    }

    /// Adds the given SQL fingerprints to [`Self::sql_fingerprints`].
    #[must_use]
    pub fn fingerprints(
        mut self,
        sql_fingerprints: impl IntoIterator<Item = trace::SqlFingerprint>,
    ) -> Self {
        self.sql_fingerprints.extend(sql_fingerprints);
        self
    }

    /// Controls whether pure transaction-control executable queries are included or skipped.
    #[must_use]
    pub const fn tx_control(mut self, tx_control: TxControlFilter) -> Self {
        self.tx_control = tx_control;
        self
    }

    /// Excludes pure transaction-control executable queries (default).
    #[must_use]
    pub const fn skip_tx_control(self) -> Self {
        self.tx_control(TxControlFilter::Skip)
    }

    /// Includes pure transaction-control executable queries.
    #[must_use]
    pub const fn include_tx_control(self) -> Self {
        self.tx_control(TxControlFilter::Include)
    }

    /// Returns `true` when `site` satisfies every non-empty constraint in this filter.
    #[must_use]
    pub fn matches_site(&self, site: &fault::FaultSite) -> bool {
        if self.tx_control == TxControlFilter::Skip
            && site.kind == fault::SiteKind::ExecutableQuery
            && site.tx_control == fault::TxControlSite::TxControl
        {
            return false;
        }

        if !self.workers.is_empty() && !self.workers.contains(&site.worker) {
            return false;
        }

        if !self.site_kinds.is_empty() && !self.site_kinds.contains(&site.kind) {
            return false;
        }

        if !self.sql_fingerprints.is_empty() {
            let Some(fp) = site.sql_fingerprint else {
                return false;
            };

            if !self.sql_fingerprints.contains(&fp) {
                return false;
            }
        }

        true
    }
}

/// Site filter paired with a proof-carrying [`SweepLimit`] for single-fault sweeps.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SweepFilter {
    /// Target site filter controlling which baseline sites enter expansion.
    pub site: SiteFilter,
    /// Optional cap and downsampling strategy applied after expansion.
    pub limit: SweepLimit,
}

impl SweepFilter {
    /// Creates an exhaustive filter targeting all non-transaction-control sites.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            site: SiteFilter::all(),
            limit: SweepLimit::Exhaustive,
        }
    }

    /// Replaces the [`SiteFilter`] component.
    #[must_use]
    pub fn with_site(mut self, site: SiteFilter) -> Self {
        self.site = site;
        self
    }

    /// Replaces the [`SweepLimit`] component.
    #[must_use]
    pub const fn with_limit(mut self, limit: SweepLimit) -> Self {
        self.limit = limit;
        self
    }

    /// Returns `true` when `site` satisfies every non-empty constraint in [`Self::site`].
    #[must_use]
    pub fn matches_site(&self, site: &fault::FaultSite) -> bool {
        self.site.matches_site(site)
    }
}

/// Generates single-fault plans for every valid `(site, fault_kind)` pair in a baseline run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepGenerator {
    scheduled: Vec<fault::ScheduledFault>,
    policy: fault::FaultPolicy,
}

impl SweepGenerator {
    /// Expands baseline `sites` and `fault_kinds` into policy-permitted single-fault schedules.
    ///
    /// Sites carrying an observed [`fault::FaultSite::isolation`] override evaluate `policy`
    /// against that level instead of the server default `isolation`.
    #[must_use]
    pub fn from_baseline(
        sites: &[fault::FaultSite],
        fault_kinds: fault::FaultSet,
        policy: fault::FaultPolicy,
        isolation: fault::IsolationLevel,
    ) -> Self {
        Self::from_baseline_filtered(sites, fault_kinds, policy, isolation, &SweepFilter::new())
    }

    /// Expands baseline `sites` and `fault_kinds` into filtered, policy-permitted, and
    /// optionally downsampled single-fault schedules.
    ///
    /// Sites carrying an observed [`fault::FaultSite::isolation`] override evaluate `policy`
    /// against that level instead of the server default `isolation`.
    #[must_use]
    pub fn from_baseline_filtered(
        sites: &[fault::FaultSite],
        fault_kinds: fault::FaultSet,
        policy: fault::FaultPolicy,
        isolation: fault::IsolationLevel,
        filter: &SweepFilter,
    ) -> Self {
        let mut scheduled = Vec::new();

        for site in sites {
            if !filter.matches_site(site) {
                continue;
            }

            let effective_isolation = site.isolation.unwrap_or(isolation);

            for kind in fault_kinds {
                if !site.kind.allows(kind) {
                    continue;
                }

                if matches!(
                    policy.permits(kind, effective_isolation),
                    fault::FaultPermission::Denied
                ) {
                    continue;
                }

                scheduled.push(fault::ScheduledFault {
                    worker: site.worker,
                    site_index: site.index,
                    kind,
                });
            }
        }

        if let SweepLimit::Sample { max_runs, strategy } = filter.limit
            && max_runs.get() < scheduled.len()
        {
            scheduled = Self::downsample(scheduled, max_runs, strategy);
        }

        Self { scheduled, policy }
    }

    fn downsample(
        mut items: Vec<fault::ScheduledFault>,
        max_runs: NonZeroUsize,
        strategy: SamplingStrategy,
    ) -> Vec<fault::ScheduledFault> {
        let limit = max_runs.get();

        match strategy {
            SamplingStrategy::Prefix => {
                items.truncate(limit);
                items
            }
            SamplingStrategy::Uniform => {
                if limit == 1 {
                    return vec![items.swap_remove(0)];
                }

                let max_idx = items.len() - 1;
                let denom = limit - 1;
                let mut sampled = Vec::with_capacity(limit);

                for i in 0..limit {
                    let num = u128::try_from(i).unwrap_or(0) * u128::try_from(max_idx).unwrap_or(0);
                    let den = u128::try_from(denom).unwrap_or(1);
                    let idx = usize::try_from(num / den).unwrap_or(max_idx);

                    sampled.push(items[idx].clone());
                }

                sampled
            }
        }
    }

    /// Returns all generated [`fault::ScheduledFault`] entries.
    #[must_use]
    pub fn scheduled_faults(&self) -> &[fault::ScheduledFault] {
        &self.scheduled
    }

    /// Materializes one single-fault [`fault::FaultPlan`] per generated fault.
    #[must_use]
    pub fn plans(&self) -> Vec<fault::FaultPlan> {
        self.scheduled
            .iter()
            .cloned()
            .map(|scheduled| fault::FaultPlan::single(scheduled, self.policy))
            .collect()
    }

    /// Returns the number of scheduled faults in the sweep.
    #[must_use]
    pub fn len(&self) -> usize {
        self.scheduled.len()
    }

    /// Returns `true` when no valid `(site, fault_kind)` pairs were generated.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.scheduled.is_empty()
    }
}

impl IntoIterator for SweepGenerator {
    type Item = fault::ScheduledFault;
    type IntoIter = std::vec::IntoIter<fault::ScheduledFault>;

    fn into_iter(self) -> Self::IntoIter {
        self.scheduled.into_iter()
    }
}

impl<'a> IntoIterator for &'a SweepGenerator {
    type Item = &'a fault::ScheduledFault;
    type IntoIter = std::slice::Iter<'a, fault::ScheduledFault>;

    fn into_iter(self) -> Self::IntoIter {
        self.scheduled.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tx_control_filter_skips_only_tx_control_executable_queries_by_default() {
        let w1 = ids::WorkerId(1);
        let begin_site =
            fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
                .with_tx_control(fault::TxControlSite::TxControl);
        let select_site =
            fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::ExecutableQuery);
        let commit_site =
            fault::FaultSite::new(w1, ids::SiteIndex(2), fault::SiteKind::CommitBoundary)
                .with_tx_control(fault::TxControlSite::TxControl);
        let dml_site = fault::FaultSite::new(w1, ids::SiteIndex(3), fault::SiteKind::AutocommitDml)
            .with_tx_control(fault::TxControlSite::TxControl);

        let skip = SiteFilter::all();
        assert_eq!(skip.tx_control, TxControlFilter::Skip);
        assert!(!skip.matches_site(&begin_site));
        assert!(skip.matches_site(&select_site));
        assert!(skip.matches_site(&commit_site));
        assert!(skip.matches_site(&dml_site));

        let include = SiteFilter::all().include_tx_control();
        assert_eq!(include.tx_control, TxControlFilter::Include);
        assert!(include.matches_site(&begin_site));
        assert!(include.matches_site(&select_site));
        assert!(include.matches_site(&commit_site));
        assert!(include.matches_site(&dml_site));

        assert_eq!(include.skip_tx_control().tx_control, TxControlFilter::Skip);
    }

    #[test]
    fn site_filter_sql_and_fault_rule_on_sql_match_fingerprints() {
        let w1 = ids::WorkerId(1);
        let q1 = "SELECT balance FROM accounts WHERE id = $1";
        let q2 = "UPDATE accounts SET balance = balance - $1 WHERE id = $2";
        let q3 = "INSERT INTO ledger (amt) VALUES ($1)";

        let s1 = fault::FaultSite::new(w1, ids::SiteIndex(0), fault::SiteKind::ExecutableQuery)
            .with_fingerprint(Some(trace::SqlFingerprint::from_sql(q1)));
        let s2 = fault::FaultSite::new(w1, ids::SiteIndex(1), fault::SiteKind::ExecutableQuery)
            .with_fingerprint(Some(trace::SqlFingerprint::from_sql(q2)));
        let s3 = fault::FaultSite::new(w1, ids::SiteIndex(2), fault::SiteKind::ExecutableQuery)
            .with_fingerprint(Some(trace::SqlFingerprint::from_sql(q3)));

        let single = SiteFilter::all().sql(q1);
        assert!(single.matches_site(&s1));
        assert!(!single.matches_site(&s2));

        let multi = SiteFilter::all().sql_list([q1, q3]);
        assert!(multi.matches_site(&s1));
        assert!(!multi.matches_site(&s2));
        assert!(multi.matches_site(&s3));

        let combined = SiteFilter::all()
            .sql(q1)
            .fingerprints([trace::SqlFingerprint::from_sql(q2)]);
        assert!(combined.matches_site(&s1));
        assert!(combined.matches_site(&s2));
        assert!(!combined.matches_site(&s3));

        let rule = fault::FaultRule::new(fault::FaultKind::DeadlockDetected).on_sql(q2);
        assert!(!rule.matches_site(&s1));
        assert!(rule.matches_site(&s2));
        assert!(!rule.matches_site(&s3));
    }

    #[test]
    fn sampling_strategy_and_sweep_filter_serde_round_trip() {
        let json = serde_json::to_string(&SamplingStrategy::Uniform).unwrap();
        assert_eq!(json, r#""uniform""#);

        let filter = SweepFilter::new()
            .with_site(SiteFilter::all().workers([1u32, 2u32]))
            .with_limit(SweepLimit::uniform(NonZeroUsize::new(3).unwrap()));
        let encoded = serde_json::to_string(&filter).unwrap();
        let decoded: SweepFilter = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, filter);

        let legacy_site = r#"{"worker":1,"site_index":0,"kind":"executable_query"}"#;
        let site: fault::FaultSite = serde_json::from_str(legacy_site).unwrap();
        assert_eq!(site.tx_control, fault::TxControlSite::Regular);
    }
}
