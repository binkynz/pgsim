//! Baseline fault-site filtering, downsampling strategies, and single-fault sweep generation.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{fault, ids, trace};

/// Strategy used to downsample candidate faults when [`SweepFilter::max_faults`] is set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SamplingStrategy {
    /// Select deterministically evenly spaced indices across the expanded fault list.
    #[default]
    UniformStride,
    /// Keep only the first `max_faults` expanded faults in observation order.
    Prefix,
}

/// Whether [`SweepFilter`] excludes or includes pure transaction-control executable queries.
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

/// Filter restricting which baseline sites and how many single-fault runs a sweep generates.
///
/// Empty filter sets match all values. When [`Self::sql_fingerprints`] is non-empty, sites
/// without a recorded fingerprint (`None`) are excluded. By default,
/// [`fault::SiteKind::ExecutableQuery`] sites tagged [`fault::TxControlSite::TxControl`] are
/// skipped; [`fault::SiteKind::CommitBoundary`] and [`fault::SiteKind::AutocommitDml`] sites are
/// never filtered by [`Self::tx_control`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SweepFilter {
    /// Restrict sweep to these workers (empty matches all workers).
    pub workers: BTreeSet<ids::WorkerId>,
    /// Restrict sweep to these wire boundary kinds (empty matches all site kinds).
    pub site_kinds: BTreeSet<fault::SiteKind>,
    /// Restrict sweep to these SQL fingerprints (empty matches all sites including `None`).
    pub sql_fingerprints: BTreeSet<trace::SqlFingerprint>,
    /// Optional maximum number of single-fault runs emitted after filtering and expansion.
    pub max_faults: Option<usize>,
    /// Downsampling strategy applied when `max_faults` is smaller than the expanded list.
    pub sampling: SamplingStrategy,
    /// Whether pure transaction-control executable queries are excluded from sweeps.
    #[serde(default)]
    pub tx_control: TxControlFilter,
}

impl SweepFilter {
    /// Creates an empty filter that matches all non-transaction-control sites with unlimited faults.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            workers: BTreeSet::new(),
            site_kinds: BTreeSet::new(),
            sql_fingerprints: BTreeSet::new(),
            max_faults: None,
            sampling: SamplingStrategy::UniformStride,
            tx_control: TxControlFilter::Skip,
        }
    }

    /// Restricts generated faults to the given workers.
    #[must_use]
    pub fn with_workers(mut self, workers: impl IntoIterator<Item = ids::WorkerId>) -> Self {
        self.workers = workers.into_iter().collect();
        self
    }

    /// Restricts generated faults to the given wire boundary kinds.
    #[must_use]
    pub fn with_site_kinds(
        mut self,
        site_kinds: impl IntoIterator<Item = fault::SiteKind>,
    ) -> Self {
        self.site_kinds = site_kinds.into_iter().collect();
        self
    }

    /// Restricts generated faults to sites carrying one of the given SQL fingerprints.
    #[must_use]
    pub fn with_sql_fingerprints(
        mut self,
        sql_fingerprints: impl IntoIterator<Item = trace::SqlFingerprint>,
    ) -> Self {
        self.sql_fingerprints = sql_fingerprints.into_iter().collect();
        self
    }

    /// Adds the redacted fingerprint of `sql` to [`Self::sql_fingerprints`].
    #[must_use]
    pub fn with_sql(mut self, sql: &str) -> Self {
        self.sql_fingerprints
            .insert(trace::SqlFingerprint::from_sql(sql));
        self
    }

    /// Adds redacted fingerprints for all SQL strings in `queries` to [`Self::sql_fingerprints`].
    #[must_use]
    pub fn with_sql_list<'a>(mut self, queries: impl IntoIterator<Item = &'a str>) -> Self {
        for sql in queries {
            self.sql_fingerprints
                .insert(trace::SqlFingerprint::from_sql(sql));
        }
        self
    }

    /// Excludes pure transaction-control executable queries from sweeps (default).
    #[must_use]
    pub const fn skip_tx_control(mut self) -> Self {
        self.tx_control = TxControlFilter::Skip;
        self
    }

    /// Includes pure transaction-control executable queries in sweeps.
    #[must_use]
    pub const fn include_tx_control(mut self) -> Self {
        self.tx_control = TxControlFilter::Include;
        self
    }

    /// Caps the number of generated single-fault runs after filtering and expansion.
    #[must_use]
    pub const fn with_max_faults(mut self, max_faults: Option<usize>) -> Self {
        self.max_faults = max_faults;
        self
    }

    /// Selects the downsampling strategy used when `max_faults` trims the expanded fault list.
    #[must_use]
    pub const fn with_sampling(mut self, sampling: SamplingStrategy) -> Self {
        self.sampling = sampling;
        self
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
        fault_kinds: &[fault::FaultKind],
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
        fault_kinds: &[fault::FaultKind],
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

            for &kind in fault_kinds {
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

        if let Some(limit) = filter.max_faults
            && limit < scheduled.len()
        {
            scheduled = Self::downsample(scheduled, limit, filter.sampling);
        }

        Self { scheduled, policy }
    }

    fn downsample(
        mut items: Vec<fault::ScheduledFault>,
        limit: usize,
        strategy: SamplingStrategy,
    ) -> Vec<fault::ScheduledFault> {
        match strategy {
            SamplingStrategy::Prefix => {
                items.truncate(limit);
                items
            }
            SamplingStrategy::UniformStride => {
                if limit == 0 {
                    return Vec::new();
                }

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

        let skip = SweepFilter::new();
        assert_eq!(skip.tx_control, TxControlFilter::Skip);
        assert!(!skip.matches_site(&begin_site));
        assert!(skip.matches_site(&select_site));
        assert!(skip.matches_site(&commit_site));
        assert!(skip.matches_site(&dml_site));

        let include = SweepFilter::new().include_tx_control();
        assert_eq!(include.tx_control, TxControlFilter::Include);
        assert!(include.matches_site(&begin_site));
        assert!(include.matches_site(&select_site));
        assert!(include.matches_site(&commit_site));
        assert!(include.matches_site(&dml_site));

        assert_eq!(include.skip_tx_control().tx_control, TxControlFilter::Skip);
    }

    #[test]
    fn sweep_filter_with_sql_and_fault_rule_on_sql_match_fingerprints() {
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

        let single = SweepFilter::new().with_sql(q1);
        assert!(single.matches_site(&s1));
        assert!(!single.matches_site(&s2));

        let multi = SweepFilter::new().with_sql_list([q1, q3]);
        assert!(multi.matches_site(&s1));
        assert!(!multi.matches_site(&s2));
        assert!(multi.matches_site(&s3));

        let rule = fault::FaultRule::new(fault::FaultKind::DeadlockDetected).on_sql(q2);
        assert!(!rule.matches_site(&s1));
        assert!(rule.matches_site(&s2));
        assert!(!rule.matches_site(&s3));
    }

    #[test]
    fn fault_site_and_sweep_filter_tx_control_serde_defaults() {
        let legacy_site = r#"{"worker":1,"index":0,"kind":"executable_query"}"#;
        let site: fault::FaultSite = serde_json::from_str(legacy_site).unwrap();
        assert_eq!(site.tx_control, fault::TxControlSite::Regular);

        let legacy_filter = r#"{"workers":[],"site_kinds":[],"sql_fingerprints":[],"max_faults":null,"sampling":"uniform_stride"}"#;
        let filter: SweepFilter = serde_json::from_str(legacy_filter).unwrap();
        assert_eq!(filter.tx_control, TxControlFilter::Skip);
    }
}
