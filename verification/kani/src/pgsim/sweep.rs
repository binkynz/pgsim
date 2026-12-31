//! Bounded verification harnesses for [`pgsim_core::fault::SweepGenerator`].

use std::num::NonZeroUsize;

use pgsim_core::{fault, ids};

fn site_kind_from_idx(idx: u8) -> fault::SiteKind {
    match idx % 3 {
        0 => fault::SiteKind::ExecutableQuery,
        1 => fault::SiteKind::CommitBoundary,
        _ => fault::SiteKind::AutocommitDml,
    }
}

fn isolation_from_idx(idx: u8) -> fault::IsolationLevel {
    match idx % 3 {
        0 => fault::IsolationLevel::ReadCommitted,
        1 => fault::IsolationLevel::RepeatableRead,
        _ => fault::IsolationLevel::Serializable,
    }
}

struct SweepCase {
    site_count: usize,
    kind_bits: [u8; 4],
    tx_flags: [bool; 4],
    iso_overrides: [u8; 4],
    default_iso_idx: u8,
    max_runs_raw: usize,
    use_prefix: bool,
    tx_skip: bool,
}

fn check_sweep_invariants(case: SweepCase) {
    let SweepCase {
        site_count,
        kind_bits,
        tx_flags,
        iso_overrides,
        default_iso_idx,
        max_runs_raw,
        use_prefix,
        tx_skip,
    } = case;
    let w1 = ids::WorkerId(1);
    let mut sites = Vec::with_capacity(site_count);

    for i in 0..site_count {
        let tx = if tx_flags[i] {
            fault::TxControlSite::TxControl
        } else {
            fault::TxControlSite::Regular
        };
        let iso = match iso_overrides[i] % 4 {
            0 => None,
            n => Some(isolation_from_idx(n - 1)),
        };
        let site = fault::FaultSite::new(
            w1,
            ids::SiteIndex(i as u32),
            site_kind_from_idx(kind_bits[i]),
        )
        .with_tx_control(tx)
        .with_isolation(iso);

        sites.push(site);
    }

    let default_iso = isolation_from_idx(default_iso_idx);
    let policy = fault::FaultPolicy::strict();
    let fault_kinds = fault::FaultKind::AmbiguousCommit | fault::FaultKind::SerializationFailure;
    let site_filter = if tx_skip {
        fault::SiteFilter::all().skip_tx_control()
    } else {
        fault::SiteFilter::all().include_tx_control()
    };

    let exhaustive_filter = fault::SweepFilter::new()
        .with_site(site_filter.clone())
        .with_limit(fault::SweepLimit::Exhaustive);
    let expanded = fault::SweepGenerator::from_baseline_filtered(
        &sites,
        fault_kinds,
        policy,
        default_iso,
        &exhaustive_filter,
    );

    // Every emitted fault satisfies SiteKind::allows, policy::permits with site.isolation override,
    // and TxControlFilter::Skip semantics.
    for scheduled in expanded.scheduled_faults() {
        let site = &sites[scheduled.site_index.get() as usize];
        let eff_iso = site.isolation.unwrap_or(default_iso);

        assert!(site.kind.allows(scheduled.kind));
        assert_eq!(
            policy.permits(scheduled.kind, eff_iso),
            fault::FaultPermission::Allowed
        );
        if tx_skip {
            assert!(
                !(site.kind == fault::SiteKind::ExecutableQuery
                    && site.tx_control == fault::TxControlSite::TxControl)
            );
        }
    }

    let Some(max_runs) = NonZeroUsize::new(max_runs_raw) else {
        return;
    };
    let limit = if use_prefix {
        fault::SweepLimit::prefix(max_runs)
    } else {
        fault::SweepLimit::uniform(max_runs)
    };
    let sampled_filter = fault::SweepFilter::new()
        .with_site(site_filter)
        .with_limit(limit);
    let sampled = fault::SweepGenerator::from_baseline_filtered(
        &sites,
        fault_kinds,
        policy,
        default_iso,
        &sampled_filter,
    );

    let expected_len = expanded.len().min(max_runs.get());
    assert_eq!(sampled.len(), expected_len);

    if use_prefix {
        assert_eq!(
            sampled.scheduled_faults(),
            &expanded.scheduled_faults()[..expected_len]
        );
    } else if expected_len >= 1 {
        let exp = expanded.scheduled_faults();
        let got = sampled.scheduled_faults();

        assert_eq!(got[0], exp[0]);

        if expected_len >= 2 && expanded.len() > max_runs.get() {
            assert_eq!(got[expected_len - 1], exp[expanded.len() - 1]);

            let mut prev_pos: Option<usize> = None;
            for item in got {
                let pos = exp.iter().position(|e| e == item);
                assert!(pos.is_some());
                if let (Some(prev), Some(curr)) = (prev_pos, pos) {
                    assert!(prev < curr);
                }
                prev_pos = pos;
            }
        }
    }
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(10)]
fn verify_sweep_generator_filter_and_downsample() {
    let site_count: usize = kani::any();
    let max_runs_raw: usize = kani::any();
    kani::assume(site_count <= 4);
    kani::assume((1..=6).contains(&max_runs_raw));

    let kind_bits: [u8; 4] = [kani::any(), kani::any(), kani::any(), kani::any()];
    let tx_flags: [bool; 4] = [kani::any(), kani::any(), kani::any(), kani::any()];
    let iso_overrides: [u8; 4] = [kani::any(), kani::any(), kani::any(), kani::any()];
    let default_iso_idx: u8 = kani::any();
    let use_prefix: bool = kani::any();
    let tx_skip: bool = kani::any();

    for i in 0..4 {
        kani::assume(kind_bits[i] < 3);
        kani::assume(iso_overrides[i] < 4);
    }
    kani::assume(default_iso_idx < 3);

    check_sweep_invariants(SweepCase {
        site_count,
        kind_bits,
        tx_flags,
        iso_overrides,
        default_iso_idx,
        max_runs_raw,
        use_prefix,
        tx_skip,
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_generator_smoke() {
        for site_count in 0..=4 {
            for max_runs in 1..=6 {
                for use_prefix in [false, true] {
                    for tx_skip in [false, true] {
                        check_sweep_invariants(SweepCase {
                            site_count,
                            kind_bits: [0, 1, 2, 0],
                            tx_flags: [true, false, true, false],
                            iso_overrides: [0, 1, 2, 3],
                            default_iso_idx: 0,
                            max_runs_raw: max_runs,
                            use_prefix,
                            tx_skip,
                        });
                    }
                }
            }
        }
    }
}
