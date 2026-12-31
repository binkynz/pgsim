//! Cross-service external side-effect fault classes, scheduled fault specs, and evaluation plans.
//!
//! Kept strictly distinct from PostgreSQL wire faults ([`crate::fault::FaultKind`]) so database
//! boundary injection and external service boundary injection remain typed and independent.

use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{error, ids, trace};

/// Fault classes injectable at cross-service external side-effect boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExternalFault {
    /// External call timed out before returning a response.
    Timeout,
    /// External service was unreachable or returned a transient unavailability error.
    Unavailable,
    /// External call may or may not have executed its side effect before the response was lost.
    AmbiguousOutcome,
}

impl ExternalFault {
    /// All built-in external side-effect fault classes.
    pub const ALL: [Self; 3] = [Self::Timeout, Self::Unavailable, Self::AmbiguousOutcome];

    /// Returns the canonical `snake_case` identifier for this external fault class.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Unavailable => "unavailable",
            Self::AmbiguousOutcome => "ambiguous_outcome",
        }
    }
}

impl fmt::Display for ExternalFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ExternalFault {
    type Err = error::CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "timeout" => Ok(Self::Timeout),
            "unavailable" => Ok(Self::Unavailable),
            "ambiguous_outcome" => Ok(Self::AmbiguousOutcome),
            _ => Err(error::CoreError::InvalidExternalFault { raw: s.to_owned() }),
        }
    }
}

/// Decision returned by the broker when a worker completes a scheduled external step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExternalStepOutcome {
    /// Caller may perform the real or stubbed external side effect normally.
    Proceed,
    /// Caller must simulate the specified external fault at this boundary.
    InjectFault {
        /// Fault class injected for this external step.
        fault: ExternalFault,
    },
}

impl ExternalStepOutcome {
    /// Returns the injected [`ExternalFault`], or `None` when [`Self::Proceed`].
    #[must_use]
    pub const fn fault(self) -> Option<ExternalFault> {
        match self {
            Self::Proceed => None,
            Self::InjectFault { fault } => Some(fault),
        }
    }
}

/// A fault scheduled for an external side-effect boundary on a worker's monotonic external-step
/// occurrence index.
///
/// Matches exact `label: Some(l)` entries ahead of `label: None` wildcards.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ScheduledExternalFault {
    /// Target worker identifier.
    pub worker: ids::WorkerId,
    /// Zero-based per-worker external-step occurrence index.
    pub occurrence: ids::SiteIndex,
    /// Optional exact effect label; `None` matches any effect label at `occurrence`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<trace::EffectLabel>,
    /// External fault class to inject when matched.
    pub fault: ExternalFault,
}

impl fmt::Display for ScheduledExternalFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.label {
            Some(label) => write!(
                f,
                "{}:{label}:{}:{}",
                self.worker, self.occurrence, self.fault
            ),
            None => write!(f, "{}:{}:{}", self.worker, self.occurrence, self.fault),
        }
    }
}

impl FromStr for ScheduledExternalFault {
    type Err = error::CoreError;

    /// Parses `<worker>:<occurrence>:<fault>` or `<worker>:<label>:<occurrence>:<fault>`.
    ///
    /// Because `worker`, `occurrence`, and `fault` never contain `:`, splitting off the first
    /// segment (`worker`), the last segment (`fault`), and the trailing segment before `fault`
    /// (`occurrence`) preserves `:` inside `label` losslessly without escaping.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((worker_raw, rest)) = s.split_once(':') else {
            return Err(error::CoreError::InvalidExternalFaultSpec {
                raw: s.to_owned(),
                reason: "expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>",
            });
        };

        let Some((before_fault, fault_raw)) = rest.rsplit_once(':') else {
            return Err(error::CoreError::InvalidExternalFaultSpec {
                raw: s.to_owned(),
                reason: "expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>",
            });
        };

        let (label, occurrence_raw) = match before_fault.rsplit_once(':') {
            Some((label_raw, occ_raw)) => (Some(trace::EffectLabel::new(label_raw)?), occ_raw),
            None => (None, before_fault),
        };

        let worker =
            ids::parse_worker_id(worker_raw, ids::WorkerPrefix::Optional).map_err(|err| {
                error::CoreError::InvalidExternalFaultSpec {
                    raw: s.to_owned(),
                    reason: match err {
                        ids::ParseWorkerIdError::MissingPrefix => "worker prefix must be `w`",
                        ids::ParseWorkerIdError::InvalidDigits => {
                            "worker id must be an unsigned integer or `w<id>`"
                        }
                        ids::ParseWorkerIdError::Overflow => "worker id overflows u32",
                    },
                }
            })?;
        let occurrence = ids::parse_u32_digits(occurrence_raw)
            .map(ids::SiteIndex)
            .map_err(|err| error::CoreError::InvalidExternalFaultSpec {
                raw: s.to_owned(),
                reason: match err {
                    ids::ParseU32Error::InvalidDigits => {
                        "occurrence index must be an unsigned integer"
                    }
                    ids::ParseU32Error::Overflow => "occurrence index overflows u32",
                },
            })?;
        let fault = ExternalFault::from_str(fault_raw)?;

        Ok(Self {
            worker,
            occurrence,
            label,
            fault,
        })
    }
}

/// Deterministic plan evaluating scheduled external side-effect faults per worker.
///
/// Tracks a monotonic per-worker external-step occurrence counter starting at `0` using ordered
/// `BTreeMap` storage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExternalFaultPlan {
    scheduled: Vec<ScheduledExternalFault>,
    counters: ids::SiteCounter,
}

impl ExternalFaultPlan {
    /// Constructs a plan from the given scheduled external faults with zeroed counters.
    #[must_use]
    pub const fn new(scheduled: Vec<ScheduledExternalFault>) -> Self {
        Self {
            scheduled,
            counters: ids::SiteCounter::new(),
        }
    }

    /// Returns an empty plan that lets every external step proceed without fault injection.
    #[must_use]
    pub const fn empty() -> Self {
        Self::new(Vec::new())
    }

    /// Appends a scheduled external fault entry to this plan.
    pub fn push(&mut self, fault: ScheduledExternalFault) {
        self.scheduled.push(fault);
    }

    /// Returns all scheduled external faults in insertion order.
    #[must_use]
    pub fn scheduled(&self) -> &[ScheduledExternalFault] {
        &self.scheduled
    }

    /// Returns `true` when no external faults are scheduled.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.scheduled.is_empty()
    }

    /// Appends all scheduled external faults from `other` into `self`.
    pub fn merge(&mut self, other: &Self) {
        self.scheduled.extend(other.scheduled.iter().cloned());
    }

    /// Evaluates the next external step for `(worker, label)` and advances the worker's
    /// monotonic external-step occurrence counter.
    ///
    /// Exact `label: Some(l)` matches take precedence over `label: None` wildcards at the same
    /// occurrence index.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if the worker's occurrence counter overflows
    /// `u32::MAX`.
    pub fn evaluate(
        &mut self,
        worker: ids::WorkerId,
        label: &trace::EffectLabel,
    ) -> Result<ExternalStepOutcome, error::CoreError> {
        let current = self.counters.allocate(worker)?;

        let exact = self.scheduled.iter().find(|entry| {
            entry.worker == worker
                && entry.occurrence == current
                && entry.label.as_ref() == Some(label)
        });

        let matched = exact.or_else(|| {
            self.scheduled.iter().find(|entry| {
                entry.worker == worker && entry.occurrence == current && entry.label.is_none()
            })
        });

        Ok(match matched {
            Some(entry) => ExternalStepOutcome::InjectFault { fault: entry.fault },
            None => ExternalStepOutcome::Proceed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_fault_round_trips_all_variants() {
        for fault in ExternalFault::ALL {
            let encoded = fault.to_string();
            assert_eq!(ExternalFault::from_str(&encoded).unwrap(), fault);
            let json = serde_json::to_string(&fault).unwrap();
            assert_eq!(serde_json::from_str::<ExternalFault>(&json).unwrap(), fault);
        }

        assert!(matches!(
            ExternalFault::from_str("bogus"),
            Err(error::CoreError::InvalidExternalFault { .. })
        ));
    }

    #[test]
    fn scheduled_external_fault_parses_wildcard_and_labeled_specs() {
        let wildcard = ScheduledExternalFault::from_str("1:0:timeout").unwrap();
        assert_eq!(wildcard.worker, ids::WorkerId(1));
        assert_eq!(wildcard.occurrence, ids::SiteIndex(0));
        assert!(wildcard.label.is_none());
        assert_eq!(wildcard.fault, ExternalFault::Timeout);
        assert_eq!(wildcard.to_string(), "w1:0:timeout");

        let labeled =
            ScheduledExternalFault::from_str("w2:charge_stripe.v1-prod:3:ambiguous_outcome")
                .unwrap();
        assert_eq!(labeled.worker, ids::WorkerId(2));
        assert_eq!(labeled.occurrence, ids::SiteIndex(3));
        assert_eq!(
            labeled.label.as_ref().map(trace::EffectLabel::as_str),
            Some("charge_stripe.v1-prod")
        );
        assert_eq!(labeled.fault, ExternalFault::AmbiguousOutcome);
        assert_eq!(
            labeled.to_string(),
            "w2:charge_stripe.v1-prod:3:ambiguous_outcome"
        );

        for raw_label in [
            "stripe:charge",
            "grpc:payment.Charge",
            "a:b:c",
            ":",
            "w1:0:timeout",
        ] {
            let colon_spec = ScheduledExternalFault {
                worker: ids::WorkerId(2),
                occurrence: ids::SiteIndex(4),
                label: Some(trace::EffectLabel::new(raw_label).unwrap()),
                fault: ExternalFault::Timeout,
            };
            let formatted = colon_spec.to_string();
            let reparsed = ScheduledExternalFault::from_str(&formatted).unwrap();
            assert_eq!(reparsed, colon_spec, "round-trip failed for {formatted:?}");
        }

        for bad in [
            "w1",
            "w1:0",
            "w1:a:0:timeout:extra",
            "W1:0:timeout",
            "+1:0:timeout",
            "w1:+0:timeout",
        ] {
            assert!(
                matches!(
                    ScheduledExternalFault::from_str(bad),
                    Err(error::CoreError::InvalidExternalFaultSpec { .. })
                ),
                "expected InvalidExternalFaultSpec for {bad:?}"
            );
        }

        assert!(matches!(
            ScheduledExternalFault::from_str("w1::0:timeout"),
            Err(error::CoreError::InvalidEffectLabel { .. })
        ));

        assert!(matches!(
            ScheduledExternalFault::from_str("w1:a:b:bad:timeout"),
            Err(error::CoreError::InvalidExternalFaultSpec { .. })
        ));
        assert!(matches!(
            ScheduledExternalFault::from_str("w1:0:unknown"),
            Err(error::CoreError::InvalidExternalFault { .. })
        ));
        assert!(matches!(
            ScheduledExternalFault::from_str("w1:bad\nlabel:0:timeout"),
            Err(error::CoreError::InvalidEffectLabel { .. })
        ));
    }

    #[test]
    fn plan_prefers_exact_label_over_wildcard_and_counts_per_worker() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let charge = trace::EffectLabel::new("charge_stripe").unwrap();
        let email = trace::EffectLabel::new("send_email").unwrap();

        let mut plan = ExternalFaultPlan::new(vec![
            ScheduledExternalFault {
                worker: w1,
                occurrence: ids::SiteIndex(0),
                label: None,
                fault: ExternalFault::Timeout,
            },
            ScheduledExternalFault {
                worker: w1,
                occurrence: ids::SiteIndex(0),
                label: Some(charge.clone()),
                fault: ExternalFault::AmbiguousOutcome,
            },
            ScheduledExternalFault {
                worker: w2,
                occurrence: ids::SiteIndex(0),
                label: Some(email.clone()),
                fault: ExternalFault::Unavailable,
            },
        ]);

        assert_eq!(
            plan.evaluate(w1, &charge).unwrap(),
            ExternalStepOutcome::InjectFault {
                fault: ExternalFault::AmbiguousOutcome
            }
        );
        assert_eq!(
            plan.evaluate(w1, &email).unwrap(),
            ExternalStepOutcome::Proceed
        );
        assert_eq!(
            plan.evaluate(w2, &email).unwrap(),
            ExternalStepOutcome::InjectFault {
                fault: ExternalFault::Unavailable
            }
        );
    }

    #[test]
    fn plan_falls_back_to_wildcard_and_supports_merge() {
        let w1 = ids::WorkerId(1);
        let label = trace::EffectLabel::new("notify").unwrap();
        let mut plan = ExternalFaultPlan::empty();
        assert!(plan.is_empty());

        let other = ExternalFaultPlan::new(vec![
            ScheduledExternalFault::from_str("w1:1:unavailable").unwrap(),
        ]);
        plan.merge(&other);
        assert!(!plan.is_empty());
        assert_eq!(plan.scheduled().len(), 1);

        assert_eq!(
            plan.evaluate(w1, &label).unwrap(),
            ExternalStepOutcome::Proceed
        );
        assert_eq!(
            plan.evaluate(w1, &label).unwrap(),
            ExternalStepOutcome::InjectFault {
                fault: ExternalFault::Unavailable
            }
        );
    }
}
