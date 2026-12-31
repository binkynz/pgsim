//! Asynchronous driver for [`pgsim_core::shrink::ScenarioShrinker`] (`ddmin`) and unified
//! [`ShrinkOutcome`].

use std::future::Future;

use pgsim_core::{shrink, trace};

use crate::error;

/// Whether the initial failing candidate reproduced before delta debugging ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ReproductionStatus {
    /// The initial candidate reproduced the target failure and delta debugging completed.
    Reproduced,
    /// The initial candidate passed, diverged, or failed for an unrelated reason; delta debugging
    /// was skipped after the initial verification evaluation.
    NotReproduced,
}

impl ReproductionStatus {
    /// Returns `true` when the initial candidate reproduced the failure.
    #[must_use]
    pub const fn is_reproduced(self) -> bool {
        matches!(self, Self::Reproduced)
    }
}

/// Result returned by [`crate::scenario::Scenario::shrink`] and `auto_shrink()`, pairing the
/// reproduction verdict, delta-debugging report, and optional trace of the smallest reproducing
/// candidate so [`Self::NotReproduced`] cannot carry a reproducing trace.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShrinkOutcome {
    /// The initial candidate reproduced the target failure and delta debugging completed.
    Reproduced {
        /// Four-stage delta-debugging minimization report.
        report: shrink::ShrinkReport,
        /// Validated redacted trace captured for the smallest candidate that reproduced failure
        /// during shrinking, if at least one candidate reproduced failure.
        trace: Option<trace::Trace>,
    },
    /// The initial candidate passed, diverged, or failed for an unrelated reason; delta debugging
    /// was skipped after the initial verification evaluation.
    NotReproduced {
        /// Unminimized delta-debugging report capturing the initial evaluation count.
        report: shrink::ShrinkReport,
    },
}

impl ShrinkOutcome {
    /// Creates a [`ShrinkOutcome::Reproduced`] from a minimization report and optional trace.
    #[must_use]
    pub const fn reproduced_outcome(
        report: shrink::ShrinkReport,
        trace: Option<trace::Trace>,
    ) -> Self {
        Self::Reproduced { report, trace }
    }

    /// Creates a [`ShrinkOutcome::NotReproduced`] from an unminimized report.
    #[must_use]
    pub const fn not_reproduced(report: shrink::ShrinkReport) -> Self {
        Self::NotReproduced { report }
    }

    /// Returns the underlying delta-debugging report.
    #[must_use]
    pub const fn report(&self) -> &shrink::ShrinkReport {
        match self {
            Self::Reproduced { report, .. } | Self::NotReproduced { report } => report,
        }
    }

    /// Returns whether the initial candidate reproduced the target failure.
    #[must_use]
    pub const fn reproduction(&self) -> ReproductionStatus {
        match self {
            Self::Reproduced { .. } => ReproductionStatus::Reproduced,
            Self::NotReproduced { .. } => ReproductionStatus::NotReproduced,
        }
    }

    /// Returns `true` when the initial candidate reproduced the target failure.
    #[must_use]
    pub const fn reproduced(&self) -> bool {
        matches!(self, Self::Reproduced { .. })
    }

    /// Returns the size of the initial candidate before shrinking.
    #[must_use]
    pub const fn initial_size(&self) -> usize {
        self.report().initial_size
    }

    /// Returns the size of the minimized candidate after shrinking.
    #[must_use]
    pub const fn final_size(&self) -> usize {
        self.report().final_size
    }

    /// Returns the total number of oracle evaluations executed during shrinking.
    #[must_use]
    pub const fn evaluations(&self) -> usize {
        self.report().evaluations
    }

    /// Returns the minimized causally valid candidate.
    #[must_use]
    pub const fn minimal(&self) -> &shrink::ShrinkCandidate {
        &self.report().minimal
    }

    /// Returns the trace captured for the smallest reproducing candidate, if available.
    #[must_use]
    pub const fn trace(&self) -> Option<&trace::Trace> {
        match self {
            Self::Reproduced { trace, .. } => trace.as_ref(),
            Self::NotReproduced { .. } => None,
        }
    }

    /// Returns the minimized trace only when shrinking reproduced the failure and strictly reduced
    /// candidate size.
    #[must_use]
    pub const fn minimized_trace(&self) -> Option<&trace::Trace> {
        match self {
            Self::Reproduced { report, trace } if report.final_size < report.initial_size => {
                trace.as_ref()
            }
            Self::Reproduced { .. } | Self::NotReproduced { .. } => None,
        }
    }
}

/// Minimizes `initial` across faults, preemptions, choices, and workers using an async oracle
/// parameterized over caller error type `E`.
///
/// # Errors
///
/// Returns [`error::ShrinkError::Eval`] if `eval` fails, or
/// [`error::ShrinkError::UnexpectedShrinkStep`] if the shrinker emits an unrecognized step.
pub async fn run<EvalFn, EvalFut, E>(
    initial: shrink::ShrinkCandidate,
    mut eval: EvalFn,
) -> Result<shrink::ShrinkReport, error::ShrinkError<E>>
where
    EvalFn: FnMut(shrink::ShrinkCandidate) -> EvalFut,
    EvalFut: Future<Output = Result<shrink::TestOutcome, E>>,
{
    let mut shrinker = shrink::ScenarioShrinker::new(initial);

    loop {
        match shrinker.next_step() {
            shrink::ShrinkStep::Evaluate(candidate) => {
                let outcome = eval(candidate).await?;

                shrinker.record_outcome(outcome);
            }
            shrink::ShrinkStep::Done(report) => return Ok(report),
            _ => return Err(error::ShrinkError::UnexpectedShrinkStep),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use pgsim_core::{fault, ids};

    use super::*;

    #[tokio::test]
    async fn shrink_minimizes_candidate_with_custom_error_type() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let w3 = ids::WorkerId(3);
        let target = fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(1),
            kind: fault::FaultKind::AmbiguousCommit,
        };
        let noise_a = fault::ScheduledFault {
            worker: w2,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::Disconnect,
        };
        let noise_b = fault::ScheduledFault {
            worker: w3,
            site_index: ids::SiteIndex(0),
            kind: fault::FaultKind::Disconnect,
        };

        let initial = shrink::ShrinkCandidate::new(
            BTreeSet::from([w1, w2, w3]),
            vec![noise_a, target.clone(), noise_b],
            vec![
                shrink::PreemptionPoint {
                    step: ids::StepIndex(0),
                    next_worker: w2,
                },
                shrink::PreemptionPoint {
                    step: ids::StepIndex(1),
                    next_worker: w3,
                },
            ],
        )
        .unwrap();

        let report = run(initial, |candidate| {
            let target = target.clone();
            async move {
                let reproduces =
                    candidate.workers().contains(&w1) && candidate.faults().contains(&target);

                Ok::<_, &'static str>(if reproduces {
                    shrink::TestOutcome::ReproducesFailure
                } else {
                    shrink::TestOutcome::PassedOrIrrelevant
                })
            }
        })
        .await
        .unwrap();

        assert!(report.final_size < report.initial_size);
        assert_eq!(report.minimal.workers(), &BTreeSet::from([w1]));
        assert_eq!(report.minimal.faults(), &[target]);
        assert!(report.minimal.preemptions().is_empty());
    }
}
