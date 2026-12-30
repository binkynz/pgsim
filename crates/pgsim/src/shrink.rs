//! Asynchronous driver for [`pgsim_core::shrink::ScenarioShrinker`] (`ddmin`).

use std::future::Future;

use pgsim_core::shrink;

use crate::error;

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
        );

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
