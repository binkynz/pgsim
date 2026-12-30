//! Scripted schedule replay policy with a pluggable divergence fallback.

use crate::{coordinator, error, ids, policy};

/// Fallback policy that fails loudly whenever a scripted step cannot execute.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StrictDivergence;

impl policy::Policy for StrictDivergence {
    fn exploration_mode(&self) -> policy::ExplorationMode {
        policy::ExplorationMode::Scripted
    }

    fn on_worker_registered(&mut self, _worker: ids::WorkerId) {}

    fn pick(
        &mut self,
        _step: ids::StepIndex,
        _runnable: &coordinator::NonEmptyWorkers,
        _last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        Err(error::CoreError::ScheduleDiverged { expected: None })
    }

    fn expected_step(&self) -> policy::ExpectedStep {
        policy::ExpectedStep::Strict { next: None }
    }
}

/// Replays an explicit sequence of workers, delegating to fallback `F` on exhaustion or mismatch.
///
/// When the next scripted worker is not currently runnable, the cursor pauses on that entry and
/// delegates to `F` without advancing, allowing the scripted step to resume if the worker later
/// becomes runnable. If that worker has permanently finished (`Done`), subsequent picks continue
/// delegating to `F`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scripted<F = StrictDivergence> {
    steps: Vec<ids::WorkerId>,
    cursor: usize,
    fallback: F,
}

impl Scripted<StrictDivergence> {
    /// Creates a strict scripted policy that returns [`error::CoreError::ScheduleDiverged`] on
    /// mismatch or exhaustion.
    #[must_use]
    pub const fn new(steps: Vec<ids::WorkerId>) -> Self {
        Self::with_fallback(steps, StrictDivergence)
    }
}

impl<F> Scripted<F> {
    /// Creates a scripted policy that delegates to `fallback` when a scripted worker is not
    /// runnable or the script is exhausted.
    #[must_use]
    pub const fn with_fallback(steps: Vec<ids::WorkerId>, fallback: F) -> Self {
        Self {
            steps,
            cursor: 0,
            fallback,
        }
    }

    /// Returns the number of scripted steps already consumed.
    #[must_use]
    pub const fn cursor(&self) -> usize {
        self.cursor
    }

    /// Returns the remaining unconsumed scripted steps.
    #[must_use]
    pub fn remaining(&self) -> &[ids::WorkerId] {
        &self.steps[self.cursor..]
    }

    /// Returns a shared reference to the fallback policy.
    #[must_use]
    pub const fn fallback(&self) -> &F {
        &self.fallback
    }

    /// Returns a mutable reference to the fallback policy.
    #[must_use]
    pub const fn fallback_mut(&mut self) -> &mut F {
        &mut self.fallback
    }
}

impl<F> policy::Policy for Scripted<F>
where
    F: policy::Policy,
{
    fn exploration_mode(&self) -> policy::ExplorationMode {
        policy::ExplorationMode::Scripted
    }

    fn on_worker_registered(&mut self, worker: ids::WorkerId) {
        self.fallback.on_worker_registered(worker);
    }

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, error::CoreError> {
        let expected = self.steps.get(self.cursor).copied();

        if let Some(worker) = expected
            && runnable.contains(worker)
        {
            self.cursor += 1;
            return Ok(worker);
        }

        self.fallback
            .pick(step, runnable, last_worker)
            .map_err(|err| match err {
                error::CoreError::ScheduleDiverged { expected: None } => {
                    error::CoreError::ScheduleDiverged { expected }
                }
                other => other,
            })
    }

    fn on_step_completed(&mut self, step: ids::StepIndex, worker: ids::WorkerId) {
        self.fallback.on_step_completed(step, worker);
    }

    fn expected_step(&self) -> policy::ExpectedStep {
        match self.fallback.expected_step() {
            policy::ExpectedStep::Any => policy::ExpectedStep::Any,
            policy::ExpectedStep::Strict { next } => policy::ExpectedStep::Strict {
                next: self.steps.get(self.cursor).copied().or(next),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::{Policy as _, round_robin};

    #[test]
    fn expected_step_applies_only_when_strict() {
        let w1 = ids::WorkerId(1);
        let w2 = ids::WorkerId(2);
        let runnable = coordinator::NonEmptyWorkers::new([w1, w2]).unwrap();

        let mut strict = Scripted::new(vec![w2, w1]);
        assert_eq!(
            strict.expected_step(),
            policy::ExpectedStep::Strict { next: Some(w2) }
        );
        assert_eq!(strict.pick(ids::StepIndex(0), &runnable, None).unwrap(), w2);
        assert_eq!(
            strict.expected_step(),
            policy::ExpectedStep::Strict { next: Some(w1) }
        );
        assert_eq!(
            strict.pick(ids::StepIndex(1), &runnable, Some(w2)).unwrap(),
            w1
        );
        assert_eq!(
            strict.expected_step(),
            policy::ExpectedStep::Strict { next: None }
        );

        let fallback = Scripted::with_fallback(vec![w2, w1], round_robin::RoundRobin::new());
        assert_eq!(fallback.expected_step(), policy::ExpectedStep::Any);

        let nested = Scripted::with_fallback(vec![w2], Scripted::new(vec![w1]));
        assert_eq!(
            nested.expected_step(),
            policy::ExpectedStep::Strict { next: Some(w2) }
        );
    }
}
