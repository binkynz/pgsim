//! Generic, domain-agnostic sans-IO delta debugging (`ddmin`).
//!
//! Implements the minimizing delta-debugging algorithm of Zeller & Hildebrandt, *Simplifying and
//! Isolating Failure-Inducing Input* (IEEE TSE 2002). The state machine terminates strictly in
//! finite evaluations even when given a flaky or non-monotonic oracle.

use std::num::NonZeroUsize;

use crate::shrink;

/// Minimum non-trivial partition count (`2`) used when splitting candidates.
const TWO: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SplitMode {
    Subsets,
    Complements,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Phase<T> {
    EmptyCheck {
        pending: bool,
    },
    Splitting {
        mode: SplitMode,
        granularity: NonZeroUsize,
        index: usize,
        pending: Option<Vec<T>>,
    },
    Finished,
}

/// Action yielded by [`Ddmin::next_step`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DdminStep<T> {
    /// Evaluate the candidate slice and feed the result to [`Ddmin::record_outcome`].
    Evaluate(Vec<T>),
    /// Delta debugging terminated with the minimized list.
    Done(Vec<T>),
}

/// Sans-IO minimizing delta debugger over arbitrary `Clone` items.
#[derive(Debug, Clone)]
pub struct Ddmin<T> {
    current: Vec<T>,
    phase: Phase<T>,
    evaluations: usize,
}

impl<T: Clone> Ddmin<T> {
    /// Creates a delta debugger initialized with `items`.
    #[must_use]
    pub fn new(items: Vec<T>) -> Self {
        let phase = if items.is_empty() {
            Phase::Finished
        } else {
            Phase::EmptyCheck { pending: false }
        };

        Self {
            current: items,
            phase,
            evaluations: 0,
        }
    }

    /// Returns the next candidate to evaluate, or the minimized result once terminated.
    ///
    /// Repeated calls before [`Self::record_outcome`] return the same pending candidate.
    #[must_use]
    pub fn next_step(&mut self) -> DdminStep<T> {
        match &mut self.phase {
            Phase::Finished => DdminStep::Done(self.current.clone()),
            Phase::EmptyCheck { pending } => {
                *pending = true;
                DdminStep::Evaluate(Vec::new())
            }
            Phase::Splitting {
                mode,
                granularity,
                index,
                pending,
            } => {
                if let Some(candidate) = pending {
                    return DdminStep::Evaluate(candidate.clone());
                }

                let candidate =
                    Self::compute_candidate(&self.current, *mode, granularity.get(), *index);
                *pending = Some(candidate.clone());

                DdminStep::Evaluate(candidate)
            }
        }
    }

    /// Records the oracle outcome for the currently pending candidate.
    ///
    /// Calls when no candidate is pending or after completion are safely ignored.
    pub fn record_outcome(&mut self, outcome: shrink::TestOutcome) {
        let next_phase = match std::mem::replace(&mut self.phase, Phase::Finished) {
            Phase::Finished => return,
            Phase::EmptyCheck { pending: false } => {
                self.phase = Phase::EmptyCheck { pending: false };
                return;
            }
            Phase::EmptyCheck { pending: true } => {
                self.evaluations = self.evaluations.saturating_add(1);
                match outcome {
                    shrink::TestOutcome::ReproducesFailure => {
                        self.current.clear();
                        Phase::Finished
                    }
                    shrink::TestOutcome::PassedOrIrrelevant => {
                        if self.current.len() <= 1 {
                            Phase::Finished
                        } else {
                            Phase::Splitting {
                                mode: SplitMode::Subsets,
                                granularity: TWO,
                                index: 0,
                                pending: None,
                            }
                        }
                    }
                }
            }
            Phase::Splitting {
                mode,
                granularity,
                index,
                pending: None,
            } => {
                self.phase = Phase::Splitting {
                    mode,
                    granularity,
                    index,
                    pending: None,
                };
                return;
            }
            Phase::Splitting {
                mode,
                granularity,
                index,
                pending: Some(candidate),
            } => {
                self.evaluations = self.evaluations.saturating_add(1);
                match outcome {
                    shrink::TestOutcome::ReproducesFailure => {
                        self.current = candidate;
                        Self::after_reproduction(self.current.len(), mode, granularity)
                    }
                    shrink::TestOutcome::PassedOrIrrelevant => {
                        Self::after_pass(self.current.len(), mode, granularity, index)
                    }
                }
            }
        };

        self.phase = next_phase;
    }

    /// Returns the number of candidate evaluations recorded so far.
    #[must_use]
    pub const fn evaluations(&self) -> usize {
        self.evaluations
    }

    /// Returns the current best (smallest reproducing) item list.
    #[must_use]
    pub fn current(&self) -> &[T] {
        &self.current
    }

    fn after_reproduction(len: usize, mode: SplitMode, granularity: NonZeroUsize) -> Phase<T> {
        if len <= 1 {
            return Phase::Finished;
        }

        let next_gran_raw = match mode {
            SplitMode::Subsets => 2.min(len),
            SplitMode::Complements => granularity.get().saturating_sub(1).max(2).min(len),
        };
        let next_gran = NonZeroUsize::new(next_gran_raw).unwrap_or(TWO);

        Phase::Splitting {
            mode: SplitMode::Subsets,
            granularity: next_gran,
            index: 0,
            pending: None,
        }
    }

    fn after_pass(
        len: usize,
        mode: SplitMode,
        granularity: NonZeroUsize,
        index: usize,
    ) -> Phase<T> {
        let next_index = index + 1;

        if next_index < granularity.get() {
            return Phase::Splitting {
                mode,
                granularity,
                index: next_index,
                pending: None,
            };
        }

        match mode {
            SplitMode::Subsets => Phase::Splitting {
                mode: SplitMode::Complements,
                granularity,
                index: 0,
                pending: None,
            },
            SplitMode::Complements => {
                if granularity.get() >= len {
                    Phase::Finished
                } else {
                    let doubled = granularity.get().saturating_mul(2).min(len);
                    let next_gran = NonZeroUsize::new(doubled).unwrap_or(granularity);

                    Phase::Splitting {
                        mode: SplitMode::Subsets,
                        granularity: next_gran,
                        index: 0,
                        pending: None,
                    }
                }
            }
        }
    }

    fn compute_candidate(
        current: &[T],
        mode: SplitMode,
        granularity: usize,
        index: usize,
    ) -> Vec<T> {
        let (start, end) = Self::chunk_bounds(current.len(), granularity, index);

        match mode {
            SplitMode::Subsets => current[start..end].to_vec(),
            SplitMode::Complements => current[..start]
                .iter()
                .chain(&current[end..])
                .cloned()
                .collect(),
        }
    }

    fn chunk_bounds(len: usize, granularity: usize, index: usize) -> (usize, usize) {
        let base = len / granularity;
        let rem = len % granularity;
        let start = index * base + index.min(rem);
        let size = base + usize::from(index < rem);

        (start, start + size)
    }
}
