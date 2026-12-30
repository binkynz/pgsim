//! Happens-before and race-analysis helpers for lock-driven DPOR.
//!
//! Computes only sound happens-before edges from program order and observed dependence conflicts
//! (Flanagan & Godefroid, POPL 2005). Enablement diffs from `enabled` sets are intentionally
//! excluded because multiple workers may disjunctively enable the same target.

use crate::policy::dpor;

/// Transitive happens-before matrix over a single DPOR execution trace.
#[derive(Debug, Clone)]
pub(super) struct HappensBefore {
    matrix: Vec<Vec<bool>>,
}

impl HappensBefore {
    /// Builds the transitive closure of program-order and access-conflict edges over `steps`.
    pub(super) fn new(steps: &[dpor::DporStepRecord]) -> Self {
        let len = steps.len();
        let mut matrix = vec![vec![false; len]; len];

        for i in 0..len {
            for j in (i + 1)..len {
                let same_worker = steps[i].worker == steps[j].worker;
                let conflicting = steps[i].access.conflicts_with(&steps[j].access);

                if same_worker || conflicting {
                    matrix[i][j] = true;
                }
            }
        }

        for k in 0..len {
            let (before, from_k) = matrix.split_at_mut(k);
            let row_k = &from_k[0];

            for row_i in before {
                if !row_i[k] {
                    continue;
                }

                for (cell, &reachable) in row_i[(k + 1)..].iter_mut().zip(&row_k[(k + 1)..]) {
                    *cell |= reachable;
                }
            }
        }

        Self { matrix }
    }

    /// Returns `true` iff step `i` strictly happens before step `j` in this trace.
    pub(super) fn is_ordered(&self, i: usize, j: usize) -> bool {
        self.matrix[i][j]
    }

    /// Returns all earlier racing steps `i < j` (nearest first) with no mediating happens-before
    /// step `k` satisfying `i -> k -> j` (Flanagan & Godefroid, POPL 2005, Definition 2).
    pub(super) fn racing_ancestors(&self, steps: &[dpor::DporStepRecord], j: usize) -> Vec<usize> {
        let p_j = steps[j].worker;
        let mut races = Vec::new();

        for i in (0..j).rev() {
            if steps[i].worker == p_j {
                continue;
            }

            if !steps[i].access.conflicts_with(&steps[j].access) {
                continue;
            }

            let mediated = ((i + 1)..j).any(|k| self.is_ordered(i, k) && self.is_ordered(k, j));

            if !mediated {
                races.push(i);
            }
        }

        races
    }
}
