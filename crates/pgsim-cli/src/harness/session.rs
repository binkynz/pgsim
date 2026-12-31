//! Interior-mutable harness session state bridging runner execution and invariant evaluation.

use std::{cell::RefCell, mem};

use pgsim::{
    core::{clock, effect, error as core_error, fault, ids, policy},
    explore, fuzz, sim, sweep,
};
use pgsim_proxy::config as proxy_config;

use super::{
    ExternalHarness, HarnessPhase, HarnessRunMeta, HarnessRunResult, HarnessRunSpec,
    LastChildSnapshot, evaluate_child_status,
};
use crate::{error, output};

/// Explicit state machine replacing parallel `last_child` and `last_failure_diag` options.
#[derive(Debug, Default)]
enum LastRunState {
    #[default]
    Idle,
    PendingEval(LastChildSnapshot),
    FailedDiag(output::HarnessDiagnosticsJson),
}

/// Shared harness execution session tracking the latest child snapshot and failure diagnostics.
pub(crate) struct HarnessSession {
    ext_harness: ExternalHarness,
    state: RefCell<LastRunState>,
}

impl HarnessSession {
    /// Creates a new execution session wrapping `ext_harness`.
    pub(crate) const fn new(ext_harness: ExternalHarness) -> Self {
        Self {
            ext_harness,
            state: RefCell::new(LastRunState::Idle),
        }
    }

    /// Allocates and returns the next monotonic zero-based run index for child metadata.
    pub(crate) fn next_run_index(&self) -> usize {
        self.ext_harness.next_run_index()
    }

    /// Returns the total number of harness runs started so far (including skipped runs).
    pub(crate) fn runs_started(&self) -> usize {
        self.ext_harness.runs_started()
    }

    /// Returns the default virtual SQL clock policy configured on the underlying harness.
    pub(crate) const fn clock(&self) -> clock::ClockPolicy {
        self.ext_harness.clock()
    }

    /// Returns a cloned copy of the default external side-effect fault plan.
    pub(crate) fn external_faults(&self) -> effect::ExternalFaultPlan {
        self.ext_harness.external_faults()
    }

    /// Runs `spec` and records child exit status and stdout/stderr tails on success.
    pub(crate) async fn run_spec<P, F>(
        &self,
        spec: HarnessRunSpec<P, F>,
    ) -> Result<sim::SimOutcome, error::CliError>
    where
        P: policy::Policy + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        let run_res = self.ext_harness.run_once(spec).await?;
        *self.state.borrow_mut() = LastRunState::PendingEval(LastChildSnapshot {
            status: run_res.status,
            stdout_tail: run_res.stdout_tail,
            stderr_tail: run_res.stderr_tail,
        });

        Ok(run_res.sim)
    }

    /// Runs `spec` and returns the full [`HarnessRunResult`] without stashing child status.
    pub(crate) async fn run_spec_raw<P, F>(
        &self,
        spec: HarnessRunSpec<P, F>,
    ) -> Result<HarnessRunResult, error::CliError>
    where
        P: policy::Policy + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        self.ext_harness.run_once(spec).await
    }

    /// Runs `spec` while preserving the owned scheduling policy `P` even on early exit.
    pub(crate) async fn run_spec_with_policy<P, F>(
        &self,
        spec: HarnessRunSpec<P, F>,
    ) -> Result<(Result<sim::SimOutcome, error::CliError>, P), error::CliError>
    where
        P: policy::Policy + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        let (run_res, recovered_policy) = self.ext_harness.run_once_with_policy(spec).await?;

        match run_res {
            Ok(res) => {
                *self.state.borrow_mut() = LastRunState::PendingEval(LastChildSnapshot {
                    status: res.status,
                    stdout_tail: res.stdout_tail,
                    stderr_tail: res.stderr_tail,
                });

                Ok((Ok(res.sim), recovered_policy))
            }
            Err(err) => {
                *self.state.borrow_mut() = LastRunState::Idle;
                Ok((Err(err), recovered_policy))
            }
        }
    }

    /// Executes one DPOR exploration plan and classifies early pruning or divergence outcomes.
    pub(crate) async fn run_dpor_plan(
        &self,
        plan: explore::RunPlan,
    ) -> Result<explore::DporRunOutcome, error::CliError> {
        let (choice_tape, dpor_policy) = plan.into_parts();
        let spec = HarnessRunSpec {
            meta: HarnessRunMeta {
                run_index: self.next_run_index(),
                phase: HarnessPhase::Explore,
                workers: None,
            },
            seed: ids::Seed(0),
            mode: policy::ExplorationMode::BoundedExhaustive,
            policy: dpor_policy,
            fault_injector: fault::NoFaults,
            choice_oracle: Some(Box::new(choice_tape)),
            lock_observation: proxy_config::LockObservationMode::WaitAndRelationLocks,
            clock: self.ext_harness.clock(),
            external_faults: self.ext_harness.external_faults(),
        };
        let (outcome, recovered_policy) = self.run_spec_with_policy(spec).await?;

        match outcome {
            Ok(sim_out) => Ok(explore::DporRunOutcome::Completed {
                outcome: Box::new(sim_out),
                policy: recovered_policy,
            }),
            Err(err) => match err.as_core_error() {
                Some(core_error::CoreError::SleepSetPruned) => {
                    Ok(explore::DporRunOutcome::SleepSetPruned {
                        policy: recovered_policy,
                    })
                }
                Some(core_error::CoreError::ScheduleDiverged { expected }) => {
                    Ok(explore::DporRunOutcome::ScheduleDiverged {
                        expected: *expected,
                    })
                }
                _ => Err(err),
            },
        }
    }

    /// Executes one coverage-guided fuzz plan and skips choice-prefix divergences.
    pub(crate) async fn run_fuzz_plan(
        &self,
        plan: fuzz::CoverageRunPlan,
    ) -> Result<fuzz::FuzzRunOutcome, error::CliError> {
        let (input, sched_policy, fault_plan, choice_tape) = plan.into_parts();
        let has_prefix = !input.choice_prefix.is_empty();
        let spec = HarnessRunSpec {
            meta: HarnessRunMeta {
                run_index: self.next_run_index(),
                phase: HarnessPhase::Fuzz,
                workers: None,
            },
            seed: input.seed,
            mode: policy::ExplorationMode::CoverageGuided,
            policy: sched_policy,
            fault_injector: fault_plan,
            choice_oracle: Some(Box::new(choice_tape)),
            lock_observation: proxy_config::LockObservationMode::WaitOnly,
            clock: self.ext_harness.clock(),
            external_faults: self.ext_harness.external_faults(),
        };

        match self.run_spec(spec).await {
            Ok(sim_out) => Ok(fuzz::FuzzRunOutcome::Completed(Box::new(sim_out))),
            Err(err)
                if has_prefix
                    && matches!(
                        err.as_core_error(),
                        Some(core_error::CoreError::ChoiceDiverged { .. })
                    ) =>
            {
                Ok(fuzz::FuzzRunOutcome::ChoiceDiverged)
            }
            Err(err) => Err(err),
        }
    }

    /// Consumes and evaluates the most recent child exit status and stream tails.
    pub(crate) fn evaluate_last_child(&self) -> sweep::InvariantStatus {
        let mut guard = self.state.borrow_mut();
        let snapshot = match mem::take(&mut *guard) {
            LastRunState::PendingEval(snapshot) => Some(snapshot),
            LastRunState::Idle | LastRunState::FailedDiag(_) => None,
        };
        let status = evaluate_child_status(snapshot.as_ref());

        if matches!(status, sweep::InvariantStatus::Violated(_))
            && let Some(snap) = snapshot.as_ref()
        {
            *guard = LastRunState::FailedDiag(snap.to_diagnostics());
        }

        status
    }

    /// Takes captured stdout/stderr tails and exit code from the last failing child evaluation.
    pub(crate) fn take_failure_diagnostics(&self) -> output::HarnessDiagnosticsJson {
        let mut guard = self.state.borrow_mut();

        match mem::take(&mut *guard) {
            LastRunState::FailedDiag(diag) => diag,
            LastRunState::Idle | LastRunState::PendingEval(_) => {
                output::HarnessDiagnosticsJson::default()
            }
        }
    }

    /// Returns [`error::CliError::Interrupted`] if a termination signal has been observed.
    pub(crate) fn check_interrupted(&self) -> Result<(), error::CliError> {
        self.ext_harness.check_interrupted()
    }

    /// Verifies no pending termination signal arrived and returns `result`.
    pub(crate) fn finish<T>(
        &self,
        result: Result<T, error::CliError>,
    ) -> Result<T, error::CliError> {
        self.ext_harness.check_interrupted()?;

        result
    }
}
