//! Deterministic trace-suite replay builder for [`super::Scenario`].

use std::{
    future::{Future, IntoFuture},
    path::PathBuf,
    pin::Pin,
};

use pgsim_proxy::config as proxy_config;

use crate::{check, error, scenario::replay, sim, suite, sweep};

/// Controls whether trace-suite replay executes every trace or stops at the first failure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SuiteStopPolicy {
    /// Replay every trace in deterministic filename order and collect all failures.
    #[default]
    RunAll,
    /// Stop after the first failing trace and return the collected outcome immediately.
    FailFast,
}

enum SuiteSource<'a> {
    Loaded(&'a suite::TraceSuite),
    Dir(PathBuf),
}

/// Zero-cost invariant evaluation strategy skipping `upstream` cloning and `CheckContext`
/// construction when no invariant closure is attached.
trait SuiteInvariant: Sync {
    fn evaluate(
        &self,
        outcome: sim::SimOutcome,
    ) -> impl Future<Output = Result<Option<suite::TraceFailureKind>, error::SimError>> + Send;
}

struct NoInvariant;

impl SuiteInvariant for NoInvariant {
    async fn evaluate(
        &self,
        _outcome: sim::SimOutcome,
    ) -> Result<Option<suite::TraceFailureKind>, error::SimError> {
        Ok(None)
    }
}

struct ClosureInvariant<Inv> {
    check_fn: Inv,
    upstream: proxy_config::UpstreamEndpoint,
}

impl<Inv, InvFut> SuiteInvariant for ClosureInvariant<Inv>
where
    Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
    InvFut: Future<Output = check::CheckResult> + Send,
{
    async fn evaluate(
        &self,
        outcome: sim::SimOutcome,
    ) -> Result<Option<suite::TraceFailureKind>, error::SimError> {
        let ctx = check::CheckContext::new(outcome, self.upstream.clone());
        let status = check::IntoInvariant::into_invariant((self.check_fn)(ctx).await)?;

        Ok(match status {
            sweep::InvariantStatus::Held => None,
            sweep::InvariantStatus::Violated(reason) => {
                Some(suite::TraceFailureKind::InvariantViolated { reason })
            }
        })
    }
}

/// Configurable trace-suite replay builder returned by [`super::Scenario::replay_suite`] and
/// [`super::Scenario::replay_dir`].
///
/// When created from a directory path via [`super::Scenario::replay_dir`], the directory is
/// loaded and validated via [`suite::TraceSuite::load_dir`] up front before connecting to
/// PostgreSQL or executing `setup_sql`.
///
/// Unlike [`replay::ScenarioReplay`] (which fails fast on unknown recorded workers before running
/// `setup_sql`), trace-suite replay intentionally records incompatible traces per entry as
/// [`suite::TraceFailureKind::UnknownWorker`] so [`SuiteStopPolicy::RunAll`] reports every
/// incompatible trace in the suite and [`SuiteStopPolicy::FailFast`] stops at the first one.
pub struct ScenarioReplaySuite<'a> {
    scenario: &'a super::Scenario<super::Ready>,
    source: SuiteSource<'a>,
    divergence: replay::ReplayDivergence,
    worker_errors: check::WorkerErrors,
    stop_policy: SuiteStopPolicy,
}

impl<'a> ScenarioReplaySuite<'a> {
    pub(super) const fn from_suite(
        scenario: &'a super::Scenario<super::Ready>,
        loaded: &'a suite::TraceSuite,
    ) -> Self {
        Self {
            scenario,
            source: SuiteSource::Loaded(loaded),
            divergence: replay::ReplayDivergence::Strict,
            worker_errors: check::WorkerErrors::Fail,
            stop_policy: SuiteStopPolicy::RunAll,
        }
    }

    pub(super) const fn from_dir(
        scenario: &'a super::Scenario<super::Ready>,
        dir: PathBuf,
    ) -> Self {
        Self {
            scenario,
            source: SuiteSource::Dir(dir),
            divergence: replay::ReplayDivergence::Strict,
            worker_errors: check::WorkerErrors::Fail,
            stop_policy: SuiteStopPolicy::RunAll,
        }
    }

    /// Selects strict fail-fast replay or deterministic PCT fallback on schedule divergence.
    #[must_use]
    pub const fn divergence(mut self, divergence: replay::ReplayDivergence) -> Self {
        self.divergence = divergence;
        self
    }

    /// Configures how worker errors are handled (defaults to [`check::WorkerErrors::Fail`]).
    #[must_use]
    pub const fn worker_errors(mut self, handling: check::WorkerErrors) -> Self {
        self.worker_errors = handling;
        self
    }

    /// Allows worker errors to reach [`Self::check`] or pass without marking a trace failed.
    #[must_use]
    pub const fn allow_worker_errors(mut self) -> Self {
        self.worker_errors = check::WorkerErrors::Allow;
        self
    }

    /// Configures whether replay continues through all traces or stops after the first failure.
    #[must_use]
    pub const fn stop_policy(mut self, policy: SuiteStopPolicy) -> Self {
        self.stop_policy = policy;
        self
    }

    /// Replays the suite and evaluates `invariant` after each trace completes.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError`] if loading the trace directory fails, one-time `setup_sql`
    /// fails, or `invariant` returns [`check::CheckError::Sim`]. Per-trace replay, worker,
    /// divergence, and invariant failures are recorded in [`suite::SuiteOutcome::Failed`].
    pub async fn check<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<suite::SuiteOutcome, error::SimError>
    where
        Inv: Fn(check::CheckContext) -> InvFut + Send + Sync,
        InvFut: Future<Output = check::CheckResult> + Send,
    {
        let upstream = self.scenario.config.proxy.upstream.clone();
        let evaluator = ClosureInvariant {
            check_fn: invariant,
            upstream,
        };

        self.execute_with(evaluator).await
    }

    async fn execute_with<E: SuiteInvariant>(
        self,
        invariant: E,
    ) -> Result<suite::SuiteOutcome, error::SimError> {
        let owned_suite;
        let loaded = match self.source {
            SuiteSource::Loaded(s) => s,
            SuiteSource::Dir(ref dir) => {
                owned_suite = suite::TraceSuite::load_dir(dir)?;
                &owned_suite
            }
        };

        self.scenario.run_setup_sql_once().await?;

        let mut current = loaded.entries().first();
        let mut rest = loaded.entries().rest().iter();
        let mut traces_replayed = crate::nz!(1);
        let mut failures: Option<suite::NonEmpty<suite::TraceFailure>> = None;

        loop {
            if let Some(kind) = self.run_single_entry(current, &invariant).await? {
                let failure = suite::TraceFailure::from_entry(current, kind);

                match &mut failures {
                    Some(list) => list.push(failure),
                    None => failures = Some(suite::NonEmpty::singleton(failure)),
                }

                if self.stop_policy == SuiteStopPolicy::FailFast {
                    break;
                }
            }

            let Some(next) = rest.next() else {
                break;
            };

            current = next;
            traces_replayed = traces_replayed.saturating_add(1);
        }

        Ok(match failures {
            None => suite::SuiteOutcome::AllPassed { traces_replayed },
            Some(failures) => suite::SuiteOutcome::Failed {
                traces_replayed,
                failures,
            },
        })
    }

    async fn run_single_entry<E: SuiteInvariant>(
        &self,
        entry: &suite::TraceSuiteEntry,
        invariant: &E,
    ) -> Result<Option<suite::TraceFailureKind>, error::SimError> {
        match replay::execute_without_setup(
            self.scenario,
            entry.trace(),
            self.divergence,
            self.worker_errors,
        )
        .await
        {
            Err(err) => Ok(Some(classify_sim_error(&err))),
            Ok(outcome) => invariant.evaluate(outcome).await,
        }
    }
}

impl<'a> IntoFuture for ScenarioReplaySuite<'a> {
    type Output = Result<suite::SuiteOutcome, error::SimError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.execute_with(NoInvariant))
    }
}

/// Maps a per-trace [`error::SimError`] into a structured [`suite::TraceFailureKind`].
fn classify_sim_error(err: &error::SimError) -> suite::TraceFailureKind {
    if let Some(expected) = err.schedule_diverged_expected() {
        return suite::TraceFailureKind::ScheduleDiverged { expected };
    }

    if let Some(index) = err.choice_diverged_index() {
        return suite::TraceFailureKind::ChoiceDiverged { index };
    }

    if let Some(worker) = err.unknown_worker_id() {
        return suite::TraceFailureKind::UnknownWorker { worker };
    }

    match err {
        error::SimError::WorkerFailed { worker, message } => {
            suite::TraceFailureKind::WorkerFailed {
                worker: *worker,
                message: message.clone(),
            }
        }
        error::SimError::WorkerPanicked { worker, detail } => {
            suite::TraceFailureKind::WorkerPanicked {
                worker: *worker,
                detail: detail.clone(),
            }
        }
        other => suite::TraceFailureKind::Runtime {
            kind: runtime_failure_kind(other),
            message: other.to_string(),
        },
    }
}

const fn runtime_failure_kind(err: &error::SimError) -> suite::RuntimeFailureKind {
    match err {
        error::SimError::Proxy(_) => suite::RuntimeFailureKind::Proxy,
        error::SimError::Core(_) => suite::RuntimeFailureKind::Core,
        #[cfg(feature = "tokio-postgres")]
        error::SimError::Postgres(_) => suite::RuntimeFailureKind::Postgres,
        error::SimError::Io(_) => suite::RuntimeFailureKind::Io,
        error::SimError::Check(_) => suite::RuntimeFailureKind::Check,
        error::SimError::NoWorkersRegistered => suite::RuntimeFailureKind::NoWorkersRegistered,
        error::SimError::DuplicateWorker(_) => suite::RuntimeFailureKind::DuplicateWorker,
        error::SimError::TraceLoadFailed(_) => suite::RuntimeFailureKind::TraceLoad,
        _ => suite::RuntimeFailureKind::Other,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs, process,
        sync::atomic::{AtomicU64, Ordering},
    };

    use pgsim_core::{choice, error as core_error, ids, policy, trace};

    use super::*;
    use crate::trace_io;

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn ready_scenario() -> super::super::Scenario<super::super::Ready> {
        super::super::Scenario::connect("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
            .worker_at(1u32, |_| async { Ok(()) })
            .unwrap()
    }

    #[test]
    fn classify_sim_error_preserves_divergence_worker_and_runtime_kinds() {
        let div = error::SimError::ScheduleDiverged {
            expected: Some(ids::WorkerId(2)),
        };
        assert_eq!(
            classify_sim_error(&div),
            suite::TraceFailureKind::ScheduleDiverged {
                expected: Some(ids::WorkerId(2))
            }
        );

        let wrapped_div = error::SimError::Proxy(pgsim_proxy::error::ProxyError::Core(
            core_error::CoreError::ScheduleDiverged { expected: None },
        ));
        assert_eq!(
            classify_sim_error(&wrapped_div),
            suite::TraceFailureKind::ScheduleDiverged { expected: None }
        );

        let choice_div = error::SimError::Proxy(pgsim_proxy::error::ProxyError::Core(
            core_error::CoreError::ChoiceDiverged {
                index: choice::ChoiceIndex(3),
            },
        ));
        assert_eq!(
            classify_sim_error(&choice_div),
            suite::TraceFailureKind::ChoiceDiverged {
                index: choice::ChoiceIndex(3),
            }
        );

        let unknown = error::SimError::Core(core_error::CoreError::UnknownWorker(ids::WorkerId(7)));
        assert_eq!(
            classify_sim_error(&unknown),
            suite::TraceFailureKind::UnknownWorker {
                worker: ids::WorkerId(7),
            }
        );

        let panicked = error::SimError::WorkerPanicked {
            worker: ids::WorkerId(4),
            detail: "panicked".to_owned(),
        };
        assert_eq!(
            classify_sim_error(&panicked),
            suite::TraceFailureKind::WorkerPanicked {
                worker: ids::WorkerId(4),
                detail: "panicked".to_owned(),
            }
        );

        let wf = error::SimError::WorkerFailed {
            worker: ids::WorkerId(1),
            message: "boom".to_owned(),
        };
        assert_eq!(
            classify_sim_error(&wf),
            suite::TraceFailureKind::WorkerFailed {
                worker: ids::WorkerId(1),
                message: "boom".to_owned(),
            }
        );

        let rt = error::SimError::NoWorkersRegistered;
        assert!(matches!(
            classify_sim_error(&rt),
            suite::TraceFailureKind::Runtime {
                kind: suite::RuntimeFailureKind::NoWorkersRegistered,
                message,
            } if message.contains("no workers")
        ));
    }

    #[tokio::test]
    async fn replay_dir_rejects_empty_dir_before_connecting_to_postgres() {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("pgsim_replay_suite_empty_{}_{seq}", process::id()));
        fs::create_dir_all(&dir).unwrap();

        let err = ready_scenario().replay_dir(&dir).await.unwrap_err();
        let _ = fs::remove_dir_all(&dir);

        assert!(matches!(
            err,
            error::SimError::TraceLoadFailed(error::TraceSuiteLoadError::EmptyDir { .. })
        ));
    }

    #[tokio::test]
    async fn replay_suite_records_unknown_worker_failures_and_respects_stop_policy() {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "pgsim_replay_suite_unknown_{}_{seq}",
            process::id()
        ));
        fs::create_dir_all(&dir).unwrap();

        let bad_a = trace::Trace::new(
            ids::Seed(1),
            policy::ExplorationMode::Scripted,
            vec![ids::WorkerId(9)],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let bad_b = trace::Trace::new(
            ids::Seed(2),
            policy::ExplorationMode::Scripted,
            vec![ids::WorkerId(10)],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        trace_io::save_trace(dir.join("a.trace"), &bad_a).unwrap();
        trace_io::save_trace(dir.join("b.trace"), &bad_b).unwrap();

        let suite = suite::TraceSuite::load_dir(&dir).unwrap();
        let scenario = ready_scenario();

        let all = scenario
            .replay_suite(&suite)
            .stop_policy(SuiteStopPolicy::RunAll)
            .await
            .unwrap();
        match all {
            suite::SuiteOutcome::Failed {
                traces_replayed,
                failures,
            } => {
                assert_eq!(traces_replayed.get(), 2);
                assert_eq!(failures.len().get(), 2);
                assert_eq!(failures.first().name(), "a.trace");
                assert_eq!(
                    failures.first().kind(),
                    &suite::TraceFailureKind::UnknownWorker {
                        worker: ids::WorkerId(9),
                    }
                );
                assert_eq!(failures.get(1).unwrap().name(), "b.trace");
                assert_eq!(
                    failures.get(1).unwrap().kind(),
                    &suite::TraceFailureKind::UnknownWorker {
                        worker: ids::WorkerId(10),
                    }
                );
            }
            other => panic!("expected Failed, got {other:?}"),
        }

        let fast = scenario
            .replay_suite(&suite)
            .stop_policy(SuiteStopPolicy::FailFast)
            .await
            .unwrap();
        match fast {
            suite::SuiteOutcome::Failed {
                traces_replayed,
                failures,
            } => {
                assert_eq!(traces_replayed.get(), 1);
                assert_eq!(failures.len().get(), 1);
                assert_eq!(failures.first().name(), "a.trace");
            }
            other => panic!("expected Failed, got {other:?}"),
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
