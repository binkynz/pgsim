//! High-level reusable [`Scenario`] facade driving runs, rule-based faults, sweeps, exploration,
//! fuzzing, shrinking, and trace replay from one worker definition.

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use pgsim_core::{
    choice, fault, ids,
    policy::{coverage, pct, scripted},
    shrink as core_shrink, trace,
};
use pgsim_proxy::config as proxy_config;

use crate::{config, error, explore, fuzz, shrink, sim, sweep, worker};

/// Boxed future returned by a repeatable [`Scenario`] worker factory.
type WorkerFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;

/// Repeatable worker factory cloned into each fresh [`sim::SimBuilder`] run.
type SharedWorkerFactory = Arc<dyn Fn(worker::WorkerHandle) -> WorkerFuture + Send + Sync>;

/// Reusable multi-worker simulation scenario supporting one-shot runs, declarative fault rules,
/// single-fault sweeps, bounded DPOR exploration, coverage-guided fuzzing, shrinking, and replay.
#[derive(Clone)]
pub struct Scenario {
    config: config::SimConfig,
    fault_policy: fault::FaultPolicy,
    workers: Vec<(ids::WorkerId, SharedWorkerFactory)>,
}

impl fmt::Debug for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let worker_ids: Vec<ids::WorkerId> = self.workers.iter().map(|(id, _)| *id).collect();
        f.debug_struct("Scenario")
            .field("config", &self.config)
            .field("fault_policy", &self.fault_policy)
            .field("workers", &worker_ids)
            .finish()
    }
}

impl Scenario {
    /// Creates a reusable scenario targeting a parsed upstream PostgreSQL endpoint.
    #[must_use]
    pub fn new(upstream: proxy_config::UpstreamEndpoint) -> Self {
        Self {
            config: config::SimConfig::new(upstream),
            fault_policy: fault::FaultPolicy::strict(),
            workers: Vec::new(),
        }
    }

    /// Parses `upstream_url` and creates a reusable scenario.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if `upstream_url` is not a valid PostgreSQL URL.
    pub fn try_new(upstream_url: &str) -> Result<Self, error::SimError> {
        let cfg = config::SimConfig::try_new(upstream_url)?;

        Ok(Self {
            config: cfg,
            fault_policy: fault::FaultPolicy::strict(),
            workers: Vec::new(),
        })
    }

    /// Sets the deterministic seed used for scheduling and trace recording.
    #[must_use]
    pub const fn seed(mut self, seed: ids::Seed) -> Self {
        self.config.seed = seed;
        self
    }

    /// Sets SQL statements executed on the control connection before each run starts.
    #[must_use]
    pub fn reset_sql(mut self, sql: impl Into<String>) -> Self {
        self.config.reset_sql = Some(sql.into());
        self
    }

    /// Overrides the isolation level reported to fault-gating policies.
    #[must_use]
    pub const fn isolation_level(mut self, level: fault::IsolationLevel) -> Self {
        self.config.isolation_override = Some(level);
        self
    }

    /// Configures lock observation mode (`WaitOnly` or `WaitAndRelationLocks`).
    #[must_use]
    pub const fn lock_observation(mut self, mode: proxy_config::LockObservationMode) -> Self {
        self.config.proxy.lock_observation = mode;
        self
    }

    /// Sets the default [`fault::FaultPolicy`] applied by rule injection and sweeps.
    #[must_use]
    pub const fn fault_policy(mut self, policy: fault::FaultPolicy) -> Self {
        self.fault_policy = policy;
        self
    }

    /// Registers a repeatable async worker task under `id`.
    #[must_use]
    pub fn worker<Fun, Fut, Err>(mut self, id: ids::WorkerId, func: Fun) -> Self
    where
        Fun: Fn(worker::WorkerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        Err: fmt::Display + Send + 'static,
    {
        let factory: SharedWorkerFactory = Arc::new(move |handle| {
            let fut = func(handle);
            Box::pin(async move { fut.await.map_err(|err| err.to_string()) })
        });
        self.workers.push((id, factory));
        self
    }

    /// Runs the scenario once with default `Pct` scheduling and returns an error if any worker
    /// fails.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::WorkerFailed`] if a worker returns `Err`, or propagates proxy
    /// and scheduler errors.
    pub async fn run(&self) -> Result<sim::SimOutcome, error::SimError> {
        let outcome = self.run_unchecked().await?;

        Self::check_workers(outcome)
    }

    /// Runs the scenario once with default `Pct` scheduling without failing on worker errors.
    ///
    /// # Errors
    ///
    /// Propagates proxy, doctor, or scheduler errors.
    pub async fn run_unchecked(&self) -> Result<sim::SimOutcome, error::SimError> {
        self.builder(self.config.seed, self.config.proxy.lock_observation)
            .run()
            .await
    }

    /// Runs the scenario with declarative [`fault::FaultRule`]s and returns an error if any
    /// worker fails.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::WorkerFailed`] if a worker returns `Err`, or propagates proxy
    /// and scheduler errors.
    pub async fn run_with_rules(
        &self,
        rules: Vec<fault::FaultRule>,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let outcome = self.run_with_rules_unchecked(rules).await?;

        Self::check_workers(outcome)
    }

    /// Runs the scenario with declarative [`fault::FaultRule`]s without failing on worker errors.
    ///
    /// # Errors
    ///
    /// Propagates proxy, doctor, or scheduler errors.
    pub async fn run_with_rules_unchecked(
        &self,
        rules: Vec<fault::FaultRule>,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let injector = fault::RuleFaultInjector::new(rules, self.fault_policy);

        self.builder(self.config.seed, self.config.proxy.lock_observation)
            .fault_injector(injector)
            .run()
            .await
    }

    /// Creates a configurable single-fault sweep builder bound to this scenario.
    #[must_use]
    pub fn sweep(&self) -> ScenarioSweep<'_> {
        ScenarioSweep {
            scenario: self,
            fault_kinds: fault::FaultKind::ALL.to_vec(),
            fault_policy: self.fault_policy,
            filter: fault::SweepFilter::new(),
            auto_shrink: AutoShrink::Disabled,
            trace_path: None,
        }
    }

    /// Creates a bounded exhaustive exploration builder that automatically enables
    /// [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
    #[must_use]
    pub const fn explore(&self, config: explore::BoundedExhaustiveConfig) -> ScenarioExplore<'_> {
        ScenarioExplore {
            scenario: self,
            config,
        }
    }

    /// Creates a coverage-guided fuzzing builder bound to this scenario.
    #[must_use]
    pub const fn fuzz(&self, config: coverage::CoverageGuidedConfig) -> ScenarioFuzz<'_> {
        ScenarioFuzz {
            scenario: self,
            config,
        }
    }

    /// Minimizes a failing trace against `invariant` using 4-stage delta debugging.
    ///
    /// # Errors
    ///
    /// Propagates proxy, scheduler, or shrinking errors.
    pub async fn shrink<Inv, InvFut>(
        &self,
        recorded: &trace::Trace,
        invariant: Inv,
    ) -> Result<core_shrink::ShrinkReport, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        let initial = core_shrink::ShrinkCandidate::from_trace(recorded);
        let seed = recorded.seed();
        let fault_policy = self.fault_policy;

        shrink::run(initial, |candidate| {
            let invariant = &invariant;
            async move {
                if candidate.workers().is_empty() {
                    return Ok(core_shrink::TestOutcome::PassedOrIrrelevant);
                }

                let preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId> = candidate
                    .preemptions()
                    .iter()
                    .map(|pt| (pt.step, pt.next_worker))
                    .collect();
                let max_preemptions = ids::PreemptionBound(
                    u32::try_from(candidate.preemptions().len()).unwrap_or(u32::MAX),
                );
                let choice_prefix: Vec<choice::ChoiceValue> =
                    candidate.choices().iter().map(|c| c.value()).collect();
                let input = coverage::EvolutionInput::new(
                    seed,
                    max_preemptions,
                    ids::YieldBudget::DEFAULT,
                    candidate.faults().to_vec(),
                    choice_prefix,
                    preemption_overrides,
                );
                let sched_policy =
                    coverage::CoveragePolicy::new(&input, ids::EstimatedSteps::DEFAULT);
                let fault_plan = fault::FaultPlan::new(candidate.faults().to_vec(), fault_policy);
                let oracle = choice::SparseChoices::new(candidate.choices());
                let workers: Vec<ids::WorkerId> = candidate.workers().iter().copied().collect();

                let outcome = match self
                    .builder_for_workers(seed, self.config.proxy.lock_observation, Some(&workers))
                    .policy(seed, sched_policy)
                    .fault_injector(fault_plan)
                    .choice_oracle(oracle)
                    .run()
                    .await
                {
                    Ok(out) => out,
                    Err(error::SimError::Proxy(pgsim_proxy::error::ProxyError::Core(
                        pgsim_core::error::CoreError::ChoiceDiverged { .. }
                        | pgsim_core::error::CoreError::ScheduleDiverged { .. },
                    ))) => return Ok(core_shrink::TestOutcome::PassedOrIrrelevant),
                    Err(err) => return Err(err),
                };

                let status = invariant(outcome).await;
                if status.is_held() {
                    Ok(core_shrink::TestOutcome::PassedOrIrrelevant)
                } else {
                    Ok(core_shrink::TestOutcome::ReproducesFailure)
                }
            }
        })
        .await
        .map_err(|err| match err {
            error::ShrinkError::Eval(sim_err) => sim_err,
            error::ShrinkError::UnexpectedShrinkStep => error::SimError::Core(
                pgsim_core::error::CoreError::TraceCodec("unexpected shrink step".to_owned()),
            ),
        })
    }

    /// Replays a validated `.trace` v1 record using `Scripted` scheduling, `SparseChoices`, and
    /// the trace's `FaultPlan`.
    ///
    /// # Errors
    ///
    /// Propagates proxy, schedule-divergence, choice-divergence, or worker errors.
    pub async fn replay_trace(
        &self,
        recorded: &trace::Trace,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let sched = scripted::Scripted::new(recorded.to_scripted_steps());
        let oracle = choice::SparseChoices::new(&recorded.to_choice_decisions());
        let fault_plan = recorded.to_fault_plan(self.fault_policy);
        let workers = recorded.workers().to_vec();

        self.builder_for_workers(
            recorded.seed(),
            self.config.proxy.lock_observation,
            Some(&workers),
        )
        .policy(recorded.seed(), sched)
        .fault_injector(fault_plan)
        .choice_oracle(oracle)
        .run()
        .await
    }

    /// Loads a `.trace` v1 file from `path` and replays it via [`Self::replay_trace`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Io`], [`error::SimError::Core`], or replay errors.
    pub async fn replay_file(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<sim::SimOutcome, error::SimError> {
        let path = path.as_ref().to_path_buf();
        let raw = tokio::task::spawn_blocking(move || std::fs::read_to_string(path))
            .await
            .map_err(|err| error::SimError::Io(std::io::Error::other(err)))??;
        let recorded = trace::Trace::from_json(&raw)?;

        self.replay_trace(&recorded).await
    }

    fn builder(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        self.builder_for_workers(seed, lock_observation, None)
    }

    fn builder_for_workers(
        &self,
        seed: ids::Seed,
        lock_observation: proxy_config::LockObservationMode,
        only_workers: Option<&[ids::WorkerId]>,
    ) -> sim::SimBuilder<pct::Pct, fault::NoFaults> {
        let mut cfg = self.config.clone();
        cfg.seed = seed;
        cfg.proxy.lock_observation = lock_observation;

        let mut builder = sim::SimBuilder::from_config(cfg);

        for (id, factory) in &self.workers {
            if let Some(allowed) = only_workers
                && !allowed.contains(id)
            {
                continue;
            }

            let cloned = Arc::clone(factory);
            builder = builder.worker(*id, move |handle| cloned(handle));
        }

        builder
    }

    fn check_workers(outcome: sim::SimOutcome) -> Result<sim::SimOutcome, error::SimError> {
        if let Some((worker, message)) = outcome.failed_workers().next() {
            return Err(error::SimError::WorkerFailed {
                worker,
                message: message.to_owned(),
            });
        }

        Ok(outcome)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AutoShrink {
    Disabled,
    Enabled,
}

/// Outcome returned by [`ScenarioSweep::run`], pairing the sweep verdict with an optional
/// delta-debugged report when auto-shrinking is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScenarioSweepOutcome {
    /// Result of the baseline and single-fault sweep.
    pub sweep: sweep::SweepOutcome,
    /// Minimized candidate report when `auto_shrink()` ran after a failure.
    pub shrunk: Option<core_shrink::ShrinkReport>,
}

/// Builder configuring a single-fault sweep for a [`Scenario`].
pub struct ScenarioSweep<'a> {
    scenario: &'a Scenario,
    fault_kinds: Vec<fault::FaultKind>,
    fault_policy: fault::FaultPolicy,
    filter: fault::SweepFilter,
    auto_shrink: AutoShrink,
    trace_path: Option<PathBuf>,
}

impl ScenarioSweep<'_> {
    /// Restricts generated single-fault runs to `fault_kinds`.
    #[must_use]
    pub fn faults(mut self, fault_kinds: impl IntoIterator<Item = fault::FaultKind>) -> Self {
        self.fault_kinds = fault_kinds.into_iter().collect();
        self
    }

    /// Overrides the [`fault::FaultPolicy`] used for this sweep.
    #[must_use]
    pub const fn policy(mut self, fault_policy: fault::FaultPolicy) -> Self {
        self.fault_policy = fault_policy;
        self
    }

    /// Sets the [`fault::SweepFilter`] restricting candidate sites and fault budget.
    #[must_use]
    pub fn filter(mut self, filter: fault::SweepFilter) -> Self {
        self.filter = filter;
        self
    }

    /// Automatically runs [`Scenario::shrink`] if the sweep discovers a failing run.
    #[must_use]
    pub const fn auto_shrink(mut self) -> Self {
        self.auto_shrink = AutoShrink::Enabled;
        self
    }

    /// Saves the initial failing `.trace` v1 JSON file to `path` when the sweep stops on a
    /// failure (before any `auto_shrink()` pass runs).
    #[must_use]
    pub fn save_trace(mut self, path: impl Into<PathBuf>) -> Self {
        self.trace_path = Some(path.into());
        self
    }

    /// Executes the sweep against `invariant`.
    ///
    /// Worker outcomes are passed to `invariant` via [`sim::SimOutcome`] (`all_workers_ok()` /
    /// `failed_workers()`) so callers decide whether a worker error under fault injection violates
    /// the invariant.
    ///
    /// # Errors
    ///
    /// Propagates proxy, scheduler, or trace file I/O errors.
    pub async fn run<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<ScenarioSweepOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        let runner =
            sweep::SweepRunner::new(self.fault_kinds, self.fault_policy).with_filter(self.filter);
        let sweep_outcome = runner
            .run_async(
                |maybe_plan| {
                    let fault_plan = maybe_plan
                        .unwrap_or_else(|| fault::FaultPlan::new(Vec::new(), self.fault_policy));
                    let seed = self.scenario.config.seed;
                    let lock_obs = self.scenario.config.proxy.lock_observation;
                    let builder = self
                        .scenario
                        .builder(seed, lock_obs)
                        .fault_injector(fault_plan);

                    async move { builder.run().await }
                },
                |outcome| {
                    let cloned = outcome.clone();
                    let invariant = &invariant;
                    async move { invariant(cloned).await }
                },
            )
            .await?;

        let failing_trace = match &sweep_outcome {
            sweep::SweepOutcome::BaselineFailed { outcome, .. }
            | sweep::SweepOutcome::FailureFound { outcome, .. } => {
                Some(outcome.broker.trace.clone())
            }
            sweep::SweepOutcome::AllPassed { .. } => None,
        };

        if let (Some(path), Some(recorded)) = (&self.trace_path, &failing_trace) {
            let json = recorded.to_json()?;
            let dest = path.clone();

            tokio::task::spawn_blocking(move || write_trace_atomic(&dest, json.as_bytes()))
                .await
                .map_err(|err| error::SimError::Io(std::io::Error::other(err)))??;
        }

        let shrunk = match (&self.auto_shrink, &failing_trace) {
            (AutoShrink::Enabled, Some(recorded)) => {
                Some(self.scenario.shrink(recorded, &invariant).await?)
            }
            _ => None,
        };

        Ok(ScenarioSweepOutcome {
            sweep: sweep_outcome,
            shrunk,
        })
    }
}

/// Builder configuring bounded exhaustive exploration for a [`Scenario`].
///
/// Automatically enables [`proxy_config::LockObservationMode::WaitAndRelationLocks`].
pub struct ScenarioExplore<'a> {
    scenario: &'a Scenario,
    config: explore::BoundedExhaustiveConfig,
}

impl ScenarioExplore<'_> {
    /// Runs bounded choice-tree + lock-driven DPOR exploration against `invariant`.
    ///
    /// # Errors
    ///
    /// Propagates exploration, proxy, or scheduler errors.
    pub async fn run<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<explore::BoundedExhaustiveOutcome, explore::ExploreError<error::SimError>>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        let runner = explore::BoundedExhaustiveRunner::new(self.config);

        runner
            .run_async(
                |plan| {
                    let (choice_tape, dpor_policy) = plan.into_parts();
                    let builder = self
                        .scenario
                        .builder(
                            self.scenario.config.seed,
                            proxy_config::LockObservationMode::WaitAndRelationLocks,
                        )
                        .policy(self.scenario.config.seed, dpor_policy)
                        .choice_oracle(choice_tape);

                    async move { builder.run_with_policy().await.into_dpor_outcome() }
                },
                |outcome| {
                    let cloned = outcome.clone();
                    let invariant = &invariant;
                    async move { invariant(cloned).await }
                },
            )
            .await
    }
}

/// Builder configuring coverage-guided fuzzing for a [`Scenario`].
pub struct ScenarioFuzz<'a> {
    scenario: &'a Scenario,
    config: coverage::CoverageGuidedConfig,
}

impl ScenarioFuzz<'_> {
    /// Runs wire-coverage-guided evolutionary search against `invariant`.
    ///
    /// # Errors
    ///
    /// Propagates proxy or scheduler errors.
    pub async fn run<Inv, InvFut>(
        self,
        invariant: Inv,
    ) -> Result<fuzz::CoverageGuidedOutcome, error::SimError>
    where
        Inv: Fn(sim::SimOutcome) -> InvFut + Send + Sync,
        InvFut: Future<Output = sweep::InvariantStatus> + Send,
    {
        let runner = fuzz::CoverageGuidedRunner::new(self.config);

        runner
            .run_async(
                |plan| {
                    let (input, sched_policy, fault_plan, choice_tape) = plan.into_parts();
                    let builder = self
                        .scenario
                        .builder(input.seed, self.scenario.config.proxy.lock_observation)
                        .policy(input.seed, sched_policy)
                        .fault_injector(fault_plan)
                        .choice_oracle(choice_tape);

                    async move { builder.run_with_policy().await.into_fuzz_outcome() }
                },
                |outcome| {
                    let cloned = outcome.clone();
                    let invariant = &invariant;
                    async move { invariant(cloned).await }
                },
            )
            .await
    }
}

static TRACE_WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

fn write_trace_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("trace");
    let seq = TRACE_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.{}.{seq}.tmp", std::process::id()));

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)?;

    let write_res = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);

    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }

    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }

    Ok(())
}
