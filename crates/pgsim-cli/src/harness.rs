//! Shared external command harness launching a fresh `ProxyRuntime` per execution.

use std::{
    net::SocketAddr,
    process::{ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pgsim::{
    core::{choice, clock, effect, fault, ids, policy},
    sim, sweep,
};
use pgsim_proxy::{config as proxy_config, error as proxy_error, runtime, tls};
use tokio::{process::Command, time};

use crate::{error, output, server};

mod child;
mod session;
mod signal;

pub(crate) use self::{session::HarnessSession, signal::TerminationMonitor};

/// Grace period given to a child process to exit cleanly after RPC `Shutdown` or proxy exit.
const CHILD_EXIT_GRACE: Duration = Duration::from_secs(2);

/// Proof-carrying non-empty external harness command parsed at the CLI boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HarnessCommand {
    program: String,
    args: Vec<String>,
}

impl HarnessCommand {
    /// Returns the executable name or path.
    pub(crate) fn program(&self) -> &str {
        &self.program
    }

    /// Returns the arguments passed to [`Self::program`].
    pub(crate) fn args(&self) -> &[String] {
        &self.args
    }
}

impl TryFrom<Vec<String>> for HarnessCommand {
    type Error = error::CliError;

    fn try_from(command: Vec<String>) -> Result<Self, Self::Error> {
        let mut iter = command.into_iter();
        let program = iter.next().ok_or(error::CliError::EmptyCommand)?;

        if program.is_empty() {
            return Err(error::CliError::EmptyCommand);
        }

        Ok(Self {
            program,
            args: iter.collect(),
        })
    }
}

/// Execution phase label exposed to the external harness child process via `PGSIM_PHASE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HarnessPhase {
    Baseline,
    Fault,
    Shrink,
    Explore,
    Fuzz,
    Replay,
}

impl HarnessPhase {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Fault => "fault",
            Self::Shrink => "shrink",
            Self::Explore => "explore",
            Self::Fuzz => "fuzz",
            Self::Replay => "replay",
        }
    }
}

/// Snapshot of the last completed external harness child process.
#[derive(Debug, Clone)]
pub(crate) struct LastChildSnapshot {
    /// Exit status reported by the child process.
    pub(crate) status: ExitStatus,
    /// Bounded UTF-8 tail captured from the child process's stdout.
    pub(crate) stdout_tail: String,
    /// Bounded UTF-8 tail captured from the child process's stderr.
    pub(crate) stderr_tail: String,
}

impl LastChildSnapshot {
    /// Converts this snapshot into [`output::HarnessDiagnosticsJson`] for failure reports,
    /// redacting embedded PostgreSQL credentials from captured output tails.
    pub(crate) fn to_diagnostics(&self) -> output::HarnessDiagnosticsJson {
        let redact_opt =
            |tail: &str| (!tail.is_empty()).then(|| proxy_config::redact_text_credentials(tail));

        output::HarnessDiagnosticsJson {
            harness_stdout_tail: redact_opt(&self.stdout_tail),
            harness_stderr_tail: redact_opt(&self.stderr_tail),
            harness_exit_code: self.status.code(),
        }
    }
}

/// Per-run metadata injected into the external harness child environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HarnessRunMeta {
    /// Zero-based execution index within a `sweep`, `shrink`, `explore`, `fuzz`, or `replay`
    /// session.
    pub(crate) run_index: usize,
    /// Execution phase exposed as `PGSIM_PHASE`.
    pub(crate) phase: HarnessPhase,
    /// Optional active worker IDs exposed as comma-separated raw numbers in `PGSIM_WORKERS`.
    pub(crate) workers: Option<Vec<ids::WorkerId>>,
}

/// Policy, fault injector, choice oracle, and metadata for one harness execution.
pub(crate) struct HarnessRunSpec<P, F> {
    /// Environment metadata passed to the spawned child process.
    pub(crate) meta: HarnessRunMeta,
    /// Deterministic seed recorded in the run trace.
    pub(crate) seed: ids::Seed,
    /// Exploration mode recorded in the run trace.
    pub(crate) mode: policy::ExplorationMode,
    /// Scheduling policy driving broker step selection.
    pub(crate) policy: P,
    /// Fault injector evaluated at observed wire sites.
    pub(crate) fault_injector: F,
    /// Optional deterministic choice oracle overriding seeded draws.
    pub(crate) choice_oracle: Option<Box<dyn choice::ChoiceOracle + Send>>,
    /// Lock observation mode controlling whether `pg_locks` relation locks are queried.
    pub(crate) lock_observation: proxy_config::LockObservationMode,
    /// Virtual SQL clock policy applied to this run.
    pub(crate) clock: clock::ClockPolicy,
    /// Scheduled external side-effect fault plan applied to this run.
    pub(crate) external_faults: effect::ExternalFaultPlan,
}

/// Races `fut` against [`TerminationMonitor::wait`], returning [`error::CliError::Interrupted`]
/// when a termination signal arrives first.
pub(crate) async fn race_termination<F, T>(
    termination: &TerminationMonitor,
    fut: F,
) -> Result<T, error::CliError>
where
    F: std::future::Future<Output = Result<T, error::CliError>>,
{
    tokio::select! {
        biased;
        (sig, _count) = termination.wait() => {
            Err(error::CliError::Interrupted { signal: sig })
        }
        res = fut => res,
    }
}

/// Evaluates an external harness child snapshot into a [`sweep::InvariantStatus`].
pub(crate) fn evaluate_child_status(child: Option<&LastChildSnapshot>) -> sweep::InvariantStatus {
    let Some(snapshot) = child else {
        return sweep::InvariantStatus::Violated("missing external harness status".to_owned());
    };

    if snapshot.status.success() {
        return sweep::InvariantStatus::Held;
    }

    let redacted = proxy_config::redact_text_credentials(snapshot.stderr_tail.trim());
    let sanitized = redacted.replace(['\r', '\n'], " ");
    let reason = if sanitized.is_empty() {
        format!("exit status {}", snapshot.status)
    } else {
        format!("exit status {}: {sanitized}", snapshot.status)
    };

    sweep::InvariantStatus::Violated(reason)
}

/// Completed outcome from running an external command against one `ProxyRuntime`.
#[derive(Debug)]
pub(crate) struct HarnessRunResult {
    /// Exit status reported by the external harness child process.
    pub(crate) status: ExitStatus,
    /// Bounded UTF-8 tail captured from the child process's stdout.
    pub(crate) stdout_tail: String,
    /// Bounded UTF-8 tail captured from the child process's stderr.
    pub(crate) stderr_tail: String,
    /// Broker, preflight doctor, and effective isolation results for the run.
    pub(crate) sim: sim::SimOutcome,
}

struct BoundEndpoints<'a> {
    proxy_addr: SocketAddr,
    rpc_addr: SocketAddr,
    proxy_url: &'a str,
}

enum WaitOutcome {
    ChildExited {
        status: ExitStatus,
        stdout_tail: String,
        stderr_tail: String,
    },
    ProxyStopped {
        status: Option<ExitStatus>,
        stdout_tail: String,
        stderr_tail: String,
    },
    Interrupted(error::TerminationSignal),
}

enum GraceOutcome {
    Exited(ExitStatus),
    TimedOut,
    Interrupted(error::TerminationSignal),
}

/// Runs a user-supplied command against a freshly bound `ProxyRuntime` per invocation.
#[derive(Debug, Clone)]
pub(crate) struct ExternalHarness {
    command: HarnessCommand,
    upstream: proxy_config::UpstreamEndpoint,
    reset_sql: Option<String>,
    attribution: proxy_config::AttributionMode,
    clock: clock::ClockPolicy,
    tls: tls::TlsPolicy,
    external_faults: effect::ExternalFaultPlan,
    next_run_index: Arc<AtomicUsize>,
    termination: Arc<TerminationMonitor>,
}

impl ExternalHarness {
    /// Creates a harness from a pre-validated [`HarnessCommand`] and parsed `upstream` endpoint.
    pub(crate) fn new(command: HarnessCommand, upstream: proxy_config::UpstreamEndpoint) -> Self {
        Self {
            command,
            upstream,
            reset_sql: None,
            attribution: proxy_config::AttributionMode::Explicit,
            clock: clock::ClockPolicy::WallClock,
            tls: tls::TlsPolicy::default(),
            external_faults: effect::ExternalFaultPlan::empty(),
            next_run_index: Arc::new(AtomicUsize::new(0)),
            termination: Arc::new(TerminationMonitor::spawn()),
        }
    }

    /// Sets optional SQL executed on the control connection before each child is spawned.
    pub(crate) fn with_reset_sql(mut self, reset_sql: Option<String>) -> Self {
        self.reset_sql = reset_sql;
        self
    }

    /// Sets the connection-to-worker attribution mode passed to each fresh proxy instance.
    pub(crate) const fn with_attribution(mut self, mode: proxy_config::AttributionMode) -> Self {
        self.attribution = mode;
        self
    }

    /// Sets the default virtual SQL clock policy passed to each fresh proxy instance.
    pub(crate) const fn with_clock(mut self, policy: clock::ClockPolicy) -> Self {
        self.clock = policy;
        self
    }

    /// Sets the upstream and client TLS policy passed to each fresh proxy instance.
    pub(crate) fn with_tls(mut self, policy: tls::TlsPolicy) -> Self {
        self.tls = policy;
        self
    }

    /// Sets the default scheduled external side-effect fault plan passed to each fresh proxy
    /// instance.
    pub(crate) fn with_external_faults(mut self, plan: effect::ExternalFaultPlan) -> Self {
        self.external_faults = plan;
        self
    }

    /// Returns the default virtual SQL clock policy configured for this harness.
    pub(crate) const fn clock(&self) -> clock::ClockPolicy {
        self.clock
    }

    /// Returns a cloned copy of the default external side-effect fault plan.
    pub(crate) fn external_faults(&self) -> effect::ExternalFaultPlan {
        self.external_faults.clone()
    }

    /// Returns and advances the monotonic zero-based run index for this harness instance.
    pub(crate) fn next_run_index(&self) -> usize {
        self.next_run_index.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the total number of run indices issued so far (including skipped runs).
    pub(crate) fn runs_started(&self) -> usize {
        self.next_run_index.load(Ordering::Relaxed)
    }

    /// Returns [`error::CliError::Interrupted`] if a termination signal has been observed.
    pub(crate) fn check_interrupted(&self) -> Result<(), error::CliError> {
        if let signal::TerminationState::Signalled { signal, .. } = self.termination.state() {
            return Err(error::CliError::Interrupted { signal });
        }

        Ok(())
    }

    /// Executes optional one-time setup SQL on the upstream control connection, aborting on
    /// termination signals.
    pub(crate) async fn run_setup_sql(
        &self,
        setup_sql: Option<&str>,
    ) -> Result<(), error::CliError> {
        let Some(sql) = setup_sql else {
            return Ok(());
        };

        self.check_interrupted()?;

        race_termination(
            &self.termination,
            server::run_setup_sql(&self.upstream, &self.tls.upstream, Some(sql)),
        )
        .await
    }

    /// Starts a fresh `ProxyRuntime`, executes the child, shuts down the runtime, and returns the
    /// combined result.
    pub(crate) async fn run_once<P, F>(
        &self,
        spec: HarnessRunSpec<P, F>,
    ) -> Result<HarnessRunResult, error::CliError>
    where
        P: policy::Policy + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        self.run_once_with_policy(spec).await?.0
    }

    /// Starts a fresh `ProxyRuntime`, executes the child, shuts down with policy recovery, and
    /// returns `(result, policy)` so callers like `explore` never need interior mutability.
    pub(crate) async fn run_once_with_policy<P, F>(
        &self,
        spec: HarnessRunSpec<P, F>,
    ) -> Result<(Result<HarnessRunResult, error::CliError>, P), error::CliError>
    where
        P: policy::Policy + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        self.check_interrupted()?;

        let meta = spec.meta;
        let loopback_zero = SocketAddr::from(([127, 0, 0, 1], 0));
        let start_spec = server::RuntimeStartSpec {
            listen: loopback_zero,
            rpc_listen: loopback_zero,
            upstream: self.upstream.clone(),
            seed: spec.seed,
            mode: spec.mode,
            reset_sql: self.reset_sql.clone(),
            lock_observation: spec.lock_observation,
            attribution: self.attribution,
            clock: spec.clock,
            tls: self.tls.clone(),
            external_faults: spec.external_faults,
        };
        let (mut running, rpc_addr) = self
            .start_runtime_or_interrupt(
                &start_spec,
                spec.policy,
                spec.fault_injector,
                spec.choice_oracle,
            )
            .await?;

        if let Err(err) = self.check_interrupted() {
            running.abort_and_join().await;
            return Err(err);
        }

        let proxy_addr = running.proxy_addr();
        let doctor = running.doctor().clone();
        let effective_isolation = doctor.detected_isolation;
        let proxy_url = self.upstream.rewrite_endpoint(proxy_addr).to_string();
        let endpoints = BoundEndpoints {
            proxy_addr,
            rpc_addr,
            proxy_url: &proxy_url,
        };

        let mut guard = match self.spawn_child(endpoints, &meta) {
            Ok(guard) => guard,
            Err(err) => {
                running.abort_and_join().await;
                return Err(err);
            }
        };
        let stdout_task = guard.take_stdout().map(child::TailReader::spawn);
        let stderr_task = guard.take_stderr().map(child::TailReader::spawn);
        let wait_outcome = match self
            .await_child_or_abort(&mut guard, &mut running, stdout_task, stderr_task)
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                guard.kill_and_wait().await;
                running.abort_and_join().await;
                return Err(err);
            }
        };

        let (status, stdout_tail, stderr_tail) = match wait_outcome {
            WaitOutcome::ChildExited {
                status,
                stdout_tail,
                stderr_tail,
            } => (Some(status), stdout_tail, stderr_tail),
            WaitOutcome::ProxyStopped {
                status,
                stdout_tail,
                stderr_tail,
            } => (status, stdout_tail, stderr_tail),
            WaitOutcome::Interrupted(sig) => {
                running.abort_and_join().await;
                return Err(error::CliError::Interrupted { signal: sig });
            }
        };

        let signals_seen = self.termination.signal_count();
        let run_out = match running
            .shutdown_with_cancel(
                server::RUNTIME_SHUTDOWN_TIMEOUT,
                self.termination.wait_next(signals_seen),
            )
            .await
        {
            Ok(res) => res?,
            Err(sig) => {
                return Err(error::CliError::Interrupted { signal: sig });
            }
        };

        self.check_interrupted()?;

        let result = match (run_out.outcome, status) {
            (Ok(outcome), Some(status)) => Ok(HarnessRunResult {
                status,
                stdout_tail,
                stderr_tail,
                sim: sim::SimOutcome::from_broker(outcome, doctor, effective_isolation),
            }),
            (Err(err), _) => Err(error::CliError::Proxy(err)),
            (Ok(_), None) => Err(error::CliError::Proxy(
                proxy_error::ProxyError::EarlyListenerExit {
                    listener: proxy_error::ListenerKind::Proxy,
                },
            )),
        };

        Ok((result, run_out.policy))
    }

    async fn start_runtime_or_interrupt<P, F>(
        &self,
        start_spec: &server::RuntimeStartSpec,
        sched_policy: P,
        fault_injector: F,
        choice_oracle: Option<Box<dyn choice::ChoiceOracle + Send>>,
    ) -> Result<(runtime::ProxyRuntime<P>, SocketAddr), error::CliError>
    where
        P: policy::Policy + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        race_termination(
            &self.termination,
            server::start_proxy_runtime(start_spec, sched_policy, fault_injector, choice_oracle),
        )
        .await
    }

    fn spawn_child(
        &self,
        endpoints: BoundEndpoints<'_>,
        meta: &HarnessRunMeta,
    ) -> Result<child::RunningChild, error::CliError> {
        let mut cmd = Command::new(self.command.program());

        cmd.args(self.command.args())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .env("PGSIM_PROXY_ADDR", endpoints.proxy_addr.to_string())
            .env("PGSIM_RPC_ADDR", endpoints.rpc_addr.to_string())
            .env("PGSIM_UPSTREAM_URL", self.upstream.to_string())
            .env("PGSIM_PROXY_URL", endpoints.proxy_url)
            .env("PGSIM_RUN_INDEX", meta.run_index.to_string())
            .env("PGSIM_PHASE", meta.phase.as_str());

        if let Some(workers) = &meta.workers {
            let encoded = workers
                .iter()
                .map(|worker| worker.0.to_string())
                .collect::<Vec<_>>()
                .join(",");

            cmd.env("PGSIM_WORKERS", encoded);
        } else {
            cmd.env_remove("PGSIM_WORKERS");
        }

        child::configure_process_group(&mut cmd);

        let spawned = cmd
            .spawn()
            .map_err(|source| error::CliError::ChildProcess {
                program: self.command.program().to_owned(),
                source,
            })?;

        Ok(child::RunningChild::new_in_process_group(spawned))
    }

    async fn await_child_or_abort<P>(
        &self,
        guard: &mut child::RunningChild,
        running: &mut runtime::ProxyRuntime<P>,
        stdout_task: Option<child::TailReader>,
        stderr_task: Option<child::TailReader>,
    ) -> Result<WaitOutcome, error::CliError>
    where
        P: policy::Policy + Send + 'static,
    {
        tokio::select! {
            biased;
            (sig, _count) = self.termination.wait() => {
                guard.kill_and_wait().await;
                let (_, _) = tokio::join!(
                    child::TailReader::finish(stdout_task),
                    child::TailReader::finish(stderr_task)
                );

                Ok(WaitOutcome::Interrupted(sig))
            }
            wait_res = guard.child_mut().wait() => {
                let (stdout_tail, stderr_tail) = tokio::join!(
                    child::TailReader::finish(stdout_task),
                    child::TailReader::finish(stderr_task)
                );
                let status = wait_res?;
                guard.mark_exited();

                Ok(WaitOutcome::ChildExited {
                    status,
                    stdout_tail,
                    stderr_tail,
                })
            }
            () = running.wait_for_exit_or_shutdown() => {
                let grace = self.wait_child_grace(guard).await;
                let (stdout_tail, stderr_tail) = tokio::join!(
                    child::TailReader::finish(stdout_task),
                    child::TailReader::finish(stderr_task)
                );

                match grace? {
                    GraceOutcome::Exited(status) => Ok(WaitOutcome::ProxyStopped {
                        status: Some(status),
                        stdout_tail,
                        stderr_tail,
                    }),
                    GraceOutcome::TimedOut => Ok(WaitOutcome::ProxyStopped {
                        status: None,
                        stdout_tail,
                        stderr_tail,
                    }),
                    GraceOutcome::Interrupted(sig) => Ok(WaitOutcome::Interrupted(sig)),
                }
            }
        }
    }

    async fn wait_child_grace(
        &self,
        guard: &mut child::RunningChild,
    ) -> Result<GraceOutcome, error::CliError> {
        tokio::select! {
            biased;
            (sig, _count) = self.termination.wait() => {
                guard.kill_and_wait().await;
                Ok(GraceOutcome::Interrupted(sig))
            }
            timed = time::timeout(CHILD_EXIT_GRACE, guard.child_mut().wait()) => {
                if let Ok(wait_res) = timed {
                    let status = wait_res?;
                    guard.mark_exited();
                    Ok(GraceOutcome::Exited(status))
                } else {
                    guard.kill_and_wait().await;
                    Ok(GraceOutcome::TimedOut)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn harness_command_rejects_empty_vec_and_empty_program() {
        assert!(matches!(
            HarnessCommand::try_from(Vec::new()),
            Err(error::CliError::EmptyCommand)
        ));
        assert!(matches!(
            HarnessCommand::try_from(vec![String::new(), "arg".to_owned()]),
            Err(error::CliError::EmptyCommand)
        ));

        let cmd = HarnessCommand::try_from(vec!["echo".to_owned(), "hi".to_owned()]).unwrap();
        assert_eq!(cmd.program(), "echo");
        assert_eq!(cmd.args(), &["hi"]);
    }

    #[cfg(unix)]
    #[test]
    fn child_diagnostics_and_status_redact_embedded_credentials() {
        use std::os::unix::process::ExitStatusExt as _;

        let snapshot = LastChildSnapshot {
            status: ExitStatus::from_raw(1 << 8),
            stdout_tail: "dialing postgres://alice:s3cr3t@127.0.0.1:5432/db\n".to_owned(),
            stderr_tail:
                "auth failed for postgres://alice:s3cr3t@127.0.0.1:5432/db (password=s3cr3t),password=s3cr3t,host=127.0.0.1\n"
                    .to_owned(),
        };

        let status = evaluate_child_status(Some(&snapshot));
        let sweep::InvariantStatus::Violated(reason) = status else {
            panic!("expected violated status");
        };
        assert!(
            !reason.contains("s3cr3t"),
            "leaked secret in reason: {reason}"
        );
        assert!(reason.contains("postgres://alice:***@127.0.0.1:5432/db"));
        assert!(reason.contains("(password=***),password=***,host=127.0.0.1"));

        let diag = snapshot.to_diagnostics();
        let stdout = diag.harness_stdout_tail.as_deref().unwrap();
        let stderr = diag.harness_stderr_tail.as_deref().unwrap();
        assert!(
            !stdout.contains("s3cr3t"),
            "leaked secret in stdout: {stdout}"
        );
        assert!(stdout.contains("postgres://alice:***@127.0.0.1:5432/db"));
        assert!(
            !stderr.contains("s3cr3t"),
            "leaked secret in stderr: {stderr}"
        );
        assert_eq!(
            stderr,
            "auth failed for postgres://alice:***@127.0.0.1:5432/db (password=***),password=***,host=127.0.0.1\n"
        );
        assert_eq!(diag.harness_exit_code, Some(1));
    }
}
