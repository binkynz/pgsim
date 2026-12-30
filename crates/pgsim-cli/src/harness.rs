//! Shared external command harness launching a fresh `ProxyRuntime` per execution.

use std::{
    cell::RefCell,
    collections::VecDeque,
    future,
    net::SocketAddr,
    process::{ExitStatus, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pgsim::{
    core::{choice, error as core_error, fault, ids, policy},
    explore, fuzz, sim, sweep,
};
use pgsim_proxy::{config as proxy_config, error as proxy_error, runtime};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, ChildStderr, ChildStdout, Command},
    sync::watch,
    task::JoinHandle,
    time,
};

use crate::{error, server};

/// Maximum trailing bytes retained from each child process stream (stdout or stderr).
const MAX_CAPTURED_TAIL_BYTES: usize = 8 * 1024;

/// Buffer size used for each read from a child process's stdout/stderr pipe.
const STREAM_READ_CHUNK_BYTES: usize = 4 * 1024;

/// Bounded wait for a child's stdout/stderr pipe to reach EOF after process exit or termination.
const STREAM_JOIN_TIMEOUT: Duration = Duration::from_millis(500);

/// Grace period given to a child process to exit cleanly after RPC `Shutdown` or proxy exit.
const CHILD_EXIT_GRACE: Duration = Duration::from_secs(2);

/// Upper bound on graceful `ProxyRuntime::shutdown_with_timeout()` inside `run_once`.
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Execution phase label exposed to the external harness child process via `PGSIM_PHASE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HarnessPhase {
    Baseline,
    Fault,
    Shrink,
    Explore,
    Fuzz,
}

impl HarnessPhase {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Fault => "fault",
            Self::Shrink => "shrink",
            Self::Explore => "explore",
            Self::Fuzz => "fuzz",
        }
    }
}

/// Shared signal status observed across all runs in a single CLI command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminationState {
    Running,
    Signalled(error::TerminationSignal),
}

/// Process-level `SIGINT`/`SIGTERM` watcher installed once per [`ExternalHarness`].
#[derive(Debug)]
pub(crate) struct TerminationMonitor {
    rx: watch::Receiver<TerminationState>,
    task: Option<JoinHandle<()>>,
}

impl TerminationMonitor {
    pub(crate) fn spawn() -> Self {
        let (tx, rx) = watch::channel(TerminationState::Running);
        let task = Self::spawn_listener(tx);

        Self {
            rx,
            task: Some(task),
        }
    }

    #[cfg(unix)]
    fn spawn_listener(tx: watch::Sender<TerminationState>) -> JoinHandle<()> {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        let mut sigint =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok();

        tokio::spawn(async move {
            let signal = tokio::select! {
                () = Self::recv_optional(sigterm.as_mut()) => error::TerminationSignal::Sigterm,
                () = Self::recv_interrupt(sigint.as_mut()) => error::TerminationSignal::Sigint,
            };

            let _ = tx.send(TerminationState::Signalled(signal));
        })
    }

    #[cfg(not(unix))]
    fn spawn_listener(tx: watch::Sender<TerminationState>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = tx.send(TerminationState::Signalled(
                error::TerminationSignal::Sigint,
            ));
        })
    }

    #[cfg(unix)]
    async fn recv_optional(stream: Option<&mut tokio::signal::unix::Signal>) {
        match stream {
            Some(signal) => {
                let _ = signal.recv().await;
            }
            None => future::pending::<()>().await,
        }
    }

    #[cfg(unix)]
    async fn recv_interrupt(stream: Option<&mut tokio::signal::unix::Signal>) {
        match stream {
            Some(signal) => {
                let _ = signal.recv().await;
            }
            None => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }

    fn state(&self) -> TerminationState {
        *self.rx.borrow()
    }

    pub(crate) async fn wait(&self) -> error::TerminationSignal {
        let mut rx = self.rx.clone();

        loop {
            if let TerminationState::Signalled(signal) = *rx.borrow() {
                return signal;
            }

            if rx.changed().await.is_err() {
                future::pending::<()>().await;
            }
        }
    }
}

impl Drop for TerminationMonitor {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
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
    /// Converts this snapshot into [`crate::output::HarnessDiagnosticsJson`] for failure reports.
    pub(crate) fn to_diagnostics(&self) -> crate::output::HarnessDiagnosticsJson {
        crate::output::HarnessDiagnosticsJson {
            harness_stdout_tail: (!self.stdout_tail.is_empty()).then(|| self.stdout_tail.clone()),
            harness_stderr_tail: (!self.stderr_tail.is_empty()).then(|| self.stderr_tail.clone()),
            harness_exit_code: self.status.code(),
        }
    }
}

/// Shared harness execution session owning the last child exit status and stream tails.
pub(crate) struct HarnessSession {
    ext_harness: ExternalHarness,
    last_child: RefCell<Option<LastChildSnapshot>>,
    last_failure_diag: RefCell<Option<crate::output::HarnessDiagnosticsJson>>,
}

impl HarnessSession {
    /// Creates a new execution session wrapping `ext_harness`.
    pub(crate) const fn new(ext_harness: ExternalHarness) -> Self {
        Self {
            ext_harness,
            last_child: RefCell::new(None),
            last_failure_diag: RefCell::new(None),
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
        *self.last_child.borrow_mut() = Some(LastChildSnapshot {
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
                *self.last_child.borrow_mut() = Some(LastChildSnapshot {
                    status: res.status,
                    stdout_tail: res.stdout_tail,
                    stderr_tail: res.stderr_tail,
                });

                Ok((Ok(res.sim), recovered_policy))
            }
            Err(err) => {
                *self.last_child.borrow_mut() = None;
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
        };
        let (outcome, recovered_policy) = self.run_spec_with_policy(spec).await?;

        match outcome {
            Ok(sim_out) => Ok(explore::DporRunOutcome::Completed {
                outcome: Box::new(sim_out),
                policy: recovered_policy,
            }),
            Err(error::CliError::Proxy(proxy_error::ProxyError::Core(
                core_error::CoreError::SleepSetPruned,
            ))) => Ok(explore::DporRunOutcome::SleepSetPruned {
                policy: recovered_policy,
            }),
            Err(error::CliError::Proxy(proxy_error::ProxyError::Core(
                core_error::CoreError::ScheduleDiverged { expected },
            ))) => Ok(explore::DporRunOutcome::ScheduleDiverged { expected }),
            Err(err) => Err(err),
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
        };

        match self.run_spec(spec).await {
            Ok(sim_out) => Ok(fuzz::FuzzRunOutcome::Completed(Box::new(sim_out))),
            Err(error::CliError::Proxy(proxy_error::ProxyError::Core(
                core_error::CoreError::ChoiceDiverged { .. },
            ))) if has_prefix => Ok(fuzz::FuzzRunOutcome::ChoiceDiverged),
            Err(err) => Err(err),
        }
    }

    /// Consumes and evaluates the most recent child exit status and stream tails.
    pub(crate) fn evaluate_last_child(&self) -> sweep::InvariantStatus {
        let snapshot = self.last_child.borrow_mut().take();
        let status = evaluate_child_status(snapshot.as_ref());

        if matches!(status, sweep::InvariantStatus::Violated(_)) {
            *self.last_failure_diag.borrow_mut() =
                snapshot.as_ref().map(LastChildSnapshot::to_diagnostics);
        }

        status
    }

    /// Takes captured stdout/stderr tails and exit code from the last failing child evaluation.
    pub(crate) fn take_failure_diagnostics(&self) -> crate::output::HarnessDiagnosticsJson {
        self.last_failure_diag
            .borrow_mut()
            .take()
            .unwrap_or_default()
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

/// Per-run metadata injected into the external harness child environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HarnessRunMeta {
    /// Zero-based execution index within a `sweep`, `shrink`, `explore`, or `fuzz` session.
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
}

/// Evaluates an external harness child snapshot into a [`sweep::InvariantStatus`].
pub(crate) fn evaluate_child_status(child: Option<&LastChildSnapshot>) -> sweep::InvariantStatus {
    let Some(snapshot) = child else {
        return sweep::InvariantStatus::Violated("missing external harness status".to_owned());
    };

    if snapshot.status.success() {
        return sweep::InvariantStatus::Held;
    }

    let sanitized = snapshot.stderr_tail.trim().replace(['\r', '\n'], " ");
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

/// RAII guard ensuring a spawned child process is killed if dropped before exiting.
struct ChildGuard(Option<Child>);

impl ChildGuard {
    const fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.0.as_mut().and_then(|child| child.stdout.take())
    }

    fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.0.as_mut().and_then(|child| child.stderr.take())
    }

    fn child_mut(&mut self) -> Option<&mut Child> {
        self.0.as_mut()
    }

    fn mark_exited(&mut self) {
        self.0 = None;
    }

    async fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.start_kill();
        }
    }
}

/// Bounded asynchronous pipe tail reader preventing >64 KiB pipe deadlocks.
struct TailReader {
    handle: JoinHandle<()>,
    buffer: Arc<Mutex<VecDeque<u8>>>,
}

impl Drop for TailReader {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl TailReader {
    fn spawn<R>(reader: R) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
    {
        let buffer = Arc::new(Mutex::new(VecDeque::new()));
        let writer = Arc::clone(&buffer);
        let handle = tokio::spawn(async move { Self::read_tail(reader, writer).await });

        Self { handle, buffer }
    }

    async fn read_tail<R>(mut reader: R, buffer: Arc<Mutex<VecDeque<u8>>>)
    where
        R: AsyncRead + Unpin,
    {
        let mut chunk = [0u8; STREAM_READ_CHUNK_BYTES];

        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(read_len) => {
                    if let Ok(mut ring) = buffer.lock() {
                        for &byte in &chunk[..read_len] {
                            if ring.len() == MAX_CAPTURED_TAIL_BYTES {
                                ring.pop_front();
                            }

                            ring.push_back(byte);
                        }
                    }
                }
            }
        }
    }

    fn snapshot_tail(buffer: &Arc<Mutex<VecDeque<u8>>>) -> String {
        let Ok(mut ring) = buffer.lock() else {
            return String::new();
        };

        while ring.front().is_some_and(|&byte| (byte & 0xC0) == 0x80) {
            ring.pop_front();
        }

        let bytes: Vec<u8> = ring.iter().copied().collect();

        String::from_utf8_lossy(&bytes).into_owned()
    }

    async fn finish(task: Option<Self>) -> String {
        let Some(mut reader) = task else {
            return String::new();
        };

        if time::timeout(STREAM_JOIN_TIMEOUT, &mut reader.handle)
            .await
            .is_err()
        {
            reader.handle.abort();
            let _ = (&mut reader.handle).await;
        }

        Self::snapshot_tail(&reader.buffer)
    }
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
    program: String,
    args: Vec<String>,
    upstream: proxy_config::UpstreamEndpoint,
    reset_sql: Option<String>,
    next_run_index: Arc<AtomicUsize>,
    termination: Arc<TerminationMonitor>,
}

impl ExternalHarness {
    /// Creates a harness after validating that `command` is non-empty, storing `program`, `args`,
    /// and the parsed `upstream` endpoint.
    pub(crate) fn new(
        command: Vec<String>,
        upstream: proxy_config::UpstreamEndpoint,
    ) -> Result<Self, error::CliError> {
        let mut iter = command.into_iter();
        let program = iter.next().ok_or(error::CliError::EmptyCommand)?;
        let args: Vec<String> = iter.collect();

        Ok(Self {
            program,
            args,
            upstream,
            reset_sql: None,
            next_run_index: Arc::new(AtomicUsize::new(0)),
            termination: Arc::new(TerminationMonitor::spawn()),
        })
    }

    /// Sets optional SQL executed on the control connection before each child is spawned.
    pub(crate) fn with_reset_sql(mut self, reset_sql: Option<String>) -> Self {
        self.reset_sql = reset_sql;
        self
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
        if let TerminationState::Signalled(signal) = self.termination.state() {
            return Err(error::CliError::Interrupted { signal });
        }

        Ok(())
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
        let stdout_task = guard.take_stdout().map(TailReader::spawn);
        let stderr_task = guard.take_stderr().map(TailReader::spawn);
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
            WaitOutcome::Interrupted(signal) => {
                running.abort_and_join().await;
                return Err(error::CliError::Interrupted { signal });
            }
        };

        let run_out = running
            .shutdown_with_timeout_and_policy(RUNTIME_SHUTDOWN_TIMEOUT)
            .await?;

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
                    listener: "proxy runtime while external harness child was still running",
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
        tokio::select! {
            biased;
            signal = self.termination.wait() => {
                Err(error::CliError::Interrupted { signal })
            }
            res = server::start_proxy_runtime(
                start_spec,
                sched_policy,
                fault_injector,
                choice_oracle,
            ) => res,
        }
    }

    fn spawn_child(
        &self,
        endpoints: BoundEndpoints<'_>,
        meta: &HarnessRunMeta,
    ) -> Result<ChildGuard, error::CliError> {
        let mut cmd = Command::new(&self.program);

        cmd.args(&self.args)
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

        let child = cmd
            .spawn()
            .map_err(|source| error::CliError::ChildProcess {
                program: self.program.clone(),
                source,
            })?;

        Ok(ChildGuard::new(child))
    }

    async fn await_child_or_abort<P>(
        &self,
        guard: &mut ChildGuard,
        running: &mut runtime::ProxyRuntime<P>,
        stdout_task: Option<TailReader>,
        stderr_task: Option<TailReader>,
    ) -> Result<WaitOutcome, error::CliError>
    where
        P: policy::Policy + Send + 'static,
    {
        let child = guard
            .child_mut()
            .ok_or(error::CliError::UnexpectedOutcome { command: "harness" })?;

        tokio::select! {
            biased;
            signal = self.termination.wait() => {
                guard.kill_and_wait().await;
                let (_, _) = tokio::join!(
                    TailReader::finish(stdout_task),
                    TailReader::finish(stderr_task)
                );

                Ok(WaitOutcome::Interrupted(signal))
            }
            wait_res = child.wait() => {
                let (stdout_tail, stderr_tail) = tokio::join!(
                    TailReader::finish(stdout_task),
                    TailReader::finish(stderr_task)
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
                    TailReader::finish(stdout_task),
                    TailReader::finish(stderr_task)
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
                    GraceOutcome::Interrupted(signal) => Ok(WaitOutcome::Interrupted(signal)),
                }
            }
        }
    }

    async fn wait_child_grace(
        &self,
        guard: &mut ChildGuard,
    ) -> Result<GraceOutcome, error::CliError> {
        if let Some(child) = guard.child_mut() {
            tokio::select! {
                biased;
                signal = self.termination.wait() => {
                    guard.kill_and_wait().await;
                    return Ok(GraceOutcome::Interrupted(signal));
                }
                timed = time::timeout(CHILD_EXIT_GRACE, child.wait()) => {
                    if let Ok(wait_res) = timed {
                        let status = wait_res?;
                        guard.mark_exited();
                        return Ok(GraceOutcome::Exited(status));
                    }
                }
            }
        }

        guard.kill_and_wait().await;

        Ok(GraceOutcome::TimedOut)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tail_reader_drains_large_stdout_and_stderr_and_keeps_tail() {
        let mut cmd = Command::new("python3");
        cmd.args([
            "-c",
            "import sys; sys.stdout.write('o' * (80 * 1024) + 'OUT_TAIL\\n'); sys.stdout.flush(); sys.stderr.write('x' * (80 * 1024) + 'TAIL_MARKER\\n'); sys.stderr.flush()",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

        let mut guard = ChildGuard::new(cmd.spawn().unwrap());
        let stdout_task = guard.take_stdout().map(TailReader::spawn);
        let stderr_task = guard.take_stderr().map(TailReader::spawn);
        let status = time::timeout(Duration::from_secs(5), guard.child_mut().unwrap().wait())
            .await
            .expect("child emitting >64 KiB stdout/stderr should not deadlock")
            .unwrap();
        guard.mark_exited();
        let (out_tail, err_tail) = tokio::join!(
            TailReader::finish(stdout_task),
            TailReader::finish(stderr_task)
        );

        assert!(status.success());
        assert_eq!(out_tail.len(), MAX_CAPTURED_TAIL_BYTES);
        assert!(out_tail.ends_with("OUT_TAIL\n"));
        assert_eq!(err_tail.len(), MAX_CAPTURED_TAIL_BYTES);
        assert!(err_tail.ends_with("TAIL_MARKER\n"));
    }

    #[tokio::test]
    async fn tail_reader_times_out_when_grandchild_inherits_pipe() {
        let mut cmd = Command::new("python3");
        cmd.args([
            "-c",
            "import subprocess, sys; sys.stderr.write('PARENT_ERR\\n'); sys.stderr.flush(); subprocess.Popen(['sleep', '2'], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=None, start_new_session=True)",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

        let mut guard = ChildGuard::new(cmd.spawn().unwrap());
        let stderr_task = guard.take_stderr().map(TailReader::spawn);
        let status = time::timeout(Duration::from_secs(5), guard.child_mut().unwrap().wait())
            .await
            .expect("parent should exit promptly")
            .unwrap();
        guard.mark_exited();

        let tail = time::timeout(Duration::from_secs(2), TailReader::finish(stderr_task))
            .await
            .expect("TailReader::finish must bound leaked grandchild fd wait");

        assert!(status.success());
        assert!(tail.contains("PARENT_ERR"));
    }
}
