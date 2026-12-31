//! Shared proxy and Control RPC lifecycle runner used by `proxy` and `replay`.

use std::{
    net::SocketAddr,
    path::PathBuf,
    process::ExitCode,
    time::{Duration, Instant},
};

use pgsim::core::{choice, clock, coordinator, effect, fault, ids, observer, policy};
use pgsim_proxy::{
    config as proxy_config, error as proxy_error,
    pg_control::{self, ControlBackend as _},
    rpc, runtime, tls,
};

use crate::{error, harness, output, trace_io};

/// Upper bound on graceful `ProxyRuntime` shutdown across `server` and `harness`.
pub(crate) const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Shared startup parameters used to launch a [`runtime::ProxyRuntime`] with Control RPC.
#[derive(Debug, Clone)]
pub(crate) struct RuntimeStartSpec {
    /// Local listen address for proxied PostgreSQL worker connections.
    pub(crate) listen: SocketAddr,
    /// Local listen address for the NDJSON Control RPC server.
    pub(crate) rpc_listen: SocketAddr,
    /// Parsed upstream PostgreSQL endpoint.
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Deterministic seed recorded in the output trace.
    pub(crate) seed: ids::Seed,
    /// Exploration mode recorded in the output trace.
    pub(crate) mode: policy::ExplorationMode,
    /// Optional SQL executed on the control connection before listeners start.
    pub(crate) reset_sql: Option<String>,
    /// Lock observation mode controlling whether `pg_locks` relation locks are queried.
    pub(crate) lock_observation: proxy_config::LockObservationMode,
    /// Connection-to-worker attribution mode.
    pub(crate) attribution: proxy_config::AttributionMode,
    /// Virtual SQL clock policy.
    pub(crate) clock: clock::ClockPolicy,
    /// Upstream and client TLS policy.
    pub(crate) tls: tls::TlsPolicy,
    /// Scheduled external side-effect fault plan for this run.
    pub(crate) external_faults: effect::ExternalFaultPlan,
}

/// Starts a [`runtime::ProxyRuntime`] with Control RPC enabled and verifies its RPC bind address.
pub(crate) async fn start_proxy_runtime<P, F>(
    spec: &RuntimeStartSpec,
    sched_policy: P,
    fault_injector: F,
    choice_oracle: Option<Box<dyn choice::ChoiceOracle + Send>>,
) -> Result<(runtime::ProxyRuntime<P>, SocketAddr), error::CliError>
where
    P: policy::Policy + Send + 'static,
    F: fault::FaultInjector + Send + 'static,
{
    let mut proxy_cfg = proxy_config::ProxyConfig::new(spec.listen, spec.upstream.clone());
    proxy_cfg.lock_observation = spec.lock_observation;
    proxy_cfg.attribution = spec.attribution;
    proxy_cfg.clock = spec.clock;
    proxy_cfg.tls = spec.tls.clone();

    let mut options =
        runtime::RuntimeOptions::new(spec.seed, spec.mode).with_rpc_listen(spec.rpc_listen);

    if let Some(sql) = spec.reset_sql.as_deref() {
        options = options.with_reset_sql(sql);
    }

    if !spec.external_faults.is_empty() {
        options = options.with_external_faults(&spec.external_faults);
    }

    let coord = coordinator::Coordinator::with_observer(sched_policy, observer::Noop);
    let running = runtime::ProxyRuntime::start_with_oracle(
        proxy_cfg,
        options,
        coord,
        fault_injector,
        choice_oracle,
    )
    .await?;
    let rpc_addr = running.rpc_addr().ok_or(error::CliError::Proxy(
        proxy_error::ProxyError::MissingRpcListener,
    ))?;

    Ok((running, rpc_addr))
}

/// Executes optional one-time setup SQL directly on the upstream control connection before
/// `reset_sql` or any proxy listener starts.
pub(crate) async fn run_setup_sql(
    upstream: &proxy_config::UpstreamEndpoint,
    upstream_tls: &tls::UpstreamTls,
    setup_sql: Option<&str>,
) -> Result<(), error::CliError> {
    let Some(sql) = setup_sql else {
        return Ok(());
    };

    let control = pg_control::ControlPg::connect_with_tls(upstream, upstream_tls).await?;
    control.reset_sql(sql).await?;

    Ok(())
}

/// Shared server startup, signal-wait, and trace-output settings composing [`RuntimeStartSpec`].
#[derive(Debug, Clone)]
pub(crate) struct ServerRunConfig {
    /// Proxy and Control RPC startup configuration.
    pub(crate) start: RuntimeStartSpec,
    /// Optional SQL executed once on the control connection before listeners start and before
    /// `reset_sql`.
    pub(crate) setup_sql: Option<String>,
    /// Optional destination path for writing the redacted `.trace` v1 JSON file.
    pub(crate) trace_out: Option<PathBuf>,
}

impl ServerRunConfig {
    /// Runs optional setup SQL and preflight checks, binds proxy and Control RPC servers, emits
    /// NDJSON `ready`, waits for `SIGINT`/`SIGTERM`, RPC `Shutdown`, fatal broker error, or
    /// listener exit, optionally saves the `.trace` v1 file, and emits NDJSON `completed`.
    pub(crate) async fn run_with_policy<P, F>(
        self,
        sched_policy: P,
        fault_injector: F,
        choice_oracle: Option<Box<dyn choice::ChoiceOracle + Send>>,
    ) -> Result<ExitCode, error::CliError>
    where
        P: policy::Policy + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        let started = Instant::now();
        let termination = harness::TerminationMonitor::spawn();
        harness::race_termination(
            &termination,
            run_setup_sql(
                &self.start.upstream,
                &self.start.tls.upstream,
                self.setup_sql.as_deref(),
            ),
        )
        .await?;
        let (mut running, rpc_addr) = harness::race_termination(
            &termination,
            start_proxy_runtime(&self.start, sched_policy, fault_injector, choice_oracle),
        )
        .await?;
        let ready = output::ServerEventEnvelopeJson::new(output::ServerEventJson::Ready {
            protocol_version: rpc::PROTOCOL_VERSION,
            pgsim_version: env!("CARGO_PKG_VERSION").to_owned(),
            proxy_listen: running.proxy_addr(),
            rpc_listen: rpc_addr,
        });

        output::JsonFormatting::write_ndjson_line(&ready)?;

        let (interrupted_signal, signals_seen) = tokio::select! {
            (signal, count) = termination.wait() => {
                tracing::info!(?signal, "received termination signal; initiating graceful shutdown");
                (Some(signal), count)
            }
            () = running.wait_for_exit_or_shutdown() => (None, termination.signal_count()),
        };
        let outcome = match running
            .shutdown_with_cancel(
                RUNTIME_SHUTDOWN_TIMEOUT,
                termination.wait_next(signals_seen),
            )
            .await
        {
            Ok(res) => res?.outcome?,
            Err(signal) => {
                tracing::warn!(
                    ?signal,
                    "received subsequent termination signal; aborted shutdown"
                );
                return Err(error::CliError::Interrupted { signal });
            }
        };
        let _trace_path =
            trace_io::write_optional_atomic(self.trace_out.as_deref(), &outcome.trace)?;

        let completed = output::ServerEventEnvelopeJson::new(output::ServerEventJson::Completed {
            trace: outcome.trace,
            observed_sites: outcome.observed_sites,
            faults_fired: outcome.faults_fired,
            deadlocks: outcome.deadlocks,
            choices: outcome.choices,
            coverage_features: outcome.coverage.len(),
            duration_ms: output::duration_ms(started.elapsed()),
        });

        output::JsonFormatting::write_ndjson_line(&completed)?;

        let exit_code = interrupted_signal.map_or(ExitCode::SUCCESS, |signal| {
            ExitCode::from(signal.exit_code())
        });

        Ok(exit_code)
    }
}
