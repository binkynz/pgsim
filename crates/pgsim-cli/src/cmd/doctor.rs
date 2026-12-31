//! `pgsim doctor` subcommand checking PostgreSQL settings and visibility.

use std::{process::ExitCode, time::Instant};

use clap::Args;
use pgsim_proxy::{
    config as proxy_config,
    pg_control::{self, ControlBackend as _},
};

use crate::{args, error, output};

/// Arguments for `pgsim doctor`.
#[derive(Debug, Args)]
#[command(after_help = "\
Checks PostgreSQL settings (`autovacuum`, `max_parallel_workers_per_gather`, `deadlock_timeout`)
and `pg_stat_activity` visibility. Exits 0 when healthy and 1 when unhealthy.")]
pub(crate) struct DoctorCmd {
    /// Upstream PostgreSQL connection URL (falls back to `DATABASE_URL`).
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Upstream TLS flags for the control connection.
    #[command(flatten)]
    pub(crate) tls: args::TlsArgs,
}

impl DoctorCmd {
    /// Connects the control backend, executes preflight checks, and emits a JSON envelope.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let tls = self.tls.resolve(&self.upstream)?;
        let control =
            pg_control::ControlPg::connect_with_tls(&self.upstream, &tls.upstream).await?;
        let report = control.doctor().await?;
        let healthy = report.is_healthy();
        let outcome = if healthy { "healthy" } else { "unhealthy" };
        let envelope = output::CommandEnvelope::new(
            "doctor",
            outcome,
            started.elapsed(),
            output::DoctorOutputJson::from_report(&report),
        );

        formatting.write(&envelope)?;

        if healthy {
            Ok(ExitCode::SUCCESS)
        } else {
            Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
        }
    }
}
