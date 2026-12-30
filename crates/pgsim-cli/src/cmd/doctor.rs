//! `pgsim doctor` subcommand checking PostgreSQL settings and visibility.

use std::{process::ExitCode, time::Instant};

use clap::Args;
use pgsim_proxy::{
    config as proxy_config,
    pg_control::{self, ControlBackend as _},
};

use crate::{error, output};

/// Arguments for `pgsim doctor`.
#[derive(Debug, Args)]
pub(crate) struct DoctorCmd {
    /// Upstream PostgreSQL connection URL.
    #[arg(long)]
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Accepted for compatibility; output is always structured JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

impl DoctorCmd {
    /// Connects the control backend, executes preflight checks, and emits a JSON envelope.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let _ = self.json;
        let started = Instant::now();
        let control = pg_control::ControlPg::connect(&self.upstream).await?;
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
