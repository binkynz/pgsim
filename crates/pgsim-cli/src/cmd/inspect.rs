//! `pgsim inspect` subcommand validating and printing `.trace` v1 records as JSON.

use std::{path::PathBuf, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::core::trace;

use crate::{error, output, trace_io};

/// Arguments for `pgsim inspect`.
#[derive(Debug, Args)]
pub(crate) struct InspectCmd {
    /// Path to the `.trace` v1 JSON file to inspect.
    pub(crate) trace_path: PathBuf,
    /// Accepted for compatibility; output is always structured JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

impl InspectCmd {
    /// Loads and validates the `.trace` v1 file and emits a JSON envelope.
    pub(crate) fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let _ = self.json;
        let started = Instant::now();
        let raw = trace_io::read(&self.trace_path)?;
        let recorded = trace::Trace::from_json(&raw)?;
        let envelope = output::CommandEnvelope::new(
            "inspect",
            "ok",
            started.elapsed(),
            output::InspectOutputJson::from_trace(&recorded),
        );

        formatting.write(&envelope)?;

        Ok(ExitCode::SUCCESS)
    }
}
