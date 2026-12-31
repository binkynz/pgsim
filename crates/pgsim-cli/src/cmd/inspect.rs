//! `pgsim inspect` subcommand validating and printing `.trace` v1 records as JSON or timeline.

use std::{io::Write as _, path::PathBuf, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::core::trace;

use crate::{error, output, trace_io};

/// Arguments for `pgsim inspect`.
#[derive(Debug, Args)]
pub(crate) struct InspectCmd {
    /// Path to the `.trace` v1 JSON file to inspect.
    pub(crate) trace_path: PathBuf,
    /// Print a human-readable execution timeline instead of a JSON envelope.
    ///
    /// Global `--pretty` and `--compact` flags apply only to JSON output (and JSON error
    /// envelopes).
    #[arg(long)]
    pub(crate) timeline: bool,
}

impl InspectCmd {
    /// Loads and validates the `.trace` v1 file and emits a JSON envelope or timeline text.
    pub(crate) fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let raw = trace_io::read(&self.trace_path)?;
        let recorded = trace::Trace::from_json(&raw).map_err(error::CliError::InvalidTraceInput)?;

        if self.timeline {
            let rendered = recorded.render_timeline();
            let mut stdout = std::io::stdout().lock();

            stdout.write_all(rendered.as_bytes())?;
            stdout.flush()?;

            return Ok(ExitCode::SUCCESS);
        }

        let envelope = output::CommandEnvelope::new("inspect", "ok", started.elapsed(), recorded);

        formatting.write(&envelope)?;

        Ok(ExitCode::SUCCESS)
    }
}
