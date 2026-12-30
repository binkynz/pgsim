//! `pgsim diff` subcommand comparing two `.trace` v1 JSON files structurally.

use std::{path::PathBuf, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::core::trace;

use crate::{error, output, trace_io};

/// Arguments for `pgsim diff`.
#[derive(Debug, Args)]
pub(crate) struct DiffCmd {
    /// Path to the left (baseline) `.trace` v1 JSON file.
    pub(crate) left_path: PathBuf,
    /// Path to the right (comparison) `.trace` v1 JSON file.
    pub(crate) right_path: PathBuf,
    /// Accepted for compatibility; output is always structured JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

impl DiffCmd {
    /// Loads both `.trace` v1 files, emits their structured diff envelope, and exits `0` only
    /// when identical.
    pub(crate) fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let _ = self.json;
        let started = Instant::now();
        let left_raw = trace_io::read(&self.left_path)?;
        let right_raw = trace_io::read(&self.right_path)?;
        let left = trace::Trace::from_json(&left_raw)?;
        let right = trace::Trace::from_json(&right_raw)?;
        let diff = left.diff(&right);
        let identical = diff.is_identical();
        let outcome = if identical { "identical" } else { "different" };
        let envelope = output::CommandEnvelope::new(
            "diff",
            outcome,
            started.elapsed(),
            output::DiffOutputJson { diff },
        );

        formatting.write(&envelope)?;

        if identical {
            Ok(ExitCode::SUCCESS)
        } else {
            Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
        }
    }
}
