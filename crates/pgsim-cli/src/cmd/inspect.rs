//! `pgsim inspect` subcommand validating and printing `.trace` v1 records as JSON or timeline.

use std::{io::Write as _, path::PathBuf, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::core::trace;

use crate::{error, output, trace_io};

/// Output format selected for `pgsim inspect`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum InspectFormat {
    /// Standard JSON v1 envelope containing the validated `.trace` object under `data`.
    #[default]
    Json,
    /// Human-readable plain-text execution timeline.
    Timeline,
    /// Redacted Markdown summary table with a fenced timeline preview.
    Markdown,
}

/// Mutually exclusive output format flags accepted by `pgsim inspect`.
#[derive(Debug, Args)]
#[group(id = "inspect_format", multiple = false)]
pub(crate) struct InspectFormatArgs {
    /// Print a human-readable execution timeline instead of a JSON envelope.
    ///
    /// Global `--pretty` and `--compact` flags apply only to JSON output (and JSON error
    /// envelopes).
    #[arg(long)]
    timeline: bool,
    /// Print a redacted Markdown summary table and fenced timeline preview instead of a JSON
    /// envelope.
    ///
    /// Global `--pretty` and `--compact` flags apply only to JSON output (and JSON error
    /// envelopes).
    #[arg(long)]
    markdown: bool,
}

impl InspectFormatArgs {
    const fn into_format(self) -> InspectFormat {
        if self.timeline {
            InspectFormat::Timeline
        } else if self.markdown {
            InspectFormat::Markdown
        } else {
            InspectFormat::Json
        }
    }
}

/// Raw clap arguments for `pgsim inspect`, converted immediately into [`ParsedInspectCmd`].
#[derive(Debug, Args)]
pub(crate) struct InspectCmd {
    /// Path to the `.trace` v1 JSON file to inspect.
    pub(crate) trace_path: PathBuf,
    /// Mutually exclusive output format flags (`--timeline` or `--markdown`).
    #[command(flatten)]
    pub(crate) format: InspectFormatArgs,
}

impl InspectCmd {
    /// Parses the mutually exclusive CLI flags into a single [`InspectFormat`].
    pub(crate) fn into_parsed(self) -> ParsedInspectCmd {
        ParsedInspectCmd {
            trace_path: self.trace_path,
            format: self.format.into_format(),
        }
    }
}

/// Validated `pgsim inspect` command carrying a single parsed [`InspectFormat`].
#[derive(Debug)]
pub(crate) struct ParsedInspectCmd {
    pub(crate) trace_path: PathBuf,
    pub(crate) format: InspectFormat,
}

impl ParsedInspectCmd {
    /// Loads and validates the `.trace` v1 file and emits a JSON envelope, timeline text, or
    /// Markdown summary.
    pub(crate) fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let raw = trace_io::read(&self.trace_path)?;
        let recorded = trace::Trace::from_json(&raw).map_err(error::CliError::InvalidTraceInput)?;

        match self.format {
            InspectFormat::Timeline => write_text(&recorded.render_timeline()),
            InspectFormat::Markdown => {
                let title = self
                    .trace_path
                    .file_name()
                    .map(|name| name.to_string_lossy());
                write_text(&recorded.render_markdown_summary(title.as_deref()))
            }
            InspectFormat::Json => {
                let envelope =
                    output::CommandEnvelope::new("inspect", "ok", started.elapsed(), recorded);

                formatting.write(&envelope)?;

                Ok(ExitCode::SUCCESS)
            }
        }
    }
}

fn write_text(rendered: &str) -> Result<ExitCode, error::CliError> {
    let mut stdout = std::io::stdout().lock();

    stdout.write_all(rendered.as_bytes())?;
    stdout.flush()?;

    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, try_parse_cli_from};

    #[test]
    fn inspect_parses_mutually_exclusive_formats() {
        let json = try_parse_cli_from(["pgsim", "inspect", "a.trace"]).unwrap();
        match json.command {
            Command::Inspect(cmd) => assert_eq!(cmd.into_parsed().format, InspectFormat::Json),
            other => panic!("expected Inspect, got {other:?}"),
        }

        let timeline = try_parse_cli_from(["pgsim", "inspect", "--timeline", "a.trace"]).unwrap();
        match timeline.command {
            Command::Inspect(cmd) => {
                assert_eq!(cmd.into_parsed().format, InspectFormat::Timeline);
            }
            other => panic!("expected Inspect, got {other:?}"),
        }

        let markdown = try_parse_cli_from(["pgsim", "inspect", "--markdown", "a.trace"]).unwrap();
        match markdown.command {
            Command::Inspect(cmd) => {
                assert_eq!(cmd.into_parsed().format, InspectFormat::Markdown);
            }
            other => panic!("expected Inspect, got {other:?}"),
        }

        let conflict =
            try_parse_cli_from(["pgsim", "inspect", "--timeline", "--markdown", "a.trace"])
                .unwrap_err();
        assert_eq!(conflict.kind(), clap::error::ErrorKind::ArgumentConflict);
    }
}
