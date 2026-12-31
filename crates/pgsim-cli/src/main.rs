//! Standalone `pgsim` CLI binary with canonical JSON / NDJSON output.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use clap::{CommandFactory as _, FromArgMatches as _, Parser, Subcommand, parser::ValueSource};

mod args;
mod cmd;
mod error;
mod harness;
mod output;
mod server;
mod trace_io;

/// Top-level CLI arguments for `pgsim`.
#[derive(Debug, Parser)]
#[command(
    name = "pgsim",
    version,
    about = "Deterministic simulation testing for real PostgreSQL",
    after_help = "\
Examples:
  pgsim doctor
  pgsim explore --reset-sql \"TRUNCATE accounts;\" --trace-out fail.trace -- ./harness
  pgsim inspect fail.trace
  pgsim inspect --timeline fail.trace
  pgsim inspect --markdown fail.trace
  pgsim shrink fail.trace --reset-sql \"TRUNCATE accounts;\" --trace-out min.trace -- ./harness
  pgsim replay min.trace --reset-sql \"TRUNCATE accounts;\" -- ./harness
  pgsim verify ./traces --reset-sql \"TRUNCATE accounts;\" -- ./harness

Exit codes:
  0    Success, identical traces (`diff`), or healthy server (`doctor`)
  1    Domain failure (bug found, `diff` mismatch, `shrink` not reproduced, `doctor` unhealthy)
  2    Usage, flag, or `.trace` parse error
  3    Runtime/infrastructure error or strict replay divergence
  130  Terminated by SIGINT
  143  Terminated by SIGTERM"
)]
pub(crate) struct Cli {
    /// Emit pretty-printed indented JSON (default when stdout is a TTY).
    #[arg(long, global = true, conflicts_with = "compact")]
    pretty: bool,
    /// Emit single-line compact JSON (default when stdout is piped).
    #[arg(long, global = true, conflicts_with = "pretty")]
    compact: bool,
    #[command(subcommand)]
    command: Command,
}

/// Supported `pgsim` subcommands.
#[derive(Debug, Subcommand)]
enum Command {
    /// Verify PostgreSQL server settings and `pg_stat_activity` visibility.
    Doctor(cmd::doctor::DoctorCmd),
    /// Run the deterministic simulation proxy and Control RPC sidecar.
    Proxy(cmd::proxy::ProxyCmd),
    /// Replay a saved `.trace` v1 file deterministically.
    Replay(cmd::replay::ReplayCmd),
    /// Replay every `.trace` v1 file in a directory in deterministic filename order.
    Verify(cmd::verify::VerifyCmd),
    /// Validate and print a `.trace` v1 file as JSON, timeline text, or Markdown summary.
    Inspect(cmd::inspect::InspectCmd),
    /// Compare two `.trace` v1 files structurally and report the first divergence.
    Diff(cmd::diff::DiffCmd),
    /// Run a clean baseline followed by single-fault sweeps against an external harness.
    Sweep(cmd::sweep::SweepCmd),
    /// Minimize a failing `.trace` v1 file via delta debugging against an external harness.
    Shrink(cmd::shrink::ShrinkCmd),
    /// Explore bounded `any()` choice trees and lock-driven DPOR schedules against an external
    /// harness.
    Explore(cmd::explore::ExploreCmd),
    /// Run wire-coverage-guided evolutionary fuzzing against an external harness.
    Fuzz(cmd::fuzz::FuzzCmd),
}

impl Command {
    const fn name(&self) -> &'static str {
        match self {
            Self::Doctor(_) => "doctor",
            Self::Proxy(_) => "proxy",
            Self::Replay(_) => "replay",
            Self::Verify(_) => "verify",
            Self::Inspect(_) => "inspect",
            Self::Diff(_) => "diff",
            Self::Sweep(_) => "sweep",
            Self::Shrink(_) => "shrink",
            Self::Explore(_) => "explore",
            Self::Fuzz(_) => "fuzz",
        }
    }

    fn is_streaming(&self) -> bool {
        match self {
            Self::Proxy(_) => true,
            Self::Replay(cmd) => !cmd.explicit_command && cmd.command.is_empty(),
            _ => false,
        }
    }
}

/// Inspects raw `argv` for a `replay` invocation and reports whether an explicit `--` command
/// separator was passed before any trailing harness tokens.
fn replay_has_explicit_separator(argv: &[std::ffi::OsString]) -> bool {
    let cli_cmd = Cli::command();
    let Some(replay_cmd) = cli_cmd.find_subcommand("replay") else {
        return false;
    };

    let value_flags: std::collections::BTreeSet<String> = replay_cmd
        .get_arguments()
        .filter(|arg| {
            arg.get_num_args()
                .is_some_and(|range| range.min_values() > 0)
        })
        .flat_map(|arg| {
            let mut names = Vec::new();
            if let Some(long) = arg.get_long() {
                names.push(format!("--{long}"));
            }
            if let Some(short) = arg.get_short() {
                names.push(format!("-{short}"));
            }
            names
        })
        .collect();

    let mut iter = argv.iter().skip(1);
    let found_replay = loop {
        let Some(token) = iter.next() else {
            return false;
        };
        if token == "--pretty" || token == "--compact" {
            continue;
        }
        break token == "replay";
    };

    if !found_replay {
        return false;
    }

    let mut expect_value = false;
    for token in iter {
        if expect_value {
            expect_value = false;
            continue;
        }
        if token == "--" {
            return true;
        }
        if let Some(s) = token.to_str()
            && !s.contains('=')
            && value_flags.contains(s)
        {
            expect_value = true;
        }
    }

    false
}

/// Parses CLI arguments while preserving whether `replay` received an explicit trailing `--`
/// separator (even with zero following command tokens).
pub(crate) fn try_parse_cli_from<I, T>(itr: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let argv: Vec<std::ffi::OsString> = itr.into_iter().map(Into::into).collect();
    let matches = Cli::command().try_get_matches_from(&argv)?;
    let explicit_replay_command =
        matches.subcommand_matches("replay").is_some() && replay_has_explicit_separator(&argv);

    if explicit_replay_command && let Some(sub) = matches.subcommand_matches("replay") {
        for flag in ["listen", "rpc_listen"] {
            if sub.value_source(flag) == Some(ValueSource::CommandLine) {
                let cli_flag = if flag == "rpc_listen" {
                    "--rpc-listen"
                } else {
                    "--listen"
                };
                return Err(Cli::command().error(
                    clap::error::ErrorKind::ArgumentConflict,
                    format!(
                        "the argument '{cli_flag} <{}>' cannot be used with '-- [COMMAND]...'",
                        flag.to_ascii_uppercase()
                    ),
                ));
            }
        }
    }

    let mut cli = Cli::from_arg_matches(&matches)?;

    if let Command::Replay(ref mut cmd) = cli.command {
        cmd.explicit_command = explicit_replay_command;
    }

    Ok(cli)
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let cli = try_parse_cli_from(std::env::args_os()).unwrap_or_else(|err| err.exit());
    let formatting = output::JsonFormatting::resolve(cli.pretty, cli.compact);
    let command_name = cli.command.name();
    let is_streaming = cli.command.is_streaming();

    let result = match cli.command {
        Command::Doctor(cmd) => cmd.run(formatting).await,
        Command::Proxy(cmd) => cmd.run().await,
        Command::Replay(cmd) => match cmd.into_parsed() {
            Ok(parsed) => parsed.run(formatting).await,
            Err(err) => Err(err),
        },
        Command::Verify(cmd) => cmd.run(formatting).await,
        Command::Inspect(cmd) => cmd.into_parsed().run(formatting),
        Command::Diff(cmd) => cmd.run(formatting),
        Command::Sweep(cmd) => cmd.run(formatting).await,
        Command::Shrink(cmd) => cmd.run(formatting).await,
        Command::Explore(cmd) => cmd.run(formatting).await,
        Command::Fuzz(cmd) => cmd.run(formatting).await,
    };

    match result {
        Ok(code) => code,
        Err(err) => {
            if is_streaming {
                let event = output::ServerEventEnvelopeJson::new(output::ServerEventJson::Error {
                    error: output::ErrorDetailJson {
                        code: err.error_code().to_owned(),
                        message: err.to_string(),
                    },
                });
                let _ = output::JsonFormatting::write_ndjson_line(&event);
            } else {
                let env =
                    output::ErrorEnvelopeJson::new(command_name, err.error_code(), err.to_string());
                let _ = formatting.write(&env);
            }

            err.exit_code()
        }
    }
}
