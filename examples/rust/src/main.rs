//! CLI runner for the five canonical `pgsim` PostgreSQL examples.
//!
//! Usage:
//! ```sh
//! cargo run --manifest-path examples/rust/Cargo.toml -- --scenario 01-lost-update --mode buggy
//! ```

use std::{env, str::FromStr};

use pgsim_examples::scenarios;

fn parse_args() -> Result<(scenarios::ScenarioKind, scenarios::Mode), scenarios::ScenarioError> {
    let mut args = env::args().skip(1);
    let mut scenario = None;
    let mut mode = None;

    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--scenario" => {
                let value = args.next().ok_or_else(|| {
                    scenarios::ScenarioError::InvalidArgument(
                        "missing value for --scenario".to_owned(),
                    )
                })?;
                scenario = Some(scenarios::ScenarioKind::from_str(&value)?);
            }
            "--mode" => {
                let value = args.next().ok_or_else(|| {
                    scenarios::ScenarioError::InvalidArgument("missing value for --mode".to_owned())
                })?;
                mode = Some(scenarios::Mode::from_str(&value)?);
            }
            other => {
                return Err(scenarios::ScenarioError::InvalidArgument(format!(
                    "unexpected argument `{other}` (expected `--scenario <name> --mode buggy|fixed`)"
                )));
            }
        }
    }

    let scenario = scenario.ok_or_else(|| {
        scenarios::ScenarioError::InvalidArgument(
            "missing required flag `--scenario <name>`".to_owned(),
        )
    })?;
    let mode = mode.ok_or_else(|| {
        scenarios::ScenarioError::InvalidArgument(
            "missing required flag `--mode buggy|fixed`".to_owned(),
        )
    })?;

    Ok((scenario, mode))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (scenario, mode) = parse_args()?;
    let pg = pgsim_testdb::TestPostgres::start().await?;
    let db = pg.handle();

    let result = scenarios::run_scenario(&db, scenario, mode).await;
    let shutdown = pg.shutdown().await;

    let outcome = result?;
    shutdown?;
    println!("{outcome}");

    Ok(())
}
