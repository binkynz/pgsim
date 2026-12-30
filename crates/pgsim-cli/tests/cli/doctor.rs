//! Integration tests for `pgsim doctor`.

use std::process::Command;

use crate::output;

#[tokio::test]
async fn doctor_passes_against_real_postgres() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();

        let out = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_pgsim"))
                .args(["doctor", "--upstream", &url])
                .output()
                .unwrap()
        })
        .await
        .unwrap();

        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "expected exit 0, got {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
            out.status
        );

        let env: output::CommandEnvelope<output::DoctorOutputJson> =
            serde_json::from_str(&stdout).unwrap();
        assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
        assert_eq!(env.command, "doctor");
        assert_eq!(env.outcome, "healthy");
        assert!(env.payload.healthy);
        assert!(!env.payload.checks.is_empty());
        assert!(
            env.payload
                .checks
                .iter()
                .all(|check| !check.name.is_empty() && !check.status.as_lower().is_empty())
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn doctor_json_flag_remains_accepted_and_outputs_typed_envelope() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();

        let out = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_pgsim"))
                .args(["doctor", "--upstream", &url, "--json", "--compact"])
                .output()
                .unwrap()
        })
        .await
        .unwrap();

        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "expected exit 0, got {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
            out.status
        );
        assert_eq!(stdout.lines().count(), 1, "expected compact single line");

        let env: output::CommandEnvelope<output::DoctorOutputJson> =
            serde_json::from_str(&stdout).unwrap();
        assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
        assert_eq!(env.command, "doctor");
        assert_eq!(env.outcome, "healthy");
        assert!(env.payload.healthy);
    })
    .await
    .unwrap();
}
