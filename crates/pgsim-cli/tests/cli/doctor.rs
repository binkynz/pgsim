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

        let raw: serde_json::Value = serde_json::from_str(&stdout).unwrap();
        assert!(
            raw["data"].get("healthy").is_none(),
            "doctor data must not duplicate outer outcome as healthy bool"
        );
        let env: output::CommandEnvelope<output::DoctorOutputJson> =
            serde_json::from_value(raw).unwrap();
        assert_eq!(env.schema_version, output::CLI_SCHEMA_VERSION);
        assert_eq!(env.command, "doctor");
        assert_eq!(env.outcome, "healthy");
        assert!(!env.data.checks.is_empty());
        assert!(env.data.checks.iter().all(|check| !check.name.is_empty()));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn doctor_accepts_database_url_env_fallback_and_compact_flag() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let url = db.database_url().to_owned();

        let out = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_pgsim"))
                .env("DATABASE_URL", &url)
                .args(["doctor", "--compact"])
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
    })
    .await
    .unwrap();
}

#[test]
fn doctor_rejects_removed_json_flag() {
    let out = Command::new(env!("CARGO_BIN_EXE_pgsim"))
        .args([
            "doctor",
            "--upstream",
            "postgres://postgres@127.0.0.1:1/postgres",
            "--json",
        ])
        .output()
        .unwrap();

    assert_eq!(out.status.code(), Some(2));
}
