//! Conformance suite proving all five canonical PostgreSQL scenarios reproduce under
//! `Mode::Buggy` and pass under `Mode::Fixed`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use pgsim_examples::scenarios;

async fn assert_reproduced(scenario: scenarios::ScenarioKind, expected_substring: &'static str) {
    pgsim_testdb::TestPostgres::with_db(move |db| async move {
        let outcome = scenarios::run_scenario(&db, scenario, scenarios::Mode::Buggy)
            .await
            .unwrap();

        match outcome {
            scenarios::ScenarioOutcome::Reproduced { detail, .. } => {
                assert!(
                    detail.contains(expected_substring),
                    "{scenario} buggy detail `{detail}` missing `{expected_substring}`"
                );
            }
            other => panic!("expected {scenario} buggy mode to reproduce, got {other}"),
        }
    })
    .await
    .unwrap();
}

async fn assert_passed(scenario: scenarios::ScenarioKind) {
    pgsim_testdb::TestPostgres::with_db(move |db| async move {
        let outcome = scenarios::run_scenario(&db, scenario, scenarios::Mode::Fixed)
            .await
            .unwrap();

        assert!(
            matches!(outcome, scenarios::ScenarioOutcome::Passed { .. }),
            "expected {scenario} fixed mode to pass, got {outcome}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scenario_01_lost_update_buggy() {
    assert_reproduced(scenarios::ScenarioKind::LostUpdate, "lost update").await;
}

#[tokio::test]
async fn scenario_01_lost_update_fixed() {
    assert_passed(scenarios::ScenarioKind::LostUpdate).await;
}

#[tokio::test]
async fn scenario_02_write_skew_buggy() {
    assert_reproduced(scenarios::ScenarioKind::WriteSkew, "write skew").await;
}

#[tokio::test]
async fn scenario_02_write_skew_fixed() {
    assert_passed(scenarios::ScenarioKind::WriteSkew).await;
}

#[tokio::test]
async fn scenario_03_ambiguous_commit_buggy() {
    assert_reproduced(scenarios::ScenarioKind::AmbiguousCommit, "duplicate").await;
}

#[tokio::test]
async fn scenario_03_ambiguous_commit_fixed() {
    assert_passed(scenarios::ScenarioKind::AmbiguousCommit).await;
}

#[tokio::test]
async fn scenario_04_timeout_recovery_buggy() {
    assert_reproduced(scenarios::ScenarioKind::TimeoutRecovery, "25P02").await;
}

#[tokio::test]
async fn scenario_04_timeout_recovery_fixed() {
    assert_passed(scenarios::ScenarioKind::TimeoutRecovery).await;
}

#[tokio::test]
async fn scenario_05_failover_readonly_buggy() {
    assert_reproduced(scenarios::ScenarioKind::FailoverReadonly, "25006").await;
}

#[tokio::test]
async fn scenario_05_failover_readonly_fixed() {
    assert_passed(scenarios::ScenarioKind::FailoverReadonly).await;
}
