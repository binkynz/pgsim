//! Integration tests for [`pgsim::suite::TraceSuite`] and [`pgsim::scenario::Scenario::replay_dir`].

use std::{
    fs,
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
};

use pgsim::{
    core::{ids, policy, trace},
    error,
    scenario::{ReplayDivergence, Scenario, SuiteStopPolicy},
    suite, trace_io,
};

static SUITE_TEST_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let seq = SUITE_TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("pgsim_sdk_suite_{label}_{}_{seq}", process::id()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn choice_trace(seed: u64, value: usize) -> trace::Trace {
    let w1 = ids::WorkerId(1);
    let decision = pgsim::core::choice::ChoiceDecision::new(
        pgsim::core::choice::ChoiceIndex(0),
        w1,
        pgsim::core::choice::ChoiceDomain::new(2).unwrap(),
        pgsim::core::choice::ChoiceValue(value),
    )
    .unwrap();

    trace::Trace::new(
        ids::Seed(seed),
        policy::ExplorationMode::Scripted,
        vec![w1],
        Vec::new(),
        vec![trace::TraceEvent::ChoiceMade {
            step: ids::StepIndex(0),
            decision,
        }],
    )
    .unwrap()
}

#[tokio::test]
async fn replay_dir_rejects_empty_dir_before_connecting() {
    let dir = TempDirGuard::new("empty");
    let scenario = Scenario::connect("postgres://postgres@127.0.0.1:1/postgres")
        .unwrap()
        .worker(|_| async { Ok(()) });

    let err = scenario.replay_dir(dir.path()).await.unwrap_err();
    assert!(matches!(
        err,
        error::SimError::TraceLoadFailed(error::TraceSuiteLoadError::EmptyDir { .. })
    ));
}

#[tokio::test]
async fn replay_dir_and_replay_suite_run_against_real_postgres() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let pass_dir = TempDirGuard::new("pass");
        trace_io::save_trace(pass_dir.path().join("01-zero.trace"), &choice_trace(1, 0)).unwrap();
        trace_io::save_trace(pass_dir.path().join("02-one.trace"), &choice_trace(2, 1)).unwrap();

        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .setup_sql(
                "CREATE TABLE IF NOT EXISTS sdk_suite_log (id bigserial PRIMARY KEY, chosen int NOT NULL);",
            )
            .reset_sql("TRUNCATE TABLE sdk_suite_log;")
            .worker(|worker| async move {
                let picked = worker.any_range(0..2).await?;
                let client = worker.connect().await?;
                client
                    .execute(
                        "INSERT INTO sdk_suite_log (chosen) VALUES ($1)",
                        &[&i32::try_from(picked).unwrap()],
                    )
                    .await?;
                Ok(())
            });

        let passed = scenario
            .replay_dir(pass_dir.path())
            .divergence(ReplayDivergence::Fallback)
            .check(|ctx| async move {
                let count: i64 = ctx.query_scalar("SELECT count(*) FROM sdk_suite_log").await?;
                ctx.ensure_eq(count, 1, "expected exactly one row per trace")
            })
            .await
            .unwrap();
        passed.assert_passed();
        assert!(matches!(
            passed,
            suite::SuiteOutcome::AllPassed { traces_replayed } if traces_replayed.get() == 2
        ));

        let loaded = suite::TraceSuite::load_dir(pass_dir.path()).unwrap();
        let failed_all = scenario
            .replay_suite(&loaded)
            .divergence(ReplayDivergence::Fallback)
            .stop_policy(SuiteStopPolicy::RunAll)
            .check(|ctx| async move {
                let chosen: i32 = ctx
                    .query_scalar("SELECT chosen FROM sdk_suite_log LIMIT 1")
                    .await?;
                ctx.ensure_eq(chosen, 0, "expected choice 0")
            })
            .await
            .unwrap();
        assert!(!failed_all.is_passed());
        match failed_all {
            suite::SuiteOutcome::Failed {
                traces_replayed,
                failures,
            } => {
                assert_eq!(traces_replayed.get(), 2);
                assert_eq!(failures.len().get(), 1);
                assert_eq!(failures.first().name(), "02-one.trace");
                assert!(matches!(
                    failures.first().kind(),
                    suite::TraceFailureKind::InvariantViolated { .. }
                ));
            }
            other => panic!("expected Failed, got {other:?}"),
        }

        let mixed_dir = TempDirGuard::new("fail_fast");
        trace_io::save_trace(mixed_dir.path().join("01-fail.trace"), &choice_trace(10, 1)).unwrap();
        trace_io::save_trace(mixed_dir.path().join("02-fail.trace"), &choice_trace(11, 1)).unwrap();

        let failed_fast = scenario
            .replay_dir(mixed_dir.path())
            .divergence(ReplayDivergence::Fallback)
            .stop_policy(SuiteStopPolicy::FailFast)
            .check(|ctx| async move {
                let chosen: i32 = ctx
                    .query_scalar("SELECT chosen FROM sdk_suite_log LIMIT 1")
                    .await?;
                ctx.ensure_eq(chosen, 0, "expected choice 0")
            })
            .await
            .unwrap();
        match failed_fast {
            suite::SuiteOutcome::Failed {
                traces_replayed,
                failures,
            } => {
                assert_eq!(traces_replayed.get(), 1);
                assert_eq!(failures.len().get(), 1);
                assert_eq!(failures.first().name(), "01-fail.trace");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    })
    .await
    .unwrap();
}
