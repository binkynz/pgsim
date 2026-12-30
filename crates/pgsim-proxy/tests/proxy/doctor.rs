//! Doctor preflight verification against an ephemeral real PostgreSQL instance.

use pgsim_proxy::{
    config,
    pg_control::{self, ControlBackend},
};

#[tokio::test]
async fn doctor_passes_on_test_postgres_defaults() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let control = pg_control::ControlPg::connect(&upstream).await.unwrap();

        let report = control.doctor().await.unwrap();
        assert!(report.is_healthy(), "checks: {:?}", report.checks);

        for name in [
            "autovacuum",
            "max_parallel_workers_per_gather",
            "deadlock_timeout",
            "transaction_isolation",
            "pg_stat_activity_and_blocking_pids",
        ] {
            let check = report
                .checks
                .iter()
                .find(|c| c.name == name)
                .unwrap_or_else(|| panic!("missing doctor check {name}"));
            assert_eq!(
                check.status,
                pg_control::DoctorStatus::Pass,
                "check {name} failed: {}",
                check.detail
            );
        }

        let app_name: String = control
            .client()
            .query_one("SHOW application_name", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(app_name, pgsim_proxy::config::CONTROL_APPLICATION_NAME);
    })
    .await
    .unwrap();
}
