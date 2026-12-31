//! Real-PostgreSQL integration tests for cross-service external effect boundaries.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use pgsim::{ExternalFault, ExternalStepOutcome, ScheduledExternalFault, core::trace, prelude::*};

const SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ext_orders (\
        id serial PRIMARY KEY, \
        worker text NOT NULL\
    );";

const RESET_SQL: &str = "TRUNCATE TABLE ext_orders;";

#[tokio::test]
async fn dpor_interleaves_same_label_and_prunes_disjoint_external_effects() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let same_orders = Arc::new(std::sync::Mutex::new(Vec::<Vec<WorkerId>>::new()));

        let same_scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(Seed(501))
            .setup_sql(SETUP_SQL)
            .reset_sql(RESET_SQL)
            .worker_at(1u32, move |worker| async move {
                let outcome = worker.external_step("charge_stripe").await?;
                assert_eq!(outcome, ExternalStepOutcome::Proceed);
                let client = worker.connect().await?;
                client
                    .execute(
                        "INSERT INTO ext_orders (worker) VALUES ($1)",
                        &[&worker.application_name()],
                    )
                    .await?;
                Ok(())
            })
            .unwrap()
            .worker_at(2u32, move |worker| async move {
                let outcome = worker.external_step("charge_stripe").await?;
                assert_eq!(outcome, ExternalStepOutcome::Proceed);
                let client = worker.connect().await?;
                client
                    .execute(
                        "INSERT INTO ext_orders (worker) VALUES ($1)",
                        &[&worker.application_name()],
                    )
                    .await?;
                Ok(())
            })
            .unwrap();

        let same_out = same_scenario
            .explore()
            .max_dpor_runs(nz!(16))
            .check({
                let orders = Arc::clone(&same_orders);
                move |ctx| {
                    let ext_order: Vec<WorkerId> = ctx
                        .outcome()
                        .trace()
                        .events()
                        .iter()
                        .filter_map(|event| match event {
                            trace::TraceEvent::Step {
                                worker,
                                meta: Some(meta),
                                ..
                            } if meta
                                .external
                                .as_ref()
                                .is_some_and(|ext| ext.label.as_str() == "charge_stripe") =>
                            {
                                Some(*worker)
                            }
                            _ => None,
                        })
                        .collect();
                    orders.lock().unwrap().push(ext_order);
                    async { Ok(()) }
                }
            })
            .await
            .unwrap();
        same_out.assert_passed();
        let observed_orders = same_orders.lock().unwrap().clone();
        assert!(
            observed_orders.contains(&vec![WorkerId(1), WorkerId(2)])
                && observed_orders.contains(&vec![WorkerId(2), WorkerId(1)]),
            "DPOR must explore both orders of conflicting same-label external steps (observed={observed_orders:?}, outcome={same_out:?})"
        );

        let disjoint_runs = Arc::new(AtomicUsize::new(0));
        let disjoint_scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(Seed(502))
            .worker_at(1u32, move |worker| async move {
                let _ = worker.external_step("send_email").await?;
                Ok(())
            })
            .unwrap()
            .worker_at(2u32, move |worker| async move {
                let _ = worker.external_step("write_metrics").await?;
                Ok(())
            })
            .unwrap();

        let disjoint_out = disjoint_scenario
            .explore()
            .max_dpor_runs(nz!(16))
            .check({
                let runs = Arc::clone(&disjoint_runs);
                move |_ctx| {
                    runs.fetch_add(1, Ordering::SeqCst);
                    async { Ok(()) }
                }
            })
            .await
            .unwrap();
        disjoint_out.assert_passed();
        assert_eq!(
            disjoint_runs.load(Ordering::SeqCst),
            1,
            "DPOR must prune commuting disjoint-label external steps to 1 run"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn external_fault_injection_persists_in_trace_and_replays_deterministically() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let charge_label = EffectLabel::new("charge_stripe").unwrap();
        let scheduled = ScheduledExternalFault {
            worker: WorkerId(1),
            occurrence: pgsim::core::ids::SiteIndex(0),
            label: Some(charge_label),
            fault: ExternalFault::AmbiguousOutcome,
        };
        let observed = Arc::new(std::sync::Mutex::new(Vec::<ExternalStepOutcome>::new()));

        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(Seed(503))
            .setup_sql(SETUP_SQL)
            .reset_sql(RESET_SQL)
            .worker_at(1u32, {
                let observed = Arc::clone(&observed);
                move |worker| {
                    let observed = Arc::clone(&observed);
                    async move {
                        let first = worker.external_step("charge_stripe").await?;
                        let second = worker.external_step("charge_stripe").await?;
                        let mut guard = observed.lock().unwrap();
                        guard.push(first);
                        guard.push(second);
                        Ok(())
                    }
                }
            })
            .unwrap();

        let first_run = scenario
            .clone()
            .external_fault(scheduled)
            .run()
            .await
            .unwrap();
        assert_eq!(
            *observed.lock().unwrap(),
            vec![
                ExternalStepOutcome::InjectFault {
                    fault: ExternalFault::AmbiguousOutcome
                },
                ExternalStepOutcome::Proceed,
            ]
        );

        let json = first_run.broker.trace.to_json().unwrap();
        let parsed = trace::Trace::from_json(&json).unwrap();
        let reconstructed = parsed.to_external_fault_plan().unwrap();
        assert_eq!(reconstructed.scheduled().len(), 1);
        assert_eq!(
            reconstructed.scheduled()[0].fault,
            ExternalFault::AmbiguousOutcome
        );

        observed.lock().unwrap().clear();
        // Replay on the base scenario (without external_fault configured) must still restore the
        // fault plan directly from the recorded trace.
        let replayed = scenario.replay(&parsed).await.unwrap();
        assert_eq!(
            *observed.lock().unwrap(),
            vec![
                ExternalStepOutcome::InjectFault {
                    fault: ExternalFault::AmbiguousOutcome
                },
                ExternalStepOutcome::Proceed,
            ]
        );
        assert_eq!(replayed.broker.trace.events(), parsed.events());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn closing_db_connection_does_not_cancel_pending_external_step_waiter() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let ext_outcome = Arc::new(std::sync::Mutex::new(None));

        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(Seed(504))
            .setup_sql(SETUP_SQL)
            .reset_sql(RESET_SQL)
            .worker_at(1u32, {
                let ext_outcome = Arc::clone(&ext_outcome);
                move |worker| {
                    let ext_outcome = Arc::clone(&ext_outcome);
                    async move {
                        let client = worker.connect().await?;
                        client
                            .execute(
                                "INSERT INTO ext_orders (worker) VALUES ($1)",
                                &[&worker.application_name()],
                            )
                            .await?;
                        drop(client);

                        let outcome = worker.external_step("notify_webhook").await?;
                        *ext_outcome.lock().unwrap() = Some(outcome);
                        Ok(())
                    }
                }
            })
            .unwrap();

        let _ = scenario.run().await.unwrap();
        assert_eq!(
            *ext_outcome.lock().unwrap(),
            Some(ExternalStepOutcome::Proceed)
        );
    })
    .await
    .unwrap();
}
