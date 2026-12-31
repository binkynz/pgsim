//! Real-PostgreSQL integration tests for deterministic SQL virtual clocks.

use pgsim::{ClockDelta, ClockPolicy, SimTimestamp, VirtualClockConfig, core::trace, prelude::*};

const LEASE_SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS clock_leases (\
        name text PRIMARY KEY, \
        owner text NOT NULL, \
        fence bigint NOT NULL, \
        expires_at timestamptz NOT NULL\
    ); \
    CREATE TABLE IF NOT EXISTS clock_writes (\
        id serial PRIMARY KEY, \
        owner text NOT NULL, \
        fence bigint NOT NULL\
    ); \
    CREATE TABLE IF NOT EXISTS clock_ssi_items (\
        id int PRIMARY KEY, \
        val int NOT NULL\
    );";

const LEASE_RESET_SQL: &str = "\
    TRUNCATE TABLE clock_leases, clock_writes, clock_ssi_items; \
    INSERT INTO clock_ssi_items (id, val) VALUES (1, 10), (2, 20);";

#[tokio::test]
async fn virtual_clock_controls_now_and_clock_timestamp_in_prepared_and_ssi_tx() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let initial = SimTimestamp::from_epoch_secs(1_700_000_000).unwrap();
        let cfg = VirtualClockConfig::new(initial, ClockDelta::ZERO);

        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(Seed(301))
            .virtual_clock(cfg)
            .setup_sql(LEASE_SETUP_SQL)
            .reset_sql(LEASE_RESET_SQL)
            .worker(move |worker| async move {
                let client = worker.connect().await?;
                let stmt = client
                    .prepare(
                        "SELECT \
                             (EXTRACT(EPOCH FROM NOW()) * 1000000)::bigint, \
                             (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint",
                    )
                    .await?;
                let table_stmt = client
                    .prepare(
                        "SELECT \
                             (EXTRACT(EPOCH FROM NOW()) * 1000000)::bigint, \
                             (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint, \
                             val \
                         FROM clock_ssi_items WHERE id = 1",
                    )
                    .await?;

                let row0 = client.query_one(&stmt, &[]).await?;
                let now0: i64 = row0.get(0);
                let ct0: i64 = row0.get(1);
                assert_eq!(now0, initial.epoch_micros());
                assert_eq!(ct0, initial.epoch_micros());
                assert_eq!(worker.clock_now().await?, initial);

                let expected1 = worker
                    .advance_clock(ClockDelta::from_secs(45).unwrap())
                    .await?;
                let row1 = client.query_one(&stmt, &[]).await?;
                assert_eq!(row1.get::<_, i64>(0), expected1.epoch_micros());
                assert_eq!(row1.get::<_, i64>(1), expected1.epoch_micros());

                // Verify SERIALIZABLE transaction sees initial virtual time with zero SSI failure,
                // stays isolated during concurrent advance_clock(), and a subsequent SERIALIZABLE
                // transaction immediately observes the new timestamp.
                client
                    .batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
                    .await?;
                let row_rr = client.query_one(&table_stmt, &[]).await?;
                assert_eq!(row_rr.get::<_, i64>(0), expected1.epoch_micros());
                assert_eq!(row_rr.get::<_, i64>(1), expected1.epoch_micros());

                let expected2 = worker
                    .advance_clock(ClockDelta::from_millis(250).unwrap())
                    .await?;
                client.batch_execute("COMMIT").await?;

                client
                    .batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
                    .await?;
                let row_rr2 = client.query_one(&table_stmt, &[]).await?;
                assert_eq!(row_rr2.get::<_, i64>(0), expected2.epoch_micros());
                assert_eq!(row_rr2.get::<_, i64>(1), expected2.epoch_micros());
                client.batch_execute("COMMIT").await?;

                // REPEATABLE READ also observes updated time across transactions.
                client
                    .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
                    .await?;
                let row_rep = client.query_one(&stmt, &[]).await?;
                assert_eq!(row_rep.get::<_, i64>(0), expected2.epoch_micros());
                assert_eq!(row_rep.get::<_, i64>(1), expected2.epoch_micros());
                client.batch_execute("COMMIT").await?;

                Ok(())
            });

        let outcome = scenario.run().await.unwrap();
        let recorded = &outcome.broker.trace;

        assert_eq!(recorded.clock(), Some(cfg));
        assert_eq!(recorded.summary().clock_advance_count, 2);

        // Verify JSON round-trip and strict replay restore virtual time automatically.
        let json = recorded.to_json().unwrap();
        let parsed = trace::Trace::from_json(&json).unwrap();
        assert_eq!(parsed.clock(), Some(cfg));

        let replayed = scenario.replay(&parsed).await.unwrap();
        assert_eq!(replayed.broker.trace.clock(), Some(cfg));
        assert_eq!(replayed.broker.trace.summary().clock_advance_count, 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn step_advance_advances_virtual_clock_and_records_trace_events() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let initial = SimTimestamp::from_epoch_secs(1_700_000_100).unwrap();
        let step_delta = ClockDelta::from_secs(5).unwrap();
        let cfg = VirtualClockConfig::new(initial, step_delta);

        let scenario = Scenario::connect(db.database_url())
            .unwrap()
            .seed(Seed(302))
            .virtual_clock(cfg)
            .setup_sql(LEASE_SETUP_SQL)
            .reset_sql(LEASE_RESET_SQL)
            .worker(move |worker| async move {
                let client = worker.connect().await?;
                let mut seen = Vec::new();

                for _ in 0..3 {
                    let row = client
                        .query_one("SELECT (EXTRACT(EPOCH FROM NOW()) * 1000000)::bigint", &[])
                        .await?;
                    seen.push(row.get::<_, i64>(0));
                }

                // Each completed step advances virtual time by +5s before the next step runs.
                assert_eq!(seen[1] - seen[0], step_delta.as_micros() as i64);
                assert_eq!(seen[2] - seen[1], step_delta.as_micros() as i64);

                Ok(())
            });

        let outcome = scenario.run().await.unwrap();
        let summary = outcome.broker.trace.summary();

        assert_eq!(outcome.broker.trace.clock(), Some(cfg));
        assert!(summary.clock_advance_count >= 3);
        assert!(outcome.broker.trace.events().iter().any(|ev| matches!(
            ev,
            trace::TraceEvent::ClockAdvanced {
                worker: None,
                delta_us,
                ..
            } if *delta_us == step_delta
        )));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explore_catches_lease_expiry_race_without_sleeps() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let initial = SimTimestamp::from_epoch_secs(1_700_000_000).unwrap();
        let cfg = VirtualClockConfig::new(initial, ClockDelta::ZERO);

        let buggy = Scenario::connect(db.database_url())
            .unwrap()
            .seed(Seed(303))
            .clock(ClockPolicy::Virtual(cfg))
            .setup_sql(LEASE_SETUP_SQL)
            .reset_sql(LEASE_RESET_SQL)
            .worker(|worker| async move {
                let client = worker.connect().await?;
                let owner = worker.application_name().to_owned();

                // Acquire 10s lease if absent or expired.
                let row = client
                    .query_one(
                        "INSERT INTO clock_leases (name, owner, fence, expires_at) \
                         VALUES ('job', $1, 1, NOW() + INTERVAL '10 seconds') \
                         ON CONFLICT (name) DO UPDATE \
                           SET owner = EXCLUDED.owner, \
                               fence = clock_leases.fence + 1, \
                               expires_at = EXCLUDED.expires_at \
                           WHERE clock_leases.expires_at <= NOW() \
                         RETURNING fence",
                        &[&owner],
                    )
                    .await?;
                let fence: i64 = row.get(0);

                // Worker 1 pauses past its lease TTL in virtual time (zero real sleep).
                worker
                    .advance_clock(ClockDelta::from_secs(15).unwrap())
                    .await?;

                // Bug: writes without verifying the fencing token!
                client
                    .execute(
                        "INSERT INTO clock_writes (owner, fence) VALUES ($1, $2)",
                        &[&owner, &fence],
                    )
                    .await?;

                Ok(())
            })
            .worker(|worker| async move {
                let client = worker.connect().await?;
                let owner = worker.application_name().to_owned();

                // Only attempts takeover once virtual time passes expiry.
                let maybe = client
                    .query_opt(
                        "UPDATE clock_leases \
                         SET owner = $1, fence = fence + 1, expires_at = NOW() + INTERVAL '10 seconds' \
                         WHERE name = 'job' AND expires_at <= NOW() \
                         RETURNING fence",
                        &[&owner],
                    )
                    .await?;

                if let Some(row) = maybe {
                    let fence: i64 = row.get(0);
                    client
                        .execute(
                            "INSERT INTO clock_writes (owner, fence) VALUES ($1, $2)",
                            &[&owner, &fence],
                        )
                        .await?;
                }

                Ok(())
            });

        let found = buggy
            .explore()
            .choices(ChoiceBounds::default())
            .max_dpor_runs(nz!(16))
            .check(|ctx| async move {
                let client = ctx.connect().await?;
                let rows = client
                    .query(
                        "SELECT owner, fence FROM clock_writes ORDER BY id",
                        &[],
                    )
                    .await?;

                // Stale lease holder (fence 1) must never write after fence 2 took over.
                let fences: Vec<i64> = rows.iter().map(|r| r.get(1)).collect();
                if fences.len() == 2 && fences[0] > fences[1] {
                    return ctx.fail(format!("stale lease write committed: fences={fences:?}"));
                }

                Ok(())
            })
            .await
            .unwrap();

        assert!(
            matches!(found, ExploreOutcome::FailureFound { .. }),
            "expected explore() to catch lease-expiry race, got {found:?}"
        );
    })
    .await
    .unwrap();
}
