//! Cross-service transactional outbox showcase:
//! 1. Models a payment service calling Stripe via `worker.external_step("charge_stripe")` and
//!    injects `ExternalFault::AmbiguousOutcome` on the first charge attempt.
//! 2. The buggy implementation charges Stripe directly before committing the order row, retries on
//!    ambiguous outcome without an idempotency key, and double-charges the customer.
//! 3. The fixed implementation writes an order + outbox row atomically in PostgreSQL and dispatches
//!    Stripe charges with a stable idempotency key, preventing double charges across replay.
//!
//! Run with:
//! ```sh
//! cargo run -p pgsim-examples --example outbox_payment
//! ```

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, PoisonError},
};

use pgsim::{
    BoxResult, ExternalFault, ExternalStepOutcome, ScheduledExternalFault, core::ids, prelude::*,
};

const SEED: Seed = Seed(801);
const ORDER_KEY: &str = "order-42";

const SETUP_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS ex_orders (\
        order_key text PRIMARY KEY, \
        status text NOT NULL\
    ); \
    CREATE TABLE IF NOT EXISTS ex_outbox (\
        order_key text PRIMARY KEY, \
        idempotency_key text NOT NULL, \
        dispatched boolean NOT NULL DEFAULT false\
    );";

const RESET_SQL: &str = "TRUNCATE TABLE ex_orders, ex_outbox;";

/// In-memory stand-in for an external payment gateway tracking charges and idempotency keys.
#[derive(Default)]
struct FakeStripe {
    charge_count: usize,
    seen_keys: BTreeSet<String>,
}

impl FakeStripe {
    fn reset(&mut self) {
        self.charge_count = 0;
        self.seen_keys.clear();
    }

    fn charge_blind(&mut self) {
        self.charge_count += 1;
    }

    fn charge_idempotent(&mut self, key: &str) {
        if self.seen_keys.insert(key.to_owned()) {
            self.charge_count += 1;
        }
    }
}

#[derive(Clone, Copy)]
enum Strategy {
    DirectChargeWithoutKey,
    OutboxWithIdempotencyKey,
}

fn build_scenario(
    db: &pgsim_testdb::TestDb,
    stripe: Arc<Mutex<FakeStripe>>,
    strategy: Strategy,
) -> Result<Scenario, SimError> {
    let scenario = Scenario::connect(db.database_url())?
        .seed(SEED)
        .setup_sql(SETUP_SQL)
        .reset_sql(RESET_SQL)
        .worker_at(1u32, move |worker| {
            let stripe = Arc::clone(&stripe);
            async move {
                let client = worker.connect().await?;
                stripe
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .reset();

                match strategy {
                    Strategy::DirectChargeWithoutKey => {
                        for _attempt in 0..2 {
                            let step = worker.external_step("charge_stripe").await?;
                            // Charge executes on Stripe before the caller knows the response.
                            stripe
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .charge_blind();

                            if matches!(step, ExternalStepOutcome::Proceed) {
                                client
                                    .execute(
                                        "INSERT INTO ex_orders (order_key, status) \
                                         VALUES ($1, 'paid') \
                                         ON CONFLICT (order_key) DO NOTHING",
                                        &[&ORDER_KEY],
                                    )
                                    .await?;
                                break;
                            }
                        }
                    }
                    Strategy::OutboxWithIdempotencyKey => {
                        let idem_key = format!("idem:{ORDER_KEY}");
                        client.batch_execute("BEGIN").await?;
                        client
                            .execute(
                                "INSERT INTO ex_orders (order_key, status) \
                                 VALUES ($1, 'pending') \
                                 ON CONFLICT (order_key) DO NOTHING",
                                &[&ORDER_KEY],
                            )
                            .await?;
                        client
                            .execute(
                                "INSERT INTO ex_outbox (order_key, idempotency_key) \
                                 VALUES ($1, $2) \
                                 ON CONFLICT (order_key) DO NOTHING",
                                &[&ORDER_KEY, &idem_key],
                            )
                            .await?;
                        client.batch_execute("COMMIT").await?;

                        for _attempt in 0..2 {
                            let step = worker.external_step("charge_stripe").await?;
                            // Idempotency key deduplicates retries even after ambiguous outcomes.
                            stripe
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .charge_idempotent(&idem_key);

                            if matches!(step, ExternalStepOutcome::Proceed) {
                                client
                                    .execute(
                                        "UPDATE ex_outbox SET dispatched = true \
                                         WHERE order_key = $1",
                                        &[&ORDER_KEY],
                                    )
                                    .await?;
                                client
                                    .execute(
                                        "UPDATE ex_orders SET status = 'paid' \
                                         WHERE order_key = $1",
                                        &[&ORDER_KEY],
                                    )
                                    .await?;
                                break;
                            }
                        }
                    }
                }

                Ok(())
            }
        })?;

    Ok(scenario)
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let fault = ScheduledExternalFault {
            worker: WorkerId(1),
            occurrence: ids::SiteIndex(0),
            label: Some(EffectLabel::new("charge_stripe")?),
            fault: ExternalFault::AmbiguousOutcome,
        };

        let buggy_stripe = Arc::new(Mutex::new(FakeStripe::default()));
        let buggy_scenario = build_scenario(
            &db,
            Arc::clone(&buggy_stripe),
            Strategy::DirectChargeWithoutKey,
        )?
        .external_fault(fault);
        let buggy_out = buggy_scenario
            .explore()
            .max_dpor_runs(nz!(8))
            .check({
                let stripe = Arc::clone(&buggy_stripe);
                move |ctx| {
                    let count = stripe
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .charge_count;
                    async move { ctx.ensure_eq(count, 1, "double charge detected") }
                }
            })
            .await?;

        let failing_trace = match buggy_out {
            ExploreOutcome::FailureFound {
                outcome, reason, ..
            } => {
                println!("1. Caught buggy payment double-charge: {reason}");
                outcome.broker.trace
            }
            other => {
                return Err(format!("expected FailureFound, got {other:?}").into());
            }
        };

        let fixed_stripe = Arc::new(Mutex::new(FakeStripe::default()));
        let fixed_scenario = build_scenario(
            &db,
            Arc::clone(&fixed_stripe),
            Strategy::OutboxWithIdempotencyKey,
        )?;
        fixed_scenario
            .replay(&failing_trace)
            .divergence(ReplayDivergence::Fallback)
            .await?;
        let fixed_charges = fixed_stripe
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .charge_count;
        if fixed_charges != 1 {
            return Err(format!(
                "expected exactly 1 charge with outbox+idempotency key, got {fixed_charges}"
            )
            .into());
        }
        println!(
            "2. Verified fixed outbox + idempotency-key replay: exactly {fixed_charges} charge"
        );

        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
}
