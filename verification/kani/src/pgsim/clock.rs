//! Bounded verification harnesses for [`pgsim_core::clock`] range bounds and monotonicity.

use pgsim_core::{clock, error};

fn check_timestamp_range_and_monotonicity(initial_raw: i64, delta_a: u64, delta_b: u64) {
    let parsed = clock::SimTimestamp::from_epoch_micros(initial_raw);
    let in_range = (clock::MIN_SIM_TIMESTAMP_MICROS..=clock::MAX_SIM_TIMESTAMP_MICROS)
        .contains(&initial_raw);

    assert_eq!(parsed.is_ok(), in_range);

    let Ok(initial) = parsed else {
        assert_eq!(
            parsed,
            Err(error::CoreError::InvalidTimestamp { micros: initial_raw })
        );
        return;
    };

    assert_eq!(initial.epoch_micros(), initial_raw);
    assert!(initial >= clock::SimTimestamp::UNIX_EPOCH);
    assert!(initial <= clock::SimTimestamp::MAX);

    let d1 = clock::ClockDelta::from_micros(delta_a);
    let d2 = clock::ClockDelta::from_micros(delta_b);
    let mut sim_clock = clock::SimClock::new(clock::ClockPolicy::Virtual(
        clock::VirtualClockConfig::new(initial, d2),
    ));

    assert_eq!(sim_clock.now(), Some(initial));

    match sim_clock.advance(d1) {
        Ok(after_d1) => {
            assert!(after_d1 >= initial);
            assert!(after_d1 <= clock::SimTimestamp::MAX);
            assert_eq!(sim_clock.now(), Some(after_d1));

            let cfg = sim_clock.config();
            assert_eq!(
                cfg,
                Some(clock::VirtualClockConfig::new(initial, d2))
            );

            match sim_clock.on_step_completed() {
                Ok(Some((step_delta, after_d2))) => {
                    assert_eq!(step_delta, d2);
                    assert!(after_d2 >= after_d1);
                    assert!(after_d2 <= clock::SimTimestamp::MAX);
                    assert_eq!(sim_clock.now(), Some(after_d2));
                }
                Ok(None) => {
                    assert_eq!(d2, clock::ClockDelta::ZERO);
                    assert_eq!(sim_clock.now(), Some(after_d1));
                }
                Err(error::CoreError::ClockOverflow) => {
                    assert_eq!(sim_clock.now(), Some(after_d1));
                }
                Err(_) => unreachable!(),
            }
        }
        Err(error::CoreError::ClockOverflow) => {
            assert_eq!(sim_clock.now(), Some(initial));
        }
        Err(_) => unreachable!(),
    }
}

#[cfg(kani)]
#[kani::proof]
fn clock_monotonicity_and_bounds() {
    let initial_raw: i64 = kani::any();
    let delta_a: u64 = kani::any();
    let delta_b: u64 = kani::any();

    check_timestamp_range_and_monotonicity(initial_raw, delta_a, delta_b);
}

#[cfg(kani)]
#[kani::proof]
fn wall_clock_rejects_advance() {
    let delta: u64 = kani::any();
    let mut wall = clock::SimClock::new(clock::ClockPolicy::WallClock);

    assert_eq!(wall.now(), None);
    assert_eq!(wall.config(), None);
    assert_eq!(
        wall.advance(clock::ClockDelta::from_micros(delta)),
        Err(error::CoreError::ClockNotVirtual)
    );
    assert_eq!(wall.on_step_completed(), Ok(None));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smoke_clock_bounds_and_monotonicity() {
        for initial in [
            -1,
            clock::MIN_SIM_TIMESTAMP_MICROS,
            clock::DEFAULT_INITIAL_EPOCH_MICROS,
            clock::MAX_SIM_TIMESTAMP_MICROS,
            clock::MAX_SIM_TIMESTAMP_MICROS + 1,
        ] {
            for delta_a in [0, 1, 1_000_000, u64::MAX] {
                for delta_b in [0, 5, u64::MAX] {
                    check_timestamp_range_and_monotonicity(initial, delta_a, delta_b);
                }
            }
        }

        let mut wall = clock::SimClock::new(clock::ClockPolicy::WallClock);
        assert_eq!(
            wall.advance(clock::ClockDelta::from_micros(1)),
            Err(error::CoreError::ClockNotVirtual)
        );
        assert_eq!(wall.on_step_completed(), Ok(None));
    }
}
