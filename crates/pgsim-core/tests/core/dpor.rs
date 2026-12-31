use std::collections::BTreeSet;

use pgsim_core::{error, ids, policy};

use crate::common;

const ALL_MODES: [policy::dpor::dependence::PgLockMode; 8] = [
    policy::dpor::dependence::PgLockMode::AccessShare,
    policy::dpor::dependence::PgLockMode::RowShare,
    policy::dpor::dependence::PgLockMode::RowExclusive,
    policy::dpor::dependence::PgLockMode::ShareUpdateExclusive,
    policy::dpor::dependence::PgLockMode::Share,
    policy::dpor::dependence::PgLockMode::ShareRowExclusive,
    policy::dpor::dependence::PgLockMode::Exclusive,
    policy::dpor::dependence::PgLockMode::AccessExclusive,
];

#[test]
fn pg_lock_mode_name_round_trip_and_conflict_matrix() {
    for mode in ALL_MODES {
        let name = mode.pg_name();

        assert_eq!(
            policy::dpor::dependence::PgLockMode::from_pg_name(name),
            Some(mode)
        );
        assert_eq!(mode.to_string(), name);
        assert_eq!(
            name.parse::<policy::dpor::dependence::PgLockMode>(),
            Ok(mode)
        );
    }

    for &a in &ALL_MODES {
        for &b in &ALL_MODES {
            let expected_adv = !(matches!(a, policy::dpor::dependence::PgLockMode::Share)
                && matches!(b, policy::dpor::dependence::PgLockMode::Share));

            assert_eq!(
                a.advisory_conflicts(b),
                expected_adv,
                "advisory_conflicts({a:?}, {b:?})"
            );
            assert_eq!(
                a.advisory_conflicts(b),
                b.advisory_conflicts(a),
                "advisory_conflicts symmetry for ({a:?}, {b:?})"
            );
        }
    }

    assert_eq!(
        policy::dpor::dependence::PgLockMode::from_pg_name("UnknownLock"),
        None
    );
    assert!(
        "UnknownLock"
            .parse::<policy::dpor::dependence::PgLockMode>()
            .is_err()
    );

    // Exact PostgreSQL Table 13.2 matrix (row-major: AS, RS, RE, SUE, S, SRE, E, AE).
    let expected: [[bool; 8]; 8] = [
        [false, false, false, false, false, false, false, true],
        [false, false, false, false, false, false, true, true],
        [false, false, false, false, true, true, true, true],
        [false, false, false, true, true, true, true, true],
        [false, false, true, true, false, true, true, true],
        [false, false, true, true, true, true, true, true],
        [false, true, true, true, true, true, true, true],
        [true, true, true, true, true, true, true, true],
    ];

    for (i, &a) in ALL_MODES.iter().enumerate() {
        assert_eq!(a.is_pure_read(), i == 0, "only AccessShare is pure read");

        for (j, &b) in ALL_MODES.iter().enumerate() {
            assert_eq!(
                a.table_lock_conflicts(b),
                expected[i][j],
                "table_lock_conflicts({a:?}, {b:?})"
            );
            assert_eq!(
                a.table_lock_conflicts(b),
                b.table_lock_conflicts(a),
                "table_lock_conflicts symmetry for ({a:?}, {b:?})"
            );
            assert_eq!(
                a.data_conflicts(b),
                !(i == 0 && j == 0),
                "data_conflicts({a:?}, {b:?})"
            );
            assert_eq!(
                a.data_conflicts(b),
                b.data_conflicts(a),
                "data_conflicts symmetry for ({a:?}, {b:?})"
            );
        }
    }
}

#[test]
fn access_footprint_is_symmetric_monotonic_and_opaque_conservative() {
    let empty = policy::dpor::dependence::AccessFootprint::empty();
    let opaque = policy::dpor::dependence::AccessFootprint::opaque();
    let r1_read = common::rel_fp(1, policy::dpor::dependence::PgLockMode::AccessShare);
    let r1_write = common::rel_fp(1, policy::dpor::dependence::PgLockMode::RowExclusive);
    let r2_write = common::rel_fp(2, policy::dpor::dependence::PgLockMode::RowExclusive);

    assert!(empty.is_empty());
    assert!(!empty.is_opaque());
    assert!(!opaque.is_empty());
    assert!(opaque.is_opaque());

    assert!(opaque.conflicts_with(&empty));
    assert!(empty.conflicts_with(&opaque));
    assert!(opaque.conflicts_with(&opaque));
    assert!(opaque.conflicts_with(&r1_read));

    assert!(!r1_read.conflicts_with(&r1_read));
    assert!(!r1_write.conflicts_with(&r2_write));
    assert!(r1_read.conflicts_with(&r1_write));
    assert!(r1_write.conflicts_with(&r1_read));

    let mut merged = r2_write.clone();

    merged.merge(&r1_write);
    assert!(merged.conflicts_with(&r1_read));
    assert!(merged.conflicts_with(&r2_write));

    merged.merge(&opaque);
    assert!(merged.is_opaque());
    assert!(merged.conflicts_with(&empty));
}

#[test]
fn dpor_enforces_max_steps_limit() {
    let w0 = ids::WorkerId(0);
    let config = policy::dpor::DporConfig::new(common::nz(8)).with_max_steps(common::nz(2));
    let mut pol = policy::dpor::DporPolicy::new(config);
    let runnable = common::ne([w0]);

    assert_eq!(
        policy::Policy::pick(&mut pol, ids::StepIndex(0), &runnable, None),
        Ok(w0)
    );
    assert_eq!(
        policy::Policy::pick(&mut pol, ids::StepIndex(1), &runnable, Some(w0)),
        Ok(w0)
    );
    assert_eq!(
        policy::Policy::pick(&mut pol, ids::StepIndex(2), &runnable, Some(w0)),
        Err(error::CoreError::MaxStepsExceeded { max_steps: 2 })
    );
}

#[test]
fn dpor_policy_pick_returns_sleep_set_pruned_when_all_runnable_sleep() {
    let w0 = ids::WorkerId(0);
    let w1 = ids::WorkerId(1);
    let config = policy::dpor::DporConfig::new(common::nz(16));
    let mut explorer = policy::dpor::DporExplorer::new(config);
    let rel1 = common::rel_fp(1, policy::dpor::dependence::PgLockMode::RowExclusive);
    let rel2 = common::rel_fp(2, policy::dpor::dependence::PgLockMode::RowExclusive);

    // Run 1: w0 and w1 conflict on rel 1 so w1 is backtracked at [] with w0 queued in sleep.
    let mut p1 = explorer.next_run().unwrap();
    assert_eq!(
        policy::Policy::pick(&mut p1, ids::StepIndex(0), &common::ne([w0, w1]), None),
        Ok(w0)
    );
    p1.record_step_access(ids::StepIndex(0), w0, rel1.clone());
    assert_eq!(
        policy::Policy::pick(&mut p1, ids::StepIndex(1), &common::ne([w1]), Some(w0)),
        Ok(w1)
    );
    p1.record_step_access(ids::StepIndex(1), w1, rel1.clone());
    explorer.finish_run(p1.build_trace(&[
        policy::dpor::dependence::StepAccessRecord {
            step: ids::StepIndex(0),
            worker: w0,
            access: rel1.clone(),
        },
        policy::dpor::dependence::StepAccessRecord {
            step: ids::StepIndex(1),
            worker: w1,
            access: rel1,
        },
    ]));

    // Run 2: report rel 2 (independent of w0's rel 1) so w0 stays asleep; picking [w0] prunes.
    let mut p2 = explorer.next_run().unwrap();
    assert_eq!(
        policy::Policy::pick(&mut p2, ids::StepIndex(0), &common::ne([w0, w1]), None),
        Ok(w1)
    );
    p2.record_step_access(ids::StepIndex(0), w1, rel2);
    assert_eq!(
        policy::Policy::pick(&mut p2, ids::StepIndex(1), &common::ne([w0]), Some(w1)),
        Err(error::CoreError::SleepSetPruned)
    );
    assert_eq!(
        p2.sleep_status(),
        policy::dpor::SleepPruneStatus::SleepPruned
    );
}

#[test]
fn dpor_omitting_record_step_access_clears_sleep_conservatively() {
    let w0 = ids::WorkerId(0);
    let w1 = ids::WorkerId(1);
    let config = policy::dpor::DporConfig::new(common::nz(16));
    let mut explorer = policy::dpor::DporExplorer::new(config);
    let rel1 = common::rel_fp(1, policy::dpor::dependence::PgLockMode::RowExclusive);

    // Run 1: w0 and w1 conflict on rel 1 so w1 is backtracked at [].
    let mut p1 = explorer.next_run().unwrap();
    let mut rem = BTreeSet::from([w0, w1]);
    let mut acc = Vec::new();
    let a = policy::Policy::pick(
        &mut p1,
        ids::StepIndex(0),
        &common::ne(rem.iter().copied()),
        None,
    )
    .unwrap();

    p1.record_step_access(ids::StepIndex(0), a, rel1.clone());
    acc.push(policy::dpor::dependence::StepAccessRecord {
        step: ids::StepIndex(0),
        worker: a,
        access: rel1.clone(),
    });
    rem.remove(&a);

    let b = policy::Policy::pick(
        &mut p1,
        ids::StepIndex(1),
        &common::ne(rem.iter().copied()),
        Some(a),
    )
    .unwrap();

    p1.record_step_access(ids::StepIndex(1), b, rel1.clone());
    acc.push(policy::dpor::dependence::StepAccessRecord {
        step: ids::StepIndex(1),
        worker: b,
        access: rel1,
    });
    explorer.finish_run(p1.build_trace(&acc));

    // Run 2: intentionally omit `record_step_access` before second pick.
    let mut p2 = explorer.next_run().unwrap();
    let rem2 = common::ne([w0, w1]);
    let first = policy::Policy::pick(&mut p2, ids::StepIndex(0), &rem2, None).unwrap();

    assert_eq!(first, w1);

    let rem2_next = common::ne([w0]);
    let second = policy::Policy::pick(&mut p2, ids::StepIndex(1), &rem2_next, Some(w1)).unwrap();

    assert_eq!(second, w0);
    assert!(p2.sleep_set().is_empty());
}

#[test]
fn dpor_explorer_handles_out_of_order_finish_run_without_corrupting_sleep() {
    let w0 = ids::WorkerId(0);
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let config = policy::dpor::DporConfig::new(common::nz(16));
    let mut explorer = policy::dpor::DporExplorer::new(config);
    let rel1 = common::rel_fp(1, policy::dpor::dependence::PgLockMode::RowExclusive);
    let rel2 = common::rel_fp(2, policy::dpor::dependence::PgLockMode::RowExclusive);

    // Run 1: w0 (RE 1), w1 (RE 2), w2 (RE 1) -> backtracks w2 at [].
    let mut p1 = explorer.next_run().unwrap();
    let r0 = common::ne([w0, w1, w2]);

    assert_eq!(
        policy::Policy::pick(&mut p1, ids::StepIndex(0), &r0, None),
        Ok(w0)
    );
    p1.record_step_access(ids::StepIndex(0), w0, rel1.clone());
    assert_eq!(
        policy::Policy::pick(&mut p1, ids::StepIndex(1), &common::ne([w1, w2]), Some(w0)),
        Ok(w1)
    );
    p1.record_step_access(ids::StepIndex(1), w1, rel2.clone());
    assert_eq!(
        policy::Policy::pick(&mut p1, ids::StepIndex(2), &common::ne([w2]), Some(w1)),
        Ok(w2)
    );
    p1.record_step_access(ids::StepIndex(2), w2, rel1.clone());
    explorer.finish_run(p1.build_trace(&[
        policy::dpor::dependence::StepAccessRecord {
            step: ids::StepIndex(0),
            worker: w0,
            access: rel1.clone(),
        },
        policy::dpor::dependence::StepAccessRecord {
            step: ids::StepIndex(1),
            worker: w1,
            access: rel2,
        },
        policy::dpor::dependence::StepAccessRecord {
            step: ids::StepIndex(2),
            worker: w2,
            access: rel1,
        },
    ]));

    // Start two policies before finishing either; verify out-of-order completion does not panic
    // or corrupt sleep state.
    let mut p2 = explorer.next_run().unwrap();
    let p3 = explorer.next_run();

    assert!(p3.is_none()); // only w2 was queued at []
    let chosen = policy::Policy::pick(&mut p2, ids::StepIndex(0), &r0, None).unwrap();

    assert_eq!(chosen, w2);
    explorer.finish_run(p2.build_trace(&[]));
}

#[test]
fn advisory_lock_key_footprint_canonical_serde_and_merge() {
    let k1 = common::adv_key(0, 1, 1);
    let k2 = common::adv_key(0, 2, 1);
    let k1_two_arg = common::adv_key(0, 1, 2);

    assert_eq!(k1.to_string(), "adv:0:1:1");
    assert_eq!(k1_two_arg.to_string(), "adv:0:1:2");
    assert_ne!(k1, k1_two_arg);
    assert!(k1 < k2);

    let empty = policy::dpor::dependence::AccessFootprint::empty();
    let opaque = policy::dpor::dependence::AccessFootprint::opaque();
    let rel_r = common::rel_fp(10, policy::dpor::dependence::PgLockMode::AccessShare);
    let rel_w = common::rel_fp(10, policy::dpor::dependence::PgLockMode::RowExclusive);
    let adv_s1 = common::adv_fp(k1, policy::dpor::dependence::AdvisoryLockMode::Share);
    let adv_x1 = common::adv_fp(k1, policy::dpor::dependence::AdvisoryLockMode::Exclusive);
    let adv_x2 = common::adv_fp(k2, policy::dpor::dependence::AdvisoryLockMode::Exclusive);
    let adv_x1_two = common::adv_fp(
        k1_two_arg,
        policy::dpor::dependence::AdvisoryLockMode::Exclusive,
    );

    // Canonical invariant: empty advisory iterator yields empty advisory map matching from_locks.
    let canonical = policy::dpor::dependence::AccessFootprint::from_relation_and_advisory_locks(
        [policy::dpor::dependence::RelationLock {
            relation: policy::dpor::dependence::RelationOid(10),
            mode: policy::dpor::dependence::PgLockMode::AccessShare,
            grant: policy::dpor::dependence::LockGrantState::Granted,
        }],
        std::iter::empty(),
    );
    assert_eq!(canonical, rel_r);
    assert!(
        canonical
            .advisory()
            .is_some_and(std::collections::BTreeMap::is_empty)
    );

    // Empty / opaque flags.
    assert!(empty.is_empty());
    assert!(!adv_s1.is_empty());
    assert!(!adv_s1.is_opaque());

    // Commutativity and conflict symmetry.
    assert!(!adv_s1.conflicts_with(&adv_s1));
    assert!(!adv_x1.conflicts_with(&adv_x2));
    assert!(!adv_x1.conflicts_with(&adv_x1_two));
    assert!(!adv_x1.conflicts_with(&rel_w));
    assert!(!rel_w.conflicts_with(&adv_x1));
    assert!(adv_s1.conflicts_with(&adv_x1));
    assert!(adv_x1.conflicts_with(&adv_s1));
    assert!(adv_x1.conflicts_with(&adv_x1));
    assert!(adv_x1.conflicts_with(&opaque));
    assert!(opaque.conflicts_with(&adv_x1));

    // All merge combinations across relations, advisory, and Opaque.
    let mut obs_plus_adv = rel_r.clone();
    obs_plus_adv.merge(&adv_x1);
    assert!(obs_plus_adv.advisory().is_some_and(|adv| !adv.is_empty()));
    assert!(obs_plus_adv.conflicts_with(&rel_w));
    assert!(obs_plus_adv.conflicts_with(&adv_s1));
    assert!(!obs_plus_adv.conflicts_with(&rel_r));
    assert!(!obs_plus_adv.conflicts_with(&adv_x2));

    let mut adv_plus_obs = adv_x1.clone();
    adv_plus_obs.merge(&rel_r);
    assert_eq!(adv_plus_obs, obs_plus_adv);

    let mut adv_plus_adv = adv_s1.clone();
    adv_plus_adv.merge(&adv_x2);
    assert!(adv_plus_adv.conflicts_with(&adv_x1));
    assert!(adv_plus_adv.conflicts_with(&adv_x2));
    assert!(!adv_plus_adv.conflicts_with(&adv_s1));

    let mut obs_plus_obs = rel_r.clone();
    obs_plus_obs.merge(&rel_w);
    assert!(obs_plus_obs.conflicts_with(&rel_r));

    let mut adv_plus_opaque = adv_x1.clone();
    adv_plus_opaque.merge(&opaque);
    assert!(adv_plus_opaque.is_opaque());

    let mut opaque_plus_adv = opaque.clone();
    opaque_plus_adv.merge(&adv_x1);
    assert!(opaque_plus_adv.is_opaque());

    // Serde JSON roundtrip for relations-only, mixed advisory, and Opaque.
    for sample in [&rel_r, &obs_plus_adv, &opaque] {
        let json = serde_json::to_string(sample).unwrap();
        let decoded: policy::dpor::dependence::AccessFootprint =
            serde_json::from_str(&json).unwrap();
        assert_eq!(&decoded, sample);
    }

    // Empty advisory map is omitted on serialize and defaults cleanly on deserialize.
    let rel_json = serde_json::to_string(&rel_r).unwrap();
    assert!(!rel_json.contains("advisory"));

    // Malformed advisory entries must still fail validation.
    let empty_modes =
        r#"{"observed":{"relations":{},"advisory":[[{"classid":0,"objid":1,"objsubid":1},[]]]}}"#;
    assert!(
        serde_json::from_str::<policy::dpor::dependence::AccessFootprint>(empty_modes).is_err()
    );

    let dup_keys = r#"{"observed":{"relations":{},"advisory":[[{"classid":0,"objid":1,"objsubid":1},["exclusive"]],[{"classid":0,"objid":1,"objsubid":1},["share"]]]}}"#;
    assert!(serde_json::from_str::<policy::dpor::dependence::AccessFootprint>(dup_keys).is_err());
}
