//! Exhaustive BFS-vs-DPOR equivalence tests (ported without the `stateright::Model` wrapper)
//! plus a Bolero randomized differential oracle covering transaction-lifetime lock accumulation,
//! advisory and relation locks, and opaque access footprints.

use std::collections::{BTreeMap, BTreeSet};

use bolero::TypeGenerator;
use pgsim_core::{coordinator, ids, policy};

use crate::common;

/// Abstract effect of one worker step against a shared relation-lock table map.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum OpEffect {
    Read,
    Write(u8),
    OpaqueWrite(u8),
}

/// Single step in an abstract worker program.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct WorkerOp {
    relation: policy::dpor::dependence::RelationOid,
    mode: policy::dpor::dependence::PgLockMode,
    extra_lock: Option<(
        policy::dpor::dependence::RelationOid,
        policy::dpor::dependence::PgLockMode,
    )>,
    effect: OpEffect,
    enables: Option<ids::WorkerId>,
}

impl WorkerOp {
    fn footprint(&self) -> policy::dpor::dependence::AccessFootprint {
        match self.effect {
            OpEffect::OpaqueWrite(_) => policy::dpor::dependence::AccessFootprint::opaque(),
            OpEffect::Read | OpEffect::Write(_) => {
                let mut fp = common::rel_fp(self.relation.0, self.mode);

                if let Some((rel, mode)) = self.extra_lock {
                    fp.record_lock(rel, mode);
                }

                fp
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LockProgramState {
    pcs: Vec<usize>,
    enabled: BTreeSet<ids::WorkerId>,
    tables: BTreeMap<policy::dpor::dependence::RelationOid, u8>,
    reads: Vec<Vec<(policy::dpor::dependence::RelationOid, u8)>>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct FinalSnapshot {
    tables: BTreeMap<policy::dpor::dependence::RelationOid, u8>,
    reads: Vec<Vec<(policy::dpor::dependence::RelationOid, u8)>>,
}

impl LockProgramState {
    fn is_done(&self, program: &[Vec<WorkerOp>]) -> bool {
        self.pcs
            .iter()
            .zip(program.iter())
            .all(|(&pc, ops)| pc >= ops.len())
    }

    fn apply(
        &self,
        worker: ids::WorkerId,
        program: &[Vec<WorkerOp>],
    ) -> Option<(Self, policy::dpor::dependence::AccessFootprint)> {
        let idx = worker.0 as usize;
        let pc = *self.pcs.get(idx)?;
        let op = program.get(idx)?.get(pc)?;
        let mut next = self.clone();

        next.pcs[idx] = pc + 1;

        match op.effect {
            OpEffect::Read => {
                let value = next.tables.get(&op.relation).copied().unwrap_or(0);

                next.reads[idx].push((op.relation, value));
            }
            OpEffect::Write(val) | OpEffect::OpaqueWrite(val) => {
                next.tables.insert(op.relation, val);
            }
        }

        if let Some(target) = op.enables {
            next.enabled.insert(target);
        }

        Some((next, op.footprint()))
    }

    fn runnable(&self, program: &[Vec<WorkerOp>]) -> BTreeSet<ids::WorkerId> {
        self.enabled
            .iter()
            .copied()
            .filter(|w| {
                let idx = w.0 as usize;

                self.pcs.get(idx).is_some_and(|&pc| pc < program[idx].len())
            })
            .collect()
    }

    fn snapshot(&self) -> FinalSnapshot {
        FinalSnapshot {
            tables: self.tables.clone(),
            reads: self.reads.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct LockProgram {
    program: Vec<Vec<WorkerOp>>,
    initially_enabled: BTreeSet<ids::WorkerId>,
}

impl LockProgram {
    fn new(program: Vec<Vec<WorkerOp>>) -> Self {
        let initially_enabled = (0..program.len())
            .map(|idx| ids::WorkerId(idx as u32))
            .collect();

        Self {
            program,
            initially_enabled,
        }
    }

    fn with_initial_enabled(
        program: Vec<Vec<WorkerOp>>,
        initially_enabled: BTreeSet<ids::WorkerId>,
    ) -> Self {
        Self {
            program,
            initially_enabled,
        }
    }

    fn bfs_final_snapshots(&self) -> (BTreeSet<FinalSnapshot>, usize) {
        common::run_bfs_workload(self, None)
    }

    fn bounded_bfs_final_snapshots(
        &self,
        max_preemptions: Option<ids::PreemptionBound>,
    ) -> (BTreeSet<FinalSnapshot>, usize) {
        common::run_bfs_workload(self, max_preemptions)
    }

    fn dpor_final_snapshots(
        &self,
        config: policy::dpor::DporConfig,
    ) -> (BTreeSet<FinalSnapshot>, usize, usize) {
        let summary = common::run_dpor_workload(self, config, common::AccessReporting::Live);
        (
            summary.finals,
            summary.runs_started,
            summary.pruned_branches,
        )
    }

    fn dpor_final_snapshots_end_of_run_only(
        &self,
        config: policy::dpor::DporConfig,
    ) -> (BTreeSet<FinalSnapshot>, usize, usize) {
        let summary =
            common::run_dpor_workload(self, config, common::AccessReporting::EndOfRunOnly);
        (
            summary.finals,
            summary.runs_started,
            summary.pruned_branches,
        )
    }
}

impl common::AbstractWorkload for LockProgram {
    type State = LockProgramState;
    type Snapshot = FinalSnapshot;

    fn initial_state(&self) -> Self::State {
        let count = self.program.len();

        LockProgramState {
            pcs: vec![0; count],
            enabled: self.initially_enabled.clone(),
            tables: BTreeMap::new(),
            reads: vec![Vec::new(); count],
        }
    }

    fn runnable(&self, state: &Self::State) -> BTreeSet<ids::WorkerId> {
        state.runnable(&self.program)
    }

    fn is_terminal(&self, state: &Self::State) -> bool {
        state.is_done(&self.program)
    }

    fn apply(
        &self,
        state: &Self::State,
        worker: ids::WorkerId,
    ) -> Option<(Self::State, policy::dpor::dependence::AccessFootprint)> {
        state.apply(worker, &self.program)
    }

    fn snapshot(&self, state: &Self::State) -> Self::Snapshot {
        state.snapshot()
    }
}

fn rel(id: u32) -> policy::dpor::dependence::RelationOid {
    policy::dpor::dependence::RelationOid(id)
}

fn op(relation: u32, mode: policy::dpor::dependence::PgLockMode, effect: OpEffect) -> WorkerOp {
    WorkerOp {
        relation: rel(relation),
        mode,
        extra_lock: None,
        effect,
        enables: None,
    }
}

fn op_enabling(
    relation: u32,
    mode: policy::dpor::dependence::PgLockMode,
    effect: OpEffect,
    enables: u32,
) -> WorkerOp {
    WorkerOp {
        relation: rel(relation),
        mode,
        extra_lock: None,
        effect,
        enables: Some(ids::WorkerId(enables)),
    }
}

#[test]
fn dpor_matches_bfs_and_prunes_disjoint_tables_2_and_3_workers() {
    let config = policy::dpor::DporConfig::new(common::nz(256));
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;
    let as_ = policy::dpor::dependence::PgLockMode::AccessShare;

    let model_2 = LockProgram::new(vec![
        vec![op(1, re, OpEffect::Write(1)), op(1, as_, OpEffect::Read)],
        vec![op(2, re, OpEffect::Write(2)), op(2, as_, OpEffect::Read)],
    ]);
    let (bfs_2, bfs_traces_2) = model_2.bfs_final_snapshots();
    let (dpor_2, dpor_runs_2, _) = model_2.dpor_final_snapshots(config);

    assert_eq!(dpor_2, bfs_2);
    assert_eq!(dpor_runs_2, 1);
    assert!(dpor_runs_2 < bfs_traces_2);

    let model_3 = LockProgram::new(vec![
        vec![op(1, re, OpEffect::Write(1))],
        vec![op(2, re, OpEffect::Write(2))],
        vec![op(3, re, OpEffect::Write(3))],
    ]);
    let (bfs_3, bfs_traces_3) = model_3.bfs_final_snapshots();
    let (dpor_3, dpor_runs_3, _) = model_3.dpor_final_snapshots(config);

    assert_eq!(dpor_3, bfs_3);
    assert_eq!(dpor_runs_3, 1);
    assert!(dpor_runs_3 < bfs_traces_3);
}

#[test]
fn dpor_matches_bfs_and_prunes_pure_read_read_workloads() {
    let config = policy::dpor::DporConfig::new(common::nz(256));
    let as_ = policy::dpor::dependence::PgLockMode::AccessShare;

    let model = LockProgram::new(vec![
        vec![op(1, as_, OpEffect::Read)],
        vec![op(1, as_, OpEffect::Read)],
        vec![op(1, as_, OpEffect::Read)],
    ]);
    let (bfs, bfs_traces) = model.bfs_final_snapshots();
    let (dpor, dpor_runs, _) = model.dpor_final_snapshots(config);

    assert_eq!(dpor, bfs);
    assert_eq!(dpor_runs, 1);
    assert!(dpor_runs < bfs_traces);
}

#[test]
fn dpor_matches_bfs_on_read_write_and_write_write_conflicts() {
    let config = policy::dpor::DporConfig::new(common::nz(512));
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;
    let as_ = policy::dpor::dependence::PgLockMode::AccessShare;

    let rw_ww = LockProgram::new(vec![
        vec![op(1, re, OpEffect::Write(1)), op(1, as_, OpEffect::Read)],
        vec![op(1, re, OpEffect::Write(2)), op(1, as_, OpEffect::Read)],
    ]);
    let (bfs, _) = rw_ww.bfs_final_snapshots();
    let (dpor, _, _) = rw_ww.dpor_final_snapshots(config);

    assert_eq!(dpor, bfs);
    assert!(dpor.iter().any(|s| s.reads[0] == vec![(rel(1), 2)]));

    // 3 workers: w0 writes AB, w1 writes B, w2 writes A -> 4 Mazurkiewicz traces (pruning 2 of 6).
    let ab_b_a = LockProgram::new(vec![
        vec![WorkerOp {
            relation: rel(1),
            mode: re,
            extra_lock: Some((rel(2), re)),
            effect: OpEffect::Write(1),
            enables: None,
        }],
        vec![op(2, re, OpEffect::Write(2))],
        vec![op(1, re, OpEffect::Write(3))],
    ]);
    let (bfs_ab, bfs_traces_ab) = ab_b_a.bfs_final_snapshots();
    let summary_ab = common::run_dpor_workload(&ab_b_a, config, common::AccessReporting::Live);

    assert_eq!(summary_ab.finals, bfs_ab);
    assert_eq!(summary_ab.runs_started, 4);
    assert_eq!(summary_ab.completed_orders.len(), 4);
    assert!(summary_ab.runs_started < bfs_traces_ab);

    let three_worker = LockProgram::new(vec![
        vec![op(1, re, OpEffect::Write(10)), op(2, as_, OpEffect::Read)],
        vec![op(1, as_, OpEffect::Read)],
        vec![op(2, re, OpEffect::Write(99))],
    ]);
    let (bfs_3, bfs_traces_3) = three_worker.bfs_final_snapshots();
    let (dpor_3, dpor_runs_3, _) = three_worker.dpor_final_snapshots(config);

    assert_eq!(dpor_3, bfs_3);
    assert!(dpor_runs_3 <= bfs_traces_3);
}

#[test]
fn dpor_matches_bfs_on_mixed_opaque_and_dynamic_enablement() {
    let config = policy::dpor::DporConfig::new(common::nz(512));
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;
    let as_ = policy::dpor::dependence::PgLockMode::AccessShare;

    let opaque_model = LockProgram::new(vec![
        vec![op(1, re, OpEffect::OpaqueWrite(7))],
        vec![op(2, re, OpEffect::Write(8))],
        vec![op(1, as_, OpEffect::Read)],
    ]);
    let (bfs_op, _) = opaque_model.bfs_final_snapshots();
    let (dpor_op, _, _) = opaque_model.dpor_final_snapshots(config);

    assert_eq!(dpor_op, bfs_op);
    assert!(dpor_op.iter().any(|s| s.reads[2] == vec![(rel(1), 7)]));
    assert!(dpor_op.iter().any(|s| s.reads[2] == vec![(rel(1), 0)]));

    let dyn_model = LockProgram::with_initial_enabled(
        vec![
            vec![op(1, re, OpEffect::Write(42))],
            vec![op_enabling(2, re, OpEffect::Write(1), 2)],
            vec![op(1, as_, OpEffect::Read)],
        ],
        BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1)]),
    );
    let (bfs_dyn, _) = dyn_model.bfs_final_snapshots();
    let (dpor_dyn, _, _) = dyn_model.dpor_final_snapshots(config);

    assert_eq!(dpor_dyn, bfs_dyn);
    assert!(dpor_dyn.iter().any(|s| s.reads[2] == vec![(rel(1), 0)]));
    assert!(dpor_dyn.iter().any(|s| s.reads[2] == vec![(rel(1), 42)]));
}

#[test]
fn dpor_matches_bfs_on_causal_enablement_multilock_opaque_and_disjunctive_enablement() {
    let config = policy::dpor::DporConfig::new(common::nz(1024));
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;
    let as_ = policy::dpor::dependence::PgLockMode::AccessShare;

    let single_lock_enable = LockProgram::with_initial_enabled(
        vec![
            vec![
                op_enabling(1, as_, OpEffect::Read, 1),
                op(2, re, OpEffect::Write(1)),
            ],
            vec![
                op(1, as_, OpEffect::Read),
                op_enabling(3, re, OpEffect::Write(1), 2),
            ],
            vec![op(1, re, OpEffect::Write(1))],
        ],
        BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1)]),
    );
    let (bfs_1, _) = single_lock_enable.bfs_final_snapshots();
    let (dpor_1, _, _) = single_lock_enable.dpor_final_snapshots(config);

    assert_eq!(dpor_1, bfs_1);
    assert!(dpor_1.iter().any(|s| s.reads[0] == vec![(rel(1), 1)]));

    let multilock_enable = LockProgram::with_initial_enabled(
        vec![
            vec![op(1, re, OpEffect::Write(1))],
            vec![op_enabling(2, re, OpEffect::Write(1), 2)],
            vec![WorkerOp {
                relation: rel(1),
                mode: re,
                extra_lock: Some((rel(2), re)),
                effect: OpEffect::Write(2),
                enables: None,
            }],
        ],
        BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1)]),
    );
    let (bfs_2, _) = multilock_enable.bfs_final_snapshots();
    let (dpor_2, _, _) = multilock_enable.dpor_final_snapshots(config);

    assert_eq!(dpor_2, bfs_2);
    assert!(dpor_2.iter().any(|s| s.tables.get(&rel(1)) == Some(&1)));

    let opaque_enable = LockProgram::with_initial_enabled(
        vec![
            vec![op(1, re, OpEffect::Write(1))],
            vec![op_enabling(2, re, OpEffect::Write(1), 2)],
            vec![op(1, re, OpEffect::OpaqueWrite(2))],
        ],
        BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1)]),
    );
    let (bfs_3, _) = opaque_enable.bfs_final_snapshots();
    let (dpor_3, _, _) = opaque_enable.dpor_final_snapshots(config);

    assert_eq!(dpor_3, bfs_3);
    assert!(dpor_3.iter().any(|s| s.tables.get(&rel(1)) == Some(&1)));

    let disjunctive = LockProgram::with_initial_enabled(
        vec![
            vec![
                op_enabling(2, as_, OpEffect::Read, 2),
                op(1, as_, OpEffect::Read),
            ],
            vec![op_enabling(2, as_, OpEffect::Read, 2)],
            vec![
                op_enabling(3, re, OpEffect::Write(1), 0),
                op(1, re, OpEffect::Write(1)),
                op(2, re, OpEffect::Write(2)),
            ],
        ],
        BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1)]),
    );
    let (bfs_4, _) = disjunctive.bfs_final_snapshots();
    let (dpor_4, _, _) = disjunctive.dpor_final_snapshots(config);

    assert_eq!(dpor_4, bfs_4);
    assert!(
        dpor_4
            .iter()
            .any(|s| s.reads[0] == vec![(rel(2), 2), (rel(1), 1)])
    );

    let disjunctive_opaque = LockProgram::with_initial_enabled(
        vec![
            vec![op_enabling(1, re, OpEffect::Write(1), 2)],
            vec![
                op(2, as_, OpEffect::OpaqueWrite(1)),
                op_enabling(3, re, OpEffect::Write(1), 2),
            ],
            vec![op(1, as_, OpEffect::Read)],
        ],
        BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1)]),
    );
    let (bfs_5, _) = disjunctive_opaque.bfs_final_snapshots();
    let (dpor_5, _, _) = disjunctive_opaque.dpor_final_snapshots(config);

    assert_eq!(dpor_5, bfs_5);
    assert!(dpor_5.iter().any(|s| s.reads[2] == vec![(rel(1), 1)]));
}

#[test]
fn dpor_preemption_bound_finds_zero_and_one_preemption_schedules() {
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;

    let two_worker = LockProgram::new(vec![
        vec![op(1, re, OpEffect::Write(1)), op(1, re, OpEffect::Write(2))],
        vec![op(1, re, OpEffect::Write(3)), op(1, re, OpEffect::Write(4))],
    ]);

    for bound in [0u32, 1u32] {
        let max_p = Some(ids::PreemptionBound(bound));
        let config = policy::dpor::DporConfig::new(common::nz(256)).with_max_preemptions(max_p);
        let (bfs, _) = two_worker.bounded_bfs_final_snapshots(max_p);
        let (dpor, _, _) = two_worker.dpor_final_snapshots(config);

        assert_eq!(dpor, bfs, "mismatch for bound={bound}");
    }

    let three_worker = LockProgram::new(vec![
        vec![
            op(2, re, OpEffect::Write(1)),
            op(1, re, OpEffect::Write(10)),
        ],
        vec![
            op(3, re, OpEffect::Write(2)),
            op(1, re, OpEffect::Write(20)),
        ],
        vec![
            op(4, re, OpEffect::Write(3)),
            op(1, re, OpEffect::Write(30)),
        ],
    ]);
    let max_p = Some(ids::PreemptionBound::ZERO);
    let config = policy::dpor::DporConfig::new(common::nz(512)).with_max_preemptions(max_p);
    let (bfs_3, _) = three_worker.bounded_bfs_final_snapshots(max_p);
    let (dpor_3, _, _) = three_worker.dpor_final_snapshots(config);

    assert_eq!(dpor_3, bfs_3);
}

#[test]
fn dpor_matches_bfs_with_end_of_run_access_reporting_and_varying_footprints() {
    let config = policy::dpor::DporConfig::new(common::nz(512));
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;
    let as_ = policy::dpor::dependence::PgLockMode::AccessShare;

    let model = LockProgram::new(vec![
        vec![op(1, re, OpEffect::Write(1)), op(2, as_, OpEffect::Read)],
        vec![op(2, re, OpEffect::Write(2)), op(1, as_, OpEffect::Read)],
    ]);
    let (bfs, _) = model.bfs_final_snapshots();
    let (dpor_e2e, _, _) = model.dpor_final_snapshots_end_of_run_only(config);

    assert_eq!(dpor_e2e, bfs);

    let mut explorer = policy::dpor::DporExplorer::new(config);
    let mut seen_orders = BTreeSet::new();

    while let Some(mut pol) = explorer.next_run() {
        let run_idx = explorer.runs_started();
        let mut remaining = BTreeSet::from([ids::WorkerId(0), ids::WorkerId(1)]);
        let mut step = ids::StepIndex::ZERO;
        let mut last_worker = None;
        let mut order = Vec::new();
        let mut accesses = Vec::new();

        while let Ok(runnable) = coordinator::NonEmptyWorkers::new(remaining.iter().copied()) {
            match policy::Policy::pick(&mut pol, step, &runnable, last_worker) {
                Ok(worker) => {
                    let access = if worker == ids::WorkerId(0) && run_idx == 1 {
                        common::rel_fp(2, as_)
                    } else {
                        common::rel_fp(1, re)
                    };

                    accesses.push(policy::dpor::dependence::StepAccessRecord {
                        step,
                        worker,
                        access,
                    });
                    remaining.remove(&worker);
                    last_worker = Some(worker);
                    order.push(worker);

                    match step.next() {
                        Ok(next) => step = next,
                        Err(_) => break,
                    }
                }
                Err(_) => break,
            }
        }

        let trace = pol.build_trace(&accesses);

        if matches!(
            trace.sleep_status(),
            policy::dpor::SleepPruneStatus::Completed
        ) {
            seen_orders.insert(order);
        }

        explorer.finish_run(trace);
    }

    assert!(seen_orders.contains(&vec![ids::WorkerId(0), ids::WorkerId(1)]));
}

#[test]
fn dpor_matches_bfs_across_tricky_3_worker_schedules() {
    let config = policy::dpor::DporConfig::new(common::nz(1024));
    let re = policy::dpor::dependence::PgLockMode::RowExclusive;
    let as_ = policy::dpor::dependence::PgLockMode::AccessShare;

    let programs = vec![
        vec![
            vec![op(1, re, OpEffect::Write(1)), op(1, as_, OpEffect::Read)],
            vec![op(2, re, OpEffect::Write(2)), op(3, re, OpEffect::Write(3))],
            vec![op(3, as_, OpEffect::Read), op(1, as_, OpEffect::Read)],
        ],
        vec![
            vec![op(1, re, OpEffect::Write(1))],
            vec![op(1, as_, OpEffect::Read), op(2, re, OpEffect::Write(2))],
            vec![op(2, as_, OpEffect::Read)],
        ],
        vec![
            vec![op(1, as_, OpEffect::Read), op(2, re, OpEffect::Write(10))],
            vec![op(1, re, OpEffect::Write(20)), op(2, as_, OpEffect::Read)],
            vec![op(1, as_, OpEffect::Read), op(2, as_, OpEffect::Read)],
        ],
        vec![
            vec![op(1, re, OpEffect::Write(1)), op(2, re, OpEffect::Write(2))],
            vec![op(1, as_, OpEffect::Read), op(2, as_, OpEffect::Read)],
            vec![op(1, re, OpEffect::Write(3)), op(2, as_, OpEffect::Read)],
        ],
    ];

    for (idx, program) in programs.into_iter().enumerate() {
        let model = LockProgram::new(program);
        let (bfs, bfs_traces) = model.bfs_final_snapshots();
        let (dpor, dpor_runs, _) = model.dpor_final_snapshots(config);

        assert_eq!(
            dpor, bfs,
            "program {idx}: DPOR snapshots differed from BFS (runs={dpor_runs}, bfs_traces={bfs_traces})"
        );
        assert!(
            dpor_runs <= bfs_traces,
            "program {idx}: DPOR ran more traces ({dpor_runs}) than BFS ({bfs_traces})"
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct AdvisoryOp {
    key: policy::dpor::dependence::AdvisoryLockKey,
    mode: policy::dpor::dependence::PgLockMode,
    writes_slot: Option<u8>,
    relation_lock: Option<(
        policy::dpor::dependence::RelationOid,
        policy::dpor::dependence::PgLockMode,
    )>,
}

impl AdvisoryOp {
    fn footprint(self) -> policy::dpor::dependence::AccessFootprint {
        let mut fp = policy::dpor::dependence::AccessFootprint::empty();

        if let Some((oid, rel_mode)) = self.relation_lock {
            fp.record_lock(oid, rel_mode);
        }

        if let Some(adv_mode) = match self.mode {
            policy::dpor::dependence::PgLockMode::Share => {
                Some(policy::dpor::dependence::AdvisoryLockMode::Share)
            }
            policy::dpor::dependence::PgLockMode::Exclusive => {
                Some(policy::dpor::dependence::AdvisoryLockMode::Exclusive)
            }
            _ => None,
        } {
            fp.record_advisory_lock(self.key, adv_mode);
        }
        fp
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct AdvisorySnapshot {
    slot_value: Option<u8>,
    key_events: BTreeMap<policy::dpor::dependence::AdvisoryLockKey, Vec<(ids::WorkerId, u8)>>,
    reads: Vec<Vec<(policy::dpor::dependence::AdvisoryLockKey, u8)>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AdvisoryState {
    pcs: Vec<usize>,
    slot_value: Option<u8>,
    key_events: BTreeMap<policy::dpor::dependence::AdvisoryLockKey, Vec<(ids::WorkerId, u8)>>,
    reads: Vec<Vec<(policy::dpor::dependence::AdvisoryLockKey, u8)>>,
}

struct AdvisoryProgram {
    program: Vec<Vec<AdvisoryOp>>,
}

impl common::AbstractWorkload for AdvisoryProgram {
    type State = AdvisoryState;
    type Snapshot = AdvisorySnapshot;

    fn initial_state(&self) -> Self::State {
        let count = self.program.len();

        AdvisoryState {
            pcs: vec![0; count],
            slot_value: None,
            key_events: BTreeMap::new(),
            reads: vec![Vec::new(); count],
        }
    }

    fn runnable(&self, state: &Self::State) -> BTreeSet<ids::WorkerId> {
        state
            .pcs
            .iter()
            .enumerate()
            .filter_map(|(idx, &pc)| {
                (pc < self.program[idx].len()).then_some(ids::WorkerId(idx as u32))
            })
            .collect()
    }

    fn apply(
        &self,
        state: &Self::State,
        worker: ids::WorkerId,
    ) -> Option<(Self::State, policy::dpor::dependence::AccessFootprint)> {
        let idx = worker.0 as usize;
        let pc = *state.pcs.get(idx)?;
        let op = *self.program.get(idx)?.get(pc)?;
        let mut next = state.clone();

        next.pcs[idx] = pc + 1;

        if let Some(val) = op.writes_slot {
            next.slot_value = Some(val);
            next.key_events
                .entry(op.key)
                .or_default()
                .push((worker, val));
        } else if matches!(op.mode, policy::dpor::dependence::PgLockMode::Exclusive) {
            next.key_events
                .entry(op.key)
                .or_default()
                .push((worker, next.slot_value.unwrap_or(0)));
        } else if matches!(op.mode, policy::dpor::dependence::PgLockMode::Share) {
            next.reads[idx].push((op.key, next.slot_value.unwrap_or(0)));
        }

        Some((next, op.footprint()))
    }

    fn snapshot(&self, state: &Self::State) -> Self::Snapshot {
        AdvisorySnapshot {
            slot_value: state.slot_value,
            key_events: state.key_events.clone(),
            reads: state.reads.clone(),
        }
    }
}

fn adv_op(
    key: policy::dpor::dependence::AdvisoryLockKey,
    mode: policy::dpor::dependence::PgLockMode,
    writes_slot: Option<u8>,
) -> AdvisoryOp {
    AdvisoryOp {
        key,
        mode,
        writes_slot,
        relation_lock: None,
    }
}

#[test]
fn dpor_matches_bfs_for_disjoint_and_shared_advisory_locks() {
    let config = policy::dpor::DporConfig::new(common::nz(256));
    let share = policy::dpor::dependence::PgLockMode::Share;
    let excl = policy::dpor::dependence::PgLockMode::Exclusive;
    let k1 = common::adv_key(0, 1, 1);
    let k2 = common::adv_key(0, 2, 1);
    let k1_two_arg = common::adv_key(0, 1, 2);

    for model in [
        AdvisoryProgram {
            program: vec![vec![adv_op(k1, excl, None)], vec![adv_op(k2, excl, None)]],
        },
        AdvisoryProgram {
            program: vec![
                vec![adv_op(k1, excl, None)],
                vec![adv_op(k1_two_arg, excl, None)],
            ],
        },
        AdvisoryProgram {
            program: vec![vec![adv_op(k1, share, None)], vec![adv_op(k1, share, None)]],
        },
    ] {
        let (bfs, bfs_traces) = common::run_bfs_workload(&model, None);
        let dpor = common::run_dpor_workload(&model, config, common::AccessReporting::Live);
        assert_eq!(dpor.finals, bfs);
        assert_eq!(dpor.runs_started, 1);
        assert!(dpor.runs_started < bfs_traces);
    }
}

#[test]
fn dpor_matches_bfs_for_conflicting_and_mixed_advisory_locks() {
    let config = policy::dpor::DporConfig::new(common::nz(256));
    let share = policy::dpor::dependence::PgLockMode::Share;
    let excl = policy::dpor::dependence::PgLockMode::Exclusive;
    let k1 = common::adv_key(0, 1, 1);
    let k2 = common::adv_key(0, 2, 1);

    for model in [
        AdvisoryProgram {
            program: vec![
                vec![adv_op(k1, excl, Some(1))],
                vec![adv_op(k1, excl, Some(2))],
            ],
        },
        AdvisoryProgram {
            program: vec![
                vec![adv_op(k1, share, None)],
                vec![adv_op(k1, excl, Some(9))],
            ],
        },
        AdvisoryProgram {
            program: vec![
                vec![AdvisoryOp {
                    key: k1,
                    mode: share,
                    writes_slot: Some(1),
                    relation_lock: Some((
                        rel(1),
                        policy::dpor::dependence::PgLockMode::RowExclusive,
                    )),
                }],
                vec![AdvisoryOp {
                    key: k2,
                    mode: excl,
                    writes_slot: Some(2),
                    relation_lock: Some((
                        rel(1),
                        policy::dpor::dependence::PgLockMode::AccessShare,
                    )),
                }],
            ],
        },
    ] {
        let (bfs, _) = common::run_bfs_workload(&model, None);
        let dpor = common::run_dpor_workload(&model, config, common::AccessReporting::Live);
        assert_eq!(bfs.len(), 2);
        assert_eq!(dpor.finals, bfs);
        assert_eq!(dpor.runs_started, 2);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ReadKind {
    Relation(policy::dpor::dependence::RelationOid),
    Advisory(policy::dpor::dependence::AdvisoryLockKey),
}

#[derive(Debug, Clone, Copy, TypeGenerator)]
enum TxStepGen {
    RelRead { target: u8 },
    RelWrite { target: u8 },
    AdvXactRead { target: u8 },
    AdvXactWrite { target: u8 },
    AdvSessionRead { target: u8 },
    AdvSessionWrite { target: u8 },
    OpaqueWrite { target: u8 },
    Commit,
}

#[derive(Debug, TypeGenerator)]
struct TxProgramGen {
    three_workers: bool,
    worker_ops: Vec<Vec<TxStepGen>>,
}

#[derive(Clone, Copy)]
enum TxStepKind {
    RelRead(policy::dpor::dependence::RelationOid),
    RelWrite(policy::dpor::dependence::RelationOid, u8),
    AdvXactRead(policy::dpor::dependence::AdvisoryLockKey),
    AdvXactWrite(policy::dpor::dependence::AdvisoryLockKey, u8),
    AdvSessionRead(policy::dpor::dependence::AdvisoryLockKey),
    AdvSessionWrite(policy::dpor::dependence::AdvisoryLockKey, u8),
    OpaqueWrite(policy::dpor::dependence::RelationOid, u8),
    Commit,
}

impl TxStepKind {
    fn own_footprint(self) -> policy::dpor::dependence::AccessFootprint {
        use policy::dpor::dependence;

        match self {
            Self::RelRead(r) => common::rel_fp(r.0, dependence::PgLockMode::AccessShare),
            Self::RelWrite(r, _) => common::rel_fp(r.0, dependence::PgLockMode::RowExclusive),
            Self::AdvXactRead(k) | Self::AdvSessionRead(k) => {
                common::adv_fp(k, dependence::AdvisoryLockMode::Share)
            }
            Self::AdvXactWrite(k, _) | Self::AdvSessionWrite(k, _) => {
                common::adv_fp(k, dependence::AdvisoryLockMode::Exclusive)
            }
            Self::OpaqueWrite(_, _) => dependence::AccessFootprint::opaque(),
            Self::Commit => dependence::AccessFootprint::empty(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TxSnapshot {
    relations: BTreeMap<policy::dpor::dependence::RelationOid, u8>,
    advisory: BTreeMap<policy::dpor::dependence::AdvisoryLockKey, u8>,
    reads: Vec<Vec<(ReadKind, u8)>>,
}

#[derive(Debug, Clone)]
struct TxState {
    pcs: Vec<usize>,
    tx_locks: Vec<Option<policy::dpor::dependence::AccessFootprint>>,
    session_locks: Vec<Option<policy::dpor::dependence::AccessFootprint>>,
    relations: BTreeMap<policy::dpor::dependence::RelationOid, u8>,
    advisory: BTreeMap<policy::dpor::dependence::AdvisoryLockKey, u8>,
    reads: Vec<Vec<(ReadKind, u8)>>,
}

struct TxProgram {
    program: Vec<Vec<TxStepKind>>,
}

impl common::AbstractWorkload for TxProgram {
    type State = TxState;
    type Snapshot = TxSnapshot;

    fn initial_state(&self) -> Self::State {
        let worker_count = self.program.len();

        TxState {
            pcs: vec![0; worker_count],
            tx_locks: vec![None; worker_count],
            session_locks: vec![None; worker_count],
            relations: BTreeMap::new(),
            advisory: BTreeMap::new(),
            reads: vec![Vec::new(); worker_count],
        }
    }

    fn runnable(&self, state: &Self::State) -> BTreeSet<ids::WorkerId> {
        state
            .pcs
            .iter()
            .enumerate()
            .filter_map(|(idx, &pc)| {
                (pc < self.program[idx].len()).then_some(ids::WorkerId(idx as u32))
            })
            .collect()
    }

    fn apply(
        &self,
        state: &Self::State,
        worker: ids::WorkerId,
    ) -> Option<(Self::State, policy::dpor::dependence::AccessFootprint)> {
        let idx = worker.0 as usize;
        let pc = *state.pcs.get(idx)?;
        let kind = *self.program.get(idx)?.get(pc)?;
        let mut next = state.clone();

        next.pcs[idx] = pc + 1;

        let own = kind.own_footprint();
        let mut step_fp = next.tx_locks[idx]
            .clone()
            .unwrap_or_else(policy::dpor::dependence::AccessFootprint::empty);
        if let Some(sess) = &next.session_locks[idx] {
            step_fp.merge(sess);
        }
        step_fp.merge(&own);

        match kind {
            TxStepKind::RelRead(r) => {
                let v = next.relations.get(&r).copied().unwrap_or(0);
                next.reads[idx].push((ReadKind::Relation(r), v));
                next.tx_locks[idx] = Some(step_fp.clone());
            }
            TxStepKind::RelWrite(r, v) | TxStepKind::OpaqueWrite(r, v) => {
                next.relations.insert(r, v);
                next.tx_locks[idx] = Some(step_fp.clone());
            }
            TxStepKind::AdvXactRead(k) => {
                let v = next.advisory.get(&k).copied().unwrap_or(0);
                next.reads[idx].push((ReadKind::Advisory(k), v));
                next.tx_locks[idx] = Some(step_fp.clone());
            }
            TxStepKind::AdvXactWrite(k, v) => {
                next.advisory.insert(k, v);
                next.tx_locks[idx] = Some(step_fp.clone());
            }
            TxStepKind::AdvSessionRead(k) => {
                let v = next.advisory.get(&k).copied().unwrap_or(0);
                next.reads[idx].push((ReadKind::Advisory(k), v));
                let mut sess = next.session_locks[idx]
                    .clone()
                    .unwrap_or_else(policy::dpor::dependence::AccessFootprint::empty);
                sess.merge(&own);
                next.session_locks[idx] = Some(sess);
                next.tx_locks[idx] = Some(step_fp.clone());
            }
            TxStepKind::AdvSessionWrite(k, v) => {
                next.advisory.insert(k, v);
                let mut sess = next.session_locks[idx]
                    .clone()
                    .unwrap_or_else(policy::dpor::dependence::AccessFootprint::empty);
                sess.merge(&own);
                next.session_locks[idx] = Some(sess);
                next.tx_locks[idx] = Some(step_fp.clone());
            }
            TxStepKind::Commit => {
                next.tx_locks[idx] = next.session_locks[idx].clone();
            }
        }

        Some((next, step_fp))
    }

    fn snapshot(&self, state: &Self::State) -> Self::Snapshot {
        TxSnapshot {
            relations: state.relations.clone(),
            advisory: state.advisory.clone(),
            reads: state.reads.clone(),
        }
    }
}

fn build_tx_program(input: &TxProgramGen) -> TxProgram {
    let worker_count = if input.three_workers { 3 } else { 2 };
    let max_len = if worker_count == 2 { 3 } else { 2 };
    let mut program = Vec::with_capacity(worker_count);

    for w in 0..worker_count {
        let raw_ops = input.worker_ops.get(w).map(Vec::as_slice).unwrap_or(&[]);
        let mut ops = Vec::with_capacity(max_len);

        for (s, step) in raw_ops.iter().take(max_len).enumerate() {
            let val = ((w as u8) * 10) + (s as u8) + 1;
            let op = match *step {
                TxStepGen::RelRead { target } => TxStepKind::RelRead(rel(u32::from(target % 3))),
                TxStepGen::RelWrite { target } => {
                    TxStepKind::RelWrite(rel(u32::from(target % 3)), val)
                }
                TxStepGen::AdvXactRead { target } => {
                    TxStepKind::AdvXactRead(common::adv_key(0, u32::from(target % 3), 1))
                }
                TxStepGen::AdvXactWrite { target } => {
                    TxStepKind::AdvXactWrite(common::adv_key(0, u32::from(target % 3), 1), val)
                }
                TxStepGen::AdvSessionRead { target } => {
                    TxStepKind::AdvSessionRead(common::adv_key(0, u32::from(target % 3), 1))
                }
                TxStepGen::AdvSessionWrite { target } => {
                    TxStepKind::AdvSessionWrite(common::adv_key(0, u32::from(target % 3), 1), val)
                }
                TxStepGen::OpaqueWrite { target } => {
                    TxStepKind::OpaqueWrite(rel(u32::from(target % 3)), val)
                }
                TxStepGen::Commit => TxStepKind::Commit,
            };
            ops.push(op);
        }

        program.push(ops);
    }

    TxProgram { program }
}

#[test]
fn bolero_dpor_matches_bfs_with_tx_lifetime_advisory_and_opaque_locks() {
    let config = policy::dpor::DporConfig::new(common::nz(512));

    bolero::check!()
        .with_type::<TxProgramGen>()
        .with_iterations(120)
        .for_each(|input| {
            let program = build_tx_program(input);
            let (bfs_finals, _) = common::run_bfs_workload(&program, None);
            let dpor = common::run_dpor_workload(&program, config, common::AccessReporting::Live);

            assert_eq!(dpor.finals, bfs_finals);
        });
}
