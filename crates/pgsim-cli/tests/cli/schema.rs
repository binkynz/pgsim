//! JSON Schema conformance tests for CLI envelopes and `.trace` v1 documents.

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    time::Duration,
};

use pgsim::{
    core::{choice, fault, ids, lock_graph, observer, policy, shrink, trace},
    wire::{backend, sqlstate},
};
use serde_json::{Value, json};

use crate::output;

const CLI_SCHEMA_JSON: &str = include_str!("../../../../spec/schemas/cli-output.v1.schema.json");
const TRACE_SCHEMA_JSON: &str = include_str!("../../../../spec/schemas/trace.v1.schema.json");

struct SchemaRegistry<'a> {
    cli: &'a Value,
    trace: &'a Value,
}

impl<'a> SchemaRegistry<'a> {
    fn resolve_ref(&self, current_doc: &'a Value, ref_str: &str) -> &'a Value {
        if let Some(pointer) = ref_str.strip_prefix('#') {
            return follow_pointer(current_doc, pointer);
        }

        if let Some(rest) = ref_str.strip_prefix("./trace.v1.schema.json") {
            return match rest.strip_prefix('#') {
                Some(pointer) => follow_pointer(self.trace, pointer),
                None if rest.is_empty() => self.trace,
                None => panic!("unsupported cross-schema $ref: {ref_str}"),
            };
        }

        panic!("unsupported $ref: {ref_str}");
    }

    fn validate_cli(&self, value: &Value) -> Result<(), String> {
        self.validate(self.cli, self.cli, value, "$").map(|_| ())
    }

    fn validate_trace(&self, value: &Value) -> Result<(), String> {
        self.validate(self.trace, self.trace, value, "$")
            .map(|_| ())
    }

    fn validate(
        &self,
        doc: &'a Value,
        schema: &'a Value,
        value: &Value,
        path: &str,
    ) -> Result<BTreeSet<String>, String> {
        let Some(obj) = schema.as_object() else {
            return Err(format!("{path}: schema is not an object: {schema}"));
        };

        let mut evaluated = BTreeSet::new();

        if let Some(ref_str) = obj.get("$ref").and_then(Value::as_str) {
            let target_doc = if ref_str.starts_with("./trace.v1.schema.json") {
                self.trace
            } else {
                doc
            };
            let target = self.resolve_ref(doc, ref_str);
            evaluated.extend(self.validate(target_doc, target, value, path)?);
        }

        if let Some(expected) = obj.get("const")
            && value != expected
        {
            return Err(format!("{path}: expected const {expected}, got {value}"));
        }

        if let Some(allowed) = obj.get("enum").and_then(Value::as_array)
            && !allowed.iter().any(|item| item == value)
        {
            return Err(format!(
                "{path}: value {value} not in enum {}",
                Value::Array(allowed.clone())
            ));
        }

        if let Some(ty) = obj.get("type").and_then(Value::as_str) {
            validate_type(ty, value, path)?;
        }

        if let Some(pattern) = obj.get("pattern").and_then(Value::as_str)
            && let Some(s) = value.as_str()
            && !matches_known_pattern(pattern, s)
        {
            return Err(format!(
                "{path}: string {s:?} does not match pattern {pattern:?}"
            ));
        }

        if let Some(min_len) = obj.get("minLength").and_then(Value::as_u64)
            && let Some(s) = value.as_str()
            && (s.chars().count() as u64) < min_len
        {
            return Err(format!("{path}: string {s:?} shorter than {min_len}"));
        }

        if let Some(max_len) = obj.get("maxLength").and_then(Value::as_u64)
            && let Some(s) = value.as_str()
            && (s.chars().count() as u64) > max_len
        {
            return Err(format!("{path}: string {s:?} longer than {max_len}"));
        }

        if let Some(num) = value.as_f64() {
            if let Some(min) = obj.get("minimum").and_then(Value::as_f64)
                && num < min
            {
                return Err(format!("{path}: {num} < minimum {min}"));
            }
            if let Some(max) = obj.get("maximum").and_then(Value::as_f64)
                && num > max
            {
                return Err(format!("{path}: {num} > maximum {max}"));
            }
        }

        if let Some(map) = value.as_object() {
            evaluated.extend(self.validate_object(doc, obj, map, path)?);
        }

        if let Some(arr) = value.as_array() {
            self.validate_array(doc, obj, arr, path)?;
        }

        if let Some(variants) = obj.get("oneOf").and_then(Value::as_array) {
            let mut matched_eval = None;
            let mut matched = 0usize;
            let mut errors = Vec::new();
            for (idx, sub) in variants.iter().enumerate() {
                match self.validate(doc, sub, value, path) {
                    Ok(sub_eval) => {
                        matched += 1;
                        matched_eval = Some(sub_eval);
                    }
                    Err(err) => errors.push(format!("branch[{idx}]: {err}")),
                }
            }
            if matched != 1 {
                return Err(format!(
                    "{path}: expected exactly 1 oneOf match, got {matched}; errors: {}",
                    errors.join(" | ")
                ));
            }
            if let Some(sub_eval) = matched_eval {
                evaluated.extend(sub_eval);
            }
        }

        if let Some(all) = obj.get("allOf").and_then(Value::as_array) {
            for sub in all {
                evaluated.extend(self.validate(doc, sub, value, path)?);
            }
        }

        if let Some(cond) = obj.get("if") {
            match self.validate(doc, cond, value, path) {
                Ok(if_eval) => {
                    evaluated.extend(if_eval);
                    if let Some(then_schema) = obj.get("then") {
                        evaluated.extend(self.validate(doc, then_schema, value, path)?);
                    }
                }
                Err(_) => {
                    if let Some(else_schema) = obj.get("else") {
                        evaluated.extend(self.validate(doc, else_schema, value, path)?);
                    }
                }
            }
        }

        if let Some(uneval) = obj.get("unevaluatedProperties")
            && let Some(map) = value.as_object()
        {
            if uneval == &Value::Bool(false) {
                for key in map.keys() {
                    if !evaluated.contains(key) {
                        return Err(format!("{path}: unexpected unevaluated property {key:?}"));
                    }
                }
            } else {
                panic!("unsupported unevaluatedProperties schema: {uneval}");
            }
        }

        Ok(evaluated)
    }

    fn validate_object(
        &self,
        doc: &'a Value,
        schema_obj: &'a serde_json::Map<String, Value>,
        map: &serde_json::Map<String, Value>,
        path: &str,
    ) -> Result<BTreeSet<String>, String> {
        let mut evaluated = BTreeSet::new();

        if let Some(req) = schema_obj.get("required").and_then(Value::as_array) {
            for key in req.iter().filter_map(Value::as_str) {
                if !map.contains_key(key) {
                    return Err(format!("{path}: missing required key {key:?}"));
                }
            }
        }

        if let Some(min_props) = schema_obj.get("minProperties").and_then(Value::as_u64)
            && (map.len() as u64) < min_props
        {
            return Err(format!("{path}: {} < minProperties {min_props}", map.len()));
        }

        if let Some(max_props) = schema_obj.get("maxProperties").and_then(Value::as_u64)
            && (map.len() as u64) > max_props
        {
            return Err(format!("{path}: {} > maxProperties {max_props}", map.len()));
        }

        let props = schema_obj.get("properties").and_then(Value::as_object);
        let prop_names_schema = schema_obj.get("propertyNames");
        let addl = schema_obj.get("additionalProperties");

        for (key, val) in map {
            let child_path = format!("{path}.{key}");
            if let Some(name_schema) = prop_names_schema {
                self.validate(doc, name_schema, &Value::String(key.clone()), &child_path)?;
            }

            if let Some(prop_schema) = props.and_then(|p| p.get(key)) {
                evaluated.insert(key.clone());
                self.validate(doc, prop_schema, val, &child_path)?;
            } else if let Some(addl_schema) = addl {
                if addl_schema == &Value::Bool(false) {
                    return Err(format!("{path}: unexpected additional property {key:?}"));
                }
                if addl_schema.is_object() {
                    evaluated.insert(key.clone());
                    self.validate(doc, addl_schema, val, &child_path)?;
                }
            }
        }

        Ok(evaluated)
    }

    fn validate_array(
        &self,
        doc: &'a Value,
        schema_obj: &'a serde_json::Map<String, Value>,
        arr: &[Value],
        path: &str,
    ) -> Result<(), String> {
        if let Some(min_items) = schema_obj.get("minItems").and_then(Value::as_u64)
            && (arr.len() as u64) < min_items
        {
            return Err(format!("{path}: len {} < minItems {min_items}", arr.len()));
        }

        if let Some(max_items) = schema_obj.get("maxItems").and_then(Value::as_u64)
            && (arr.len() as u64) > max_items
        {
            return Err(format!("{path}: len {} > maxItems {max_items}", arr.len()));
        }

        if schema_obj.get("uniqueItems").and_then(Value::as_bool) == Some(true) {
            for i in 0..arr.len() {
                for j in (i + 1)..arr.len() {
                    if arr[i] == arr[j] {
                        return Err(format!(
                            "{path}: duplicate item {} at [{i}] and [{j}]",
                            arr[i]
                        ));
                    }
                }
            }
        }

        if let Some(item_schema) = schema_obj.get("items") {
            for (idx, item) in arr.iter().enumerate() {
                self.validate(doc, item_schema, item, &format!("{path}[{idx}]"))?;
            }
        }

        Ok(())
    }
}

fn follow_pointer<'a>(doc: &'a Value, pointer: &str) -> &'a Value {
    if pointer.is_empty() {
        return doc;
    }

    let mut cursor = doc;
    for raw_seg in pointer.trim_start_matches('/').split('/') {
        let seg = raw_seg.replace("~1", "/").replace("~0", "~");
        cursor = cursor
            .get(&seg)
            .unwrap_or_else(|| panic!("invalid JSON pointer segment {seg:?} in {pointer:?}"));
    }

    cursor
}

fn validate_type(ty: &str, value: &Value, path: &str) -> Result<(), String> {
    let ok = match ty {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        "number" => value.is_number(),
        "integer" => {
            value.is_i64()
                || value.is_u64()
                || value
                    .as_f64()
                    .is_some_and(|n| n.is_finite() && n.fract() == 0.0)
        }
        other => panic!("unsupported JSON Schema type {other:?}"),
    };

    if ok {
        Ok(())
    } else {
        Err(format!("{path}: expected type {ty}, got {value}"))
    }
}

fn matches_known_pattern(pattern: &str, s: &str) -> bool {
    match pattern {
        "^[0-9a-f]{16}$" => {
            s.len() == 16
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }
        "^[0-9A-Z]{5}$" => {
            s.len() == 5
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())
        }
        "^(0|[1-9][0-9]*)$" => {
            s == "0"
                || (!s.is_empty() && !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()))
        }
        r"^[^\u0000-\u001f\u007f]+$" => !s.is_empty() && s.bytes().all(|b| b > 0x1f && b != 0x7f),
        other => panic!("unsupported JSON Schema pattern {other:?}"),
    }
}

fn sample_rich_trace() -> trace::Trace {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let fp = trace::SqlFingerprint::from_sql("UPDATE accounts SET balance = 10 WHERE id = 1");
    let mut meta = trace::StepMetadata::new();
    meta.commands = vec![
        observer::CommandBucket::Begin,
        observer::CommandBucket::Commit,
        observer::CommandBucket::Rollback,
        observer::CommandBucket::Savepoint,
        observer::CommandBucket::Release,
        observer::CommandBucket::Other,
        observer::CommandBucket::Insert(observer::RowCountBucket::Zero),
        observer::CommandBucket::Update(observer::RowCountBucket::One),
        observer::CommandBucket::Delete(observer::RowCountBucket::Many),
        observer::CommandBucket::Merge(observer::RowCountBucket::Zero),
        observer::CommandBucket::Select(observer::RowCountBucket::One),
        observer::CommandBucket::Copy(observer::RowCountBucket::Many),
    ];
    meta.tx_status = Some(backend::TransactionStatus::InTransaction);
    meta.sqlstate = Some(sqlstate::SqlState::SERIALIZATION_FAILURE);
    meta.sql_fingerprint = Some(fp);
    meta.blocked_by = vec![w2];

    let cycle = lock_graph::WaitCycle::new(vec![w1, w2]).unwrap();
    let d2 = choice::ChoiceDomain::new(2).unwrap();
    let decision =
        choice::ChoiceDecision::new(choice::ChoiceIndex(0), w1, d2, choice::ChoiceValue(1))
            .unwrap();
    let label = trace::CheckpointLabel::new("after_update").unwrap();

    trace::Trace::new(
        ids::Seed(42),
        policy::ExplorationMode::BoundedExhaustive,
        vec![w1, w2],
        vec![fault::ScheduledFault {
            worker: w1,
            site_index: ids::SiteIndex(2),
            kind: fault::FaultKind::AmbiguousCommit,
        }],
        vec![
            trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: w1,
                meta: Some(meta),
            },
            trace::TraceEvent::Checkpoint {
                step: ids::StepIndex(1),
                worker: w1,
                label,
            },
            trace::TraceEvent::FaultInjected {
                step: ids::StepIndex(2),
                worker: w1,
                site_index: ids::SiteIndex(2),
                kind: fault::FaultKind::AmbiguousCommit,
            },
            trace::TraceEvent::WakeupObserved {
                step: ids::StepIndex(3),
                worker: w2,
            },
            trace::TraceEvent::DeadlockObserved {
                step: ids::StepIndex(4),
                cycle,
            },
            trace::TraceEvent::TeardownCompleted {
                step: ids::StepIndex(5),
                worker: w1,
            },
            trace::TraceEvent::ChoiceMade {
                step: ids::StepIndex(6),
                decision,
            },
        ],
    )
    .unwrap()
}

fn sample_next_commands() -> output::NextCommandsJson {
    output::NextCommandsJson {
        inspect: "pgsim inspect fail.trace".to_owned(),
        replay: "pgsim replay fail.trace --upstream postgres://pg@127.0.0.1:5432/db".to_owned(),
        shrink: "pgsim shrink fail.trace --upstream postgres://pg@127.0.0.1:5432/db -- cmd"
            .to_owned(),
    }
}

fn sample_harness_diag() -> output::HarnessDiagnosticsJson {
    output::HarnessDiagnosticsJson {
        harness_stdout_tail: Some("stdout tail\n".to_owned()),
        harness_stderr_tail: Some("stderr tail\n".to_owned()),
        harness_exit_code: Some(1),
    }
}

fn sample_decision() -> choice::ChoiceDecision {
    choice::ChoiceDecision::new(
        choice::ChoiceIndex(0),
        ids::WorkerId(1),
        choice::ChoiceDomain::new(4).unwrap(),
        choice::ChoiceValue(2),
    )
    .unwrap()
}

fn sample_scheduled_fault() -> fault::ScheduledFault {
    fault::ScheduledFault {
        worker: ids::WorkerId(1),
        site_index: ids::SiteIndex(3),
        kind: fault::FaultKind::SerializationFailure,
    }
}

#[test]
fn all_cli_and_trace_envelopes_conform_to_json_schemas() {
    let cli_schema: Value = serde_json::from_str(CLI_SCHEMA_JSON).unwrap();
    let trace_schema: Value = serde_json::from_str(TRACE_SCHEMA_JSON).unwrap();
    let reg = SchemaRegistry {
        cli: &cli_schema,
        trace: &trace_schema,
    };

    let elapsed = Duration::from_millis(123);
    let fp = trace::SqlFingerprint::from_sql("INSERT INTO items VALUES (1)");
    let rich_trace = sample_rich_trace();
    let rich_trace_val = serde_json::to_value(&rich_trace).unwrap();
    reg.validate_trace(&rich_trace_val).unwrap();

    // Verify fingerprint serialized as 16-char lowercase hex.
    let fp_val = serde_json::to_value(fp).unwrap();
    let fp_str = fp_val.as_str().unwrap();
    assert_eq!(fp_str.len(), 16);
    assert!(
        fp_str
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );

    let scheduled = sample_scheduled_fault();
    let cycle = lock_graph::WaitCycle::new(vec![ids::WorkerId(1), ids::WorkerId(2)]).unwrap();
    let decision = sample_decision();

    // 1. Doctor
    let doctor_env = output::CommandEnvelope::new(
        "doctor",
        "healthy",
        elapsed,
        output::DoctorOutputJson {
            healthy: true,
            detected_isolation: fault::IsolationLevel::RepeatableRead,
            checks: vec![output::DoctorCheckJson {
                name: "connection".to_owned(),
                status: output::DoctorStatusLabel::Pass,
                detail: "connected".to_owned(),
            }],
        },
    );
    reg.validate_cli(&serde_json::to_value(&doctor_env).unwrap())
        .unwrap();

    // 2. Inspect
    let inspect_env = output::CommandEnvelope::new(
        "inspect",
        "ok",
        elapsed,
        output::InspectOutputJson::from_trace(&rich_trace),
    );
    reg.validate_cli(&serde_json::to_value(&inspect_env).unwrap())
        .unwrap();

    // 3. Diff (Identical & Different)
    let diff_same = output::CommandEnvelope::new(
        "diff",
        "identical",
        elapsed,
        output::DiffOutputJson {
            diff: rich_trace.diff(&rich_trace),
        },
    );
    reg.validate_cli(&serde_json::to_value(&diff_same).unwrap())
        .unwrap();

    let other_trace = trace::Trace::new(
        ids::Seed(99),
        policy::ExplorationMode::Scripted,
        vec![ids::WorkerId(1)],
        Vec::new(),
        vec![trace::TraceEvent::WakeupObserved {
            step: ids::StepIndex(0),
            worker: ids::WorkerId(1),
        }],
    )
    .unwrap();
    let diff_changed = output::CommandEnvelope::new(
        "diff",
        "different",
        elapsed,
        output::DiffOutputJson {
            diff: rich_trace.diff(&other_trace),
        },
    );
    reg.validate_cli(&serde_json::to_value(&diff_changed).unwrap())
        .unwrap();

    let prefix_trace = trace::Trace::new(
        ids::Seed(42),
        policy::ExplorationMode::BoundedExhaustive,
        vec![ids::WorkerId(1), ids::WorkerId(2)],
        vec![fault::ScheduledFault {
            worker: ids::WorkerId(1),
            site_index: ids::SiteIndex(2),
            kind: fault::FaultKind::AmbiguousCommit,
        }],
        rich_trace.events()[..2].to_vec(),
    )
    .unwrap();
    let diff_left_extra = output::CommandEnvelope::new(
        "diff",
        "different",
        elapsed,
        output::DiffOutputJson {
            diff: rich_trace.diff(&prefix_trace),
        },
    );
    let diff_left_extra_val = serde_json::to_value(&diff_left_extra).unwrap();
    assert!(
        diff_left_extra_val["diff"]["different"]["first_event_divergence"]
            .get("left_extra")
            .is_some()
    );
    reg.validate_cli(&diff_left_extra_val).unwrap();

    let diff_right_extra = output::CommandEnvelope::new(
        "diff",
        "different",
        elapsed,
        output::DiffOutputJson {
            diff: prefix_trace.diff(&rich_trace),
        },
    );
    let diff_right_extra_val = serde_json::to_value(&diff_right_extra).unwrap();
    assert!(
        diff_right_extra_val["diff"]["different"]["first_event_divergence"]
            .get("right_extra")
            .is_some()
    );
    reg.validate_cli(&diff_right_extra_val).unwrap();

    // 4. Sweep (all_passed, baseline_failed, & failure_found)
    let sweep_baseline_fail = output::CommandEnvelope::new(
        "sweep",
        "baseline_failed",
        elapsed,
        output::SweepOutputJson::BaselineFailed {
            faults_tested: 0,
            reason: "baseline violated invariant".to_owned(),
            observed_site_count: 3,
            faults_fired: Vec::new(),
            deadlocks: Vec::new(),
            coverage_features: 5,
            harness: sample_harness_diag(),
            saved_trace: Some(output::SavedTraceJson {
                trace_out: "baseline.trace".to_owned(),
                next_commands: Some(sample_next_commands()),
            }),
        },
    );
    reg.validate_cli(&serde_json::to_value(&sweep_baseline_fail).unwrap())
        .unwrap();
    let sweep_pass = output::CommandEnvelope::new(
        "sweep",
        "all_passed",
        elapsed,
        output::SweepOutputJson::AllPassed {
            faults_tested: 4,
            observed_site_count: 5,
            faults_fired: Vec::new(),
            deadlocks: Vec::new(),
            coverage_features: 12,
        },
    );
    reg.validate_cli(&serde_json::to_value(&sweep_pass).unwrap())
        .unwrap();

    let sweep_fail = output::CommandEnvelope::new(
        "sweep",
        "failure_found",
        elapsed,
        output::SweepOutputJson::FailureFound {
            faults_tested: 2,
            reason: "invariant violated".to_owned(),
            fault: scheduled.clone(),
            triggered_fault: Some(output::TriggeredFaultJson {
                worker: ids::WorkerId(1),
                site_index: ids::SiteIndex(3),
                kind: fault::FaultKind::SerializationFailure,
                site_kind: Some(fault::SiteKind::ExecutableQuery),
                sql_fingerprint: Some(fp),
                isolation: Some(fault::IsolationLevel::Serializable),
            }),
            observed_site_count: 5,
            faults_fired: vec![scheduled.clone()],
            deadlocks: vec![cycle.clone()],
            coverage_features: 15,
            harness: sample_harness_diag(),
            saved_trace: Some(output::SavedTraceJson {
                trace_out: "fail.trace".to_owned(),
                next_commands: Some(sample_next_commands()),
            }),
        },
    );
    reg.validate_cli(&serde_json::to_value(&sweep_fail).unwrap())
        .unwrap();

    // 5. Shrink
    let shrink_env = output::CommandEnvelope::new(
        "shrink",
        "reproduced",
        elapsed,
        output::ShrinkOutputJson::Reproduced {
            initial_size: 8,
            final_size: 3,
            evaluations: 14,
            workers: vec![ids::WorkerId(1)],
            faults: vec![scheduled.clone()],
            preemptions: vec![shrink::PreemptionPoint {
                step: ids::StepIndex(2),
                next_worker: ids::WorkerId(1),
            }],
            choices: vec![decision],
            saved_trace: Some(output::SavedTraceJson {
                trace_out: "min.trace".to_owned(),
                next_commands: Some(sample_next_commands()),
            }),
        },
    );
    reg.validate_cli(&serde_json::to_value(&shrink_env).unwrap())
        .unwrap();

    let shrink_not_reproduced = output::CommandEnvelope::new(
        "shrink",
        "not_reproduced",
        elapsed,
        output::ShrinkOutputJson::NotReproduced {
            initial_size: 8,
            evaluations: 1,
        },
    );
    reg.validate_cli(&serde_json::to_value(&shrink_not_reproduced).unwrap())
        .unwrap();

    // 6. Explore (all_passed & failure_found)
    let explore_pass = output::CommandEnvelope::new(
        "explore",
        "all_passed",
        elapsed,
        output::ExploreOutputJson::AllPassed {
            runs_executed: 6,
            pruned_branches: 2,
            diverged_branches: 1,
            choices: Vec::new(),
            observed_site_count: 0,
            deadlocks: Vec::new(),
            coverage_features: 0,
        },
    );
    let explore_pass_val = serde_json::to_value(&explore_pass).unwrap();
    reg.validate_cli(&explore_pass_val).unwrap();
    assert_eq!(explore_pass_val["pruned_branches"], json!(2));
    assert_eq!(explore_pass_val["diverged_branches"], json!(1));

    let explore_fail = output::CommandEnvelope::new(
        "explore",
        "failure_found",
        elapsed,
        output::ExploreOutputJson::FailureFound {
            runs_executed: 4,
            run_index: 3,
            reason: "assertion failed".to_owned(),
            choices: vec![decision],
            observed_site_count: 7,
            deadlocks: vec![cycle.clone()],
            coverage_features: 9,
            harness: sample_harness_diag(),
            saved_trace: Some(output::SavedTraceJson {
                trace_out: "explore.trace".to_owned(),
                next_commands: Some(sample_next_commands()),
            }),
        },
    );
    let explore_fail_val = serde_json::to_value(&explore_fail).unwrap();
    reg.validate_cli(&explore_fail_val).unwrap();
    assert!(explore_fail_val.get("pruned_branches").is_none());
    assert!(explore_fail_val.get("diverged_branches").is_none());

    // 7. Fuzz (all_passed & failure_found)
    let fuzz_pass = output::CommandEnvelope::new(
        "fuzz",
        "all_passed",
        elapsed,
        output::FuzzOutputJson::AllPassed {
            runs_executed: 20,
            runs_attempted: 24,
            corpus_size: 5,
            total_features: 42,
            observed_site_count: 0,
            faults_fired: Vec::new(),
            deadlocks: Vec::new(),
            choices: Vec::new(),
        },
    );
    reg.validate_cli(&serde_json::to_value(&fuzz_pass).unwrap())
        .unwrap();

    let mut overrides = BTreeMap::new();
    overrides.insert(ids::StepIndex(3), ids::WorkerId(2));
    let genome = policy::coverage::EvolutionInput::new(
        ids::Seed(7),
        ids::PreemptionBound(2),
        ids::YieldBudget::DEFAULT,
        vec![scheduled.clone()],
        vec![choice::ChoiceValue(1)],
        overrides,
    );
    let fuzz_fail = output::CommandEnvelope::new(
        "fuzz",
        "failure_found",
        elapsed,
        output::FuzzOutputJson::FailureFound {
            runs_executed: 8,
            runs_attempted: 10,
            total_features: 19,
            run_index: 7,
            reason: "lost update".to_owned(),
            input: Box::new(genome),
            observed_site_count: 4,
            faults_fired: vec![scheduled.clone()],
            deadlocks: vec![cycle.clone()],
            choices: vec![decision],
            harness: sample_harness_diag(),
            saved_trace: Some(output::SavedTraceJson {
                trace_out: "fuzz.trace".to_owned(),
                next_commands: Some(sample_next_commands()),
            }),
        },
    );
    reg.validate_cli(&serde_json::to_value(&fuzz_fail).unwrap())
        .unwrap();

    // 8. ErrorEnvelopeJson
    let err_env = output::ErrorEnvelopeJson::new("explore", "schedule_diverged", "diverged");
    reg.validate_cli(&serde_json::to_value(&err_env).unwrap())
        .unwrap();

    // 9. ServerEventEnvelopeJson (Ready, Completed, Error)
    let ready = output::ServerEventEnvelopeJson::new(output::ServerEventJson::Ready {
        protocol_version: 1,
        pgsim_version: "0.1.0-dev".to_owned(),
        proxy_listen: "127.0.0.1:6432".parse::<SocketAddr>().unwrap(),
        rpc_listen: "127.0.0.1:6433".parse::<SocketAddr>().unwrap(),
    });
    reg.validate_cli(&serde_json::to_value(&ready).unwrap())
        .unwrap();

    let completed = output::ServerEventEnvelopeJson::new(output::ServerEventJson::Completed {
        trace: rich_trace,
        observed_sites: vec![
            fault::FaultSite::new(
                ids::WorkerId(1),
                ids::SiteIndex(0),
                fault::SiteKind::ExecutableQuery,
            )
            .with_fingerprint(Some(fp))
            .with_isolation(Some(fault::IsolationLevel::ReadCommitted))
            .with_tx_control(fault::TxControlSite::TxControl),
        ],
        faults_fired: vec![scheduled],
        deadlocks: vec![cycle],
        choices: vec![decision],
        coverage_features: 11,
        duration_ms: 45,
    });
    let completed_val = serde_json::to_value(&completed).unwrap();
    reg.validate_cli(&completed_val).unwrap();
    assert_eq!(
        completed_val["observed_sites"][0]["tx_control"],
        "tx_control"
    );

    let srv_err = output::ServerEventEnvelopeJson::new(output::ServerEventJson::Error {
        error: output::ErrorDetailJson {
            code: "schedule_diverged".to_owned(),
            message: "expected w1".to_owned(),
        },
    });
    reg.validate_cli(&serde_json::to_value(&srv_err).unwrap())
        .unwrap();

    // Negative checks verifying our validator enforces key wire-format v1 constraints.
    let bad_fp = json!({
        "format_version": 1,
        "seed": 1,
        "mode": "pct",
        "workers": [1],
        "faults": [],
        "events": [{ "step": { "step": 0, "worker": 1, "meta": { "sql_fingerprint": "0xDEADBEEF" } } }]
    });
    assert!(reg.validate_trace(&bad_fp).is_err());

    let bad_mode = json!({
        "format_version": 1,
        "seed": 1,
        "mode": "Pct",
        "workers": [],
        "faults": [],
        "events": []
    });
    assert!(reg.validate_trace(&bad_mode).is_err());

    let mut bad_null_branch = explore_fail_val;
    bad_null_branch
        .as_object_mut()
        .unwrap()
        .insert("pruned_branches".to_owned(), Value::Null);
    assert!(reg.validate_cli(&bad_null_branch).is_err());

    let doctor_val = serde_json::to_value(&doctor_env).unwrap();
    let mut doctor_extra = doctor_val.clone();
    doctor_extra
        .as_object_mut()
        .unwrap()
        .insert("unexpected_field".to_owned(), json!(true));
    assert!(reg.validate_cli(&doctor_extra).is_err());

    let mut doctor_cross_cmd = doctor_val;
    doctor_cross_cmd
        .as_object_mut()
        .unwrap()
        .insert("faults_tested".to_owned(), json!(1));
    assert!(reg.validate_cli(&doctor_cross_cmd).is_err());

    let mut fuzz_extra_input = serde_json::to_value(&fuzz_fail).unwrap();
    fuzz_extra_input["input"]
        .as_object_mut()
        .unwrap()
        .insert("extra".to_owned(), json!(1));
    assert!(reg.validate_cli(&fuzz_extra_input).is_err());

    let mut bad_fault_site_extra = completed_val.clone();
    bad_fault_site_extra["observed_sites"][0]
        .as_object_mut()
        .unwrap()
        .insert("extra".to_owned(), json!("nope"));
    assert!(reg.validate_cli(&bad_fault_site_extra).is_err());

    let mut bad_tx_control = completed_val.clone();
    bad_tx_control["observed_sites"][0]["tx_control"] = json!("TxControl");
    assert!(reg.validate_cli(&bad_tx_control).is_err());

    let mut bad_site_kind = completed_val.clone();
    bad_site_kind["observed_sites"][0]["kind"] = json!("ExecutableQuery");
    assert!(reg.validate_cli(&bad_site_kind).is_err());

    let mut bad_isolation = completed_val.clone();
    bad_isolation["observed_sites"][0]["isolation"] = json!("ReadCommitted");
    assert!(reg.validate_cli(&bad_isolation).is_err());

    let mut bad_fault_kind = completed_val;
    bad_fault_kind["faults_fired"][0]["kind"] = json!("SerializationFailure");
    assert!(reg.validate_cli(&bad_fault_kind).is_err());
}
