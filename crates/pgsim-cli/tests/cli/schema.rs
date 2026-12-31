//! Generated JSON Schema drift checks and golden vector round-trip tests.

use std::collections::BTreeMap;

use pgsim::{
    core::{choice, fault, ids, lock_graph, observer, policy, shrink, trace},
    wire::{backend, sqlstate},
};
use pgsim_proxy::rpc;
use serde_json::Value;

use crate::output;

const RPC_VECTORS_JSON: &str = include_str!("../../../../spec/vectors/rpc-framing.json");
const CLI_VECTORS_JSON: &str = include_str!("../../../../spec/vectors/cli-envelopes.json");
const TRACE_SCHEMA_JSON: &str = include_str!("../../../../spec/schemas/trace.v1.schema.json");
const RPC_SCHEMA_JSON: &str = include_str!("../../../../spec/schemas/control-rpc.v1.schema.json");
const CLI_SCHEMA_JSON: &str = include_str!("../../../../spec/schemas/cli-output.v1.schema.json");

#[cfg(feature = "schema")]
#[derive(schemars::JsonSchema)]
#[serde(untagged)]
#[allow(dead_code)]
enum ControlRpcSchema {
    Request(rpc::RpcRequest),
    Response(rpc::RpcResponse),
}

#[cfg(feature = "schema")]
fn assert_schema_matches(relative_path: &str, schema: schemars::Schema) {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let schema_path = manifest_dir.join("../..").join(relative_path);
    let mut rendered = serde_json::to_string_pretty(&schema).unwrap();
    rendered.push('\n');

    if std::env::var_os("PGSIM_UPDATE_SCHEMAS").is_some() {
        if let Some(parent) = schema_path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&schema_path, &rendered).unwrap();
        return;
    }

    let checked_in = std::fs::read_to_string(&schema_path).unwrap_or_else(|err| {
        panic!("failed to read {relative_path}: {err} (run with PGSIM_UPDATE_SCHEMAS=1)")
    });

    assert_eq!(
        checked_in, rendered,
        "schema drift detected in {relative_path}; regenerate with \
         `PGSIM_UPDATE_SCHEMAS=1 cargo test -p pgsim-cli --all-features --test cli schema`"
    );
}

#[cfg(feature = "schema")]
#[test]
fn checked_in_json_schemas_match_schemars_output() {
    assert_schema_matches(
        "spec/schemas/trace.v1.schema.json",
        schemars::schema_for!(trace::Trace),
    );
    assert_schema_matches(
        "spec/schemas/control-rpc.v1.schema.json",
        schemars::schema_for!(ControlRpcSchema),
    );
    assert_schema_matches(
        "spec/schemas/cli-output.v1.schema.json",
        schemars::schema_for!(output::CliOutputSchema),
    );
}

fn assert_round_trip<T>(name: &str, payload: &Value)
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    let decoded: T = serde_json::from_value(payload.clone())
        .unwrap_or_else(|err| panic!("vector `{name}` failed to deserialize: {err}"));
    let reencoded = serde_json::to_value(&decoded)
        .unwrap_or_else(|err| panic!("vector `{name}` failed to serialize: {err}"));

    assert_eq!(&reencoded, payload, "vector `{name}` round-trip mismatch");
}

#[test]
fn rpc_framing_vectors_round_trip_through_rust_types() {
    let doc: Value = serde_json::from_str(RPC_VECTORS_JSON).unwrap();

    assert_eq!(
        doc["protocol_version"].as_u64(),
        Some(u64::from(rpc::PROTOCOL_VERSION))
    );

    for entry in doc["requests"].as_array().unwrap() {
        assert_round_trip::<rpc::RpcRequest>(entry["name"].as_str().unwrap(), &entry["payload"]);
    }

    for entry in doc["responses"].as_array().unwrap() {
        assert_round_trip::<rpc::RpcResponse>(entry["name"].as_str().unwrap(), &entry["payload"]);
    }
}

#[test]
fn cli_envelope_vectors_round_trip_through_rust_types() {
    let doc: Value = serde_json::from_str(CLI_VECTORS_JSON).unwrap();

    assert_eq!(
        doc["schema_version"].as_u64(),
        Some(u64::from(output::CLI_SCHEMA_VERSION))
    );

    for entry in doc["envelopes"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        let payload = &entry["payload"];
        let command = payload["command"].as_str().unwrap();
        let outcome = payload["outcome"].as_str().unwrap();

        match (command, outcome) {
            ("doctor", "healthy" | "unhealthy") => {
                assert_round_trip::<output::CommandEnvelope<output::DoctorOutputJson>>(
                    name, payload,
                );
            }
            ("inspect", "ok") => {
                assert_round_trip::<output::CommandEnvelope<trace::Trace>>(name, payload);
            }
            ("diff", "identical" | "different") => {
                assert_round_trip::<output::CommandEnvelope<output::DiffOutputJson>>(name, payload);
            }
            ("replay", "passed") => {
                assert_round_trip::<output::CommandEnvelope<output::ReplayPassedData>>(
                    name, payload,
                );
            }
            ("replay", "failed") => {
                assert_round_trip::<output::CommandEnvelope<output::ReplayFailedData>>(
                    name, payload,
                );
            }
            ("verify", "passed" | "failed") => {
                assert_round_trip::<output::CommandEnvelope<output::VerifyDataJson>>(name, payload);
            }
            ("sweep", "all_passed") => {
                assert_round_trip::<output::CommandEnvelope<output::SweepAllPassedData>>(
                    name, payload,
                );
            }
            ("sweep", "baseline_failed") => {
                assert_round_trip::<output::CommandEnvelope<output::SweepBaselineFailedData>>(
                    name, payload,
                );
            }
            ("sweep", "failure_found") => {
                assert_round_trip::<output::CommandEnvelope<output::SweepFailureFoundData>>(
                    name, payload,
                );
            }
            ("shrink", "reproduced") => {
                assert_round_trip::<output::CommandEnvelope<output::ShrinkReproducedData>>(
                    name, payload,
                );
            }
            ("shrink", "not_reproduced") => {
                assert_round_trip::<output::CommandEnvelope<output::ShrinkNotReproducedData>>(
                    name, payload,
                );
            }
            ("explore", "all_passed") => {
                assert_round_trip::<output::CommandEnvelope<output::ExploreAllPassedData>>(
                    name, payload,
                );
            }
            ("explore", "failure_found") => {
                assert_round_trip::<output::CommandEnvelope<output::ExploreFailureFoundData>>(
                    name, payload,
                );
            }
            ("fuzz", "all_passed") => {
                assert_round_trip::<output::CommandEnvelope<output::FuzzAllPassedData>>(
                    name, payload,
                );
            }
            ("fuzz", "failure_found") => {
                assert_round_trip::<output::CommandEnvelope<output::FuzzFailureFoundData>>(
                    name, payload,
                );
            }
            (_, "error") => {
                assert_round_trip::<output::ErrorEnvelopeJson>(name, payload);
            }
            other => panic!("unexpected cli vector ({name}): {other:?}"),
        }
    }

    for entry in doc["server_events"].as_array().unwrap() {
        assert_round_trip::<output::ServerEventEnvelopeJson>(
            entry["name"].as_str().unwrap(),
            &entry["payload"],
        );
    }
}

#[test]
fn wire_json_uses_consistent_tags_and_normalized_field_names() {
    let w1 = ids::WorkerId(1);
    let w2 = ids::WorkerId(2);
    let fp = trace::SqlFingerprint::from_sql("UPDATE accounts SET balance = 10 WHERE id = 1");
    let mut meta = trace::StepMetadata::new();
    meta.commands = vec![
        observer::CommandBucket::Begin,
        observer::CommandBucket::Insert(observer::RowCountBucket::One),
    ];
    meta.tx_status = Some(backend::TransactionStatus::InTransaction);
    meta.sqlstate = Some(sqlstate::SqlState::SERIALIZATION_FAILURE);
    meta.sql_fingerprint = Some(fp);
    meta.blocked_by = vec![w2];

    let decision = choice::ChoiceDecision::new(
        choice::ChoiceIndex(0),
        w1,
        choice::ChoiceDomain::new(4).unwrap(),
        choice::ChoiceValue(2),
    )
    .unwrap();
    let choice_val = serde_json::to_value(decision).unwrap();
    assert_eq!(choice_val["domain_len"], 4);
    assert!(choice_val.get("domain").is_none());

    let site = fault::FaultSite::new(w1, ids::SiteIndex(3), fault::SiteKind::ExecutableQuery);
    let site_val = serde_json::to_value(&site).unwrap();
    assert_eq!(site_val["site_index"], 3);
    assert!(site_val.get("index").is_none());

    let cycle = lock_graph::WaitCycle::new(vec![w1, w2]).unwrap();
    let tr = trace::Trace::new(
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
            trace::TraceEvent::DeadlockObserved {
                step: ids::StepIndex(1),
                cycle,
            },
            trace::TraceEvent::ChoiceMade {
                step: ids::StepIndex(2),
                decision,
            },
        ],
    )
    .unwrap();

    let tr_val = serde_json::to_value(&tr).unwrap();
    assert_eq!(tr_val["events"][0]["type"], "step");
    assert_eq!(tr_val["events"][0]["meta"]["commands"][0]["kind"], "begin");
    assert_eq!(tr_val["events"][0]["meta"]["commands"][1]["kind"], "insert");
    assert_eq!(tr_val["events"][0]["meta"]["commands"][1]["rows"], "one");
    assert_eq!(tr_val["events"][1]["type"], "deadlock_observed");
    assert_eq!(tr_val["events"][2]["type"], "choice_made");
    assert_eq!(tr_val["events"][2]["domain_len"], 4);

    let same = serde_json::to_value(tr.diff(&tr)).unwrap();
    assert_eq!(same["status"], "identical");
    assert_eq!(same["event_count"], 3);

    let mut shorter_events = tr.events().to_vec();
    shorter_events.pop();
    let shorter = trace::Trace::new(
        ids::Seed(42),
        policy::ExplorationMode::BoundedExhaustive,
        vec![w1, w2],
        tr.faults().to_vec(),
        shorter_events,
    )
    .unwrap();
    let diff = serde_json::to_value(tr.diff(&shorter)).unwrap();
    assert_eq!(diff["status"], "different");
    assert_eq!(diff["first_event_divergence"]["kind"], "left_extra");

    let mut summary = output::RunSummaryJson::default();
    summary.metrics.coverage_features = 11;
    let fuzz_data = output::FuzzAllPassedData {
        runs_executed: 5,
        runs_attempted: 6,
        corpus_size: 2,
        summary,
    };
    let fuzz_val = serde_json::to_value(&fuzz_data).unwrap();
    assert_eq!(fuzz_val["coverage_features"], 11);
    assert!(fuzz_val.get("total_features").is_none());

    let _ = shrink::PreemptionPoint {
        step: ids::StepIndex(0),
        next_worker: w1,
    };
    let _ = BTreeMap::<ids::StepIndex, ids::WorkerId>::new();
}

/// Validates a JSON value against a checked-in Draft 2020-12 schema emitted by `schemars`.
///
/// Panics on any unknown schema keyword, pattern, or format so new constraints are never skipped.
fn validate_against_schema(
    root: &Value,
    schema: &Value,
    instance: &Value,
    path: &str,
) -> Result<(), String> {
    if let Some(b) = schema.as_bool() {
        return if b {
            Ok(())
        } else {
            Err(format!("{path}: rejected by boolean schema false"))
        };
    }

    let obj = schema
        .as_object()
        .ok_or_else(|| format!("{path}: schema must be object or boolean, got {schema}"))?;

    for (key, value) in obj {
        match key.as_str() {
            "$schema" | "$defs" | "title" | "description" | "default" => {}
            "$ref" => {
                let target_ref = value
                    .as_str()
                    .ok_or_else(|| format!("{path}: $ref must be string"))?;
                let target = resolve_json_pointer(root, target_ref)?;
                validate_against_schema(root, target, instance, path)?;
            }
            "anyOf" => {
                let branches = value
                    .as_array()
                    .ok_or_else(|| format!("{path}: anyOf must be array"))?;
                if !branches
                    .iter()
                    .any(|branch| validate_against_schema(root, branch, instance, path).is_ok())
                {
                    return Err(format!("{path}: matched no anyOf branch"));
                }
            }
            "oneOf" => {
                let branches = value
                    .as_array()
                    .ok_or_else(|| format!("{path}: oneOf must be array"))?;
                let matches = branches
                    .iter()
                    .filter(|branch| validate_against_schema(root, branch, instance, path).is_ok())
                    .count();
                if matches != 1 {
                    return Err(format!(
                        "{path}: expected exactly 1 oneOf match, got {matches}"
                    ));
                }
            }
            "const" => {
                if instance != value {
                    return Err(format!("{path}: expected const {value}, got {instance}"));
                }
            }
            "enum" => {
                let allowed = value
                    .as_array()
                    .ok_or_else(|| format!("{path}: enum must be array"))?;
                if !allowed.iter().any(|candidate| candidate == instance) {
                    return Err(format!("{path}: value {instance} not in enum {allowed:?}"));
                }
            }
            "type" => validate_type(value, instance, path)?,
            "format" => {
                if let Some(num) = instance.as_number() {
                    validate_number_format(value, num, path)?;
                }
            }
            "minimum" => {
                if let Some(num) = instance.as_f64() {
                    let min = value
                        .as_f64()
                        .ok_or_else(|| format!("{path}: minimum must be number"))?;
                    if num < min {
                        return Err(format!("{path}: value {num} < minimum {min}"));
                    }
                }
            }
            "minLength" => {
                if let Some(s) = instance.as_str() {
                    let min = value
                        .as_u64()
                        .ok_or_else(|| format!("{path}: minLength must be uint"))?
                        as usize;
                    if s.chars().count() < min {
                        return Err(format!("{path}: string shorter than minLength {min}"));
                    }
                }
            }
            "maxLength" => {
                if let Some(s) = instance.as_str() {
                    let max = value
                        .as_u64()
                        .ok_or_else(|| format!("{path}: maxLength must be uint"))?
                        as usize;
                    if s.chars().count() > max {
                        return Err(format!("{path}: string longer than maxLength {max}"));
                    }
                }
            }
            "pattern" => {
                if let Some(s) = instance.as_str() {
                    let pat = value
                        .as_str()
                        .ok_or_else(|| format!("{path}: pattern must be string"))?;
                    if !match_known_pattern(pat, s) {
                        return Err(format!("{path}: `{s}` does not match pattern `{pat}`"));
                    }
                }
            }
            "minItems" => {
                if let Some(arr) = instance.as_array() {
                    let min = value
                        .as_u64()
                        .ok_or_else(|| format!("{path}: minItems must be uint"))?
                        as usize;
                    if arr.len() < min {
                        return Err(format!("{path}: array len {} < minItems {min}", arr.len()));
                    }
                }
            }
            "maxItems" => {
                if let Some(arr) = instance.as_array() {
                    let max = value
                        .as_u64()
                        .ok_or_else(|| format!("{path}: maxItems must be uint"))?
                        as usize;
                    if arr.len() > max {
                        return Err(format!("{path}: array len {} > maxItems {max}", arr.len()));
                    }
                }
            }
            "prefixItems" => {
                if let Some(arr) = instance.as_array() {
                    let schemas = value
                        .as_array()
                        .ok_or_else(|| format!("{path}: prefixItems must be array"))?;
                    for (idx, (item_schema, item)) in schemas.iter().zip(arr.iter()).enumerate() {
                        validate_against_schema(
                            root,
                            item_schema,
                            item,
                            &format!("{path}[{idx}]"),
                        )?;
                    }
                }
            }
            "items" => {
                if let Some(arr) = instance.as_array() {
                    let start = obj
                        .get("prefixItems")
                        .and_then(Value::as_array)
                        .map_or(0, Vec::len);
                    for (idx, item) in arr.iter().enumerate().skip(start) {
                        validate_against_schema(root, value, item, &format!("{path}[{idx}]"))?;
                    }
                }
            }
            "required" => {
                if let Some(map) = instance.as_object() {
                    let req = value
                        .as_array()
                        .ok_or_else(|| format!("{path}: required must be array"))?;
                    for field in req {
                        let name = field
                            .as_str()
                            .ok_or_else(|| format!("{path}: required entry must be string"))?;
                        if !map.contains_key(name) {
                            return Err(format!("{path}: missing required property `{name}`"));
                        }
                    }
                }
            }
            "dependentRequired" => {
                if let Some(map) = instance.as_object() {
                    let deps = value
                        .as_object()
                        .ok_or_else(|| format!("{path}: dependentRequired must be object"))?;
                    for (trigger, required_list) in deps {
                        if map.contains_key(trigger) {
                            let req = required_list
                                .as_array()
                                .ok_or_else(|| format!("{path}: dependentRequired list"))?;
                            for field in req {
                                let name = field.as_str().ok_or_else(|| {
                                    format!("{path}: dependentRequired entry must be string")
                                })?;
                                if !map.contains_key(name) {
                                    return Err(format!(
                                        "{path}: property `{trigger}` requires `{name}`"
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            "properties" => {
                if let Some(map) = instance.as_object() {
                    let props = value
                        .as_object()
                        .ok_or_else(|| format!("{path}: properties must be object"))?;
                    for (prop_name, prop_schema) in props {
                        if let Some(prop_val) = map.get(prop_name) {
                            validate_against_schema(
                                root,
                                prop_schema,
                                prop_val,
                                &format!("{path}.{prop_name}"),
                            )?;
                        }
                    }
                }
            }
            "propertyNames" => {
                if let Some(map) = instance.as_object() {
                    for prop_name in map.keys() {
                        validate_against_schema(
                            root,
                            value,
                            &Value::String(prop_name.clone()),
                            &format!("{path}.<key:{prop_name}>"),
                        )?;
                    }
                }
            }
            "patternProperties" => {
                if let Some(map) = instance.as_object() {
                    let pats = value
                        .as_object()
                        .ok_or_else(|| format!("{path}: patternProperties must be object"))?;
                    for (pat, pat_schema) in pats {
                        for (prop_name, prop_val) in map {
                            if match_known_pattern(pat, prop_name) {
                                validate_against_schema(
                                    root,
                                    pat_schema,
                                    prop_val,
                                    &format!("{path}.{prop_name}"),
                                )?;
                            }
                        }
                    }
                }
            }
            "additionalProperties" => {
                if let Some(map) = instance.as_object() {
                    let props = obj.get("properties").and_then(Value::as_object);
                    let pats = obj.get("patternProperties").and_then(Value::as_object);
                    for (prop_name, prop_val) in map {
                        let known_prop = props.is_some_and(|p| p.contains_key(prop_name));
                        let matched_pat = pats
                            .is_some_and(|p| p.keys().any(|k| match_known_pattern(k, prop_name)));
                        if !known_prop && !matched_pat {
                            validate_against_schema(
                                root,
                                value,
                                prop_val,
                                &format!("{path}.{prop_name}"),
                            )?;
                        }
                    }
                }
            }
            unknown => panic!("unsupported JSON Schema keyword `{unknown}` at {path}"),
        }
    }

    Ok(())
}

fn resolve_json_pointer<'a>(root: &'a Value, pointer: &str) -> Result<&'a Value, String> {
    let path = pointer
        .strip_prefix("#/")
        .ok_or_else(|| format!("unsupported $ref `{pointer}`"))?;
    let mut cur = root;

    for raw_segment in path.split('/') {
        let segment = raw_segment.replace("~1", "/").replace("~0", "~");
        cur = cur
            .get(&segment)
            .ok_or_else(|| format!("unresolvable $ref `{pointer}` at segment `{segment}`"))?;
    }

    Ok(cur)
}

fn matches_single_type(ty: &str, instance: &Value) -> bool {
    match ty {
        "null" => instance.is_null(),
        "boolean" => instance.is_boolean(),
        "object" => instance.is_object(),
        "array" => instance.is_array(),
        "string" => instance.is_string(),
        "number" => instance.is_number(),
        "integer" => instance.is_i64() || instance.is_u64(),
        other => panic!("unsupported JSON Schema type `{other}`"),
    }
}

fn validate_type(type_schema: &Value, instance: &Value, path: &str) -> Result<(), String> {
    match type_schema {
        Value::String(ty) if matches_single_type(ty, instance) => Ok(()),
        Value::Array(types)
            if types
                .iter()
                .filter_map(Value::as_str)
                .any(|ty| matches_single_type(ty, instance)) =>
        {
            Ok(())
        }
        _ => Err(format!(
            "{path}: value {instance} does not match type {type_schema}"
        )),
    }
}

fn validate_number_format(
    format: &Value,
    num: &serde_json::Number,
    path: &str,
) -> Result<(), String> {
    let fmt = format
        .as_str()
        .ok_or_else(|| format!("{path}: format must be string"))?;
    let ok = match fmt {
        "uint" | "uint64" => num.as_u64().is_some(),
        "uint32" => num.as_u64().is_some_and(|v| u32::try_from(v).is_ok()),
        "int32" => num.as_i64().is_some_and(|v| i32::try_from(v).is_ok()),
        other => panic!("unsupported JSON Schema format `{other}` at {path}"),
    };
    if ok {
        Ok(())
    } else {
        Err(format!("{path}: number {num} failed format `{fmt}`"))
    }
}

fn match_known_pattern(pattern: &str, value: &str) -> bool {
    match pattern {
        "^(0|[1-9][0-9]*)$" => {
            value == "0"
                || (matches!(value.as_bytes().first(), Some(b'1'..=b'9'))
                    && value.bytes().all(|b| b.is_ascii_digit()))
        }
        "^[0-9A-Z]{5}$" => {
            value.len() == 5
                && value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())
        }
        "^[0-9a-f]{16}$" => {
            value.len() == 16
                && value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        }
        "^[^\\u0000-\\u001f\\u007f]+$" => {
            !value.is_empty() && !value.bytes().any(|b| b <= 0x1f || b == 0x7f)
        }
        other => panic!("unsupported JSON Schema pattern `{other}`"),
    }
}

#[test]
fn golden_vectors_validate_against_checked_in_json_schemas() {
    let trace_schema: Value = serde_json::from_str(TRACE_SCHEMA_JSON).unwrap();
    let rpc_schema: Value = serde_json::from_str(RPC_SCHEMA_JSON).unwrap();
    let cli_schema: Value = serde_json::from_str(CLI_SCHEMA_JSON).unwrap();
    let rpc_doc: Value = serde_json::from_str(RPC_VECTORS_JSON).unwrap();
    let cli_doc: Value = serde_json::from_str(CLI_VECTORS_JSON).unwrap();

    for entry in rpc_doc["requests"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        validate_against_schema(&rpc_schema, &rpc_schema, &entry["payload"], name)
            .unwrap_or_else(|err| panic!("rpc request vector `{name}` failed schema: {err}"));
    }

    for entry in rpc_doc["responses"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        validate_against_schema(&rpc_schema, &rpc_schema, &entry["payload"], name)
            .unwrap_or_else(|err| panic!("rpc response vector `{name}` failed schema: {err}"));
    }

    for entry in cli_doc["envelopes"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        let payload = &entry["payload"];
        validate_against_schema(&cli_schema, &cli_schema, payload, name)
            .unwrap_or_else(|err| panic!("cli envelope vector `{name}` failed schema: {err}"));

        if name == "inspect_ok" {
            validate_against_schema(&trace_schema, &trace_schema, &payload["data"], name)
                .unwrap_or_else(|err| panic!("inspect_ok trace failed trace schema: {err}"));
        }
    }

    for entry in cli_doc["server_events"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        let payload = &entry["payload"];
        validate_against_schema(&cli_schema, &cli_schema, payload, name)
            .unwrap_or_else(|err| panic!("server event vector `{name}` failed schema: {err}"));

        if name == "completed" {
            validate_against_schema(&trace_schema, &trace_schema, &payload["trace"], name)
                .unwrap_or_else(|err| panic!("completed.trace failed trace schema: {err}"));
        }
    }
}

#[test]
fn schema_and_serde_reject_unknown_fields_and_non_canonical_keys() {
    let trace_schema: Value = serde_json::from_str(TRACE_SCHEMA_JSON).unwrap();
    let rpc_schema: Value = serde_json::from_str(RPC_SCHEMA_JSON).unwrap();
    let cli_schema: Value = serde_json::from_str(CLI_SCHEMA_JSON).unwrap();

    // Extra property on Trace must fail both schema and serde.
    let bad_trace = serde_json::json!({
        "format_version": 1,
        "seed": 1,
        "mode": "pct",
        "workers": [1],
        "faults": [],
        "events": [],
        "extra": true
    });
    assert!(
        validate_against_schema(&trace_schema, &trace_schema, &bad_trace, "bad_trace").is_err()
    );
    assert!(serde_json::from_value::<trace::Trace>(bad_trace).is_err());

    // Extra property on ChoiceDecision must fail both schema and serde.
    let bad_choice = serde_json::json!({
        "index": 0,
        "worker": 1,
        "domain_len": 2,
        "value": 0,
        "extra": true
    });
    let choice_def = &cli_schema["$defs"]["ChoiceDecision"];
    assert!(validate_against_schema(&cli_schema, choice_def, &bad_choice, "bad_choice").is_err());
    assert!(serde_json::from_value::<choice::ChoiceDecision>(bad_choice).is_err());

    // Extra property on ModifiedEvent and TraceDifferences must fail schema and serde.
    let modified_def = &cli_schema["$defs"]["ModifiedEvent"];
    let bad_modified = serde_json::json!({
        "index": 0,
        "left": { "type": "wakeup_observed", "step": 0, "worker": 1 },
        "right": { "type": "teardown_completed", "step": 0, "worker": 1 },
        "extra": true
    });
    assert!(
        validate_against_schema(&cli_schema, modified_def, &bad_modified, "bad_modified").is_err()
    );
    assert!(serde_json::from_value::<trace::ModifiedEvent>(bad_modified).is_err());

    let diff_def = &cli_schema["$defs"]["TraceDifferences"];
    let bad_diff = serde_json::json!({
        "seed_diff": [1, 2],
        "mode_diff": null,
        "workers_diff": null,
        "faults_diff": null,
        "left_event_count": 0,
        "right_event_count": 0,
        "first_event_divergence": null,
        "extra": true
    });
    assert!(validate_against_schema(&cli_schema, diff_def, &bad_diff, "bad_diff").is_err());
    assert!(serde_json::from_value::<trace::TraceDifferences>(bad_diff).is_err());

    // Non-canonical map keys must fail both schema and serde.
    for bad_key in ["00", "01", "+1"] {
        let mut workers = serde_json::Map::new();
        workers.insert(bad_key.to_owned(), serde_json::json!("runnable"));
        let status = serde_json::json!({
            "status": "status",
            "workers": workers,
            "step": 0
        });
        assert!(validate_against_schema(&rpc_schema, &rpc_schema, &status, "status").is_err());
        assert!(serde_json::from_value::<rpc::RpcResponse>(status).is_err());

        let mut overrides = serde_json::Map::new();
        overrides.insert(bad_key.to_owned(), serde_json::json!(1));
        let evo = serde_json::json!({
            "seed": 1,
            "max_preemptions": 2,
            "yield_budget": 16,
            "faults": [],
            "choice_prefix": [],
            "preemption_overrides": overrides
        });
        let evo_def = &cli_schema["$defs"]["EvolutionInput"];
        assert!(validate_against_schema(&cli_schema, evo_def, &evo, "evo").is_err());
        assert!(serde_json::from_value::<policy::coverage::EvolutionInput>(evo).is_err());
    }

    // next_commands without trace_out must fail schema on SweepFailureFoundData.
    let sweep_fail_def = &cli_schema["$defs"]["SweepFailureFoundData"];
    let orphan_next = serde_json::json!({
        "faults_tested": 1,
        "reason": "boom",
        "fault": { "worker": 1, "site_index": 0, "kind": "disconnect" },
        "observed_site_count": 1,
        "faults_fired": [],
        "deadlocks": [],
        "coverage_features": 1,
        "next_commands": {
            "inspect": "pgsim inspect a.trace",
            "replay": "pgsim replay a.trace --upstream postgres://pg@127.0.0.1:5432/db -- cmd",
            "shrink": "pgsim shrink a.trace --upstream postgres://pg@127.0.0.1:5432/db -- cmd"
        }
    });
    assert!(
        validate_against_schema(&cli_schema, sweep_fail_def, &orphan_next, "orphan_next").is_err()
    );

    // next_commands without trace_out must also fail schema on ReplayFailedData.
    let replay_fail_def = &cli_schema["$defs"]["ReplayFailedData"];
    let orphan_replay_next = serde_json::json!({
        "reason": "boom",
        "observed_site_count": 1,
        "faults_fired": [],
        "deadlocks": [],
        "choices": [],
        "coverage_features": 1,
        "next_commands": {
            "inspect": "pgsim inspect a.trace",
            "replay": "pgsim replay a.trace --upstream postgres://pg@127.0.0.1:5432/db -- cmd",
            "shrink": "pgsim shrink a.trace --upstream postgres://pg@127.0.0.1:5432/db -- cmd"
        }
    });
    assert!(
        validate_against_schema(
            &cli_schema,
            replay_fail_def,
            &orphan_replay_next,
            "orphan_replay_next"
        )
        .is_err()
    );

    // next_commands with null trace_out must also fail schema on ReplayFailedData.
    let mut null_trace_out = orphan_replay_next.clone();
    null_trace_out["trace_out"] = serde_json::Value::Null;
    assert!(
        validate_against_schema(
            &cli_schema,
            replay_fail_def,
            &null_trace_out,
            "null_trace_out"
        )
        .is_err()
    );

    // next_commands with null trace_out must also fail schema on SweepFailureFoundData.
    let mut null_sweep_trace_out = orphan_next;
    null_sweep_trace_out["trace_out"] = serde_json::Value::Null;
    assert!(
        validate_against_schema(
            &cli_schema,
            sweep_fail_def,
            &null_sweep_trace_out,
            "null_sweep_trace_out"
        )
        .is_err()
    );

    // external_fault without external_effect must fail schema on StepMetadata.
    let step_meta_def = &trace_schema["$defs"]["StepMetadata"];
    let orphan_ext_fault = serde_json::json!({
        "external_fault": "timeout"
    });
    assert!(
        validate_against_schema(
            &trace_schema,
            step_meta_def,
            &orphan_ext_fault,
            "orphan_ext_fault"
        )
        .is_err()
    );
    let cli_step_meta_def = &cli_schema["$defs"]["StepMetadata"];
    assert!(
        validate_against_schema(
            &cli_schema,
            cli_step_meta_def,
            &orphan_ext_fault,
            "cli_orphan_ext_fault"
        )
        .is_err()
    );
}
