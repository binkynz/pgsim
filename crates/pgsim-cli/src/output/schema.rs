//! JSON Schema generation helpers and root union for CLI output envelopes.

use std::borrow::Cow;

use pgsim::core::trace;

use super::commands;

/// Produces the constant integer schema matching [`super::CLI_SCHEMA_VERSION`].
pub(super) fn schema_version_const(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "integer",
        "const": super::CLI_SCHEMA_VERSION
    })
}

/// Marks `trace_out` as required whenever `next_commands` is present in the schema object.
pub(super) fn require_trace_out_for_next_commands(schema: &mut schemars::Schema) {
    if let Some(obj) = schema.as_object_mut() {
        obj.insert(
            "dependentRequired".to_owned(),
            serde_json::json!({
                "next_commands": ["trace_out"]
            }),
        );
    }
}

/// Produces the constant string schema `"error"` for error envelopes.
pub(super) fn error_outcome_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "string",
        "const": "error"
    })
}

#[allow(dead_code)]
fn command_envelope_schema<T: schemars::JsonSchema>(
    generator: &mut schemars::SchemaGenerator,
    command: &str,
    outcome: &str,
    description: &str,
) -> schemars::Schema {
    let data_schema = generator.subschema_for::<T>();

    schemars::json_schema!({
        "description": description,
        "type": "object",
        "properties": {
            "schema_version": {
                "type": "integer",
                "const": super::CLI_SCHEMA_VERSION
            },
            "command": {
                "type": "string",
                "const": command
            },
            "outcome": {
                "type": "string",
                "const": outcome
            },
            "duration_ms": {
                "type": "integer",
                "format": "uint64",
                "minimum": 0
            },
            "data": data_schema
        },
        "required": ["schema_version", "command", "outcome", "duration_ms", "data"]
    })
}

/// Root schema union covering every CLI JSON envelope and streaming NDJSON event.
#[allow(dead_code)]
pub(crate) enum CliOutputSchema {}

impl schemars::JsonSchema for CliOutputSchema {
    fn schema_name() -> Cow<'static, str> {
        "CliOutputSchema".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let any_of = vec![
            command_envelope_schema::<commands::DoctorOutputJson>(
                generator,
                "doctor",
                "healthy",
                "`pgsim doctor` healthy envelope.",
            ),
            command_envelope_schema::<commands::DoctorOutputJson>(
                generator,
                "doctor",
                "unhealthy",
                "`pgsim doctor` unhealthy envelope.",
            ),
            command_envelope_schema::<trace::Trace>(
                generator,
                "inspect",
                "ok",
                "`pgsim inspect` envelope (`data` is `.trace` v1 directly).",
            ),
            command_envelope_schema::<commands::DiffOutputJson>(
                generator,
                "diff",
                "identical",
                "`pgsim diff` identical envelope.",
            ),
            command_envelope_schema::<commands::DiffOutputJson>(
                generator,
                "diff",
                "different",
                "`pgsim diff` different envelope.",
            ),
            command_envelope_schema::<commands::ReplayPassedData>(
                generator,
                "replay",
                "passed",
                "One-shot `pgsim replay -- <cmd>` passed envelope.",
            ),
            command_envelope_schema::<commands::ReplayFailedData>(
                generator,
                "replay",
                "failed",
                "One-shot `pgsim replay -- <cmd>` failed envelope.",
            ),
            command_envelope_schema::<commands::VerifyDataJson>(
                generator,
                "verify",
                "passed",
                "`pgsim verify` passed envelope.",
            ),
            command_envelope_schema::<commands::VerifyDataJson>(
                generator,
                "verify",
                "failed",
                "`pgsim verify` failed envelope.",
            ),
            command_envelope_schema::<commands::SweepAllPassedData>(
                generator,
                "sweep",
                "all_passed",
                "`pgsim sweep` all-passed envelope.",
            ),
            command_envelope_schema::<commands::SweepBaselineFailedData>(
                generator,
                "sweep",
                "baseline_failed",
                "`pgsim sweep` baseline-failed envelope.",
            ),
            command_envelope_schema::<commands::SweepFailureFoundData>(
                generator,
                "sweep",
                "failure_found",
                "`pgsim sweep` failure-found envelope.",
            ),
            command_envelope_schema::<commands::ShrinkReproducedData>(
                generator,
                "shrink",
                "reproduced",
                "`pgsim shrink` reproduced envelope.",
            ),
            command_envelope_schema::<commands::ShrinkNotReproducedData>(
                generator,
                "shrink",
                "not_reproduced",
                "`pgsim shrink` not-reproduced envelope.",
            ),
            command_envelope_schema::<commands::ExploreAllPassedData>(
                generator,
                "explore",
                "all_passed",
                "`pgsim explore` all-passed envelope.",
            ),
            command_envelope_schema::<commands::ExploreFailureFoundData>(
                generator,
                "explore",
                "failure_found",
                "`pgsim explore` failure-found envelope.",
            ),
            command_envelope_schema::<commands::FuzzAllPassedData>(
                generator,
                "fuzz",
                "all_passed",
                "`pgsim fuzz` all-passed envelope.",
            ),
            command_envelope_schema::<commands::FuzzFailureFoundData>(
                generator,
                "fuzz",
                "failure_found",
                "`pgsim fuzz` failure-found envelope.",
            ),
            generator.subschema_for::<super::ErrorEnvelopeJson>(),
            generator.subschema_for::<commands::ServerEventEnvelopeJson>(),
        ];

        schemars::json_schema!({
            "description": "Root schema union covering every CLI JSON envelope and streaming NDJSON event.",
            "anyOf": any_of
        })
    }
}
