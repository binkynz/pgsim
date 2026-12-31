//! Trace file reading and atomic `.trace` v1 JSON writing helpers delegating to `pgsim::trace_io`.

use std::{fs, io, path::Path};

use pgsim::{core::trace, trace_io as sim_trace_io};

use crate::error;

/// Reads a UTF-8 file to a string, attaching the failing path on I/O error.
pub(crate) fn read(path: &Path) -> Result<String, error::CliError> {
    fs::read_to_string(path).map_err(|source| error::CliError::FileIo {
        path: path.to_path_buf(),
        source,
    })
}

/// Reads and parses a `.trace` v1 JSON file, mapping codec/validation failures to
/// [`error::CliError::InvalidTraceInput`] so callers exit with input-error status (`2`) rather
/// than divergence status (`3`).
pub(crate) fn read_and_parse(path: &Path) -> Result<trace::Trace, error::CliError> {
    let raw = read(path)?;

    trace::Trace::from_json(&raw).map_err(error::CliError::InvalidTraceInput)
}

/// Serializes `recorded` and writes it atomically via [`sim_trace_io::save_trace_with_path`],
/// preserving path context on I/O errors.
pub(crate) fn write_atomic(path: &Path, recorded: &trace::Trace) -> Result<(), error::CliError> {
    sim_trace_io::save_trace_with_path(path, recorded).map_err(|err| match err {
        sim_trace_io::TraceSaveError::Core(core_err) => error::CliError::Core(core_err),
        sim_trace_io::TraceSaveError::FileIo { path, source } => {
            error::CliError::FileIo { path, source }
        }
        other => error::CliError::Io(io::Error::other(other)),
    })
}

/// Persists `recorded` to `path` if provided and returns the formatted destination path.
pub(crate) fn write_optional_atomic(
    path: Option<&Path>,
    recorded: &trace::Trace,
) -> Result<Option<String>, error::CliError> {
    let Some(path) = path else {
        return Ok(None);
    };

    write_atomic(path, recorded)?;

    Ok(Some(path.display().to_string()))
}

#[cfg(test)]
mod tests {
    use pgsim::core::{ids, policy};

    use super::*;

    fn sample_trace() -> trace::Trace {
        trace::Trace::new(
            ids::Seed(1),
            policy::ExplorationMode::Pct,
            vec![ids::WorkerId(1)],
            vec![],
            vec![],
        )
        .unwrap()
    }

    #[test]
    fn write_atomic_round_trips_and_attributes_io_errors() {
        let dir =
            std::env::temp_dir().join(format!("pgsim_cli_trace_io_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let dest = dir.join("sample.trace");
        write_atomic(&dest, &sample_trace()).unwrap();
        let parsed = trace::Trace::from_json(&read(&dest).unwrap()).unwrap();
        assert_eq!(parsed.seed(), ids::Seed(1));

        let missing_dest = dir.join("missing").join("sample.trace");
        let err = write_atomic(&missing_dest, &sample_trace()).unwrap_err();
        assert!(matches!(err, error::CliError::FileIo { .. }));

        let bad_trace_path = dir.join("bad_choice.trace");
        fs::write(&bad_trace_path, r#"{"version":1,"seed":1,"mode":"scripted","workers":[1],"faults":[],"events":[{"kind":"choice","index":0,"worker":1,"domain_len":2,"value":5}]}"#).unwrap();
        let bad_err = read_and_parse(&bad_trace_path).unwrap_err();
        assert!(
            matches!(bad_err, error::CliError::InvalidTraceInput(_)),
            "expected InvalidTraceInput, got {bad_err:?}"
        );
        assert_eq!(
            bad_err.exit_code(),
            std::process::ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert!(!bad_err.is_divergence());

        let _ = fs::remove_dir_all(&dir);
    }
}
