//! Trace file reading and atomic `.trace` v1 JSON writing helpers.

use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
};

use pgsim::core::trace;

use crate::error;

/// Maximum retries when picking a sibling temporary file name after `AlreadyExists` collisions.
const MAX_TEMP_ATTEMPTS: usize = 64;

/// Upper bound on the stem copied into temporary trace filenames so `.{stem}.{pid}.{seq}.tmp`
/// stays well below `NAME_MAX` (255 bytes).
const MAX_TEMP_STEM_BYTES: usize = 128;

/// Monotonic suffix ensuring sibling temporary trace files do not collide within a process.
static TRACE_TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Reads a UTF-8 file to a string, attaching the failing path on I/O error.
pub(crate) fn read(path: &Path) -> Result<String, error::CliError> {
    fs::read_to_string(path).map_err(|source| error::CliError::FileIo {
        path: path.to_path_buf(),
        source,
    })
}

/// Serializes `recorded` and writes it atomically via sibling temp file, `sync_all`, rename,
/// and best-effort parent directory sync.
pub(crate) fn write_atomic(path: &Path, recorded: &trace::Trace) -> Result<(), error::CliError> {
    let json = recorded.to_json()?;
    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("trace");
    let stem = truncate_utf8(file_name, MAX_TEMP_STEM_BYTES);

    let (tmp_path, mut file) = open_unique_temp(parent, stem)?;

    if let Err(source) = write_and_sync(&mut file, json.as_bytes()) {
        let _ = fs::remove_file(&tmp_path);
        return Err(error::CliError::FileIo {
            path: tmp_path,
            source,
        });
    }

    drop(file);

    if let Err(source) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(error::CliError::FileIo {
            path: path.to_path_buf(),
            source,
        });
    }

    if let Ok(dir) = fs::File::open(parent) {
        let _ = dir.sync_all();
    }

    Ok(())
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

fn open_unique_temp(parent: &Path, stem: &str) -> Result<(PathBuf, fs::File), error::CliError> {
    let pid = process::id();
    let mut last_err = None;

    for _ in 0..MAX_TEMP_ATTEMPTS {
        let seq = TRACE_TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(".{stem}.{pid}.{seq}.tmp"));

        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
        {
            Ok(file) => return Ok((tmp_path, file)),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                last_err = Some((tmp_path, err));
            }
            Err(source) => {
                return Err(error::CliError::FileIo {
                    path: tmp_path,
                    source,
                });
            }
        }
    }

    let (path, source) = last_err.unwrap_or_else(|| {
        (
            parent.to_path_buf(),
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "exhausted temporary trace file names",
            ),
        )
    });

    Err(error::CliError::FileIo { path, source })
}

fn write_and_sync(file: &mut fs::File, bytes: &[u8]) -> io::Result<()> {
    file.write_all(bytes)?;
    file.sync_all()
}

fn truncate_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }

    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }

    &input[..end]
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
    fn write_atomic_retries_past_stale_temp_file_and_handles_long_name() {
        let dir = std::env::temp_dir().join(format!(
            "pgsim_trace_io_test_{}_{}",
            process::id(),
            TRACE_TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();

        let long_name = format!("{}.trace", "a".repeat(240));
        let dest = dir.join(long_name);
        let stem = truncate_utf8(
            dest.file_name().unwrap().to_str().unwrap(),
            MAX_TEMP_STEM_BYTES,
        );
        let seq = TRACE_TEMP_SEQ.load(Ordering::Relaxed);
        let stale = dir.join(format!(".{stem}.{}.{seq}.tmp", process::id()));
        fs::write(&stale, "stale").unwrap();

        write_atomic(&dest, &sample_trace()).unwrap();
        let read_back = read(&dest).unwrap();
        let parsed = trace::Trace::from_json(&read_back).unwrap();
        assert_eq!(parsed.seed(), ids::Seed(1));

        let _ = fs::remove_dir_all(&dir);
    }
}
