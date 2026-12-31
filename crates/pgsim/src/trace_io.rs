//! Hardened atomic `.trace` v1 persistence helpers for loading and saving recorded traces.

use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
};

use pgsim_core::trace;

use crate::error;

/// Maximum retries when choosing a sibling temporary file name after `AlreadyExists` collisions.
const MAX_TEMP_ATTEMPTS: usize = 64;

/// Upper bound on the stem copied into temporary trace filenames so `.{stem}.{pid}.{seq}.tmp`
/// stays well below `NAME_MAX` (255 bytes).
const MAX_TEMP_STEM_BYTES: usize = 128;

/// Monotonic suffix ensuring sibling temporary trace files do not collide within a process.
static TRACE_WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Reads and validates a `.trace` v1 JSON file synchronously from `path`.
///
/// # Errors
///
/// Returns [`error::SimError::Io`] if reading fails, or [`error::SimError::Core`] if decoding or
/// schema validation fails.
pub fn load_trace(path: impl AsRef<Path>) -> Result<trace::Trace, error::SimError> {
    let raw = fs::read_to_string(path)?;
    let recorded = trace::Trace::from_json(&raw)?;

    Ok(recorded)
}

/// Atomically writes `recorded` as `.trace` v1 JSON to `path`.
///
/// # Errors
///
/// Returns [`error::SimError::Core`] if encoding fails, or [`error::SimError::Io`] if creating,
/// syncing, or renaming the temporary file fails.
pub fn save_trace(path: impl AsRef<Path>, recorded: &trace::Trace) -> Result<(), error::SimError> {
    let json = recorded.to_json()?;

    write_trace_atomic(path.as_ref(), json.as_bytes())?;

    Ok(())
}

/// Reads and validates a `.trace` v1 JSON file off the async runtime thread pool.
///
/// # Errors
///
/// Returns [`error::SimError::Io`] if reading or task joining fails, or [`error::SimError::Core`]
/// if decoding or schema validation fails.
pub async fn load_trace_async(path: impl AsRef<Path>) -> Result<trace::Trace, error::SimError> {
    let path = path.as_ref().to_path_buf();

    tokio::task::spawn_blocking(move || load_trace(&path))
        .await
        .map_err(|err| error::SimError::Io(io::Error::other(err)))?
}

/// Atomically writes `recorded` as `.trace` v1 JSON to `path` off the async runtime thread pool.
///
/// # Errors
///
/// Returns [`error::SimError::Core`] if encoding fails, or [`error::SimError::Io`] if writing or
/// task joining fails.
pub async fn save_trace_async(
    path: impl AsRef<Path>,
    recorded: &trace::Trace,
) -> Result<(), error::SimError> {
    let json = recorded.to_json()?;
    let dest = path.as_ref().to_path_buf();

    tokio::task::spawn_blocking(move || write_trace_atomic(&dest, json.as_bytes()))
        .await
        .map_err(|err| error::SimError::Io(io::Error::other(err)))??;

    Ok(())
}

/// Atomically writes `failing_trace` to `trace_path` when both are present, returning the path
/// written (if any).
pub(crate) async fn save_trace_if_set(
    trace_path: Option<&Path>,
    failing_trace: Option<&trace::Trace>,
) -> Result<Option<PathBuf>, error::SimError> {
    if let (Some(path), Some(recorded)) = (trace_path, failing_trace) {
        save_trace_async(path, recorded).await?;
        return Ok(Some(path.to_path_buf()));
    }

    Ok(None)
}

fn write_trace_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("trace");
    let stem = truncate_utf8(file_name, MAX_TEMP_STEM_BYTES);
    let (tmp, mut file) = open_unique_temp(parent, stem)?;

    let write_res = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }

    if let Ok(dir) = fs::File::open(parent) {
        let _ = dir.sync_all();
    }

    Ok(())
}

fn open_unique_temp(parent: &Path, stem: &str) -> io::Result<(PathBuf, fs::File)> {
    let pid = process::id();
    let mut last_err = None;

    for _ in 0..MAX_TEMP_ATTEMPTS {
        let seq = TRACE_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = parent.join(format!(".{stem}.{pid}.{seq}.tmp"));

        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
        {
            Ok(file) => return Ok((tmp, file)),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }

    Err(last_err.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "exhausted temporary trace file names",
        )
    }))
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
    use super::*;

    #[test]
    fn write_trace_atomic_retries_past_collision_and_truncates_long_name() {
        let dir = std::env::temp_dir().join(format!(
            "pgsim_trace_io_{}_{}",
            process::id(),
            TRACE_WRITE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();

        let long_name = format!("{}.trace", "é".repeat(120));
        let dest = dir.join(long_name);
        let stem = truncate_utf8(
            dest.file_name().unwrap().to_str().unwrap(),
            MAX_TEMP_STEM_BYTES,
        );
        assert!(stem.len() <= MAX_TEMP_STEM_BYTES);

        let seq = TRACE_WRITE_SEQ.load(Ordering::Relaxed);
        let stale = dir.join(format!(".{stem}.{}.{seq}.tmp", process::id()));
        fs::write(&stale, "stale").unwrap();

        write_trace_atomic(&dest, b"{\"ok\":true}").unwrap();
        assert_eq!(fs::read_to_string(&dest).unwrap(), "{\"ok\":true}");

        let _ = fs::remove_dir_all(&dir);
    }
}
