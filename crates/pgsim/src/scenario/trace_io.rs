//! Hardened atomic `.trace` v1 persistence helpers for [`super::Scenario`] builders.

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

/// Atomically writes `failing_trace` to `trace_path` when both are present.
pub(super) async fn save_trace_if_set(
    trace_path: Option<&Path>,
    failing_trace: Option<&trace::Trace>,
) -> Result<(), error::SimError> {
    if let (Some(path), Some(recorded)) = (trace_path, failing_trace) {
        let json = recorded.to_json()?;
        let dest = path.to_path_buf();

        tokio::task::spawn_blocking(move || write_trace_atomic(&dest, json.as_bytes()))
            .await
            .map_err(|err| error::SimError::Io(io::Error::other(err)))??;
    }

    Ok(())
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
            "pgsim_scenario_trace_io_{}_{}",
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
