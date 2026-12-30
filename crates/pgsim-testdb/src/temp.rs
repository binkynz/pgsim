//! Self-cleaning temporary trace file helper for integration tests.

use std::{
    env, fs, io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

/// Monotonic sequence counter preventing collisions within a single test binary.
static TEMP_TRACE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Unique temporary `.trace` file deleted automatically on [`Drop`].
#[derive(Debug)]
pub struct TempTraceFile(PathBuf);

impl TempTraceFile {
    /// Allocates a unique temporary file path tagged with `tag` inside [`env::temp_dir`].
    ///
    /// Does not create the file on disk until the caller writes to [`Self::path`].
    #[must_use]
    pub fn new(tag: &str) -> Self {
        let seq = TEMP_TRACE_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!(
            "pgsim_test_{}_{}_{}.trace",
            std::process::id(),
            seq,
            tag
        ));

        Self(path)
    }

    /// Allocates a unique temporary trace file and writes `contents` to it.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if writing the temporary file fails.
    pub fn write(tag: &str, contents: &str) -> io::Result<Self> {
        let file = Self::new(tag);
        fs::write(file.path(), contents)?;

        Ok(file)
    }

    /// Returns the filesystem path of this temporary trace file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempTraceFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
