//! Proof-carrying, non-empty, deterministically sorted `.trace` v1 suites and replay outcomes.

use std::{
    cmp::Ordering,
    ffi::OsStr,
    fmt::{self, Write as _},
    fs, iter,
    num::NonZeroUsize,
    path::{Path, PathBuf},
};

use pgsim_core::{choice, ids, trace};

use crate::{error, trace_io};

/// File extension matched when loading `.trace` v1 files from a directory.
const TRACE_EXTENSION: &str = "trace";

/// Proof-carrying non-empty sequence storing its first element separately from any trailing items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NonEmpty<T> {
    first: T,
    rest: Vec<T>,
}

impl<T> NonEmpty<T> {
    /// Constructs a non-empty sequence from its head element and trailing elements.
    #[must_use]
    pub const fn new(first: T, rest: Vec<T>) -> Self {
        Self { first, rest }
    }

    /// Constructs a single-element non-empty sequence.
    #[must_use]
    pub const fn singleton(first: T) -> Self {
        Self {
            first,
            rest: Vec::new(),
        }
    }

    /// Converts a non-empty `Vec<T>` into [`Self`], returning `None` when `items` is empty.
    #[must_use]
    pub fn try_from_vec(items: Vec<T>) -> Option<Self> {
        let mut iter = items.into_iter();
        let first = iter.next()?;

        Some(Self {
            first,
            rest: iter.collect(),
        })
    }

    /// Returns the guaranteed first element.
    #[must_use]
    pub const fn first(&self) -> &T {
        &self.first
    }

    /// Returns any elements after [`Self::first`].
    #[must_use]
    pub fn rest(&self) -> &[T] {
        &self.rest
    }

    /// Returns the element at `index`, if within bounds.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<&T> {
        if index == 0 {
            Some(&self.first)
        } else {
            self.rest.get(index - 1)
        }
    }

    /// Returns the non-zero length of this sequence.
    #[must_use]
    pub fn len(&self) -> NonZeroUsize {
        NonZeroUsize::MIN.saturating_add(self.rest.len())
    }

    /// Always returns `false` because [`NonEmpty`] is structurally guaranteed non-empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        false
    }

    /// Appends an element to the end of this sequence.
    pub fn push(&mut self, item: T) {
        self.rest.push(item);
    }

    /// Iterates over all elements from [`Self::first`] through the end of [`Self::rest`].
    pub fn iter(&self) -> impl Iterator<Item = &T> + '_ {
        iter::once(&self.first).chain(self.rest.iter())
    }
}

impl<T> IntoIterator for NonEmpty<T> {
    type Item = T;
    type IntoIter = iter::Chain<iter::Once<T>, std::vec::IntoIter<T>>;

    fn into_iter(self) -> Self::IntoIter {
        iter::once(self.first).chain(self.rest)
    }
}

impl<'a, T> IntoIterator for &'a NonEmpty<T> {
    type Item = &'a T;
    type IntoIter = iter::Chain<iter::Once<&'a T>, std::slice::Iter<'a, T>>;

    fn into_iter(self) -> Self::IntoIter {
        iter::once(&self.first).chain(self.rest.iter())
    }
}

/// Validated non-empty, non-whitespace trace filename containing no path separators.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TraceEntryName(String);

impl TraceEntryName {
    /// Validates and constructs a trace entry name.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidTraceSuiteEntry`] if `raw` is empty, contains only
    /// whitespace, or contains `/` or `\`.
    pub fn new(raw: impl Into<String>) -> Result<Self, error::SimError> {
        let name = raw.into();

        if name.is_empty() {
            return Err(error::SimError::InvalidTraceSuiteEntry {
                field: "name",
                reason: "must not be empty",
            });
        }

        if name.trim().is_empty() {
            return Err(error::SimError::InvalidTraceSuiteEntry {
                field: "name",
                reason: "must not be whitespace-only",
            });
        }

        if name.contains(['/', '\\']) {
            return Err(error::SimError::InvalidTraceSuiteEntry {
                field: "name",
                reason: "must not contain path separators",
            });
        }

        Ok(Self(name))
    }

    /// Constructs a [`TraceEntryName`] from a validated UTF-8 filename returned by `fs::read_dir`
    /// for a regular `*.trace` file.
    pub(crate) fn from_validated_filename(name: String) -> Self {
        Self(name)
    }

    /// Returns the filename string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for TraceEntryName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TraceEntryName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated identity metadata shared between [`TraceSuiteEntry`] and [`TraceFailure`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceEntryMeta {
    name: TraceEntryName,
    path: PathBuf,
}

impl TraceEntryMeta {
    /// Constructs validated entry metadata from a [`TraceEntryName`] and non-empty filesystem
    /// path.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidTraceSuiteEntry`] if `path` is empty.
    pub fn new(name: TraceEntryName, path: impl Into<PathBuf>) -> Result<Self, error::SimError> {
        let path = path.into();

        if path.as_os_str().is_empty() {
            return Err(error::SimError::InvalidTraceSuiteEntry {
                field: "path",
                reason: "must not be empty",
            });
        }

        Ok(Self { name, path })
    }

    /// Constructs entry metadata from parts already validated by the directory loader.
    pub(crate) const fn from_parts_unchecked(name: TraceEntryName, path: PathBuf) -> Self {
        Self { name, path }
    }

    /// Returns the validated entry name.
    #[must_use]
    pub const fn name(&self) -> &TraceEntryName {
        &self.name
    }

    /// Returns the filesystem path of the `.trace` file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Compares trace suite entries deterministically by filename, breaking ties by full path.
fn cmp_entry_key(name_a: &str, path_a: &Path, name_b: &str, path_b: &Path) -> Ordering {
    name_a.cmp(name_b).then_with(|| path_a.cmp(path_b))
}

/// Single parsed `.trace` v1 entry belonging to a [`TraceSuite`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceSuiteEntry {
    meta: TraceEntryMeta,
    trace: trace::Trace,
}

impl TraceSuiteEntry {
    /// Constructs a validated suite entry from its display/sort filename, non-empty filesystem
    /// path, and parsed trace.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidTraceSuiteEntry`] if `name` is empty, whitespace-only, or
    /// contains path separators, or if `path` is empty.
    pub fn new(
        name: impl Into<String>,
        path: impl Into<PathBuf>,
        trace: trace::Trace,
    ) -> Result<Self, error::SimError> {
        let entry_name = TraceEntryName::new(name)?;
        let meta = TraceEntryMeta::new(entry_name, path)?;

        Ok(Self { meta, trace })
    }

    pub(crate) const fn from_meta_unchecked(meta: TraceEntryMeta, trace: trace::Trace) -> Self {
        Self { meta, trace }
    }

    /// Returns the validated entry metadata.
    #[must_use]
    pub const fn meta(&self) -> &TraceEntryMeta {
        &self.meta
    }

    /// Returns the validated entry name newtype.
    #[must_use]
    pub const fn entry_name(&self) -> &TraceEntryName {
        self.meta.name()
    }

    /// Returns the entry filename used for deterministic suite ordering.
    #[must_use]
    pub fn name(&self) -> &str {
        self.meta.name().as_str()
    }

    /// Returns the filesystem path of the `.trace` file.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.meta.path()
    }

    /// Returns a reference to the validated [`trace::Trace`].
    #[must_use]
    pub const fn trace(&self) -> &trace::Trace {
        &self.trace
    }

    /// Consumes the entry and returns its validated [`trace::Trace`].
    #[must_use]
    pub fn into_trace(self) -> trace::Trace {
        self.trace
    }
}

/// Proof-carrying non-empty collection of parsed `.trace` v1 entries sorted deterministically by
/// filename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceSuite {
    entries: NonEmpty<TraceSuiteEntry>,
}

impl TraceSuite {
    /// Reads all regular `*.trace` files in `dir`, sorts them deterministically by filename, and
    /// parses every file up front before returning.
    ///
    /// # Errors
    ///
    /// Returns [`error::TraceSuiteLoadError`] if `dir` cannot be read, contains no regular
    /// `*.trace` files, contains a `.trace` file with a non-UTF-8 filename, or any `.trace` file
    /// fails I/O or validation.
    pub fn load_dir(dir: impl AsRef<Path>) -> Result<Self, error::TraceSuiteLoadError> {
        let dir_path = dir.as_ref();
        let read_dir =
            fs::read_dir(dir_path).map_err(|source| error::TraceSuiteLoadError::DirIo {
                path: dir_path.to_path_buf(),
                source,
            })?;

        let mut candidates = Vec::new();

        for item in read_dir {
            let entry = item.map_err(|source| error::TraceSuiteLoadError::DirIo {
                path: dir_path.to_path_buf(),
                source,
            })?;
            let entry_path = entry.path();

            if entry_path.extension().and_then(OsStr::to_str) != Some(TRACE_EXTENSION) {
                continue;
            }

            if !entry_path.is_file() {
                continue;
            }

            let raw_name = entry.file_name();
            let name = raw_name.into_string().map_err(|_| {
                error::TraceSuiteLoadError::NonUtf8FileName {
                    path: entry_path.clone(),
                }
            })?;

            candidates.push((name, entry_path));
        }

        if candidates.is_empty() {
            return Err(error::TraceSuiteLoadError::EmptyDir {
                dir: dir_path.to_path_buf(),
            });
        }

        candidates.sort_by(|a, b| cmp_entry_key(&a.0, &a.1, &b.0, &b.1));

        let mut parsed = Vec::with_capacity(candidates.len());

        for (name, entry_path) in candidates {
            let recorded = trace_io::load_trace_for_suite(&entry_path)?;
            let meta = TraceEntryMeta::from_parts_unchecked(
                TraceEntryName::from_validated_filename(name),
                entry_path,
            );
            parsed.push(TraceSuiteEntry::from_meta_unchecked(meta, recorded));
        }

        match NonEmpty::try_from_vec(parsed) {
            Some(entries) => Ok(Self { entries }),
            None => Err(error::TraceSuiteLoadError::EmptyDir {
                dir: dir_path.to_path_buf(),
            }),
        }
    }

    /// Validates that `entries` is non-empty and sorts them deterministically by filename.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::EmptyTraceSuite`] if `entries` is empty.
    pub fn from_entries(mut entries: Vec<TraceSuiteEntry>) -> Result<Self, error::SimError> {
        entries.sort_by(|a, b| cmp_entry_key(a.name(), a.path(), b.name(), b.path()));

        let non_empty = NonEmpty::try_from_vec(entries).ok_or(error::SimError::EmptyTraceSuite)?;

        Ok(Self { entries: non_empty })
    }

    /// Returns the non-zero number of traces in this suite.
    #[must_use]
    pub fn len(&self) -> NonZeroUsize {
        self.entries.len()
    }

    /// Always returns `false` because [`TraceSuite`] is guaranteed non-empty at construction.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        false
    }

    /// Returns the sorted non-empty collection of parsed trace entries.
    #[must_use]
    pub const fn entries(&self) -> &NonEmpty<TraceSuiteEntry> {
        &self.entries
    }

    /// Iterates over the sorted trace entries.
    pub fn iter(&self) -> impl Iterator<Item = &TraceSuiteEntry> + '_ {
        self.entries.iter()
    }
}

/// Typed classification for infrastructure, database, proxy, or setup errors recorded inside
/// [`TraceFailureKind::Runtime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RuntimeFailureKind {
    /// Proxy I/O, control-connection, or backend-teardown error.
    Proxy,
    /// Core scheduler, policy, or trace codec error.
    Core,
    /// PostgreSQL client error returned by `tokio-postgres`.
    #[cfg(feature = "tokio-postgres")]
    Postgres,
    /// Local filesystem or transport I/O error.
    Io,
    /// Invariant check closure returned an application error (`BoxError`).
    Check,
    /// Simulation builder started without registering workers.
    NoWorkersRegistered,
    /// Duplicate worker ID registered on a builder or scenario.
    DuplicateWorker,
    /// Trace suite loading error.
    TraceLoad,
    /// Trace suite was constructed with zero `.trace` entries.
    EmptyTraceSuite,
    /// A trace suite entry failed `name` or `path` validation.
    InvalidTraceSuiteEntry,
    /// Unrecognized future `SimError` variant.
    Other,
}

impl fmt::Display for RuntimeFailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Proxy => "proxy",
            Self::Core => "core",
            #[cfg(feature = "tokio-postgres")]
            Self::Postgres => "postgres",
            Self::Io => "io",
            Self::Check => "check",
            Self::NoWorkersRegistered => "no_workers_registered",
            Self::DuplicateWorker => "duplicate_worker",
            Self::TraceLoad => "trace_load",
            Self::EmptyTraceSuite => "empty_trace_suite",
            Self::InvalidTraceSuiteEntry => "invalid_trace_suite_entry",
            Self::Other => "other",
        };

        f.write_str(label)
    }
}

/// Maps a per-trace [`error::SimError`] into a structured [`TraceFailureKind`].
pub(crate) fn classify_sim_error(err: &error::SimError) -> TraceFailureKind {
    if let Some(div) = err.schedule_diverged_expected() {
        return TraceFailureKind::ScheduleDiverged {
            expected: div.expected,
        };
    }

    if let Some(index) = err.choice_diverged_index() {
        return TraceFailureKind::ChoiceDiverged { index };
    }

    if let Some(worker) = err.unknown_worker_id() {
        return TraceFailureKind::UnknownWorker { worker };
    }

    match err {
        error::SimError::WorkerFailed { worker, message } => TraceFailureKind::WorkerFailed {
            worker: *worker,
            message: message.clone(),
        },
        error::SimError::WorkerPanicked { worker, detail } => TraceFailureKind::WorkerPanicked {
            worker: *worker,
            detail: detail.clone(),
        },
        error::SimError::ScheduleDiverged { expected } => TraceFailureKind::ScheduleDiverged {
            expected: *expected,
        },
        error::SimError::Proxy(_) => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::Proxy,
            message: err.to_string(),
        },
        error::SimError::Core(_) => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::Core,
            message: err.to_string(),
        },
        #[cfg(feature = "tokio-postgres")]
        error::SimError::Postgres(_) => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::Postgres,
            message: err.to_string(),
        },
        error::SimError::Io(_) => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::Io,
            message: err.to_string(),
        },
        error::SimError::Check(_) => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::Check,
            message: err.to_string(),
        },
        error::SimError::NoWorkersRegistered => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::NoWorkersRegistered,
            message: err.to_string(),
        },
        error::SimError::DuplicateWorker(_) => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::DuplicateWorker,
            message: err.to_string(),
        },
        error::SimError::TraceLoadFailed(_) => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::TraceLoad,
            message: err.to_string(),
        },
        error::SimError::EmptyTraceSuite => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::EmptyTraceSuite,
            message: err.to_string(),
        },
        error::SimError::InvalidTraceSuiteEntry { .. } => TraceFailureKind::Runtime {
            kind: RuntimeFailureKind::InvalidTraceSuiteEntry,
            message: err.to_string(),
        },
    }
}

/// Classification of a single failing trace inside a [`SuiteOutcome`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TraceFailureKind {
    /// An invariant check closure reported a domain violation.
    InvariantViolated {
        /// Human-readable violation reason.
        reason: String,
    },
    /// A worker returned an application error while worker errors were configured to fail.
    WorkerFailed {
        /// Worker identifier that reported failure.
        worker: ids::WorkerId,
        /// Application error message returned by the worker.
        message: String,
    },
    /// Execution diverged from the recorded trace under strict replay divergence policy.
    ScheduleDiverged {
        /// Worker expected by the forced prefix, if any.
        expected: Option<ids::WorkerId>,
    },
    /// Recorded `any()` choice oracle diverged during strict replay.
    ChoiceDiverged {
        /// Sequential choice index where divergence occurred.
        index: choice::ChoiceIndex,
    },
    /// Trace referenced a worker ID not registered on the scenario.
    UnknownWorker {
        /// Missing worker identifier.
        worker: ids::WorkerId,
    },
    /// A worker future panicked while executing the trace.
    WorkerPanicked {
        /// Worker identifier that panicked.
        worker: ids::WorkerId,
        /// Panic join error description.
        detail: String,
    },
    /// An infrastructure, database, proxy, or setup error occurred while replaying the trace.
    Runtime {
        /// Structured runtime error category.
        kind: RuntimeFailureKind,
        /// Human-readable error message.
        message: String,
    },
}

impl fmt::Display for TraceFailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvariantViolated { reason } => write!(f, "invariant violated: {reason}"),
            Self::WorkerFailed { worker, message } => {
                write!(f, "worker {worker} failed: {message}")
            }
            Self::ScheduleDiverged { expected } => {
                write!(f, "schedule diverged (expected {expected:?})")
            }
            Self::ChoiceDiverged { index } => write!(f, "choice diverged at index {index}"),
            Self::UnknownWorker { worker } => write!(f, "unknown worker {worker}"),
            Self::WorkerPanicked { worker, detail } => {
                write!(f, "worker {worker} panicked: {detail}")
            }
            Self::Runtime { kind, message } => write!(f, "runtime error ({kind}): {message}"),
        }
    }
}

/// Details of a single trace that failed replay or invariant checking within a [`TraceSuite`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceFailure {
    meta: TraceEntryMeta,
    kind: TraceFailureKind,
}

impl TraceFailure {
    /// Constructs a [`TraceFailure`] from validated entry metadata and failure classification.
    #[must_use]
    pub const fn new(meta: TraceEntryMeta, kind: TraceFailureKind) -> Self {
        Self { meta, kind }
    }

    /// Validates `name` and `path` and constructs a [`TraceFailure`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::InvalidTraceSuiteEntry`] if `name` or `path` is invalid.
    pub fn try_new(
        name: impl Into<String>,
        path: impl Into<PathBuf>,
        kind: TraceFailureKind,
    ) -> Result<Self, error::SimError> {
        let entry_name = TraceEntryName::new(name)?;
        let meta = TraceEntryMeta::new(entry_name, path)?;

        Ok(Self { meta, kind })
    }

    pub(crate) fn from_entry(entry: &TraceSuiteEntry, kind: TraceFailureKind) -> Self {
        Self {
            meta: entry.meta.clone(),
            kind,
        }
    }

    /// Returns the validated entry metadata.
    #[must_use]
    pub const fn meta(&self) -> &TraceEntryMeta {
        &self.meta
    }

    /// Returns the validated entry name newtype.
    #[must_use]
    pub const fn entry_name(&self) -> &TraceEntryName {
        self.meta.name()
    }

    /// Returns the filename of the failing trace entry.
    #[must_use]
    pub fn name(&self) -> &str {
        self.meta.name().as_str()
    }

    /// Returns the filesystem path of the failing `.trace` file.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.meta.path()
    }

    /// Returns the structured failure classification.
    #[must_use]
    pub const fn kind(&self) -> &TraceFailureKind {
        &self.kind
    }
}

impl fmt::Display for TraceFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} ({}): {}",
            self.name(),
            self.path().display(),
            self.kind
        )
    }
}

/// Aggregate result returned by replaying a [`TraceSuite`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SuiteOutcome {
    /// Every replayed trace satisfied worker-error rules and invariant checks.
    AllPassed {
        /// Total number of traces replayed.
        traces_replayed: NonZeroUsize,
    },
    /// One or more traces failed replay or invariant checks.
    Failed {
        /// Total number of traces replayed before completion or fail-fast stop.
        traces_replayed: NonZeroUsize,
        /// Non-empty failures recorded in deterministic suite order.
        failures: NonEmpty<TraceFailure>,
    },
}

impl SuiteOutcome {
    /// Returns `true` when every replayed trace passed.
    #[must_use]
    pub const fn is_passed(&self) -> bool {
        matches!(self, Self::AllPassed { .. })
    }

    /// Returns the first recorded failure, if any.
    #[must_use]
    pub const fn first_failure(&self) -> Option<&TraceFailure> {
        match self {
            Self::AllPassed { .. } => None,
            Self::Failed { failures, .. } => Some(failures.first()),
        }
    }

    /// Asserts that every replayed trace passed, panicking with a detailed summary otherwise.
    #[track_caller]
    pub fn assert_passed(&self) {
        assert!(self.is_passed(), "{}", self.format_failure_report());
    }

    fn format_failure_report(&self) -> String {
        match self {
            Self::AllPassed { .. } => String::new(),
            Self::Failed {
                traces_replayed,
                failures,
            } => {
                let mut out = String::new();
                let _ = writeln!(
                    out,
                    "trace suite verification failed: {} of {} replayed trace(s) failed",
                    failures.len(),
                    traces_replayed
                );

                for failure in failures {
                    let _ = writeln!(out, "  - {failure}");
                }

                out
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        process,
        sync::atomic::{AtomicU64, Ordering},
    };

    use pgsim_core::policy;

    use super::*;

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TempDirGuard(PathBuf);

    impl TempDirGuard {
        fn new(label: &str) -> Self {
            let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("pgsim_suite_{label}_{}_{seq}", process::id()));
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn sample_trace(seed: u64) -> trace::Trace {
        trace::Trace::new(
            ids::Seed(seed),
            policy::ExplorationMode::Scripted,
            vec![ids::WorkerId(1)],
            Vec::new(),
            Vec::new(),
        )
        .unwrap()
    }

    #[test]
    fn load_dir_sorts_deterministically_and_ignores_non_trace_files_and_dirs() {
        let dir = TempDirGuard::new("sorted");
        trace_io::save_trace(dir.path().join("z_last.trace"), &sample_trace(3)).unwrap();
        trace_io::save_trace(dir.path().join("a_first.trace"), &sample_trace(1)).unwrap();
        trace_io::save_trace(dir.path().join("m_mid.trace"), &sample_trace(2)).unwrap();
        fs::write(dir.path().join("README.md"), "ignore me").unwrap();
        fs::create_dir(dir.path().join("nested.trace")).unwrap();

        let suite = TraceSuite::load_dir(dir.path()).unwrap();
        assert_eq!(suite.len().get(), 3);
        assert!(!suite.is_empty());

        let names: Vec<&str> = suite.iter().map(TraceSuiteEntry::name).collect();
        assert_eq!(names, vec!["a_first.trace", "m_mid.trace", "z_last.trace"]);

        let seeds: Vec<ids::Seed> = suite.iter().map(|e| e.trace().seed()).collect();
        assert_eq!(seeds, vec![ids::Seed(1), ids::Seed(2), ids::Seed(3)]);
    }

    #[test]
    fn load_dir_rejects_missing_non_dir_empty_and_malformed_trace() {
        let missing = std::env::temp_dir().join(format!(
            "pgsim_suite_missing_{}_{}",
            process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        assert!(matches!(
            TraceSuite::load_dir(&missing),
            Err(error::TraceSuiteLoadError::DirIo { path, .. }) if path == missing
        ));

        let dir = TempDirGuard::new("empty");
        assert!(matches!(
            TraceSuite::load_dir(dir.path()),
            Err(error::TraceSuiteLoadError::EmptyDir { dir: actual }) if actual == dir.path()
        ));

        let file_path = dir.path().join("not_a_dir.trace");
        trace_io::save_trace(&file_path, &sample_trace(9)).unwrap();
        assert!(matches!(
            TraceSuite::load_dir(&file_path),
            Err(error::TraceSuiteLoadError::DirIo { path, .. }) if path == file_path
        ));

        let bad_dir = TempDirGuard::new("malformed");
        let bad_file = bad_dir.path().join("broken.trace");
        fs::write(&bad_file, "{not valid json").unwrap();
        assert!(matches!(
            TraceSuite::load_dir(bad_dir.path()),
            Err(error::TraceSuiteLoadError::InvalidTrace { path, .. }) if path == bad_file
        ));
    }

    #[cfg(unix)]
    #[test]
    fn load_dir_rejects_non_utf8_trace_filename() {
        use std::os::unix::ffi::OsStrExt as _;

        let dir = TempDirGuard::new("non_utf8");
        let raw_name = OsStr::from_bytes(b"bad_\xff.trace");
        let path = dir.path().join(raw_name);
        trace_io::save_trace(&path, &sample_trace(5)).unwrap();

        assert!(matches!(
            TraceSuite::load_dir(dir.path()),
            Err(error::TraceSuiteLoadError::NonUtf8FileName { path: actual }) if actual == path
        ));
    }

    #[test]
    fn from_entries_rejects_empty_and_validates_entry_names() {
        assert!(matches!(
            TraceSuite::from_entries(Vec::new()),
            Err(error::SimError::EmptyTraceSuite)
        ));

        let suite = TraceSuite::from_entries(vec![
            TraceSuiteEntry::new("b.trace", "b.trace", sample_trace(2)).unwrap(),
            TraceSuiteEntry::new("a.trace", "a.trace", sample_trace(1)).unwrap(),
        ])
        .unwrap();
        assert_eq!(suite.len().get(), 2);
        assert_eq!(suite.entries().first().name(), "a.trace");
        assert_eq!(suite.entries().get(1).unwrap().name(), "b.trace");

        assert!(matches!(
            TraceSuiteEntry::new("", "a.trace", sample_trace(1)),
            Err(error::SimError::InvalidTraceSuiteEntry { field: "name", .. })
        ));
        assert!(matches!(
            TraceSuiteEntry::new("   \t", "a.trace", sample_trace(1)),
            Err(error::SimError::InvalidTraceSuiteEntry { field: "name", .. })
        ));
        assert!(matches!(
            TraceSuiteEntry::new("dir/a.trace", "a.trace", sample_trace(1)),
            Err(error::SimError::InvalidTraceSuiteEntry { field: "name", .. })
        ));
        assert!(matches!(
            TraceSuiteEntry::new("dir\\a.trace", "a.trace", sample_trace(1)),
            Err(error::SimError::InvalidTraceSuiteEntry { field: "name", .. })
        ));
        assert!(matches!(
            TraceSuiteEntry::new("a.trace", "", sample_trace(1)),
            Err(error::SimError::InvalidTraceSuiteEntry { field: "path", .. })
        ));
    }

    #[test]
    fn suite_outcome_helpers_and_assert_passed_report_context() {
        let passed = SuiteOutcome::AllPassed {
            traces_replayed: crate::nz!(2),
        };
        assert!(passed.is_passed());
        assert!(passed.first_failure().is_none());
        passed.assert_passed();

        let failure = TraceFailure::try_new(
            "deadlock.trace",
            "traces/deadlock.trace",
            TraceFailureKind::InvariantViolated {
                reason: "cycle detected".to_owned(),
            },
        )
        .unwrap();
        let failed = SuiteOutcome::Failed {
            traces_replayed: crate::nz!(3),
            failures: NonEmpty::singleton(failure.clone()),
        };
        assert!(!failed.is_passed());
        assert_eq!(failed.first_failure(), Some(&failure));
        let report = failed.format_failure_report();
        assert!(report.contains("1 of 3"));
        assert!(report.contains("deadlock.trace"));
        assert!(report.contains("cycle detected"));
    }
}
