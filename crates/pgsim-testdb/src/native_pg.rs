//! Self-cleaning ephemeral native PostgreSQL cluster (`initdb` + `postgres` + `pg_ctl`).

use std::{
    env,
    fs::{self, File, TryLockError},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use pgsim_proxy::config;
use tokio::time::{Instant, sleep};

use crate::{error, server, url};

/// Exact directory name prefix for ephemeral native PostgreSQL clusters in `$TMPDIR`.
pub(super) const EPHEMERAL_DIR_PREFIX: &str = "pgsim_ephemeral_pg_";

/// Hidden staging prefix used while creating and locking `owner.lock` before atomic rename so
/// concurrent `sweep_stale_dirs` never observes an unlocked live directory.
const EPHEMERAL_STAGING_PREFIX: &str = ".pgsim_ephemeral_init_";

/// Grace age before reaping a legacy directory matching `EPHEMERAL_DIR_PREFIX` with a missing
/// `owner.lock` and the same PID (e.g., PID 1 across containers sharing `/tmp`).
const MISSING_LOCK_STALE_GRACE: Duration = Duration::from_secs(60);

/// Name of the advisory lock file inside each ephemeral cluster directory.
const OWNER_LOCK_FILE: &str = "owner.lock";

/// Maximum attempts to bind a free localhost TCP port and start `postgres` when racing other
/// processes on ephemeral port allocation.
const EPHEMERAL_PORT_RETRIES: usize = 5;

/// Number of trailing lines included from `postgres.log` when startup fails.
const PG_LOG_TAIL_LINES: usize = 40;

/// Poll interval while waiting for `pg_ctl -m immediate stop` to exit within
/// [`crate::DEFAULT_CLEANUP_TIMEOUT`].
const PG_CTL_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Monotonic sequence counter guaranteeing unique data directories within one process.
static EPHEMERAL_SEQ: AtomicU64 = AtomicU64::new(0);

/// Discovered native PostgreSQL CLI binaries on `PATH`.
#[derive(Debug, Clone, Copy)]
pub(super) struct PgBinaries {
    initdb: &'static str,
    postgres: &'static str,
    pg_ctl: &'static str,
}

impl PgBinaries {
    /// Checks whether `initdb`, `postgres`, and `pg_ctl` are available on `PATH` by running each
    /// with `--version`.
    pub(super) fn discover() -> Option<Self> {
        let bins = Self {
            initdb: "initdb",
            postgres: "postgres",
            pg_ctl: "pg_ctl",
        };

        if Self::command_available(bins.initdb)
            && Self::command_available(bins.postgres)
            && Self::command_available(bins.pg_ctl)
        {
            Some(bins)
        } else {
            None
        }
    }

    fn command_available(bin: &str) -> bool {
        Command::new(bin)
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }
}

/// Owned ephemeral cluster directory protected by `owner.lock` and deleted on [`Drop`].
struct ClusterDir {
    path: PathBuf,
    lock_file: Option<File>,
}

impl ClusterDir {
    fn prepare(bins: PgBinaries, cancelled: &AtomicBool) -> Result<Self, error::TestPostgresError> {
        let base_tmp = env::temp_dir();
        Self::prepare_in(bins, &base_tmp, cancelled)
    }

    fn prepare_in(
        bins: PgBinaries,
        base_tmp: &Path,
        cancelled: &AtomicBool,
    ) -> Result<Self, error::TestPostgresError> {
        EphemeralNativePg::sweep_stale_dirs(base_tmp, std::process::id());

        let seq = EPHEMERAL_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let staging_path = base_tmp.join(format!("{EPHEMERAL_STAGING_PREFIX}{pid}_{seq}"));
        let final_path = base_tmp.join(format!("{EPHEMERAL_DIR_PREFIX}{pid}_{seq}"));
        fs::create_dir(&staging_path)?;

        let mut dir = Self {
            path: staging_path,
            lock_file: None,
        };
        let lock_file = EphemeralNativePg::create_owner_lock(&dir.path)?;
        dir.lock_file = Some(lock_file);
        // Publish the directory under EPHEMERAL_DIR_PREFIX only after owner.lock is created and
        // exclusively locked, eliminating the TOCTOU window against concurrent sweep_stale_dirs.
        fs::rename(&dir.path, &final_path)?;
        dir.path = final_path;

        if cancelled.load(Ordering::Acquire) {
            return Err(error::TestPostgresError::NativeStartFailed {
                detail: "ephemeral PostgreSQL startup cancelled before initdb".to_owned(),
            });
        }

        let data_dir = dir.data_dir();
        let output = Command::new(bins.initdb)
            .arg("-D")
            .arg(&data_dir)
            .args([
                "-U",
                crate::DEFAULT_PG_USER,
                "--auth=trust",
                "--no-locale",
                "-E",
                "UTF8",
            ])
            .stdin(Stdio::null())
            .output()?;

        if !output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(error::TestPostgresError::NativeStartFailed {
                detail: format!(
                    "initdb failed with {}\nstdout:\n{stdout}\nstderr:\n{stderr}",
                    output.status
                ),
            });
        }

        if cancelled.load(Ordering::Acquire) {
            return Err(error::TestPostgresError::NativeStartFailed {
                detail: "ephemeral PostgreSQL startup cancelled during initdb".to_owned(),
            });
        }

        Ok(dir)
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn data_dir(&self) -> PathBuf {
        self.path.join("data")
    }

    fn log_path(&self) -> PathBuf {
        self.path.join("postgres.log")
    }
}

impl Drop for ClusterDir {
    fn drop(&mut self) {
        if let Some(lock_file) = self.lock_file.take() {
            let _ = lock_file.unlock();
            drop(lock_file);
        }
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Running PostgreSQL postmaster subprocess stopped immediately on [`Drop`].
struct RunningPostmaster {
    pg_ctl: &'static str,
    data_dir: PathBuf,
    child: Child,
}

impl RunningPostmaster {
    fn spawn(
        bins: PgBinaries,
        dir: &Path,
        data_dir: PathBuf,
        log_path: &Path,
        port: u16,
    ) -> Result<Self, error::TestPostgresError> {
        let log_file = File::create(log_path)?;
        let stderr_file = log_file.try_clone()?;

        let mut cmd = Command::new(bins.postgres);
        cmd.args(server::PG_TEST_ARGS)
            .arg("-D")
            .arg(&data_dir)
            .arg("-k")
            .arg(dir)
            .args(["-h", "127.0.0.1", "-p"])
            .arg(port.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(stderr_file));

        let child = cmd.spawn().map_err(error::TestPostgresError::Io)?;

        Ok(Self {
            pg_ctl: bins.pg_ctl,
            data_dir,
            child,
        })
    }

    async fn wait_until_ready(
        &mut self,
        endpoint: &config::UpstreamEndpoint,
        log_path: &Path,
    ) -> Result<(), error::TestPostgresError> {
        let deadline = Instant::now() + crate::DEFAULT_STARTUP_TIMEOUT;

        loop {
            if let Some(status) = self.child.try_wait()? {
                let tail = EphemeralNativePg::read_log_tail(log_path);
                return Err(error::TestPostgresError::NativeStartFailed {
                    detail: format!("postgres exited early with {status}\nlog tail:\n{tail}"),
                });
            }

            match server::SharedServer::ping_postgres(endpoint).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    if Instant::now() >= deadline {
                        let tail = EphemeralNativePg::read_log_tail(log_path);
                        return Err(error::TestPostgresError::StartupTimeout {
                            timeout: crate::DEFAULT_STARTUP_TIMEOUT,
                            detail: format!("{err}\nlog tail:\n{tail}"),
                        });
                    }
                }
            }

            sleep(crate::DEFAULT_READY_POLL_INTERVAL).await;
        }
    }

    #[cfg(test)]
    fn pid(&self) -> u32 {
        self.child.id()
    }
}

impl Drop for RunningPostmaster {
    fn drop(&mut self) {
        if let Ok(mut pg_ctl) = Command::new(self.pg_ctl)
            .arg("-D")
            .arg(&self.data_dir)
            .args(["-m", "immediate", "stop"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            let _ = server::wait_child_bounded(
                &mut pg_ctl,
                crate::DEFAULT_CLEANUP_TIMEOUT,
                PG_CTL_POLL_INTERVAL,
            );
        }

        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Guard marking an in-flight `spawn_blocking` `initdb` call as cancelled if the caller drops.
struct CancelOnDrop {
    flag: Arc<AtomicBool>,
    armed: bool,
}

impl CancelOnDrop {
    const fn new(flag: Arc<AtomicBool>) -> Self {
        Self { flag, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, Ordering::Release);
        }
    }
}

/// Ephemeral local PostgreSQL cluster owned by this process and removed completely on [`Drop`].
///
/// Field order is load-bearing: `postmaster` is declared BEFORE `_cluster_dir` so Rust stops the
/// postmaster before deleting the data directory and releasing `owner.lock`.
pub(super) struct EphemeralNativePg {
    _postmaster: RunningPostmaster,
    _cluster_dir: ClusterDir,
    endpoint: config::UpstreamEndpoint,
    tcp_addr: SocketAddr,
}

impl EphemeralNativePg {
    /// Discovers native binaries, sweeps dead-PID temp directories, runs `initdb`, starts
    /// `postgres` on a free localhost TCP port, and waits for `SELECT 1`.
    pub(super) async fn start() -> Result<Self, error::TestPostgresError> {
        let bins =
            PgBinaries::discover().ok_or_else(|| error::TestPostgresError::NativeUnavailable {
                reason: "initdb, postgres, or pg_ctl not found on PATH".to_owned(),
            })?;

        Self::start_with_binaries(bins).await
    }

    pub(super) const fn endpoint(&self) -> &config::UpstreamEndpoint {
        &self.endpoint
    }

    pub(super) const fn tcp_addr(&self) -> SocketAddr {
        self.tcp_addr
    }

    #[cfg(test)]
    fn dir(&self) -> &Path {
        self._cluster_dir.path()
    }

    #[cfg(test)]
    fn pid(&self) -> u32 {
        self._postmaster.pid()
    }

    async fn start_with_binaries(bins: PgBinaries) -> Result<Self, error::TestPostgresError> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancelled));

        let cluster_dir =
            tokio::task::spawn_blocking(move || ClusterDir::prepare(bins, &cancelled))
                .await
                .map_err(|err| error::TestPostgresError::NativeStartFailed {
                    detail: format!("initdb task join failed: {err}"),
                })??;
        cancel_guard.disarm();

        let data_dir = cluster_dir.data_dir();
        let log_path = cluster_dir.log_path();
        let mut last_detail = String::new();

        for attempt in 0..EPHEMERAL_PORT_RETRIES {
            let port = Self::reserve_free_port()?;
            let tcp_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            let admin_url = format!(
                "postgres://{}@{tcp_addr}/{}",
                crate::DEFAULT_PG_USER,
                crate::DEFAULT_PG_DATABASE
            );
            let endpoint = url::parse_endpoint(&admin_url)?;

            let mut postmaster = RunningPostmaster::spawn(
                bins,
                cluster_dir.path(),
                data_dir.clone(),
                &log_path,
                port,
            )?;

            match postmaster.wait_until_ready(&endpoint, &log_path).await {
                Ok(()) => {
                    return Ok(Self {
                        _postmaster: postmaster,
                        _cluster_dir: cluster_dir,
                        endpoint,
                        tcp_addr,
                    });
                }
                Err(err) => {
                    last_detail = err.to_string();
                    let log_tail = Self::read_log_tail(&log_path);
                    drop(postmaster);

                    if attempt + 1 < EPHEMERAL_PORT_RETRIES && Self::is_port_race(&log_tail) {
                        continue;
                    }

                    return Err(error::TestPostgresError::NativeStartFailed {
                        detail: last_detail,
                    });
                }
            }
        }

        Err(error::TestPostgresError::NativeStartFailed {
            detail: last_detail,
        })
    }

    fn create_owner_lock(dir: &Path) -> Result<File, error::TestPostgresError> {
        let lock_path = dir.join(OWNER_LOCK_FILE);
        let lock_file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(lock_path)?;
        lock_file
            .try_lock()
            .map_err(|err| error::TestPostgresError::NativeStartFailed {
                detail: format!(
                    "failed to lock ephemeral cluster dir {}: {err}",
                    dir.display()
                ),
            })?;

        Ok(lock_file)
    }

    fn reserve_free_port() -> Result<u16, error::TestPostgresError> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let port = listener.local_addr()?.port();
        drop(listener);

        Ok(port)
    }

    fn read_log_tail(log_path: &Path) -> String {
        let Ok(bytes) = fs::read(log_path) else {
            return String::new();
        };

        let text = String::from_utf8_lossy(&bytes);
        let mut lines: Vec<&str> = text.lines().rev().take(PG_LOG_TAIL_LINES).collect();
        lines.reverse();

        lines.join("\n")
    }

    fn is_port_race(log_tail: &str) -> bool {
        let lower = log_tail.to_ascii_lowercase();
        lower.contains("address already in use") || lower.contains("could not bind")
    }

    fn sweep_stale_dirs(base_tmp: &Path, current_pid: u32) {
        let Ok(entries) = fs::read_dir(base_tmp) else {
            return;
        };

        for entry in entries.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if !file_type.is_dir() {
                continue;
            }

            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };

            let Some(old_pid) = Self::parse_ephemeral_owner_pid(name_str) else {
                continue;
            };

            if !Self::is_dir_stale(&entry.path(), old_pid, current_pid) {
                continue;
            }

            let _ = fs::remove_dir_all(entry.path());
        }
    }

    fn is_dir_stale(dir: &Path, old_pid: u32, current_pid: u32) -> bool {
        let lock_path = dir.join(OWNER_LOCK_FILE);
        match File::options().read(true).write(true).open(&lock_path) {
            Ok(file) => match file.try_lock() {
                Ok(()) => true,
                Err(TryLockError::WouldBlock | TryLockError::Error(_)) => false,
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                // Legacy directory without `owner.lock`. Our own process publishes directories
                // only after locking `owner.lock`, so same-PID missing locks past grace age come
                // from a crashed prior container/process sharing `/tmp` and PID.
                if old_pid != current_pid {
                    !Self::is_pid_alive(old_pid)
                } else {
                    fs::metadata(dir)
                        .and_then(|meta| meta.modified())
                        .ok()
                        .and_then(|modified| modified.elapsed().ok())
                        .is_some_and(|age| age >= MISSING_LOCK_STALE_GRACE)
                }
            }
            Err(_) => false,
        }
    }

    fn parse_ephemeral_owner_pid(name: &str) -> Option<u32> {
        let rest = name.strip_prefix(EPHEMERAL_DIR_PREFIX)?;
        let (pid_str, seq_str) = rest.split_once('_')?;

        if pid_str.is_empty()
            || seq_str.is_empty()
            || !pid_str.bytes().all(|b| b.is_ascii_digit())
            || !seq_str.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }

        let pid = pid_str.parse::<u32>().ok()?;
        (pid > 0).then_some(pid)
    }

    #[cfg(target_os = "linux")]
    fn is_pid_alive(pid: u32) -> bool {
        Path::new(&format!("/proc/{pid}")).exists()
    }

    #[cfg(not(target_os = "linux"))]
    const fn is_pid_alive(_pid: u32) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ephemeral_owner_pid_matches_only_exact_format() {
        assert_eq!(
            EphemeralNativePg::parse_ephemeral_owner_pid("pgsim_ephemeral_pg_12345_0"),
            Some(12345)
        );
        assert_eq!(
            EphemeralNativePg::parse_ephemeral_owner_pid("pgsim_ephemeral_pg_0_1"),
            None
        );
        assert_eq!(
            EphemeralNativePg::parse_ephemeral_owner_pid("pgsim_ephemeral_pg_123_abc"),
            None
        );
        assert_eq!(
            EphemeralNativePg::parse_ephemeral_owner_pid("pgsim_ephemeral_pg_123_0_extra"),
            None
        );
        assert_eq!(
            EphemeralNativePg::parse_ephemeral_owner_pid("other_123_0"),
            None
        );
    }

    #[tokio::test]
    async fn ephemeral_native_pg_runs_query_and_cleans_up_on_drop() {
        if PgBinaries::discover().is_none() {
            return;
        }

        let pg = EphemeralNativePg::start().await.unwrap();
        let dir = pg.dir().to_path_buf();
        let pid = pg.pid();
        assert!(dir.exists());

        let admin_url = pg.endpoint().to_string();
        let client = crate::TestDb::connect_url(&admin_url).await.unwrap();

        let value: i32 = client.query_one("SELECT 1", &[]).await.unwrap().get(0);
        assert_eq!(value, 1);
        drop(client);

        drop(pg);

        assert!(
            !dir.exists(),
            "expected temp dir {} to be removed",
            dir.display()
        );
        #[cfg(target_os = "linux")]
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "expected postmaster pid {pid} to be stopped and reaped"
        );
    }

    #[test]
    fn owner_lock_distinguishes_live_and_stale_dirs() {
        let dir = env::temp_dir().join(format!(
            "{EPHEMERAL_DIR_PREFIX}{}_lock_test",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir(&dir).unwrap();

        let lock_file = EphemeralNativePg::create_owner_lock(&dir).unwrap();
        assert!(
            !EphemeralNativePg::is_dir_stale(&dir, std::process::id(), std::process::id()),
            "locked directory must not be treated as stale"
        );

        lock_file.unlock().unwrap();
        drop(lock_file);
        assert!(
            EphemeralNativePg::is_dir_stale(&dir, std::process::id(), std::process::id()),
            "unlocked directory must be treated as stale even for current pid"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cancelled_prepare_cluster_dir_cleans_up_immediately() {
        let Some(bins) = PgBinaries::discover() else {
            return;
        };

        let scratch_base = env::temp_dir().join(format!(
            "pgsim_cancel_test_{}_{}",
            std::process::id(),
            EPHEMERAL_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&scratch_base);
        fs::create_dir(&scratch_base).unwrap();

        let cancelled = AtomicBool::new(true);
        let res = ClusterDir::prepare_in(bins, &scratch_base, &cancelled);
        assert!(res.is_err());

        let leftover: Vec<_> = fs::read_dir(&scratch_base).unwrap().flatten().collect();
        let _ = fs::remove_dir_all(&scratch_base);
        assert!(
            leftover.is_empty(),
            "expected cancelled prepare_cluster_dir to leave no temp dir, found {leftover:?}"
        );
    }

    #[tokio::test]
    async fn dropping_postmaster_preserves_cluster_dir_for_retry() {
        let Some(bins) = PgBinaries::discover() else {
            return;
        };

        let cancelled = AtomicBool::new(false);
        let cluster_dir = ClusterDir::prepare(bins, &cancelled).unwrap();
        let path = cluster_dir.path().to_path_buf();
        let port = EphemeralNativePg::reserve_free_port().unwrap();
        let postmaster = RunningPostmaster::spawn(
            bins,
            &path,
            cluster_dir.data_dir(),
            &cluster_dir.log_path(),
            port,
        )
        .unwrap();

        drop(postmaster);
        assert!(
            path.exists(),
            "dropping retry postmaster must preserve cluster dir"
        );

        drop(cluster_dir);
        assert!(!path.exists(), "dropping ClusterDir must remove temp dir");
    }
}
