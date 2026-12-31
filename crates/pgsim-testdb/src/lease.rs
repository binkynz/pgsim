//! Dedicated advisory-lock lease connection shared across isolated databases in a test binary.
//!
//! Runs on a small dedicated OS thread with a `current_thread` Tokio runtime so advisory locks
//! survive across independent `#[tokio::test]` runtimes while [`crate::server::SharedServer`] is
//! alive, and so synchronous [`Drop`] cleanup never spawns a thread or runtime per database.

use std::{
    collections::BTreeSet,
    fmt,
    sync::{Mutex as StdMutex, PoisonError, mpsc as std_mpsc},
    thread,
    time::Duration,
};

use pgsim_proxy::config;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};

use crate::error;

/// `application_name` identifying the per-binary advisory-lock lease connection.
pub(super) const LEASE_APPLICATION_NAME: &str = "pgsim-test-lease";

/// Bounded command queue capacity for `ReapOrphans` and `CreateDb` requests.
const LEASE_CHANNEL_CAPACITY: usize = 256;

/// PostgreSQL `NAMEDATALEN - 1` maximum identifier byte length.
const MAX_PG_IDENTIFIER_LEN: usize = 63;

/// Delay between advisory-lock re-acquisition polls while PostgreSQL processes socket EOF.
const LOCK_REACQUIRE_RETRY_INTERVAL: Duration = Duration::from_millis(10);

/// Maximum wait for re-acquiring session-scoped advisory locks after lease reconnect.
const LOCK_REACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);

/// Initial backoff delay before retrying a failed lease reconnect.
const LEASE_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(50);

/// Maximum backoff delay between lease reconnect attempts.
const LEASE_RECONNECT_MAX_BACKOFF: Duration = Duration::from_millis(500);

/// Maximum reconnect attempts performed in a single recovery cycle before deferring to the next
/// incoming command.
const LEASE_RECONNECT_MAX_ATTEMPTS: usize = 3;

/// Validated isolated test database identifier (`pgsim_test_<alnum_or_underscore>`, `<= 63` bytes).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IsolatedDbName(String);

impl IsolatedDbName {
    /// Validates that `name` starts strictly with `pgsim_test_`, fits PostgreSQL's 63-byte
    /// identifier limit, and contains only ASCII alphanumeric characters or underscores.
    ///
    /// # Errors
    ///
    /// Returns [`error::TestPostgresError::InvalidDatabaseName`] if validation fails.
    pub fn new(name: impl Into<String>) -> Result<Self, error::TestPostgresError> {
        let name = name.into();
        let valid = name.len() <= MAX_PG_IDENTIFIER_LEN
            && name.strip_prefix(crate::DATABASE_PREFIX).is_some_and(|s| {
                !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            });

        if !valid {
            return Err(error::TestPostgresError::InvalidDatabaseName { db_name: name });
        }

        Ok(Self(name))
    }

    /// Returns the validated database name slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for IsolatedDbName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for IsolatedDbName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reply channel supporting both async callers and synchronous [`Drop`] fallback cleanup.
enum Reply<T> {
    Async(oneshot::Sender<T>),
    Sync(std_mpsc::SyncSender<T>),
}

impl<T> Reply<T> {
    fn is_closed(&self) -> bool {
        match self {
            Self::Async(tx) => tx.is_closed(),
            Self::Sync(_) => false,
        }
    }

    fn send(self, value: T) {
        match self {
            Self::Async(tx) => {
                let _ = tx.send(value);
            }
            Self::Sync(tx) => {
                let _ = tx.send(value);
            }
        }
    }
}

/// Whether the underlying lease session remains healthy or must be reconnected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionHealth {
    Healthy,
    Poisoned,
}

/// Commands processed serially by the dedicated advisory-lock lease worker.
enum LeaseCommand {
    ReapOrphans {
        reply: Reply<Result<(), error::TestPostgresError>>,
    },
    CreateDb {
        db_name: IsolatedDbName,
        reply: Reply<Result<(), error::TestPostgresError>>,
    },
    DropDb {
        db_name: IsolatedDbName,
        reply: Reply<Result<(), error::TestPostgresError>>,
    },
}

/// Dedicated `tokio_postgres::Client` and driver handle holding session-scoped advisory locks.
struct LeaseSession {
    client: tokio_postgres::Client,
    driver: JoinHandle<()>,
    owned_dbs: BTreeSet<IsolatedDbName>,
}

impl LeaseSession {
    async fn connect(
        endpoint: &config::UpstreamEndpoint,
    ) -> Result<Self, error::TestPostgresError> {
        let lease_url = endpoint
            .with_query_param("application_name", LEASE_APPLICATION_NAME)
            .to_string();
        let (client, connection) =
            tokio_postgres::connect(&lease_url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });

        Ok(Self {
            client,
            driver,
            owned_dbs: BTreeSet::new(),
        })
    }

    async fn reap_orphan_databases(&self) -> (Result<(), error::TestPostgresError>, SessionHealth) {
        let rows = match self
            .client
            .query(
                "SELECT datname FROM pg_database WHERE starts_with(datname, 'pgsim_test_')",
                &[],
            )
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                let health = if self.client.is_closed() {
                    SessionHealth::Poisoned
                } else {
                    SessionHealth::Healthy
                };
                return (Err(error::TestPostgresError::Postgres(err)), health);
            }
        };

        for row in rows {
            let raw_name: String = row.get(0);
            let Ok(datname) = IsolatedDbName::new(raw_name) else {
                continue;
            };
            if self.owned_dbs.contains(&datname) {
                continue;
            }

            let db_str = datname.as_str();
            let acquired: bool = match self
                .client
                .query_one(
                    "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                    &[&db_str],
                )
                .await
            {
                Ok(r) => r.get(0),
                Err(err) => {
                    let health = if self.client.is_closed() {
                        SessionHealth::Poisoned
                    } else {
                        SessionHealth::Healthy
                    };
                    return (Err(error::TestPostgresError::Postgres(err)), health);
                }
            };
            if !acquired {
                continue;
            }

            let drop_sql = format!("DROP DATABASE IF EXISTS \"{db_str}\" WITH (FORCE)");
            let drop_outcome = timeout(crate::DEFAULT_CLEANUP_TIMEOUT, async {
                let drop_res = self.client.batch_execute(&drop_sql).await;
                let unlock_res = self
                    .client
                    .query_one(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                        &[&db_str],
                    )
                    .await;
                (drop_res, unlock_res)
            })
            .await;

            match drop_outcome {
                Ok((drop_res, unlock_res)) => {
                    if let Err(err) = drop_res {
                        tracing::warn!(db_name = %datname, %err, "failed to reap orphan database");
                    }
                    if unlock_res.is_err() || self.client.is_closed() {
                        tracing::warn!(
                            db_name = %datname,
                            "failed to unlock orphan database; reconnecting lease session"
                        );
                        return (Ok(()), SessionHealth::Poisoned);
                    }
                }
                Err(_) => {
                    tracing::warn!(
                        db_name = %datname,
                        timeout = ?crate::DEFAULT_CLEANUP_TIMEOUT,
                        "timed out reaping orphan database; reconnecting lease session"
                    );
                    return (Ok(()), SessionHealth::Poisoned);
                }
            }
        }

        (Ok(()), SessionHealth::Healthy)
    }

    async fn create_isolated_db<F>(
        &mut self,
        db_name: &IsolatedDbName,
        is_cancelled: F,
    ) -> (Result<(), error::TestPostgresError>, SessionHealth)
    where
        F: Fn() -> bool,
    {
        if is_cancelled() {
            return (
                Err(error::TestPostgresError::LeaseClosed),
                SessionHealth::Healthy,
            );
        }

        let db_str = db_name.as_str();
        let acquired: bool = match self
            .client
            .query_one(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                &[&db_str],
            )
            .await
        {
            Ok(row) => row.get(0),
            Err(err) => {
                let health = if self.client.is_closed() {
                    SessionHealth::Poisoned
                } else {
                    SessionHealth::Healthy
                };
                return (Err(error::TestPostgresError::Postgres(err)), health);
            }
        };
        if !acquired {
            return (
                Err(error::TestPostgresError::LeaseUnavailable {
                    db_name: db_str.to_owned(),
                }),
                SessionHealth::Healthy,
            );
        }

        if is_cancelled() {
            let unlock_res = self
                .client
                .query_one(
                    "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                    &[&db_str],
                )
                .await;
            let health = if unlock_res.is_err() || self.client.is_closed() {
                SessionHealth::Poisoned
            } else {
                SessionHealth::Healthy
            };
            return (Err(error::TestPostgresError::LeaseClosed), health);
        }

        let create_sql = format!("CREATE DATABASE \"{db_str}\"");
        if let Err(err) = self.client.batch_execute(&create_sql).await {
            let unlock_res = self
                .client
                .query_one(
                    "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                    &[&db_str],
                )
                .await;
            let health = if unlock_res.is_err() || self.client.is_closed() {
                SessionHealth::Poisoned
            } else {
                SessionHealth::Healthy
            };
            return (Err(error::TestPostgresError::Postgres(err)), health);
        }

        if is_cancelled() {
            let drop_sql = format!("DROP DATABASE IF EXISTS \"{db_str}\" WITH (FORCE)");
            let rollback = timeout(crate::DEFAULT_CLEANUP_TIMEOUT, async {
                let _ = self.client.batch_execute(&drop_sql).await;
                self.client
                    .query_one(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                        &[&db_str],
                    )
                    .await
            })
            .await;

            let health = match rollback {
                Ok(Ok(_)) if !self.client.is_closed() => SessionHealth::Healthy,
                Ok(Ok(_) | Err(_)) => {
                    tracing::warn!(
                        %db_name,
                        "failed to unlock cancelled database; reconnecting lease session"
                    );
                    SessionHealth::Poisoned
                }
                Err(_) => {
                    tracing::warn!(
                        %db_name,
                        "timed out rolling back cancelled database; reconnecting lease session"
                    );
                    SessionHealth::Poisoned
                }
            };

            return (Err(error::TestPostgresError::LeaseClosed), health);
        }

        self.owned_dbs.insert(db_name.clone());

        (Ok(()), SessionHealth::Healthy)
    }

    async fn drop_isolated_db(
        &mut self,
        db_name: &IsolatedDbName,
    ) -> (Result<(), error::TestPostgresError>, SessionHealth) {
        let db_str = db_name.as_str();
        let drop_fut = async {
            let drop_sql = format!("DROP DATABASE IF EXISTS \"{db_str}\" WITH (FORCE)");
            let drop_res = self.client.batch_execute(&drop_sql).await;
            let unlock_res = self
                .client
                .query_one(
                    "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                    &[&db_str],
                )
                .await;

            let unlocked = unlock_res.is_ok();
            let final_res = match (drop_res, unlock_res) {
                (Ok(()), Ok(_)) => Ok(()),
                (Err(err), _) | (Ok(()), Err(err)) => Err(error::TestPostgresError::Postgres(err)),
            };

            (final_res, unlocked)
        };

        let Ok((result, unlocked)) = timeout(crate::DEFAULT_CLEANUP_TIMEOUT, drop_fut).await else {
            // Reconnect releases the stuck server-side advisory lock and avoids reusing a
            // potentially desynced connection.
            self.owned_dbs.remove(db_name);
            return (
                Err(error::TestPostgresError::CleanupTimeout {
                    timeout: crate::DEFAULT_CLEANUP_TIMEOUT,
                    db_name: db_str.to_owned(),
                }),
                SessionHealth::Poisoned,
            );
        };

        self.owned_dbs.remove(db_name);
        if unlocked {
            (result, SessionHealth::Healthy)
        } else {
            // Reconnect releases any stuck server-side advisory lock and avoids reusing a broken
            // session.
            (result, SessionHealth::Poisoned)
        }
    }

    async fn reacquire_locks(
        &mut self,
        prev_owned: BTreeSet<IsolatedDbName>,
    ) -> BTreeSet<IsolatedDbName> {
        let client = &self.client;
        let (acquired, failed) = reacquire_locks_with(prev_owned, |db_name| async move {
            let db_str = db_name.as_str();
            client
                .query_one(
                    "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                    &[&db_str],
                )
                .await
                .map(|row| row.get::<_, bool>(0))
        })
        .await;
        self.owned_dbs.extend(acquired);

        failed
    }
}

/// Attempts to re-acquire advisory locks for `prev_owned`, returning `(acquired, failed)`.
async fn reacquire_locks_with<F, Fut, E>(
    prev_owned: BTreeSet<IsolatedDbName>,
    mut try_lock: F,
) -> (BTreeSet<IsolatedDbName>, BTreeSet<IsolatedDbName>)
where
    F: FnMut(IsolatedDbName) -> Fut,
    Fut: std::future::Future<Output = Result<bool, E>>,
{
    let mut reacquired = BTreeSet::new();
    let mut failed = BTreeSet::new();
    if prev_owned.is_empty() {
        return (reacquired, failed);
    }

    let deadline = tokio::time::Instant::now() + LOCK_REACQUIRE_TIMEOUT;

    for db_name in prev_owned {
        let mut acquired = false;

        loop {
            match try_lock(db_name.clone()).await {
                Ok(true) => {
                    reacquired.insert(db_name.clone());
                    acquired = true;
                    break;
                }
                Ok(false) => {
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    tokio::time::sleep(LOCK_REACQUIRE_RETRY_INTERVAL).await;
                }
                Err(_) => break,
            }
        }

        if !acquired {
            tracing::warn!(
                %db_name,
                "failed to re-acquire advisory lock after lease reconnect"
            );
            failed.insert(db_name);
        }
    }

    (reacquired, failed)
}

impl Drop for LeaseSession {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

/// Active channels and join handle for the dedicated advisory-lock lease worker thread.
struct LeaseWorker {
    tx: mpsc::Sender<LeaseCommand>,
    drop_tx: mpsc::UnboundedSender<LeaseCommand>,
    done_rx: StdMutex<Option<std_mpsc::Receiver<()>>>,
    thread: thread::JoinHandle<()>,
}

/// Shared handle to the per-binary advisory-lock lease worker thread.
pub(super) struct LeaseManager {
    worker: Option<LeaseWorker>,
}

impl LeaseManager {
    /// Connects a dedicated lease session on a background `current_thread` Tokio runtime.
    pub(super) fn start(
        endpoint: &config::UpstreamEndpoint,
    ) -> Result<Self, error::TestPostgresError> {
        let endpoint = endpoint.clone();
        let (tx, rx) = mpsc::channel(LEASE_CHANNEL_CAPACITY);
        let (drop_tx, drop_rx) = mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let (done_tx, done_rx) = std_mpsc::sync_channel(1);

        let thread = thread::Builder::new()
            .name("pgsim-test-lease".to_owned())
            .spawn(move || {
                Self::run_worker(endpoint, rx, drop_rx, ready_tx);
                let _ = done_tx.send(());
            })?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                worker: Some(LeaseWorker {
                    tx,
                    drop_tx,
                    done_rx: StdMutex::new(Some(done_rx)),
                    thread,
                }),
            }),
            Ok(Err(err)) => {
                let _ = thread.join();
                Err(err)
            }
            Err(_) => {
                let _ = thread.join();
                Err(error::TestPostgresError::LeaseClosed)
            }
        }
    }

    /// Drops any `pgsim_test_*` databases whose advisory lock can be acquired immediately.
    pub(super) async fn reap_orphan_databases(&self) -> Result<(), error::TestPostgresError> {
        let worker = self
            .worker
            .as_ref()
            .ok_or(error::TestPostgresError::LeaseClosed)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        worker
            .tx
            .send(LeaseCommand::ReapOrphans {
                reply: Reply::Async(reply_tx),
            })
            .await
            .map_err(|_| error::TestPostgresError::LeaseClosed)?;

        reply_rx
            .await
            .map_err(|_| error::TestPostgresError::LeaseClosed)?
    }

    /// Acquires the advisory lock for `db_name` and creates the isolated database.
    pub(super) async fn create_isolated_db(
        &self,
        db_name: &IsolatedDbName,
    ) -> Result<(), error::TestPostgresError> {
        let worker = self
            .worker
            .as_ref()
            .ok_or(error::TestPostgresError::LeaseClosed)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        worker
            .tx
            .send(LeaseCommand::CreateDb {
                db_name: db_name.clone(),
                reply: Reply::Async(reply_tx),
            })
            .await
            .map_err(|_| error::TestPostgresError::LeaseClosed)?;

        reply_rx
            .await
            .map_err(|_| error::TestPostgresError::LeaseClosed)?
    }

    /// Drops `db_name` with `WITH (FORCE)` and releases its advisory lock within
    /// [`crate::DEFAULT_CLEANUP_TIMEOUT`].
    pub(super) async fn drop_isolated_db(
        &self,
        db_name: &IsolatedDbName,
    ) -> Result<(), error::TestPostgresError> {
        let worker = self
            .worker
            .as_ref()
            .ok_or(error::TestPostgresError::LeaseClosed)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        worker
            .drop_tx
            .send(LeaseCommand::DropDb {
                db_name: db_name.clone(),
                reply: Reply::Async(reply_tx),
            })
            .map_err(|_| error::TestPostgresError::LeaseClosed)?;

        reply_rx
            .await
            .map_err(|_| error::TestPostgresError::LeaseClosed)?
    }

    /// Synchronous fallback used by [`Drop`] on [`crate::TestPostgres`].
    ///
    /// Safe to call from both synchronous contexts and inside a Tokio runtime.
    pub(super) fn drop_isolated_db_blocking(
        &self,
        db_name: &IsolatedDbName,
    ) -> Result<(), error::TestPostgresError> {
        let worker = self
            .worker
            .as_ref()
            .ok_or(error::TestPostgresError::LeaseClosed)?;
        let (reply_tx, reply_rx) = std_mpsc::sync_channel(1);
        worker
            .drop_tx
            .send(LeaseCommand::DropDb {
                db_name: db_name.clone(),
                reply: Reply::Sync(reply_tx),
            })
            .map_err(|_| error::TestPostgresError::LeaseClosed)?;

        match reply_rx.recv_timeout(crate::DEFAULT_CLEANUP_TIMEOUT) {
            Ok(res) => res,
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                Err(error::TestPostgresError::CleanupTimeout {
                    timeout: crate::DEFAULT_CLEANUP_TIMEOUT,
                    db_name: db_name.as_str().to_owned(),
                })
            }
            Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                Err(error::TestPostgresError::LeaseClosed)
            }
        }
    }

    fn run_worker(
        endpoint: config::UpstreamEndpoint,
        mut cmd_rx: mpsc::Receiver<LeaseCommand>,
        mut drop_rx: mpsc::UnboundedReceiver<LeaseCommand>,
        ready_tx: std_mpsc::SyncSender<Result<(), error::TestPostgresError>>,
    ) {
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(err) => {
                let _ = ready_tx.send(Err(error::TestPostgresError::Io(err)));
                return;
            }
        };

        rt.block_on(async move {
            let mut session = Some(match LeaseSession::connect(&endpoint).await {
                Ok(session) => {
                    let _ = ready_tx.send(Ok(()));
                    session
                }
                Err(err) => {
                    let _ = ready_tx.send(Err(err));
                    return;
                }
            });
            let mut lost_dbs: BTreeSet<IsolatedDbName> = BTreeSet::new();

            let mut cmd_open = true;
            let mut drop_open = true;

            while cmd_open || drop_open {
                let next_cmd = tokio::select! {
                    biased;
                    cmd = drop_rx.recv(), if drop_open => {
                        if cmd.is_none() {
                            drop_open = false;
                        }
                        cmd
                    }
                    cmd = cmd_rx.recv(), if cmd_open => {
                        if cmd.is_none() {
                            cmd_open = false;
                        }
                        cmd
                    }
                };

                let Some(cmd) = next_cmd else {
                    continue;
                };

                if session.is_none() {
                    if let LeaseCommand::DropDb { db_name, reply } = cmd {
                        session = Self::handle_disconnected_drop(
                            &endpoint,
                            db_name,
                            reply,
                            &mut lost_dbs,
                        )
                        .await;
                        continue;
                    }

                    match Self::reconnect_with_backoff(&endpoint, &mut lost_dbs).await {
                        Ok(fresh) => {
                            session = Some(fresh);
                        }
                        Err(err) => {
                            Self::reply_disconnected_error(cmd, err);
                            continue;
                        }
                    }
                }

                let Some(active) = session.as_mut() else {
                    continue;
                };
                let health = Self::handle_command(active, cmd).await;
                if health == SessionHealth::Poisoned {
                    // Drop the poisoned session first so its driver task aborts and closes the
                    // TCP socket, letting PostgreSQL release session-scoped advisory locks before
                    // the fresh session attempts to re-acquire them.
                    let prev_owned = session
                        .take()
                        .map_or_else(BTreeSet::new, |mut old| std::mem::take(&mut old.owned_dbs));
                    lost_dbs.extend(prev_owned);

                    if let Ok(fresh) = Self::reconnect_with_backoff(&endpoint, &mut lost_dbs).await
                    {
                        session = Some(fresh);
                    }
                }
            }
        });
    }

    async fn reconnect_with_backoff(
        endpoint: &config::UpstreamEndpoint,
        lost_dbs: &mut BTreeSet<IsolatedDbName>,
    ) -> Result<LeaseSession, error::TestPostgresError> {
        let mut backoff = LEASE_RECONNECT_INITIAL_BACKOFF;
        let mut last_err = None;

        for attempt in 0..LEASE_RECONNECT_MAX_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(backoff).await;
                backoff = backoff.saturating_mul(2).min(LEASE_RECONNECT_MAX_BACKOFF);
            }

            match timeout(
                crate::DEFAULT_CLEANUP_TIMEOUT,
                LeaseSession::connect(endpoint),
            )
            .await
            {
                Ok(Ok(mut fresh)) => {
                    let pending = std::mem::take(lost_dbs);
                    let unacquired = fresh.reacquire_locks(pending).await;
                    lost_dbs.extend(unacquired);
                    return Ok(fresh);
                }
                Ok(Err(err)) => {
                    tracing::warn!(attempt, %err, "failed to reconnect lease session");
                    last_err = Some(err);
                }
                Err(_) => {
                    tracing::warn!(
                        attempt,
                        timeout = ?crate::DEFAULT_CLEANUP_TIMEOUT,
                        "timed out reconnecting lease session"
                    );
                    last_err.get_or_insert(error::TestPostgresError::LeaseClosed);
                }
            }
        }

        if !lost_dbs.is_empty() {
            tracing::error!(
                count = lost_dbs.len(),
                "advisory-lock lease lost during PostgreSQL reconnect failure"
            );
        }

        Err(last_err.unwrap_or(error::TestPostgresError::LeaseClosed))
    }

    fn reply_disconnected_error(cmd: LeaseCommand, connect_err: error::TestPostgresError) {
        match cmd {
            LeaseCommand::ReapOrphans { reply } => reply.send(Err(connect_err)),
            LeaseCommand::CreateDb { reply, .. } => reply.send(Err(connect_err)),
            LeaseCommand::DropDb { reply, .. } => reply.send(Err(connect_err)),
        }
    }

    async fn handle_disconnected_drop(
        endpoint: &config::UpstreamEndpoint,
        db_name: IsolatedDbName,
        reply: Reply<Result<(), error::TestPostgresError>>,
        lost_dbs: &mut BTreeSet<IsolatedDbName>,
    ) -> Option<LeaseSession> {
        match timeout(
            crate::DEFAULT_CLEANUP_TIMEOUT,
            LeaseSession::connect(endpoint),
        )
        .await
        {
            Ok(Ok(mut one_shot)) => {
                let (res, health) = one_shot.drop_isolated_db(&db_name).await;
                if res.is_ok() {
                    lost_dbs.remove(&db_name);
                }
                reply.send(res);
                if health == SessionHealth::Healthy {
                    let pending = std::mem::take(lost_dbs);
                    let unacquired = one_shot.reacquire_locks(pending).await;
                    lost_dbs.extend(unacquired);
                    Some(one_shot)
                } else {
                    None
                }
            }
            Ok(Err(err)) => {
                reply.send(Err(err));
                None
            }
            Err(_) => {
                reply.send(Err(error::TestPostgresError::CleanupTimeout {
                    timeout: crate::DEFAULT_CLEANUP_TIMEOUT,
                    db_name: db_name.as_str().to_owned(),
                }));
                None
            }
        }
    }

    async fn handle_command(session: &mut LeaseSession, cmd: LeaseCommand) -> SessionHealth {
        match cmd {
            LeaseCommand::ReapOrphans { reply } => {
                let (res, health) = session.reap_orphan_databases().await;
                reply.send(res);
                health
            }
            LeaseCommand::CreateDb { db_name, reply } => {
                if reply.is_closed() {
                    return SessionHealth::Healthy;
                }

                let (res, health) = session
                    .create_isolated_db(&db_name, || reply.is_closed())
                    .await;
                reply.send(res);
                health
            }
            LeaseCommand::DropDb { db_name, reply } => {
                let (res, health) = session.drop_isolated_db(&db_name).await;
                reply.send(res);
                health
            }
        }
    }
}

impl Drop for LeaseManager {
    fn drop(&mut self) {
        let Some(worker) = self.worker.take() else {
            return;
        };

        drop(worker.tx);
        drop(worker.drop_tx);

        let done_rx = worker
            .done_rx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let finished =
            done_rx.is_some_and(|rx| rx.recv_timeout(crate::DEFAULT_CLEANUP_TIMEOUT).is_ok());
        if finished {
            let _ = worker.thread.join();
        } else {
            tracing::warn!(
                timeout = ?crate::DEFAULT_CLEANUP_TIMEOUT,
                "timed out waiting for lease worker to stop; detaching so server teardown continues"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_isolated_db_names_strictly() {
        assert!(IsolatedDbName::new("pgsim_test_1234_0").is_ok());
        assert!(IsolatedDbName::new("pgsim_test_orphan_ABC").is_ok());
        assert!(IsolatedDbName::new("pgsim_test_").is_err());
        assert!(IsolatedDbName::new("pgsim_other_1").is_err());
        assert!(IsolatedDbName::new("pgsim_test_1; DROP TABLE x;--").is_err());
        assert!(IsolatedDbName::new("pgsim_test_1\"").is_err());
        let max_len_name = format!(
            "{}{}",
            crate::DATABASE_PREFIX,
            "a".repeat(63 - crate::DATABASE_PREFIX.len())
        );
        assert_eq!(max_len_name.len(), 63);
        assert!(IsolatedDbName::new(max_len_name.clone()).is_ok());
        let too_long_name = format!("{max_len_name}a");
        assert!(IsolatedDbName::new(too_long_name).is_err());
    }

    #[tokio::test]
    async fn disconnected_drop_preserves_lost_db_on_connect_failure() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_addr = listener.local_addr().unwrap();
        drop(listener);

        let endpoint =
            config::UpstreamEndpoint::parse(&format!("postgres://postgres@{closed_addr}/postgres"))
                .unwrap();
        let db_name = IsolatedDbName::new("pgsim_test_1234_9").unwrap();
        let mut lost_dbs = BTreeSet::new();
        lost_dbs.insert(db_name.clone());

        let (tx, rx) = oneshot::channel();
        let promoted = LeaseManager::handle_disconnected_drop(
            &endpoint,
            db_name.clone(),
            Reply::Async(tx),
            &mut lost_dbs,
        )
        .await;

        assert!(promoted.is_none());
        assert!(
            lost_dbs.contains(&db_name),
            "db_name must remain in lost_dbs when drop fails"
        );
        let err = rx.await.unwrap().unwrap_err();
        assert!(
            !matches!(err, error::TestPostgresError::LeaseClosed),
            "expected connect error instead of LeaseClosed, got {err:?}"
        );
    }

    #[tokio::test]
    async fn reacquire_locks_returns_unacquired_dbs_for_retry() {
        let ok_db = IsolatedDbName::new("pgsim_test_1_ok").unwrap();
        let err_db = IsolatedDbName::new("pgsim_test_2_err").unwrap();
        let mut prev_owned = BTreeSet::new();
        prev_owned.insert(ok_db.clone());
        prev_owned.insert(err_db.clone());

        let (acquired, failed) = reacquire_locks_with(prev_owned, |db| {
            let ok_db = ok_db.clone();
            async move {
                if db == ok_db {
                    Ok(true)
                } else {
                    Err("transient lock query failure")
                }
            }
        })
        .await;

        assert!(acquired.contains(&ok_db));
        assert!(!acquired.contains(&err_db));
        assert!(!failed.contains(&ok_db));
        assert!(failed.contains(&err_db));
    }
}
