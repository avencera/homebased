//! SQLite source of truth: task state, sequenced events, and callback results

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Connection, TransactionBehavior};

use crate::clock::Clock;
use crate::domain::{
    ContainerExitEvidence, ExitReason, ProcessGroupExitEvidence, TaskExitEvidence,
};
use crate::error::AppError;

mod admission;
mod cancellation;
mod chain;
mod changes;
mod container;
mod dependency;
mod events;
mod identity;
mod lifecycle;
mod lineage;
mod memory;
mod message;
mod pool;
mod presentation;
pub mod queue;
mod retention;
mod scheduled_message;
mod schema;
mod service;
mod sleep;
mod task;
#[cfg(test)]
mod tests;
mod thread_watch;
mod usage;

pub use admission::LocalAdmission;
pub(crate) use changes::{CommitWatch, Look};
pub use container::TaskContainerRecord;
pub use dependency::{HeldCancel, PriorityChange, UnlaunchedTask};
pub(crate) use events::EventRetentionBatch;
pub use identity::{IdentityError, InsertedOriginRoute, OwedTarget};
pub use lifecycle::CancelResult;
pub use memory::{PeakChange, SampledRun};
pub use pool::{PoolInsert, StoredActivity};
pub use presentation::{TaskMemory, TaskOwners, TaskPresentation};
pub(crate) use retention::{
    HistoryGuards, HistoryPruneReport, RecordFact, RetentionFacts, ServiceFact, ServiceState,
    Standing, Tombstone,
};
pub use scheduled_message::ClaimedScheduledMessages;
pub use task::{NewTask, new_queued_task};
pub use thread_watch::{WatchRecord, WatchUpdate, WorkerThread};

/// Open or create the database
pub struct Store {
    conn: Connection,
    tasks_dir: PathBuf,
    clock: Clock,
}

/// Wait for another connection's write lock. It matches the daemon's actor call
/// timeout, since the daemon's callers stop waiting then anyway
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Page cache of the daemon's long-lived store connection, in KiB
///
/// The daemon's loops reread hot tables frequently; 64 MiB keeps working pages
/// resident instead of hitting the OS page cache on every pass
const DAEMON_CACHE_KIB: i64 = 64 * 1024;

/// Page cache of short-lived worker, CLI, and maintenance connections, in KiB
///
/// Keeping short-lived connections small prevents many concurrent workers from
/// each holding up to 64 MiB of SQLite page cache
const WORKER_CACHE_KIB: i64 = 4 * 1024;

/// Connection lifetime and cache sizing role
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionRole {
    /// Long-lived daemon store actor connection
    Daemon,
    /// Short-lived worker, CLI, or periodic pass connection
    Worker,
}

impl ConnectionRole {
    const fn cache_kib(self) -> i64 {
        match self {
            Self::Daemon => DAEMON_CACHE_KIB,
            Self::Worker => WORKER_CACHE_KIB,
        }
    }
}

/// Whether opening an existing older database upgrades its schema
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MigrationPolicy {
    /// Refuse to upgrade an existing older database; only initialize a brand-new empty file
    NoUpgrade,
    /// Upgrade older databases to [`schema::SCHEMA_VERSION`] in an immediate transaction
    Migrate,
}

impl Store {
    /// Open the SQLite file at `path` with worker-sized cache without migrating
    /// an existing older schema
    pub fn open(path: &Path) -> Result<Self, AppError> {
        Self::open_with_options(
            path,
            BUSY_TIMEOUT,
            ConnectionRole::Worker,
            MigrationPolicy::NoUpgrade,
        )
    }

    /// Open the SQLite file at `path` with worker-sized cache, applying any
    /// pending schema migrations
    pub fn open_migrating(path: &Path) -> Result<Self, AppError> {
        Self::open_with_options(
            path,
            BUSY_TIMEOUT,
            ConnectionRole::Worker,
            MigrationPolicy::Migrate,
        )
    }

    /// Open the SQLite file at `path` for the long-lived daemon store actor
    /// with a larger page cache, applying any pending schema migrations
    pub fn open_daemon(path: &Path) -> Result<Self, AppError> {
        Self::open_with_options(
            path,
            BUSY_TIMEOUT,
            ConnectionRole::Daemon,
            MigrationPolicy::Migrate,
        )
    }

    /// Open with a chosen wait for another connection's write lock without
    /// migrating an existing older schema
    ///
    /// A process that no caller waits on can outlast a slow daemon commit
    /// instead of failing its work
    pub fn open_with_busy_timeout(path: &Path, busy_timeout: Duration) -> Result<Self, AppError> {
        Self::open_with_options(
            path,
            busy_timeout,
            ConnectionRole::Worker,
            MigrationPolicy::NoUpgrade,
        )
    }

    fn open_with_options(
        path: &Path,
        busy_timeout: Duration,
        role: ConnectionRole,
        migration: MigrationPolicy,
    ) -> Result<Self, AppError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(busy_timeout)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        // keep FULL durability for callback delivery; steady-state write volume is tiny
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.pragma_update(None, "cache_size", -role.cache_kib())?;

        // read user_version first so already-migrated or incompatible opens take no write lock
        let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version > schema::SCHEMA_VERSION {
            return Err(AppError::SchemaTooNew {
                found: version,
                supported: schema::SCHEMA_VERSION,
            });
        }
        if version != schema::SCHEMA_VERSION {
            match migration {
                MigrationPolicy::Migrate => {
                    if version == 0 {
                        // must precede the first page write so new databases start in incremental mode
                        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
                    }
                    ensure_wal_mode(&conn)?;
                    let transaction =
                        conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    schema::migrate(&transaction)?;
                    transaction.commit()?;
                }
                MigrationPolicy::NoUpgrade => {
                    // never migrate an existing older database from a CLI or worker, so a newer
                    // binary cannot upgrade a live older daemon's schema out from under it
                    if version != 0 {
                        return Err(schema_too_old(version));
                    }
                    if has_schema_objects(&conn)? {
                        // re-read user_version in case the daemon initialized the file between
                        // the initial version read and the schema-object check
                        let current: i64 =
                            conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
                        if current > schema::SCHEMA_VERSION {
                            return Err(AppError::SchemaTooNew {
                                found: current,
                                supported: schema::SCHEMA_VERSION,
                            });
                        }
                        if current != schema::SCHEMA_VERSION {
                            return Err(schema_too_old(current));
                        }
                        ensure_wal_mode(&conn)?;
                    } else {
                        // brand-new empty file; must precede the first page write
                        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
                        ensure_wal_mode(&conn)?;
                        let transaction =
                            conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                        // re-check under the write lock in case another process populated the file
                        let locked_version: i64 =
                            transaction
                                .pragma_query_value(None, "user_version", |row| row.get(0))?;
                        if locked_version > schema::SCHEMA_VERSION {
                            return Err(AppError::SchemaTooNew {
                                found: locked_version,
                                supported: schema::SCHEMA_VERSION,
                            });
                        }
                        if locked_version == 0 {
                            if has_schema_objects(&transaction)? {
                                return Err(schema_too_old(locked_version));
                            }
                            schema::migrate(&transaction)?;
                            transaction.commit()?;
                        } else if locked_version == schema::SCHEMA_VERSION {
                            transaction.commit()?;
                        } else {
                            return Err(schema_too_old(locked_version));
                        }
                    }
                }
            }
        } else {
            ensure_wal_mode(&conn)?;
        }
        let tasks_dir = path.parent().unwrap_or(Path::new(".")).join("tasks");
        Ok(Self {
            conn,
            tasks_dir,
            clock: Clock::System,
        })
    }

    /// Read the time from `clock` instead of the host's clock
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// The current time of this store's clock
    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    /// Run `body` inside `BEGIN IMMEDIATE`, rolling back on error
    fn immediate<T>(&self, body: impl FnOnce() -> Result<T, AppError>) -> Result<T, AppError> {
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        match body() {
            Ok(value) => {
                self.conn.execute_batch("COMMIT")?;
                Ok(value)
            }
            Err(err) => {
                if let Err(rollback) = self.conn.execute_batch("ROLLBACK") {
                    tracing::warn!("rollback after {err}: {rollback}");
                }
                Err(err)
            }
        }
    }
}

fn ensure_wal_mode(conn: &Connection) -> Result<(), AppError> {
    let journal_mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        conn.pragma_update(None, "journal_mode", "WAL")?;
    }
    Ok(())
}

fn has_schema_objects(conn: &Connection) -> Result<bool, AppError> {
    Ok(
        conn.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_schema)", [], |row| {
            row.get(0)
        })?,
    )
}

fn schema_too_old(found: i64) -> AppError {
    AppError::Internal {
        message: format!(
            "database schema version {found} is older than this build requires ({}); \
             start or restart the homebased daemon to upgrade the database",
            schema::SCHEMA_VERSION
        ),
    }
}

fn fmt_time(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn parse_time(value: &str) -> Result<DateTime<Utc>, AppError> {
    DateTime::parse_from_rfc3339(value)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| AppError::Internal {
            message: format!("bad timestamp {value}: {err}"),
        })
}

/// JSON view of `exit.json`
// allow unknown fields so workers that outlive a daemon update remain forward-compatible
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExitJson {
    /// Exit reason
    pub reason: ExitReason,
    /// Evidence for the task-run worker's child process group
    pub process_group_exit_evidence: ProcessGroupExitEvidence,
    /// Evidence for a container task's container
    pub container_exit_evidence: ContainerExitEvidence,
}

impl ExitJson {
    /// Evidence recorded with this exit
    #[must_use]
    pub fn evidence(&self) -> TaskExitEvidence {
        TaskExitEvidence {
            process_group: self.process_group_exit_evidence,
            container: self.container_exit_evidence.clone(),
        }
    }
}

/// Parse `exit.json` if present
pub fn read_exit_json(path: &Path) -> Result<Option<ExitJson>, AppError> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(Some(serde_json::from_str(&text)?)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// Write `exit.json` via synced temp file and atomic rename
pub fn write_exit_json(
    path: &Path,
    reason: &ExitReason,
    evidence: impl Into<TaskExitEvidence>,
) -> Result<(), AppError> {
    let evidence = evidence.into();
    let tmp = path.with_extension("json.tmp");
    let body = serde_json::to_vec_pretty(&ExitJson {
        reason: reason.clone(),
        process_group_exit_evidence: evidence.process_group,
        container_exit_evidence: evidence.container,
    })?;
    let write_result = (|| -> std::io::Result<()> {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(&body)?;
        file.sync_all()
    })();
    if let Err(err) = write_result {
        let _ = std::fs::remove_file(&tmp);
        return Err(err.into());
    }
    std::fs::rename(&tmp, path)?;
    // flush the parent directory entry best-effort so the rename survives power loss
    if let Some(parent) = path.parent()
        && let Ok(dir) = std::fs::File::open(parent)
    {
        let _ = dir.sync_all();
    }
    Ok(())
}
