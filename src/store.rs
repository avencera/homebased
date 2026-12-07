//! SQLite source of truth: task state, sequenced events, and callback results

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
pub use identity::{IdentityError, OwedTarget};
pub use lifecycle::CancelResult;
pub use memory::PeakChange;
pub use pool::{PoolInsert, StoredActivity};
pub use presentation::{TaskMemory, TaskOwners, TaskPresentation};
pub(crate) use retention::{
    HistoryGuards, HistoryPruneReport, RecordFact, RetentionFacts, ServiceFact, ServiceState,
    Standing, Tombstone,
};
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

impl Store {
    /// Open the SQLite file at `path` with worker-sized cache, applying the
    /// initial schema when empty
    pub fn open(path: &Path) -> Result<Self, AppError> {
        Self::open_with_role(path, BUSY_TIMEOUT, ConnectionRole::Worker)
    }

    /// Open the SQLite file at `path` for the long-lived daemon store actor
    /// with a larger page cache
    pub fn open_daemon(path: &Path) -> Result<Self, AppError> {
        Self::open_with_role(path, BUSY_TIMEOUT, ConnectionRole::Daemon)
    }

    /// Open with a chosen wait for another connection's write lock
    ///
    /// A process that no caller waits on can outlast a slow daemon commit
    /// instead of failing its work
    pub fn open_with_busy_timeout(path: &Path, busy_timeout: Duration) -> Result<Self, AppError> {
        Self::open_with_role(path, busy_timeout, ConnectionRole::Worker)
    }

    fn open_with_role(
        path: &Path,
        busy_timeout: Duration,
        role: ConnectionRole,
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

        // read user_version first so already-migrated opens take no write lock
        let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version > schema::SCHEMA_VERSION {
            return Err(AppError::SchemaTooNew {
                found: version,
                supported: schema::SCHEMA_VERSION,
            });
        }
        if version == 0 {
            // must precede the first page write so new databases start in incremental mode
            conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
        }
        let journal_mode: String =
            conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        if !journal_mode.eq_ignore_ascii_case("wal") {
            conn.pragma_update(None, "journal_mode", "WAL")?;
        }
        if version != schema::SCHEMA_VERSION {
            let transaction = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            schema::migrate(&transaction)?;
            transaction.commit()?;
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
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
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

/// Write `exit.json` via temp + rename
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
    std::fs::write(&tmp, body)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}
