//! A long-lived read-only view of this machine's T3 state
//!
//! The daemon reads `statev2.sqlite` on every scan, delivery, and thread
//! lookup. Opening it and querying every table on each read cost hundreds of
//! megabytes a second against a database T3 commits to many times a second,
//! so the daemon keeps one [`T3State`] per state file: one read-only
//! connection and one [`T3Snapshot`], refreshed only when `PRAGMA
//! data_version` says another connection committed since.
//!
//! A refresh reads the threads whose `updated_at` moved, since T3 moves it on
//! every write to a thread's own row, its provider threads, and the tasks it
//! delegated, then the rows that change without moving it: the runs that
//! hold a thread, tasks still running or due to report, and their runs. A
//! full read every [`FULL_REBUILD`], or on every change for a T3 whose
//! threads have no `updated_at`, drops what a hard delete removed.
//!
//! A process that installs no [`T3State`], such as a CLI command, reads the
//! file once per call, through the same loaders

use std::collections::{HashMap, HashSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat};
use rusqlite::{CachedStatement, Connection, OptionalExtension, Row};
use tracing::debug;

use super::snapshot::{
    LegacyRecord, ProjectRecord, ProviderRecord, SubagentRecord, T3Snapshot, Tables, ThreadDisplay,
    ThreadRecord,
};
use super::{state_connection, state_path, v2};

/// How long a [`Freshness::Recent`] read trusts a snapshot without asking
/// SQLite, so every scan of one daemon tick shares one read
const MIN_REFRESH: Duration = Duration::from_secs(5);
/// How often a refresh reads every row again rather than what moved
const FULL_REBUILD: Duration = Duration::from_secs(10 * 60);
/// How far back of the newest `updated_at` seen a refresh reads threads
/// again, for a write in the same millisecond as the last one read
const OVERLAP: chrono::Duration = chrono::Duration::seconds(5);

/// How fresh a read of T3's state must be
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Freshness {
    /// A snapshot up to [`MIN_REFRESH`] old will do, as for a periodic scan
    Recent,
    /// What T3 last committed, as for a lookup that found nothing or a
    /// request someone just made
    Latest,
}

/// What this machine's T3 state says at one reading
#[derive(Debug, Clone)]
pub(crate) enum T3View {
    /// No state file, so T3 is not installed here
    Absent,
    /// The file exists but cannot be read now, which never means no threads
    Unreadable(String),
    Ready(Arc<T3Snapshot>),
}

impl T3View {
    /// The snapshot, empty for a machine without T3
    ///
    /// # Errors
    ///
    /// When the state exists but cannot be read
    pub(crate) fn snapshot(self) -> Result<Arc<T3Snapshot>, String> {
        match self {
            Self::Absent => Ok(T3Snapshot::empty()),
            Self::Unreadable(detail) => Err(detail),
            Self::Ready(snapshot) => Ok(snapshot),
        }
    }
}

/// Read the T3 state under `userdata`: from the [`T3State`] this process
/// installed for it, else from the file once
pub(crate) fn view(userdata: &Path, freshness: Freshness) -> T3View {
    let path = state_path(userdata);
    match T3State::shared(&path) {
        Some(state) => state.view(freshness),
        None => read_once(&path),
    }
}

/// The state file cannot be opened
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StateUnreadable;

impl From<StateUnreadable> for String {
    fn from(_: StateUnreadable) -> Self {
        "statev2.sqlite cannot be read".into()
    }
}

impl From<StateUnreadable> for super::MessageReadError {
    fn from(unreadable: StateUnreadable) -> Self {
        Self::Unreadable(unreadable.into())
    }
}

/// Run point reads `read` on a connection to the state file `path`: the
/// installed [`T3State`]'s, else one opened for the call
///
/// # Errors
///
/// When the file cannot be opened, or what `read` returns
pub(super) fn with_db<T, E: From<StateUnreadable>>(
    path: &Path,
    read: impl FnOnce(&Connection) -> Result<T, E>,
) -> Result<T, E> {
    if let Some(state) = T3State::shared(path) {
        return state.with_connection(read);
    }
    let db = state_connection(path).map_err(|_| StateUnreadable)?;
    read(&db)
}

/// One state file's read-only connection and snapshot, shared by every read
/// of it in this process while the daemon holds it
pub(crate) struct T3State {
    path: PathBuf,
    min_refresh: Duration,
    full_rebuild: Duration,
    inner: Mutex<Inner>,
    /// Statements the loaders ran, so a test can tell an idle refresh ran none
    statements: AtomicU64,
}

/// [`T3State`]s by state path; a weak entry outlives the daemon's state only
/// until the next install
fn registry() -> MutexGuard<'static, HashMap<PathBuf, Weak<T3State>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Weak<T3State>>>> = OnceLock::new();
    REGISTRY
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl T3State {
    /// Share one state for the T3 install at `userdata` with every read of it
    /// in this process, for as long as the result lives
    pub(crate) fn install(userdata: &Path) -> Arc<Self> {
        // integration tests change T3's state between scans a second apart
        let min_refresh =
            if std::env::var_os(crate::daemon::idle_compaction::SCAN_SECS_ENV).is_some() {
                Duration::ZERO
            } else {
                MIN_REFRESH
            };
        Self::install_with(userdata, min_refresh, FULL_REBUILD)
    }

    fn install_with(userdata: &Path, min_refresh: Duration, full_rebuild: Duration) -> Arc<Self> {
        let path = state_path(userdata);
        let mut registry = registry();
        if let Some(state) = registry.get(&path).and_then(Weak::upgrade) {
            return state;
        }
        registry.retain(|_, state| state.strong_count() > 0);
        let state = Arc::new(Self {
            path: path.clone(),
            min_refresh,
            full_rebuild,
            inner: Mutex::new(Inner::Closed),
            statements: AtomicU64::new(0),
        });
        registry.insert(path, Arc::downgrade(&state));
        state
    }

    /// The state installed for the T3 install at `userdata`, if any
    pub(crate) fn installed(userdata: &Path) -> Option<Arc<Self>> {
        Self::shared(&state_path(userdata))
    }

    /// The installed state of the file `path`, if any
    fn shared(path: &Path) -> Option<Arc<Self>> {
        registry().get(path).and_then(Weak::upgrade)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The snapshot as fresh as `freshness` asks
    pub(crate) fn view(&self, freshness: Freshness) -> T3View {
        let mut inner = self.lock();
        if freshness == Freshness::Recent
            && let Inner::Open(open) = &*inner
            && let Some(built) = &open.built
            && built.checked_at.elapsed() < self.min_refresh
        {
            return T3View::Ready(Arc::clone(&built.snapshot));
        }
        let open = match self.open(&mut inner) {
            Ok(Some(open)) => open,
            Ok(None) => return T3View::Absent,
            Err(detail) => return T3View::Unreadable(detail),
        };
        if let Err(detail) = &open.reader.required {
            let detail = detail.clone();
            // T3 may yet create what it lacks in the same file, so the next
            // read checks again
            *inner = Inner::Closed;
            return T3View::Unreadable(detail);
        }
        match self.refresh(open) {
            Ok(snapshot) => T3View::Ready(snapshot),
            Err(error) => {
                let detail = describe(&error);
                debug!(%error, "T3 state refresh failed");
                // a reopen reads everything again, whatever went wrong
                *inner = Inner::Closed;
                T3View::Unreadable(detail)
            }
        }
    }

    /// Run `read` on this state's connection
    fn with_connection<T, E: From<StateUnreadable>>(
        &self,
        read: impl FnOnce(&Connection) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut inner = self.lock();
        match self.open(&mut inner) {
            Ok(Some(open)) => read(&open.reader.db),
            Ok(None) | Err(_) => Err(StateUnreadable.into()),
        }
    }

    /// The open connection to the file as it is now: `None` when there is no
    /// file, and a new connection when T3 replaced it
    fn open<'a>(&self, inner: &'a mut Inner) -> Result<Option<&'a mut Open>, String> {
        let Some(file) = file_id(&self.path)? else {
            *inner = Inner::Closed;
            return Ok(None);
        };
        if matches!(&*inner, Inner::Open(open) if open.reader.file != file) {
            *inner = Inner::Closed;
        }
        if matches!(inner, Inner::Closed) {
            let reader = Reader::open(&self.path, file)?;
            *inner = Inner::Open(Box::new(Open {
                reader,
                built: None,
            }));
        }
        match inner {
            Inner::Open(open) => Ok(Some(open)),
            Inner::Closed => unreachable!("opened above"),
        }
    }

    /// Bring the snapshot up to what T3 last committed
    fn refresh(&self, open: &mut Open) -> rusqlite::Result<Arc<T3Snapshot>> {
        let db = &open.reader.db;
        let version = data_version(db)?;
        // a T3 that went quiet after refreshes in place still gets its full read
        if let Some(built) = &mut open.built
            && built.data_version == version
            && !built.rebuild_due(self.full_rebuild)
        {
            built.checked_at = Instant::now();
            return Ok(Arc::clone(&built.snapshot));
        }

        let mut session = Session::new(db);
        // one read transaction, so every table is read at the same commit
        let transaction = db.unchecked_transaction()?;
        session.begin_read()?;
        let version = data_version(db)?;
        let full = |session: &mut Session<'_>| {
            load(session).map(|(tables, marks)| Built {
                snapshot: Arc::new(T3Snapshot::derive(&tables)),
                tables,
                marks,
                data_version: version,
                checked_at: Instant::now(),
                full_at: Instant::now(),
                patched: false,
            })
        };
        let result = match open.built.take() {
            // a T3 without thread times leaves nothing to compare
            Some(mut built) if built.full_at.elapsed() < self.full_rebuild => {
                match built.marks.threads.take() {
                    Some(mut stamps) => update(
                        &mut session,
                        &mut built.tables,
                        &mut stamps,
                        &mut built.marks,
                    )
                    .map(|changed| {
                        if changed {
                            built.snapshot = Arc::new(T3Snapshot::derive(&built.tables));
                        }
                        built.marks.threads = Some(stamps);
                        built.data_version = version;
                        built.checked_at = Instant::now();
                        built.patched = true;
                        built
                    }),
                    None => full(&mut session),
                }
            }
            _ => full(&mut session),
        };
        self.statements
            .fetch_add(session.statements, Ordering::Relaxed);
        transaction.commit()?;
        let built = result?;
        let snapshot = Arc::clone(&built.snapshot);
        open.built = Some(built);
        Ok(snapshot)
    }

    #[cfg(test)]
    fn statements(&self) -> u64 {
        self.statements.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn tables(&self) -> Option<Tables> {
        match &*self.lock() {
            Inner::Open(open) => open.built.as_ref().map(|built| built.tables.clone()),
            Inner::Closed => None,
        }
    }
}

/// The state file `path` as one inode: `None` when it does not exist
fn file_id(path: &Path) -> Result<Option<FileId>, String> {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(Some(FileId {
            device: metadata.dev(),
            inode: metadata.ino(),
        })),
        Ok(_) => Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("statev2.sqlite cannot be read: {error}")),
    }
}

/// Read the whole state file `path` once, for a process with no [`T3State`]
fn read_once(path: &Path) -> T3View {
    if !path.is_file() {
        return T3View::Absent;
    }
    let read = || -> Result<Arc<T3Snapshot>, String> {
        let db = state_connection(path).map_err(|_| "statev2.sqlite cannot be read".to_string())?;
        required(&db)?;
        let transaction = db.unchecked_transaction().map_err(|e| describe(&e))?;
        let mut session = Session::new(&db);
        let (tables, _) = load(&mut session).map_err(|e| describe(&e))?;
        transaction.commit().map_err(|e| describe(&e))?;
        Ok(Arc::new(T3Snapshot::derive(&tables)))
    };
    match read() {
        Ok(snapshot) => T3View::Ready(snapshot),
        Err(detail) => T3View::Unreadable(detail),
    }
}

/// What a failed read says, without a locked state passing for a broken one
fn describe(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(failure, _)
            if matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ) =>
        {
            "statev2.sqlite is locked".into()
        }
        error => format!("T3 state query failed: {error}"),
    }
}

/// Check that `db` has the tables homebased reads, as [`v2::check_schema`] does
fn required(db: &Connection) -> Result<(), String> {
    v2::check_connection(db)
}

/// Which file a connection reads, so a file T3 replaced is opened again
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId {
    device: u64,
    inode: u64,
}

enum Inner {
    Closed,
    Open(Box<Open>),
}

struct Open {
    reader: Reader,
    built: Option<Built>,
}

/// The connection and what it found on opening
struct Reader {
    db: Connection,
    file: FileId,
    /// Whether the schema has the tables homebased reads; a point read needs
    /// only its own
    required: Result<(), String>,
}

impl Reader {
    fn open(path: &Path, file: FileId) -> Result<Self, String> {
        let db = state_connection(path).map_err(|_| "statev2.sqlite cannot be read".to_string())?;
        // a reader only, and one whose cache and map outlast single queries
        for pragma in [
            "PRAGMA query_only = 1",
            "PRAGMA cache_size = -32768",
            "PRAGMA mmap_size = 268435456",
        ] {
            db.query_row(pragma, [], |_| Ok(()))
                .optional()
                .map_err(|error| describe(&error))?;
        }
        db.set_prepared_statement_cache_capacity(64);
        let required = required(&db);
        Ok(Self { db, file, required })
    }
}

/// One snapshot with the tables it derives from
struct Built {
    tables: Tables,
    snapshot: Arc<T3Snapshot>,
    marks: Marks,
    data_version: i64,
    checked_at: Instant,
    full_at: Instant,
    /// Whether a refresh in place ran since the full read at `full_at`, which
    /// can leave rows that only a full read drops
    patched: bool,
}

impl Built {
    /// Whether a full read is due to drop what refreshes in place left
    fn rebuild_due(&self, full_rebuild: Duration) -> bool {
        self.patched && self.full_at.elapsed() >= full_rebuild
    }
}

/// What a refresh compares to find the rows that moved
#[derive(Debug, Default)]
struct Marks {
    /// Thread id and `updated_at` by rowid; `None` for a T3 without
    /// `updated_at`, which only full reads can follow
    threads: Option<HashMap<i64, (String, String)>>,
    /// Newest thread `updated_at` read
    newest: Option<String>,
    /// Highest provider thread rowid read, so new rows of a thread that did
    /// not move are found
    provider_rowid: i64,
    /// Row count and highest rowid of the copied session table, when it exists
    legacy: Option<(i64, i64)>,
}

fn data_version(db: &Connection) -> rusqlite::Result<i64> {
    db.query_row("PRAGMA data_version", [], |row| row.get(0))
}

/// The loaders' statements on one connection, counted
struct Session<'a> {
    db: &'a Connection,
    statements: u64,
}

impl<'a> Session<'a> {
    fn new(db: &'a Connection) -> Self {
        Self { db, statements: 0 }
    }

    fn prepare(&mut self, sql: &str) -> rusqlite::Result<CachedStatement<'a>> {
        self.statements += 1;
        self.db.prepare_cached(sql)
    }

    /// Start the read transaction, which a deferred `BEGIN` leaves to the
    /// first read
    fn begin_read(&mut self) -> rusqlite::Result<()> {
        self.prepare("SELECT 1 FROM sqlite_master LIMIT 1")?
            .query_row([], |_| Ok(()))
            .optional()
            .map(drop)
    }

    fn rows<T>(
        &mut self,
        sql: &str,
        params: impl rusqlite::Params,
        map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Vec<T>> {
        let mut statement = self.prepare(sql)?;
        statement.query_map(params, map)?.collect()
    }

    fn exists(&mut self, sql: &str, params: impl rusqlite::Params) -> rusqlite::Result<bool> {
        let mut statement = self.prepare(sql)?;
        statement.exists(params)
    }
}

// threads that moved since the last read; the covering index on
// `(project_id, updated_at)` serves it without reading a row
const THREAD_MARKS_SQL: &str = "SELECT rowid, updated_at FROM orchestration_v2_projection_threads";
// T3 unsettles a thread without moving its `updated_at`, so the settled state
// of every listed thread is compared too, through the expression index T3
// keeps for its sidebar
const SETTLED_SQL: &str = "
    SELECT thread_id,
           COALESCE(CASE WHEN json_valid(payload_json)
                        THEN json_extract(payload_json, '$.settledOverride') END = 'settled', 0)
    FROM orchestration_v2_projection_threads
    WHERE deleted_at IS NULL AND archived_at IS NULL";
const HAS_THREAD_UPDATED_SQL: &str = "
    SELECT 1 FROM pragma_table_info('orchestration_v2_projection_threads')
    WHERE name = 'updated_at'";
// the rules of `THREAD_ROWS_SQL`, `ACTIVE_THREADS_SQL`, and
// `THREAD_DETAILS_SELECT` in `v2`; display fields are read one by one, so a
// T3 change to one hides it on that thread only
macro_rules! thread_sql {
    ($updated:literal, $filter:literal) => {
        concat!(
            "SELECT t.rowid, t.thread_id, t.title, t.archived_at IS NOT NULL,
                    t.deleted_at IS NOT NULL, t.created_at, t.project_id,
                    t.active_provider_thread_id,
                    COALESCE(t.provider_instance_id, t.default_provider),
                    CASE WHEN json_valid(t.payload_json)
                        THEN COALESCE(json_extract(t.payload_json, '$.settledOverride')
                                      = 'settled', 0)
                        ELSE 0 END,
                    CASE WHEN json_valid(t.payload_json)
                          AND json_type(t.payload_json, '$.lineage.parentThreadId') = 'text'
                        THEN json_extract(t.payload_json, '$.lineage.parentThreadId') END,
                    CASE WHEN json_valid(t.payload_json)
                        THEN COALESCE(json_extract(t.payload_json,
                                                   '$.lineage.relationshipToParent')
                                      = 'subagent', 0)
                        ELSE 0 END,
                    json_valid(t.payload_json),
                    CASE WHEN json_valid(t.payload_json)
                        THEN json_extract(t.payload_json, '$.worktreePath') END,
                    CASE WHEN json_valid(t.payload_json)
                        THEN json_extract(t.payload_json, '$.branch') END,
                    CASE WHEN json_valid(t.payload_json)
                        THEN json_extract(t.payload_json, '$.modelSelection.model') END,
                    CASE WHEN json_valid(t.payload_json)
                        THEN (SELECT json_extract(o.value, '$.value')
                              FROM json_each(t.payload_json, '$.modelSelection.options') o
                              WHERE o.type = 'object'
                                AND json_extract(o.value, '$.id') = 'effort') END,
                    CASE WHEN json_valid(t.payload_json)
                        THEN json_extract(t.payload_json, '$.pullRequests[#-1].number') END,
                    CASE WHEN json_valid(t.payload_json)
                        THEN json_extract(t.payload_json, '$.pullRequests[#-1].url') END,
                    CASE WHEN json_valid(t.payload_json)
                        THEN json_extract(t.payload_json,
                                          '$.pullRequests[#-1].snapshot.state') END, ",
            $updated,
            " FROM orchestration_v2_projection_threads t",
            $filter
        )
    };
}
const THREADS_SQL: &str = thread_sql!("t.updated_at", "");
const THREADS_UNTIMED_SQL: &str = thread_sql!("NULL", "");
const THREAD_SQL: &str = thread_sql!("t.updated_at", " WHERE t.rowid = ?1");
macro_rules! provider_sql {
    ($filter:literal) => {
        concat!(
            "SELECT p.rowid, p.provider_thread_id, p.thread_id,
                    COALESCE(p.driver, p.provider), COALESCE(p.provider_instance_id, p.provider),
                    CASE WHEN json_valid(p.payload_json)
                          AND json_type(p.payload_json, '$.nativeThreadRef.nativeId') = 'text'
                        THEN json_extract(p.payload_json, '$.nativeThreadRef.nativeId') END,
                    p.updated_at,
                    CASE WHEN json_valid(p.payload_json)
                        THEN json_extract(p.payload_json, '$.contextUsage.usedTokens') END,
                    CASE WHEN json_valid(p.payload_json)
                        THEN json_extract(p.payload_json, '$.contextUsage.maxTokens') END
             FROM orchestration_v2_projection_provider_threads p",
            $filter
        )
    };
}
const PROVIDERS_SQL: &str = provider_sql!("");
const THREAD_PROVIDERS_SQL: &str = provider_sql!(" WHERE p.thread_id = ?1");
const NEW_PROVIDERS_SQL: &str = provider_sql!(" WHERE p.rowid > ?1");
const PROJECTS_SQL: &str = "SELECT project_id, title, workspace_root FROM projection_projects";
// the cursor paths are those of `ProviderThread::mapping`
const LEGACY_SQL: &str = "
    SELECT r.rowid, r.thread_id, r.provider_name, r.last_seen_at,
           CASE WHEN json_valid(r.resume_cursor_json)
                 AND json_type(r.resume_cursor_json, '$.resume') = 'text'
               THEN json_extract(r.resume_cursor_json, '$.resume') END,
           CASE WHEN json_valid(r.resume_cursor_json)
                 AND json_type(r.resume_cursor_json, '$.threadId') = 'text'
               THEN json_extract(r.resume_cursor_json, '$.threadId') END
    FROM provider_session_runtime r";
const LEGACY_MARK_SQL: &str =
    "SELECT count(*), COALESCE(max(rowid), 0) FROM provider_session_runtime";
// statuses of a run that has not finished, as T3's run recovery index lists
// them, so that index serves the read
const RUNNING_SQL: &str = "
    SELECT DISTINCT thread_id FROM orchestration_v2_projection_runs
    WHERE status IN ('queued', 'preparing', 'starting', 'running', 'waiting')";
// a task joined to its node, by the rules of `TASK_STATES_SQL` and
// `COMPLETION_WAKES_DUE_SQL` in `v2` but for the run's cohort, read apart.
// The cross join scans the subagents first: T3 runs no ANALYZE, so without it
// SQLite scans the far larger node table
macro_rules! subagent_sql {
    ($filter:literal) => {
        concat!(
            "SELECT s.subagent_id, s.thread_id, s.child_thread_id, s.run_id,
                    n.kind = 'subagent', n.status,
                    COALESCE(n.started_at, s.started_at, s.updated_at),
                    CASE WHEN s.origin = 'app_owned' AND n.status != 'idle'
                              AND json_valid(s.payload_json)
                        THEN COALESCE(json_extract(s.payload_json, '$.completionWake'), 'always')
                                 = 'always'
                             AND (json_extract(s.payload_json, '$.completionDelivery.state')
                                      IN ('pending', 'claimed')
                                  OR (json_extract(s.payload_json, '$.completionDelivery.state')
                                          IS NULL
                                      AND n.status NOT IN ('completed', 'failed', 'cancelled',
                                                           'interrupted', 'rolled_back')))
                        ELSE 0 END
             FROM orchestration_v2_projection_subagents s
             CROSS JOIN orchestration_v2_projection_nodes n ON n.node_id = s.subagent_id",
            $filter
        )
    };
}
const SUBAGENTS_SQL: &str = subagent_sql!("");
const THREAD_SUBAGENTS_SQL: &str = subagent_sql!(" WHERE s.thread_id = ?1");
const SUBAGENT_SQL: &str = subagent_sql!(" WHERE s.subagent_id = ?1");
// whether a run's delegated cohort still takes reports; a run with no cohort is open
const RUN_OPEN_SQL: &str = "
    SELECT CASE WHEN json_valid(payload_json)
               THEN COALESCE(json_extract(payload_json, '$.delegatedCompletion.disposition'),
                             'open') = 'open'
               ELSE 0 END
    FROM orchestration_v2_projection_runs WHERE run_id = ?1";
const LEGACY_TABLE_SQL: &str =
    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'provider_session_runtime'";

fn thread_from_row(row: &Row<'_>) -> rusqlite::Result<(ThreadRecord, Option<String>)> {
    // display fields hide one by one, as the thread list shows what it can
    let text = |index: usize| row.get::<_, Option<String>>(index).ok().flatten();
    let display = row.get::<_, bool>(12)?.then(|| ThreadDisplay {
        worktree: text(13),
        branch: text(14),
        model: text(15),
        effort: text(16),
        pr_number: row.get::<_, Option<i64>>(17).ok().flatten(),
        pr_url: text(18),
        pr_state: text(19),
    });
    Ok((
        ThreadRecord {
            rowid: row.get(0)?,
            id: row.get(1)?,
            title: row.get(2)?,
            archived: row.get(3)?,
            deleted: row.get(4)?,
            created_at: row.get(5)?,
            project: row.get(6)?,
            active_provider_thread: row.get(7)?,
            selected_instance: row.get(8)?,
            settled: row.get(9)?,
            parent: row.get(10)?,
            delegate: row.get(11)?,
            display,
        },
        row.get(20)?,
    ))
}

fn provider_from_row(row: &Row<'_>) -> rusqlite::Result<ProviderRecord> {
    Ok(ProviderRecord {
        rowid: row.get(0)?,
        id: row.get(1)?,
        thread: row.get(2)?,
        driver: row.get(3)?,
        instance: row.get(4)?,
        native: row.get(5)?,
        updated_at: row.get(6)?,
        used_tokens: row.get::<_, Option<i64>>(7).ok().flatten(),
        max_tokens: row.get::<_, Option<i64>>(8).ok().flatten(),
    })
}

fn legacy_from_row(row: &Row<'_>) -> rusqlite::Result<Option<LegacyRecord>> {
    let Some(thread) = row.get::<_, Option<String>>(1)? else {
        return Ok(None);
    };
    Ok(Some(LegacyRecord {
        rowid: row.get(0)?,
        thread,
        provider: row.get(2)?,
        last_seen_at: row.get(3)?,
        resume: row.get(4)?,
        thread_cursor: row.get(5)?,
    }))
}

fn subagent_from_row(row: &Row<'_>) -> rusqlite::Result<SubagentRecord> {
    Ok(SubagentRecord {
        id: row.get(0)?,
        parent: row.get(1)?,
        child: row.get(2)?,
        run: row.get(3)?,
        task: row.get(4)?,
        node_status: row.get(5)?,
        order_key: row.get(6)?,
        may_wake: row.get::<_, Option<bool>>(7)?.unwrap_or(false),
    })
}

/// Read every row homebased reads
fn load(session: &mut Session<'_>) -> rusqlite::Result<(Tables, Marks)> {
    let timed = session.exists(HAS_THREAD_UPDATED_SQL, [])?;
    let sql = if timed {
        THREADS_SQL
    } else {
        THREADS_UNTIMED_SQL
    };
    let rows = session.rows(sql, [], thread_from_row)?;
    let mut tables = Tables::default();
    let mut marks = Marks::default();
    let mut stamps = HashMap::with_capacity(rows.len());
    for (record, updated_at) in rows {
        if let Some(updated_at) = updated_at {
            if marks
                .newest
                .as_ref()
                .is_none_or(|newest| updated_at > *newest)
            {
                marks.newest = Some(updated_at.clone());
            }
            stamps.insert(record.rowid, (record.id.clone(), updated_at));
        }
        tables.threads.insert(record.id.clone(), record);
    }
    marks.threads = timed.then_some(stamps);

    for provider in session.rows(PROVIDERS_SQL, [], provider_from_row)? {
        marks.provider_rowid = marks.provider_rowid.max(provider.rowid);
        tables.providers.insert(provider.id.clone(), provider);
    }
    tables.projects = load_projects(session)?;
    if session.exists(LEGACY_TABLE_SQL, [])? {
        marks.legacy = Some(legacy_mark(session)?);
        tables.legacy = load_legacy(session)?;
    }
    tables.running = load_running(session)?;
    tables.subagents = load_subagents(session)?;
    tables.open_runs = load_open_runs(session, &tables)?;
    Ok((tables, marks))
}

fn load_projects(session: &mut Session<'_>) -> rusqlite::Result<HashMap<String, ProjectRecord>> {
    let rows = session.rows(PROJECTS_SQL, [], |row| {
        Ok((
            row.get::<_, String>(0)?,
            ProjectRecord {
                title: row.get(1)?,
                workspace_root: row.get(2)?,
            },
        ))
    })?;
    Ok(rows.into_iter().collect())
}

fn load_legacy(session: &mut Session<'_>) -> rusqlite::Result<Vec<LegacyRecord>> {
    Ok(session
        .rows(LEGACY_SQL, [], legacy_from_row)?
        .into_iter()
        .flatten()
        .collect())
}

fn legacy_mark(session: &mut Session<'_>) -> rusqlite::Result<(i64, i64)> {
    let mut statement = session.prepare(LEGACY_MARK_SQL)?;
    statement.query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
}

fn load_running(session: &mut Session<'_>) -> rusqlite::Result<HashSet<String>> {
    Ok(session
        .rows(RUNNING_SQL, [], |row| row.get(0))?
        .into_iter()
        .collect())
}

/// Every task, `None` when the state has no task tables homebased reads, so
/// an older T3 reads each child by its run and settled state alone
fn load_subagents(
    session: &mut Session<'_>,
) -> rusqlite::Result<Option<HashMap<String, SubagentRecord>>> {
    match session.prepare(SUBAGENTS_SQL) {
        Ok(_) => {}
        Err(rusqlite::Error::SqliteFailure(failure, detail))
            if matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ) =>
        {
            return Err(rusqlite::Error::SqliteFailure(failure, detail));
        }
        Err(error) => {
            debug!(%error, "T3 has no delegated task tables homebased reads");
            return Ok(None);
        }
    }
    let rows = session.rows(SUBAGENTS_SQL, [], subagent_from_row)?;
    Ok(Some(
        rows.into_iter()
            .map(|task| (task.id.clone(), task))
            .collect(),
    ))
}

/// Whether each run whose cohort decides a wake still takes reports
fn load_open_runs(
    session: &mut Session<'_>,
    tables: &Tables,
) -> rusqlite::Result<HashMap<String, bool>> {
    let mut open = HashMap::new();
    for run in tables.wake_runs() {
        let mut statement = session.prepare(RUN_OPEN_SQL)?;
        if let Some(takes) = statement
            .query_row([&run], |row| row.get::<_, Option<bool>>(0))
            .optional()?
        {
            open.insert(run, takes.unwrap_or(false));
        }
    }
    Ok(open)
}

/// Insert `value` at `key`, saying whether that changed the map
fn put<V: PartialEq>(map: &mut HashMap<String, V>, key: String, value: V) -> bool {
    match map.get(&key) {
        Some(current) if *current == value => false,
        _ => {
            map.insert(key, value);
            true
        }
    }
}

/// Bring `tables` up to the state's last commit by the rows that moved,
/// saying whether anything changed
fn update(
    session: &mut Session<'_>,
    tables: &mut Tables,
    stamps: &mut HashMap<i64, (String, String)>,
    marks: &mut Marks,
) -> rusqlite::Result<bool> {
    let mut changed = false;

    // threads whose `updated_at` moved, and those written in the last moments
    // of the previous read, which a write in the same millisecond can change
    // without moving it
    let floor = marks.newest.as_deref().and_then(overlap_floor);
    let rows = session.rows(THREAD_MARKS_SQL, [], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut seen = HashSet::with_capacity(rows.len());
    let mut moved = Vec::new();
    for (rowid, updated_at) in rows {
        let unchanged = stamps
            .get(&rowid)
            .is_some_and(|(_, stamp)| *stamp == updated_at);
        let recent = floor.as_ref().is_some_and(|floor| updated_at >= *floor);
        if !unchanged || recent {
            moved.push(rowid);
        }
        if marks
            .newest
            .as_ref()
            .is_none_or(|newest| updated_at > *newest)
        {
            marks.newest = Some(updated_at);
        }
        seen.insert(rowid);
    }
    for (id, settled) in session.rows(SETTLED_SQL, [], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
    })? {
        if let Some(thread) = tables.threads.get(&id)
            && thread.settled != settled
            && !moved.contains(&thread.rowid)
        {
            moved.push(thread.rowid);
        }
    }
    // a hard delete leaves no row to move
    let gone: Vec<i64> = stamps
        .keys()
        .filter(|rowid| !seen.contains(rowid))
        .copied()
        .collect();
    for rowid in gone {
        if let Some((id, _)) = stamps.remove(&rowid) {
            changed |= tables.threads.remove(&id).is_some();
        }
    }
    let mut touched = Vec::with_capacity(moved.len());
    for rowid in moved {
        let mut statement = session.prepare(THREAD_SQL)?;
        let Some((record, updated_at)) =
            statement.query_row([rowid], thread_from_row).optional()?
        else {
            continue;
        };
        // SQLite can give a deleted thread's rowid to a new one
        if let Some((previous, _)) = stamps.get(&rowid)
            && *previous != record.id
        {
            changed |= tables.threads.remove(previous).is_some();
        }
        stamps.insert(rowid, (record.id.clone(), updated_at.unwrap_or_default()));
        touched.push(record.id.clone());
        changed |= put(&mut tables.threads, record.id.clone(), record);
    }

    // rows past the previous read's last one, which the provider threads of a
    // moved thread below must not move past before the scan for them
    let since = marks.provider_rowid;
    // a thread moves with each write to its provider threads
    for thread in &touched {
        let fresh = session.rows(THREAD_PROVIDERS_SQL, [thread], provider_from_row)?;
        let keep: HashSet<&str> = fresh.iter().map(|row| row.id.as_str()).collect();
        let before = tables.providers.len();
        tables
            .providers
            .retain(|id, row| row.thread.as_deref() != Some(thread) || keep.contains(id.as_str()));
        changed |= tables.providers.len() != before;
        for row in fresh {
            marks.provider_rowid = marks.provider_rowid.max(row.rowid);
            changed |= put(&mut tables.providers, row.id.clone(), row);
        }
    }
    // and a provider thread with no thread moves nothing
    for row in session.rows(NEW_PROVIDERS_SQL, [since], provider_from_row)? {
        marks.provider_rowid = marks.provider_rowid.max(row.rowid);
        changed |= put(&mut tables.providers, row.id.clone(), row);
    }

    if let Some(subagents) = tables.subagents.as_mut() {
        // a parent moves with each write to the tasks it delegated
        for thread in &touched {
            let fresh = session.rows(THREAD_SUBAGENTS_SQL, [thread], subagent_from_row)?;
            let keep: HashSet<&str> = fresh.iter().map(|task| task.id.as_str()).collect();
            let before = subagents.len();
            subagents.retain(|id, task| task.parent != *thread || keep.contains(id.as_str()));
            changed |= subagents.len() != before;
            for task in fresh {
                changed |= put(subagents, task.id.clone(), task);
            }
        }
        // a node's status changes on its own, so every task that can still
        // change is read again
        let touched: HashSet<&str> = touched.iter().map(String::as_str).collect();
        let open: Vec<String> = subagents
            .values()
            .filter(|task| task.live() || task.may_wake)
            .filter(|task| !touched.contains(task.parent.as_str()))
            .map(|task| task.id.clone())
            .collect();
        for id in open {
            let mut statement = session.prepare(SUBAGENT_SQL)?;
            match statement.query_row([&id], subagent_from_row).optional()? {
                Some(task) => changed |= put(subagents, id, task),
                None => changed |= subagents.remove(&id).is_some(),
            }
        }
    }

    let running = load_running(session)?;
    if running != tables.running {
        tables.running = running;
        changed = true;
    }
    let projects = load_projects(session)?;
    if projects != tables.projects {
        tables.projects = projects;
        changed = true;
    }
    // the copied table is made once, at V2's first start
    if marks.legacy.is_some() || session.exists(LEGACY_TABLE_SQL, [])? {
        let mark = legacy_mark(session)?;
        if marks.legacy != Some(mark) {
            marks.legacy = Some(mark);
            let legacy = load_legacy(session)?;
            changed |= legacy != tables.legacy;
            tables.legacy = legacy;
        }
    }
    let open_runs = load_open_runs(session, tables)?;
    if open_runs != tables.open_runs {
        tables.open_runs = open_runs;
        changed = true;
    }
    Ok(changed)
}

/// The `updated_at` from which a refresh reads threads again, [`OVERLAP`]
/// before `newest`, in T3's own format so text order is time order
fn overlap_floor(newest: &str) -> Option<String> {
    let newest = DateTime::parse_from_rfc3339(newest).ok()?.to_utc();
    Some((newest - OVERLAP).to_rfc3339_opts(SecondsFormat::Millis, true))
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use rusqlite::Connection;
    use tempfile::TempDir;

    use super::{
        Freshness, LEGACY_SQL, NEW_PROVIDERS_SQL, RUNNING_SQL, SETTLED_SQL, SUBAGENT_SQL,
        SUBAGENTS_SQL, Session, T3State, T3View, THREAD_MARKS_SQL, THREAD_PROVIDERS_SQL,
        THREAD_SQL, THREAD_SUBAGENTS_SQL, load, view,
    };
    use crate::t3::held::{HELD_SQL, HELD_THREADS_SQL, LATEST_RUN_SQL, STOPPING_SQL};
    use crate::t3::hold::LEFTOVER_SQL;
    use crate::t3::snapshot::{T3Snapshot, Tables};
    use crate::t3::test_support::V2State;
    use crate::t3::v2::SETTLE_CHECK_SQL;
    use crate::t3::{ProviderThread, state_connection, state_path};

    const PARENT: &str = "11111111-1111-4111-8111-111111111111";
    const CHILD: &str = "22222222-2222-4222-8222-222222222222";
    const OTHER: &str = "33333333-3333-4333-8333-333333333333";
    const SESSION: &str = "44444444-4444-4444-8444-444444444444";
    const NEXT_SESSION: &str = "55555555-5555-4555-8555-555555555555";
    const CHILD_SESSION: &str = "66666666-6666-4666-8666-666666666666";

    fn userdata(home: &TempDir) -> std::path::PathBuf {
        let userdata = home.path().join(".t3/userdata");
        std::fs::create_dir_all(&userdata).unwrap();
        userdata
    }

    /// Every row a full read of `userdata`'s state finds now
    fn full_tables(userdata: &Path) -> Tables {
        let db = state_connection(&state_path(userdata)).unwrap();
        let transaction = db.unchecked_transaction().unwrap();
        let mut session = Session::new(&db);
        let tables = load(&mut session).unwrap().0;
        transaction.commit().unwrap();
        tables
    }

    fn ready(view: T3View) -> Arc<T3Snapshot> {
        match view {
            T3View::Ready(snapshot) => snapshot,
            other => panic!("expected a snapshot, got {other:?}"),
        }
    }

    /// Refresh `state` in place and check it against a full read
    fn assert_matches_full_read(state: &T3State, userdata: &Path) -> Arc<T3Snapshot> {
        let snapshot = ready(state.view(Freshness::Latest));
        let full = full_tables(userdata);
        assert_eq!(state.tables().unwrap(), full);
        assert_eq!(*snapshot, T3Snapshot::derive(&full));
        snapshot
    }

    #[test]
    fn a_refresh_in_place_reads_what_a_full_read_does() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let fixture = V2State::create(&state_path(&userdata))
            .project("homebased", "/code/homebased")
            .thread(PARENT, "Parent", false)
            .native("claudeAgent", SESSION, PARENT)
            .thread(CHILD, "Child", false)
            .native("codex", CHILD_SESSION, CHILD)
            .run(PARENT, 1, "running", "work")
            .task(
                PARENT,
                CHILD,
                "task-1",
                "running",
                "2026-10-02T20:00:00.000Z",
            )
            .task_run("task-1", &format!("run-{PARENT}-1"))
            .delivery("task-1", None, "always");
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));

        let first = assert_matches_full_read(&state, &userdata);
        assert!(first.wakes_due().contains(PARENT));
        assert!(first.thread(PARENT).unwrap().running);
        assert_eq!(
            first.find_thread(ProviderThread::Claude(SESSION.parse().unwrap())),
            Some(PARENT)
        );

        // a rename and an archive move the thread
        fixture.execute(
            "UPDATE orchestration_v2_projection_threads SET title = 'Renamed' WHERE thread_id = ?1",
            [PARENT],
        );
        fixture.execute(
            "UPDATE orchestration_v2_projection_threads
             SET archived_at = '2026-10-03T00:00:00.000Z' WHERE thread_id = ?1",
            [CHILD],
        );
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert_eq!(snapshot.thread(PARENT).unwrap().title, "Renamed");
        assert!(snapshot.thread(CHILD).unwrap().archived);

        // a provider switch adds a provider thread and moves the thread
        let fixture = fixture.native("codex", NEXT_SESSION, PARENT);
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert_eq!(
            snapshot.thread(PARENT).unwrap().session,
            Some(ProviderThread::Codex(NEXT_SESSION.parse().unwrap()))
        );

        // the task's node ends without moving any thread, and its run with it
        let fixture = fixture.task_status("task-1", "completed");
        fixture.execute(
            "UPDATE orchestration_v2_projection_runs SET status = 'completed' WHERE thread_id = ?1",
            [PARENT],
        );
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert!(!snapshot.wakes_due().contains(PARENT));
        assert!(snapshot.thread(CHILD).unwrap().task_finished);

        // a report T3 has yet to deliver, under a cohort that then closes
        let fixture = fixture.delivery("task-1", Some("pending"), "always");
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert!(snapshot.wakes_due().contains(PARENT));
        let fixture = fixture.cohort(&format!("run-{PARENT}-1"), "closed");
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert!(!snapshot.wakes_due().contains(PARENT));

        // a soft delete hides the thread, and a hard one drops its row
        fixture.execute(
            "UPDATE orchestration_v2_projection_threads
             SET deleted_at = '2026-10-04T00:00:00.000Z' WHERE thread_id = ?1",
            [CHILD],
        );
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert!(snapshot.thread(CHILD).is_none());
        assert!(
            snapshot.has_recorded_session(ProviderThread::Codex(CHILD_SESSION.parse().unwrap()))
        );
        fixture.execute(
            "DELETE FROM orchestration_v2_projection_threads WHERE thread_id = ?1",
            [CHILD],
        );
        assert_matches_full_read(&state, &userdata);

        // a thread imported from the previous orchestrator
        let fixture = fixture.thread(OTHER, "Imported", false).legacy(
            "codex",
            "threadId",
            CHILD_SESSION,
            OTHER,
        );
        let snapshot = assert_matches_full_read(&state, &userdata);
        // the deleted thread's provider row no longer counts, so the import does
        assert_eq!(
            snapshot.find_thread(ProviderThread::Codex(CHILD_SESSION.parse().unwrap())),
            Some(OTHER)
        );
        assert_eq!(snapshot.title_of(CHILD_SESSION), Some("Imported"));

        // a provider thread with no thread, added before one that moves a thread
        fixture.execute(
            "INSERT INTO orchestration_v2_projection_provider_threads
             (provider_thread_id, thread_id, provider, driver, updated_at, payload_json)
             VALUES ('provider-thread:orphan', NULL, 'antigravity', 'antigravity',
                     '2026-10-05T00:00:00Z',
                     json_object('nativeThreadRef',
                                 json_object('driver', 'antigravity', 'nativeId', ?1)))",
            [SESSION],
        );
        let fixture = fixture.native("codex", "77777777-7777-4777-8777-777777777777", OTHER);
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert!(
            snapshot.has_recorded_session(ProviderThread::Antigravity(SESSION.parse().unwrap()))
        );
        drop(fixture);
    }

    #[test]
    fn an_unsettle_that_keeps_the_thread_time_is_read() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let fixture = V2State::create(&state_path(&userdata))
            .thread(PARENT, "Parent", false)
            .thread(CHILD, "Child", false)
            .native("codex", SESSION, PARENT);
        fixture.execute(
            "UPDATE orchestration_v2_projection_threads
             SET payload_json = json_set(payload_json, '$.settledOverride', 'settled'),
                 updated_at = '2026-10-02T20:00:00.000Z'
             WHERE thread_id = ?1",
            [PARENT],
        );
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));
        let snapshot = ready(state.view(Freshness::Latest));
        assert!(snapshot.thread(PARENT).unwrap().settled);
        assert_eq!(snapshot.open_threads()[0].t3_thread, PARENT);
        assert!(snapshot.open_threads()[0].settled);

        // as T3's `thread.unsettle`, which writes the thread with its old time
        fixture.execute("DROP TRIGGER thread_touched", []);
        fixture.execute(
            "UPDATE orchestration_v2_projection_threads
             SET payload_json = json_set(payload_json, '$.settledOverride', 'active')
             WHERE thread_id = ?1",
            [PARENT],
        );
        let snapshot = assert_matches_full_read(&state, &userdata);
        assert!(!snapshot.thread(PARENT).unwrap().settled);
        assert!(!snapshot.open_threads()[0].settled);
    }

    #[test]
    fn a_malformed_thread_hides_only_its_own_fields() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let fixture = V2State::create(&state_path(&userdata))
            .thread(PARENT, "Parent", false)
            .native("claudeAgent", SESSION, PARENT)
            .thread(CHILD, "Child", false);
        fixture.execute(
            "UPDATE orchestration_v2_projection_threads
             SET payload_json = '{\"lineage\":{\"parentThreadId\":42}}',
                 deleted_at = '2026-10-04T00:00:00.000Z'
             WHERE thread_id = ?1",
            [CHILD],
        );
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));
        let snapshot = ready(state.view(Freshness::Latest));
        assert_eq!(
            snapshot.find_thread(ProviderThread::Claude(SESSION.parse().unwrap())),
            Some(PARENT)
        );
        assert_eq!(state.tables().unwrap().threads[CHILD].parent, None);
    }

    #[test]
    fn a_state_nobody_wrote_to_runs_no_statement() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let fixture = V2State::create(&state_path(&userdata))
            .thread(PARENT, "Parent", false)
            .native("claudeAgent", SESSION, PARENT);
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));

        let first = ready(state.view(Freshness::Latest));
        let read = state.statements();
        assert!(read > 0);
        let again = ready(state.view(Freshness::Latest));
        assert_eq!(state.statements(), read);
        assert!(Arc::ptr_eq(&first, &again));

        // a write that changes nothing homebased reads keeps the snapshot
        fixture.execute(
            "INSERT INTO orchestration_v2_projection_messages (message_id, thread_id, payload_json)
             VALUES ('unrelated', ?1, '{}')",
            [PARENT],
        );
        let after = ready(state.view(Freshness::Latest));
        assert!(state.statements() > read);
        assert!(Arc::ptr_eq(&first, &after));
    }

    #[test]
    fn a_recent_read_reuses_the_snapshot_until_it_ages() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let fixture = V2State::create(&state_path(&userdata)).thread(PARENT, "Parent", false);
        let state = T3State::install_with(&userdata, Duration::from_secs(3600), Duration::ZERO);
        let first = ready(state.view(Freshness::Recent));
        fixture.execute(
            "UPDATE orchestration_v2_projection_threads SET title = 'Renamed' WHERE thread_id = ?1",
            [PARENT],
        );
        assert!(Arc::ptr_eq(&first, &ready(state.view(Freshness::Recent))));
        let latest = ready(state.view(Freshness::Latest));
        assert_eq!(latest.thread(PARENT).unwrap().title, "Renamed");
    }

    #[test]
    fn a_quiet_state_patched_in_place_is_read_in_full_once_due() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let fixture = V2State::create(&state_path(&userdata)).thread(PARENT, "Parent", false);
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_millis(200));
        ready(state.view(Freshness::Latest));
        std::thread::sleep(Duration::from_millis(250));
        // nothing patched in place, so a quiet state past the deadline reads nothing
        let before = state.statements();
        ready(state.view(Freshness::Latest));
        assert_eq!(state.statements(), before);

        let fixture = fixture.thread(CHILD, "Child", false);
        // the commit past the deadline reads in full, which patches nothing
        ready(state.view(Freshness::Latest));
        let fixture = fixture.thread(OTHER, "Other", false);
        ready(state.view(Freshness::Latest));
        std::thread::sleep(Duration::from_millis(250));
        let before = state.statements();
        assert!(ready(state.view(Freshness::Latest)).thread(OTHER).is_some());
        assert!(state.statements() > before, "no full read once due");
        let before = state.statements();
        ready(state.view(Freshness::Latest));
        assert_eq!(state.statements(), before, "a full read was due again");
        drop(fixture);
    }

    #[test]
    fn a_full_rebuild_drops_rows_a_hard_delete_left_behind() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let fixture = V2State::create(&state_path(&userdata))
            .thread(PARENT, "Parent", false)
            .native("claudeAgent", SESSION, PARENT);
        let session = ProviderThread::Claude(SESSION.parse().unwrap());
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::ZERO);
        assert!(ready(state.view(Freshness::Latest)).has_recorded_session(session));
        // deleting a provider row moves no thread, so only a full read sees it
        fixture.execute(
            "DELETE FROM orchestration_v2_projection_provider_threads",
            [],
        );
        assert!(!ready(state.view(Freshness::Latest)).has_recorded_session(session));
    }

    #[test]
    fn a_replaced_file_is_opened_again() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let path = state_path(&userdata);
        drop(V2State::create(&path).thread(PARENT, "Old", false));
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));
        assert_eq!(
            ready(state.view(Freshness::Latest))
                .thread(PARENT)
                .unwrap()
                .title,
            "Old"
        );

        let replacement = home.path().join("replacement.sqlite");
        drop(V2State::create(&replacement).thread(PARENT, "New", false));
        std::fs::rename(&replacement, &path).unwrap();
        assert_eq!(
            ready(state.view(Freshness::Latest))
                .thread(PARENT)
                .unwrap()
                .title,
            "New"
        );

        std::fs::remove_file(&path).unwrap();
        assert!(matches!(state.view(Freshness::Latest), T3View::Absent));
    }

    #[test]
    fn an_unreadable_state_never_reads_as_no_threads() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let path = state_path(&userdata);
        let fixture = V2State::create(&path).thread(PARENT, "Parent", false);
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));
        assert!(
            ready(state.view(Freshness::Latest))
                .thread(PARENT)
                .is_some()
        );

        // a writer that holds the database locked past the busy timeout
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode = DELETE;
                 BEGIN EXCLUSIVE;
                 UPDATE orchestration_v2_projection_threads SET title = 'Locked';",
            )
            .unwrap();
        assert!(matches!(
            state.view(Freshness::Latest),
            T3View::Unreadable(_)
        ));
        writer.execute_batch("COMMIT").unwrap();
        assert_eq!(
            ready(state.view(Freshness::Latest))
                .thread(PARENT)
                .unwrap()
                .title,
            "Locked"
        );

        // a schema without the thread tables is unreadable, not empty
        fixture.execute(
            "DROP TABLE orchestration_v2_projection_provider_threads",
            [],
        );
        assert!(matches!(
            state.view(Freshness::Latest),
            T3View::Unreadable(_)
        ));
        assert!(matches!(
            view(&home.path().join("elsewhere"), Freshness::Latest),
            T3View::Absent
        ));
    }

    #[test]
    fn tables_t3_creates_after_a_failed_read_are_read_next_time() {
        let home = TempDir::new().unwrap();
        let userdata = userdata(&home);
        let path = state_path(&userdata);
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE migrations (id INTEGER PRIMARY KEY)")
            .unwrap();
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));
        assert!(matches!(
            state.view(Freshness::Latest),
            T3View::Unreadable(_)
        ));

        // T3 migrates the same file in place
        let fixture = V2State::create(&path).thread(PARENT, "Parent", false);
        assert_eq!(
            ready(state.view(Freshness::Latest))
                .thread(PARENT)
                .unwrap()
                .title,
            "Parent"
        );
        drop(fixture);
    }

    /// `EXPLAIN QUERY PLAN` of `sql` against T3's own schema, one step a line
    fn plan(sql: &str) -> String {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(include_str!("testdata/statev2_schema.sql"))
            .unwrap();
        // T3's database holds an empty sqlite_stat1, whose presence alone
        // lowers the planner's estimate for a partial index
        db.execute_batch("ANALYZE").unwrap();
        let mut statement = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let count = statement.parameter_count();
        let params: Vec<String> = (0..count)
            .map(|_| "2026-10-02T20:00:00.000Z".into())
            .collect();
        let steps: Vec<String> = statement
            .query_map(rusqlite::params_from_iter(params), |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        steps.join("\n")
    }

    #[test]
    fn every_read_uses_an_index_of_t3s_schema() {
        // the task scan reads the small subagent table and looks up each node
        let tasks = plan(SUBAGENTS_SQL);
        assert!(tasks.starts_with("SCAN s"), "{tasks}");
        assert!(
            tasks.contains("SEARCH n USING INDEX sqlite_autoindex_orchestration_v2_projection_nodes_1 (node_id=?)"),
            "{tasks}"
        );
        for (sql, wanted) in [
            (
                THREAD_MARKS_SQL,
                "SCAN orchestration_v2_projection_threads USING COVERING INDEX",
            ),
            (THREAD_SQL, "SEARCH t USING INTEGER PRIMARY KEY (rowid=?)"),
            (
                THREAD_PROVIDERS_SQL,
                "SEARCH p USING INDEX orchestration_v2_projection_provider_threads_thread_idx (thread_id=?)",
            ),
            (
                NEW_PROVIDERS_SQL,
                "SEARCH p USING INTEGER PRIMARY KEY (rowid>?)",
            ),
            (
                THREAD_SUBAGENTS_SQL,
                "SEARCH s USING INDEX orchestration_v2_projection_subagents_",
            ),
            (
                SUBAGENT_SQL,
                "SEARCH s USING INDEX sqlite_autoindex_orchestration_v2_projection_subagents_1 (subagent_id=?)",
            ),
            (
                RUNNING_SQL,
                "SEARCH orchestration_v2_projection_runs USING COVERING INDEX orchestration_v2_projection_runs_recovery_idx (status=?)",
            ),
            (
                LEFTOVER_SQL,
                "SEARCH r USING INDEX orchestration_v2_projection_runs_recovery_idx (status=?)",
            ),
            (
                crate::t3::event_batch::BATCH_SQL,
                "SEARCH q USING INDEX orchestration_v2_projection_runs_recovery_idx (status=?)",
            ),
            (
                HELD_SQL,
                "SEARCH r USING INDEX orchestration_v2_projection_runs_thread_status_idx (thread_id=? AND status=?)",
            ),
            (
                HELD_THREADS_SQL,
                "SEARCH r USING INDEX orchestration_v2_projection_runs_recovery_idx (status=?)",
            ),
            (
                LATEST_RUN_SQL,
                "SEARCH r USING INDEX orchestration_v2_projection_runs_last_executed_idx (thread_id=?)",
            ),
            (
                STOPPING_SQL,
                "SEARCH i USING INDEX orchestration_v2_projection_turn_items_stop_request_idx (thread_id=? AND run_id=?)",
            ),
            (
                SETTLE_CHECK_SQL,
                "SEARCH m USING INDEX orchestration_v2_projection_messages_latest_user_idx (thread_id=?)",
            ),
            (LEGACY_SQL, "SCAN r"),
            (
                SETTLED_SQL,
                "SCAN orchestration_v2_projection_threads USING INDEX orchestration_v2_projection_threads_active_shell_idx",
            ),
        ] {
            let steps = plan(sql);
            assert!(steps.contains(wanted), "{wanted}\n---\n{steps}");
        }
    }

    /// Nanoseconds this thread has run on a CPU, as its schedstat counts them
    fn cpu_ns() -> u64 {
        std::fs::read_to_string("/proc/thread-self/schedstat")
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }

    /// Bytes this process has read, as `/proc/self/io` counts them
    fn read_bytes() -> u64 {
        std::fs::read_to_string("/proc/self/io")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("rchar: "))
            .unwrap()
            .parse()
            .unwrap()
    }

    /// What a full read, an idle check, and a refresh in place cost on a
    /// real T3 state, read only: `HOMEBASED_REAL_T3_USERDATA=~/.t3/userdata
    /// cargo test --lib real_state_cost -- --ignored --nocapture`
    #[test]
    #[ignore = "reads a real T3 state"]
    fn real_state_cost() {
        let userdata = std::path::PathBuf::from(
            std::env::var_os("HOMEBASED_REAL_T3_USERDATA").expect("HOMEBASED_REAL_T3_USERDATA"),
        );
        let state = T3State::install_with(&userdata, Duration::ZERO, Duration::from_secs(3600));
        let measure = |label: &str| {
            let (bytes, statements, cpu) = (read_bytes(), state.statements(), cpu_ns());
            let started = std::time::Instant::now();
            let snapshot = ready(state.view(Freshness::Latest));
            if state.statements() == statements && label == "refresh" {
                return 0;
            }
            println!(
                "{label}: {:.1} ms ({:.1} ms on CPU), {:.2} MB read, {} statements, {} threads",
                started.elapsed().as_secs_f64() * 1000.0,
                (cpu_ns() - cpu) as f64 / 1e6,
                (read_bytes() - bytes) as f64 / 1e6,
                state.statements() - statements,
                snapshot.threads().len()
            );
            state.statements() - statements
        };
        measure("full read");
        measure("check with no commit since");
        let started = std::time::Instant::now();
        let mut refreshes = 0;
        while refreshes < 5 && started.elapsed() < Duration::from_secs(120) {
            std::thread::sleep(Duration::from_secs(2));
            if measure("refresh") > 0 {
                refreshes += 1;
            }
        }
        // T3 may commit between the two reads, so a few tries
        let matched = (0..5).any(|_| {
            ready(state.view(Freshness::Latest));
            state.tables().unwrap() == full_tables(&userdata)
        });
        assert!(matched, "a refresh in place drifted from a full read");
    }
}
