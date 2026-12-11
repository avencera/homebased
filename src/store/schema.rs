//! SQLite schema and the version steps that move a database to it
//!
//! A fresh database gets [`SCHEMA`] and [`SCHEMA_VERSION`] in one transaction.
//! An older database runs each step in [`MIGRATIONS`] from its version up.
//! Version 1 is the baseline of `homebased_v1.sqlite`; databases written by
//! earlier releases live in a different file and are never opened

use rusqlite::Connection;

use crate::error::AppError;

/// Schema version this binary writes, stored in SQLite's `user_version`
pub const SCHEMA_VERSION: i64 = 33;

/// One step that moves a database from version `N` to `N + 1`
///
/// `MIGRATIONS[i]` moves version `i + 1` to `i + 2`, so the list always has
/// `SCHEMA_VERSION - 1` entries
type Migration = fn(&Connection) -> Result<(), rusqlite::Error>;

/// Steps from version 1 up to [`SCHEMA_VERSION`]; add the next one at the end
const MIGRATIONS: [Migration; 32] = [
    add_waiting_handoff,
    add_job_route_created_at,
    add_task_usage,
    add_t3_holds,
    add_machine_waits,
    drop_t3_holds,
    add_resource_labels,
    add_thread_watches,
    add_gpu_uuids,
    add_gpu_idle,
    add_gpu_summaries,
    add_watch_conditions,
    add_lease_idle_trips,
    add_services,
    add_ci_slots,
    add_preempt_operations,
    add_route_mem_peaks,
    add_sleep_holds,
    add_thread_lineage,
    add_follow_up_reports,
    add_route_priorities,
    add_task_memory_reviews,
    add_pruned_outputs,
    add_lineage_detach,
    add_pools,
    add_standing_services,
    add_poll_indexes,
    add_lowered_peaks,
    add_scheduled_messages,
    add_wakeup_indexes,
    add_run_host_peaks,
    add_gate_holds,
];

/// Version 2: waiting reports, the continuation release rule, and run chains
fn add_waiting_handoff(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE reports ADD COLUMN {REPORT_WAITING_ON};
         ALTER TABLE reports ADD COLUMN {REPORT_NOTES};
         ALTER TABLE origin_routes ADD COLUMN {ROUTE_AFTER_RULE};
         {CHAIN_TABLES}"
    ))
}

/// Version 3: when each queue job route was saved
///
/// A route saved before this version is dated at the upgrade, so a job still
/// running then keeps the full [`JOB_ROUTE_CREATED_AT`] window
fn add_job_route_created_at(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE resource_job_routes ADD COLUMN {JOB_ROUTE_CREATED_AT};
         UPDATE resource_job_routes SET created_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now');"
    ))
}

/// Version 4: token usage read from finished agent workers' output
///
/// Tasks that ended before this version get theirs from the daemon's backfill
fn add_task_usage(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(TASK_USAGE_TABLE)
}

/// Version 5: tasks whose submit asked to keep their T3 thread in its Working shelf
fn add_t3_holds(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(T3_HOLD_TABLE)
}

/// Version 7: drop the `--hold` tasks of version 5
///
/// T3 replayed each placeholder run that a hold made into the thread's next
/// Codex turn, so holds cost input tokens and were removed
fn drop_t3_holds(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch("DROP TABLE t3_hold_tasks;")
}

/// Version 8: display nicknames of resources
fn add_resource_labels(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE resources ADD COLUMN {RESOURCE_LABEL};"
    ))
}

/// Version 9: thread watches and their events
fn add_thread_watches(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(THREAD_WATCH_TABLES)
}

/// Version 10: GPU UUIDs of detected devices, resources, and run attempts
///
/// Resources and attempts saved before this version have none until the next
/// detection fills in the resources; ended attempts stay without one
fn add_gpu_uuids(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE resources ADD COLUMN {RESOURCE_GPU_UUID};
         ALTER TABLE resource_run_history ADD COLUMN {RUN_GPU_UUID};
         {DETECTED_GPUS_TABLE}"
    ))
}

/// Version 11: GPU idle accounting, agent silences, and each job's origin protocol
///
/// `resource_operations` is rebuilt because SQLite cannot change a CHECK in
/// place; nothing references it. Jobs accepted before this version have no
/// origin protocol, so only jobs of this machine's own origin get idle alerts
fn add_gpu_idle(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE resource_jobs ADD COLUMN {JOB_ORIGIN_PROTOCOL};
         {}
         {GPU_IDLE_TABLES}",
        rebuild_operations("'move', 'cancel', 'release', 'gpu_idle'")
    ))
}

/// Rebuild `resource_operations` with a new CHECK on its kinds, which SQLite
/// cannot change in place; nothing references the table
fn rebuild_operations(kinds: &str) -> String {
    format!(
        "CREATE TABLE resource_operations_next (
             id TEXT PRIMARY KEY,
             machine TEXT NOT NULL,
             kind TEXT NOT NULL CHECK (kind IN ({kinds})),
             content_digest TEXT NOT NULL,
             result_json TEXT NOT NULL,
             created_at TEXT NOT NULL
         );
         INSERT INTO resource_operations_next
             SELECT id, machine, kind, content_digest, result_json, created_at
             FROM resource_operations;
         DROP TABLE resource_operations;
         ALTER TABLE resource_operations_next RENAME TO resource_operations;"
    )
}

/// Version 12: each run attempt's GPU usage summary and its end-of-attempt read
///
/// Attempts that ended before this version have no summary
fn add_gpu_summaries(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        "ALTER TABLE resource_run_history ADD COLUMN gpu_end_json TEXT;
         ALTER TABLE resource_run_history ADD COLUMN gpu_summary_json TEXT;",
    )
}

/// Version 14: the GPU lease guard records each trip per attempt
fn add_lease_idle_trips(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(LEASE_IDLE_TABLE)
}

/// One row per attempt the lease guard tripped; `trip_json` is a
/// `LeaseIdleTrip`
const LEASE_IDLE_TABLE: &str = "
CREATE TABLE lease_idle_trips (
    task_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    trip_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX lease_idle_trips_job ON lease_idle_trips (job_id);
";

/// Version 13: a watch names its condition, so it can wait for a stall as
/// well as a context limit
///
/// Every watch saved before this version is a context watch, whose
/// `threshold` becomes `condition.context_above`; its key is unchanged
fn add_watch_conditions(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        "UPDATE thread_watches
         SET watch_json = json_set(
             json_remove(watch_json, '$.threshold'),
             '$.condition',
             json_object('context_above', json_extract(watch_json, '$.threshold')))
         WHERE json_valid(watch_json) AND json_type(watch_json, '$.threshold') = 'object';",
    )
}

/// Version 26: pools of temporary machines this daemon coordinates
fn add_pools(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(POOL_TABLES)
}

/// Pools this daemon coordinates and every machine each one asked for
///
/// `pool_json` and `machine_json` hold the whole record; `state` and
/// `machine_id` repeat what the reconciler and the join look up by, and a
/// machine id is bound to one machine only. `pending_boot` is the create body
/// of a machine still `requested`, so a retry sends the same body; it holds
/// the join token, so it is cleared once cloudlease has the machine. Rows are
/// kept after release so `pool show` can say what happened
const POOL_TABLES: &str = "
CREATE TABLE pools (
    name TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('open', 'stopped', 'releasing', 'released')),
    pool_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE pool_machines (
    slot TEXT PRIMARY KEY,
    pool TEXT NOT NULL REFERENCES pools(name),
    state TEXT NOT NULL
        CHECK (state IN ('requested', 'booting', 'joined', 'releasing', 'released')),
    machine_id TEXT,
    machine_json TEXT NOT NULL,
    requested_at TEXT NOT NULL,
    pending_boot TEXT
);
CREATE INDEX pool_machines_live ON pool_machines (pool) WHERE state <> 'released';
CREATE UNIQUE INDEX pool_machines_machine ON pool_machines (machine_id);
";

/// Version 15: long-lived services that agents start and do not wait on
fn add_services(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(SERVICES_TABLE_V15)
}

/// The services table version 15 made; [`add_standing_services`] rebuilds it
const SERVICES_TABLE_V15: &str = "
CREATE TABLE services (
    id TEXT PRIMARY KEY,
    owner_thread TEXT NOT NULL,
    service_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    worker_pid INTEGER,
    child_json TEXT,
    started_at TEXT,
    ready_at TEXT,
    stop_request TEXT CHECK (stop_request IN ('stopped', 'owner_done')),
    ended_at TEXT,
    ending_json TEXT CHECK ((ended_at IS NULL) = (ending_json IS NULL)),
    event_due INTEGER NOT NULL DEFAULT 0 CHECK (event_due IN (0, 1)),
    event_settled_at TEXT,
    event_delivery TEXT CHECK ((event_settled_at IS NULL) = (event_delivery IS NULL)),
    CHECK (event_due = 0 OR ended_at IS NOT NULL)
);
CREATE INDEX services_live ON services (owner_thread) WHERE ended_at IS NULL;
CREATE INDEX services_events ON services (ended_at) WHERE event_due = 1 AND event_settled_at IS NULL;
";

/// Version 27: standing services, which config.toml declares and no thread owns
///
/// The table is rebuilt because SQLite cannot change a CHECK or drop a NOT
/// NULL in place; nothing references it. Every row before this version has
/// an owner and keeps it
fn add_standing_services(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE services RENAME TO services_v26;
         DROP INDEX IF EXISTS services_live;
         DROP INDEX IF EXISTS services_events;
         DROP INDEX IF EXISTS services_standing;
         {SERVICES_TABLE}
         INSERT INTO services (id, owner_thread, service_json, created_at, worker_pid,
             child_json, started_at, ready_at, stop_request, ended_at, ending_json,
             event_due, event_settled_at, event_delivery)
         SELECT id, owner_thread, service_json, created_at, worker_pid, child_json,
             started_at, ready_at, stop_request, ended_at, ending_json, event_due,
             event_settled_at, event_delivery
         FROM services_v26;
         DROP TABLE services_v26;"
    ))
}

/// Version 28: indexes on the rows the daemon's poll loops read
fn add_poll_indexes(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&poll_indexes())
}

/// Version 29: the lower peak a task's owner set after submit
///
/// Skipped when the column is there already, as in a database a test built at
/// the current schema and then marked older
fn add_lowered_peaks(conn: &Connection) -> Result<(), rusqlite::Error> {
    let present: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('origin_routes')
                        WHERE name = 'lowered_peak_mib')",
        [],
        |row| row.get(0),
    )?;
    if present {
        return Ok(());
    }
    conn.execute_batch(&format!(
        "ALTER TABLE origin_routes ADD COLUMN {ROUTE_LOWERED_PEAK};"
    ))
}

/// Version 30: direct messages the daemon holds until a set time
///
/// `IF NOT EXISTS` keeps the step a no-op on a database a test built at the
/// current schema and then marked older
fn add_scheduled_messages(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(SCHEDULED_MESSAGES_TABLE)
}

/// Version 31: indexes and columns that let the daemon's loops read only
/// live rows, and settle times that let event retention prune executor
/// cancellation receipts
///
/// A job's acknowledged event moves from `resource_job_delivery` onto its
/// `resource_jobs` row, so one partial index finds the jobs with an
/// unacknowledged event. A receipt that settled before this version is dated
/// at the upgrade. Each part is skipped when already there, as in a
/// database a test built at the current schema and then marked older
fn add_wakeup_indexes(conn: &Connection) -> Result<(), rusqlite::Error> {
    if !has_column(conn, "resource_jobs", "acknowledged_seq")? {
        conn.execute_batch(&format!(
            "ALTER TABLE resource_jobs ADD COLUMN {JOB_ACKNOWLEDGED_SEQ};"
        ))?;
    }
    if has_table(conn, "resource_job_delivery")? {
        conn.execute_batch(
            "UPDATE resource_jobs SET acknowledged_seq = (
                 SELECT d.acknowledged_seq FROM resource_job_delivery d
                 WHERE d.job_id = resource_jobs.id)
             WHERE id IN (SELECT job_id FROM resource_job_delivery);
             DROP TABLE resource_job_delivery;",
        )?;
    }
    if !has_column(conn, "executor_cancellations", "settled_at")? {
        conn.execute_batch(&format!(
            "ALTER TABLE executor_cancellations ADD COLUMN {CANCELLATION_SETTLED_AT};
             UPDATE executor_cancellations
             SET settled_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
             WHERE NOT ({PENDING_EXECUTOR_CANCELLATION});"
        ))?;
    }
    conn.execute_batch(&wakeup_indexes())
}

/// Version 32: the most host memory each GPU queue run's processes were
/// seen to hold
///
/// Runs that ended before this version have none. Skipped when already there,
/// as in a database a test built at the current schema and then marked older
fn add_run_host_peaks(conn: &Connection) -> Result<(), rusqlite::Error> {
    if has_column(conn, "resource_run_history", "host_peak_bytes")? {
        return Ok(());
    }
    conn.execute_batch(&format!(
        "ALTER TABLE resource_run_history ADD COLUMN {RUN_HOST_PEAK};"
    ))
}

/// Version 33: routes held at the memory gate with no release terms of
/// their own, behind a GPU job that waits for memory
///
/// Every route saved before this version needed its terms to be held, so all
/// read as not. Skipped when already there, as in a database a test built at
/// the current schema and then marked older
fn add_gate_holds(conn: &Connection) -> Result<(), rusqlite::Error> {
    if has_column(conn, "origin_routes", "gate_hold")? {
        return Ok(());
    }
    conn.execute_batch(&format!(
        "ALTER TABLE origin_routes ADD COLUMN {ROUTE_GATE_HOLD};"
    ))
}

/// Whether `table` has a column named `column`
fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool, rusqlite::Error> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
        [table, column],
        |row| row.get(0),
    )
}

/// Whether the database has a table named `table`
fn has_table(conn: &Connection, table: &str) -> Result<bool, rusqlite::Error> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        [table],
        |row| row.get(0),
    )
}

/// The last event of a job its origin acknowledged; events after it are
/// the authority's outbox
const JOB_ACKNOWLEDGED_SEQ: &str =
    "acknowledged_seq INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged_seq >= 0)";

/// When an executor receipt stopped being pending, which event retention prunes it by
const CANCELLATION_SETTLED_AT: &str = "settled_at TEXT";

/// A job with an event its origin has not acknowledged
///
/// The query and [`wakeup_indexes`] share this text, like [`HELD_ROUTE`]
pub(super) const UNACKNOWLEDGED_JOB: &str = "event_seq > acknowledged_seq";

/// A requester's cancellation the executor has not acknowledged
pub(super) const PENDING_CANCELLATION_REQUEST: &str = "json_valid(request_json)
    AND json_extract(request_json, '$.delivery.state') = 'pending'";

/// An executor's received cancellation not yet applied to its task
pub(super) const PENDING_EXECUTOR_CANCELLATION: &str = "json_valid(receipt_json)
    AND json_extract(receipt_json, '$.state.state') = 'pending_application'";

/// An origin inbox event whose callback has not settled
pub(super) const UNSETTLED_INBOX_EVENT: &str = "json_valid(delivery_json)
    AND json_extract(delivery_json, '$.type') IN ('pending_delivery', 'awaiting_thread')";

/// A task route that still owes its thread events, by the rule of
/// `Store::waiting_threads`
pub(super) const OWED_ROUTE: &str = "outcome IS NULL AND json_valid(route_json)
    AND COALESCE(json_extract(route_json, '$.last_execution_state'), 'queued')
        IN ('queued', 'running')
    AND (json_extract(route_json, '$.submission.type') IN ('accepted', 'acceptance_unknown')
         OR json_extract(route_json, '$.submission.phase.type') IN ('waiting', 'launching'))";

/// A route whose executor has not given a definitive answer
pub(super) const UNKNOWN_ROUTE: &str = "json_valid(route_json)
    AND json_extract(route_json, '$.submission.type') = 'acceptance_unknown'";

/// The agent session a task's worker runs in: the one it recorded, or for a
/// Codex follow-up the thread it resumes, which it records only at exit
pub(super) const WORKER_THREAD: &str = "COALESCE(worker_thread, CASE WHEN json_valid(workload_json)
    THEN CASE WHEN json_extract(workload_json, '$.type') = 'agent'
                   AND json_extract(workload_json, '$.agent') = 'codex'
         THEN json_extract(workload_json, '$.resume_thread') END END)";

/// Whether a task's worker is Claude Code
pub(super) const CLAUDE_WORKER: &str = "CASE WHEN json_valid(workload_json)
    THEN COALESCE(json_extract(workload_json, '$.agent') = 'claude', 0) ELSE 0 END";

/// Indexes the store loops and the thread index read, so each reads only
/// the live rows, or for worker sessions only the index
///
/// `tasks_worker_threads` covers its query, so listing every worker session
/// reads no task's JSON
fn wakeup_indexes() -> String {
    format!(
        "CREATE INDEX IF NOT EXISTS resource_jobs_outbox ON resource_jobs (id)
             WHERE {UNACKNOWLEDGED_JOB};
         CREATE INDEX IF NOT EXISTS cancellation_requests_pending
             ON cancellation_requests (task_id) WHERE {PENDING_CANCELLATION_REQUEST};
         CREATE INDEX IF NOT EXISTS executor_cancellations_pending
             ON executor_cancellations (cancellation_id) WHERE {PENDING_EXECUTOR_CANCELLATION};
         CREATE INDEX IF NOT EXISTS executor_cancellations_settled
             ON executor_cancellations (settled_at) WHERE settled_at IS NOT NULL;
         CREATE INDEX IF NOT EXISTS origin_inbox_unsettled ON origin_inbox (task_id)
             WHERE {UNSETTLED_INBOX_EVENT};
         CREATE INDEX IF NOT EXISTS origin_routes_owed ON origin_routes (task_id)
             WHERE {OWED_ROUTE};
         CREATE INDEX IF NOT EXISTS origin_routes_unknown ON origin_routes (request_id)
             WHERE {UNKNOWN_ROUTE};
         CREATE INDEX IF NOT EXISTS resource_job_routes_created
             ON resource_job_routes (created_at);
         CREATE INDEX IF NOT EXISTS tasks_worker_threads
             ON tasks ({WORKER_THREAD}, id, status, {CLAUDE_WORKER})
             WHERE {WORKER_THREAD} IS NOT NULL;"
    )
}

/// Direct messages held until a set time. `record_json` is a
/// `ScheduledMessage`; `state` and `due_at` repeat its state and, while it
/// waits, the start of its next attempt, so the fire loop's read of the next
/// due time uses an index
const SCHEDULED_MESSAGES_TABLE: &str = "
CREATE TABLE IF NOT EXISTS scheduled_messages (
    message_id TEXT PRIMARY KEY,
    state TEXT NOT NULL
        CHECK (state IN ('waiting', 'sending', 'delivered', 'failed', 'cancelled')),
    due_at TEXT CHECK ((state = 'waiting') = (due_at IS NOT NULL)),
    deliver_at TEXT NOT NULL,
    record_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS scheduled_messages_due ON scheduled_messages(due_at) WHERE due_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS scheduled_messages_open ON scheduled_messages(deliver_at)
    WHERE state IN ('waiting', 'sending');
";

/// A route the release loop reads after every commit: held, and waiting for
/// its dependencies or for its launch to be answered
///
/// The query and [`poll_indexes`] share this text, since SQLite uses a
/// partial index only for a query that repeats its WHERE terms
pub(super) const HELD_ROUTE: &str = "json_valid(route_json)
    AND json_extract(route_json, '$.submission.type') = 'held'
    AND json_extract(route_json, '$.submission.phase.type') IN ('waiting', 'launching')";

/// A job route whose origin still owes the sending: held for its `after`
/// tasks, or sent and not yet confirmed by its authority
pub(super) const OWED_JOB_ROUTE: &str = "json_valid(route_json)
    AND json_extract(route_json, '$.owes_final_event') = 1
    AND json_extract(route_json, '$.submission.state') IN ('held', 'unknown')";

/// A job route with an inbox event not yet delivered to its thread
pub(super) const UNSETTLED_JOB_ROUTE: &str = "settled_seq < accepted_seq";

/// Indexes on the few live rows among the settled ones the poll loops skip
///
/// Without them each pass scans every route ever saved, parsing its JSON
fn poll_indexes() -> String {
    format!(
        "CREATE INDEX IF NOT EXISTS origin_routes_held ON origin_routes (task_id) WHERE {HELD_ROUTE};
         CREATE INDEX IF NOT EXISTS resource_job_routes_owed ON resource_job_routes (created_at)
             WHERE {OWED_JOB_ROUTE};
         CREATE INDEX IF NOT EXISTS resource_job_routes_unsettled ON resource_job_routes (job_id)
             WHERE {UNSETTLED_JOB_ROUTE};"
    )
}

/// One row per service, live or ended
///
/// `service_json` is fixed at start. The worker writes the process columns
/// and `ending_json`; the daemon writes `stop_request` and may end a service
/// whose worker is gone. A row has exactly one of `owner_thread`, the thread
/// that started it, and `standing`, the config.toml name of a standing
/// service. `event_due` marks an end that owes the owner its one
/// `SERVICE_EXITED` event, which settles like a watch event; a standing
/// service has no owner to owe one
const SERVICES_TABLE: &str = "
CREATE TABLE services (
    id TEXT PRIMARY KEY,
    owner_thread TEXT,
    standing TEXT,
    service_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    worker_pid INTEGER,
    child_json TEXT,
    started_at TEXT,
    ready_at TEXT,
    stop_request TEXT CHECK (stop_request IN ('stopped', 'owner_done', 'reconciled')),
    ended_at TEXT,
    ending_json TEXT CHECK ((ended_at IS NULL) = (ending_json IS NULL)),
    event_due INTEGER NOT NULL DEFAULT 0 CHECK (event_due IN (0, 1)),
    event_settled_at TEXT,
    event_delivery TEXT CHECK ((event_settled_at IS NULL) = (event_delivery IS NULL)),
    CHECK ((owner_thread IS NULL) <> (standing IS NULL)),
    CHECK (event_due = 0 OR (ended_at IS NOT NULL AND owner_thread IS NOT NULL))
);
CREATE INDEX services_live ON services (owner_thread) WHERE ended_at IS NULL;
CREATE INDEX services_standing ON services (standing, created_at) WHERE standing IS NOT NULL;
CREATE INDEX services_events ON services (ended_at) WHERE event_due = 1 AND event_settled_at IS NULL;
";

/// Version 17: manual preempts are replayable queue operations
fn add_preempt_operations(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&rebuild_operations(OPERATION_KINDS))
}

/// Version 18: the memory peak a task was submitted with
fn add_route_mem_peaks(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE origin_routes ADD COLUMN {ROUTE_MEM_PEAK};"
    ))
}

/// Version 22: the priority a held task with a memory peak is admitted at
fn add_route_priorities(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE origin_routes ADD COLUMN {ROUTE_PRIORITY};"
    ))
}

/// Version 23: when a running task's owner was asked to review its memory peak
fn add_task_memory_reviews(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE tasks ADD COLUMN {TASK_MEMORY_REVIEW};"
    ))
}

/// Version 24: tombstones of task and job output that retention pruned, and
/// when each compacted event settled
fn add_pruned_outputs(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "{PRUNED_OUTPUTS_TABLE}
         ALTER TABLE executor_event_receipts ADD COLUMN {RECEIPT_ACKNOWLEDGED_AT};
         ALTER TABLE origin_event_receipts ADD COLUMN {RECEIPT_SETTLED_AT};"
    ))
}

/// Version 25: when `thread detach` ended a child-thread link
fn add_lineage_detach(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(THREAD_LINEAGE_DETACH)
}

/// When `thread detach` ended a link; every lookup except a retried launch
/// skips a detached link, as if it were never made, and the row stays so the
/// launch's request id still names it
const THREAD_LINEAGE_DETACH: &str = "
ALTER TABLE thread_lineage ADD COLUMN detached_at TEXT;
";

/// When a compacted executor event was acknowledged, so retention still dates
/// a task by its last settled event after compaction removes the event row;
/// null for receipts compacted before version 24
const RECEIPT_ACKNOWLEDGED_AT: &str = "acknowledged_at TEXT";

/// When a compacted origin event settled; see [`RECEIPT_ACKNOWLEDGED_AT`]
const RECEIPT_SETTLED_AT: &str = "settled_at TEXT";

/// One row per task or job whose directory a retention pass removed
///
/// The row is saved before the files go, so `task log` can say the output was
/// pruned, and a pass that stopped between the two removes the rest next
/// time. `kind` is `task` for `tasks/<id>` and `job` for `jobs/<id>`; there is
/// no foreign key, since the task or job row outlives its output either way
const PRUNED_OUTPUTS_TABLE: &str = "
CREATE TABLE pruned_outputs (
    kind TEXT NOT NULL CHECK (kind IN ('task', 'job')),
    id TEXT NOT NULL,
    pruned_at TEXT NOT NULL,
    bytes INTEGER NOT NULL CHECK (bytes >= 0),
    reason TEXT NOT NULL CHECK (reason IN ('age', 'size')),
    PRIMARY KEY (kind, id)
);
";

/// Version 19: `homebased wait --long` holds progress events for its thread
fn add_sleep_holds(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(SLEEP_HOLDS_TABLE)
}

/// One row per task chain or job a sleeping thread waits on
///
/// A task row names the chain's current run and moves to the continuation
/// when that run parks. `held_json` lists the `HeldEvent`s settled without
/// waking the thread; the final event's settlement deletes the row. A row
/// with `parked_under` is a task or job that run of a held chain parked on:
/// its events, the final one too, join that run's `held_json` instead
const SLEEP_HOLDS_TABLE: &str = "
CREATE TABLE sleep_holds (
    target_kind TEXT NOT NULL CHECK (target_kind IN ('task', 'job')),
    target_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    parked_under TEXT,
    created_at TEXT NOT NULL,
    held_json TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY (target_kind, target_id)
);
CREATE INDEX sleep_holds_thread ON sleep_holds (thread_id);
CREATE INDEX sleep_holds_parked ON sleep_holds (parked_under) WHERE parked_under IS NOT NULL;
";

/// Version 20: child-thread links and the one report each child sends
fn add_thread_lineage(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!("{THREAD_LINEAGE_TABLE}{THREAD_REPORTS_V20}"))
}

/// Links that `t3 launch --child` makes
///
/// The launching daemon saves a link, and a child on another machine gets
/// the same row there, so each machine reads the links it is part of.
/// `report_message_id` is the message UUID of the child's first report,
/// derived from the link, so the parent's machine counts the child reported
/// once `message_receipts` has that id. `closed_at` is the parent's machine
/// seeing a child on another machine put away without a report
const THREAD_LINEAGE_TABLE: &str = "
CREATE TABLE thread_lineage (
    id TEXT PRIMARY KEY,
    parent_machine TEXT NOT NULL,
    parent_thread TEXT NOT NULL,
    child_machine TEXT NOT NULL,
    child_thread TEXT NOT NULL,
    report_message_id TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL,
    closed_at TEXT,
    UNIQUE (child_machine, child_thread)
);
CREATE INDEX thread_lineage_parent ON thread_lineage (parent_machine, parent_thread);
";

/// The reports table of version 20, one per link, which version 21 rebuilds
const THREAD_REPORTS_V20: &str = "
CREATE TABLE thread_reports (
    link_id TEXT PRIMARY KEY REFERENCES thread_lineage(id),
    body TEXT NOT NULL,
    source_session TEXT NOT NULL,
    run_id TEXT NOT NULL,
    stage TEXT NOT NULL CHECK (stage IN ('sending', 'settle_pending', 'sent', 'settled')),
    created_at TEXT NOT NULL,
    sent_at TEXT CHECK ((stage = 'sending') = (sent_at IS NULL)),
    settled_at TEXT CHECK ((stage = 'settled') = (settled_at IS NOT NULL))
);
CREATE INDEX thread_reports_open ON thread_reports (stage)
    WHERE stage IN ('sending', 'settle_pending');
";

/// Version 21: follow-up reports, numbered after a child's first one
///
/// Each saved report becomes report 0 of its link
fn add_follow_up_reports(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE thread_reports RENAME TO thread_reports_v20;
         DROP INDEX thread_reports_open;
         {THREAD_REPORTS_TABLE}
         INSERT INTO thread_reports
             (link_id, seq, body, source_session, run_id, stage, created_at, sent_at, settled_at)
         SELECT link_id, 0, body, source_session, run_id, stage, created_at, sent_at, settled_at
         FROM thread_reports_v20;
         DROP TABLE thread_reports_v20;"
    ))
}

/// The reports of child threads, which live on the child's machine
///
/// `seq` is 0 for the report the parent waits on and counts up for
/// follow-ups, at most one per T3 run. A row's body and run are fixed when
/// it is saved, and only `stage` moves on
const THREAD_REPORTS_TABLE: &str = "
CREATE TABLE thread_reports (
    link_id TEXT NOT NULL REFERENCES thread_lineage(id),
    seq INTEGER NOT NULL CHECK (seq >= 0),
    body TEXT NOT NULL,
    source_session TEXT NOT NULL,
    run_id TEXT NOT NULL,
    stage TEXT NOT NULL CHECK (stage IN ('sending', 'settle_pending', 'sent', 'settled')),
    created_at TEXT NOT NULL,
    sent_at TEXT CHECK ((stage = 'sending') = (sent_at IS NULL)),
    settled_at TEXT CHECK ((stage = 'settled') = (settled_at IS NOT NULL)),
    PRIMARY KEY (link_id, seq),
    UNIQUE (link_id, run_id)
);
CREATE INDEX thread_reports_open ON thread_reports (stage)
    WHERE stage IN ('sending', 'settle_pending');
";

/// Peak host memory of a task in MiB, submitted with `mem_peak`; the route is
/// held until the memory gate admits it, and its task is a claim while it runs
const ROUTE_MEM_PEAK: &str =
    "mem_peak_mib INTEGER CHECK (mem_peak_mib IS NULL OR mem_peak_mib > 0)";

/// The peak, in MiB, a task's owner lowered `mem_peak_mib` to with `task
/// peak`; admission and the task's claim use it in place of the submitted
/// peak, which stays for comparing submit retries. Only ever lower
const ROUTE_LOWERED_PEAK: &str = "lowered_peak_mib INTEGER CHECK (lowered_peak_mib IS NULL \
     OR (lowered_peak_mib > 0 AND lowered_peak_mib < mem_peak_mib))";

/// Memory admission level of a task with `mem_peak`, as `Priority::rank`:
/// higher levels are admitted first, then submit order. Routes saved before
/// version 22 read as medium
const ROUTE_PRIORITY: &str = "priority INTEGER NOT NULL DEFAULT 1 CHECK (priority BETWEEN 0 AND 2)";

/// Set for a local route without a peak that started held because a GPU job
/// at its level or higher waited for memory; the release loop reads it with
/// the routes its terms hold
const ROUTE_GATE_HOLD: &str = "gate_hold INTEGER NOT NULL DEFAULT 0 CHECK (gate_hold IN (0, 1))";

/// The `TASK_MEMORY_REVIEW` produced for a running task, as JSON with when it
/// was produced; set once, so a task's owner is asked at most once, across
/// restarts too
const TASK_MEMORY_REVIEW: &str = "memory_review TEXT";

/// Version 16: CI slot lanes, drains, run timeouts, and job timings
fn add_ci_slots(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE resources ADD COLUMN {RESOURCE_CI_CLASS};
         ALTER TABLE resources ADD COLUMN {RESOURCE_CI_SLOT};
         ALTER TABLE resources ADD COLUMN {RESOURCE_CI_RETIRED};
         {CI_TABLES}"
    ))
}

/// Class of a CI slot lane; a slot lane has no device and no GPU, so neither
/// GPU guard ever watches it
const RESOURCE_CI_CLASS: &str =
    "ci_class TEXT CHECK (ci_class IS NULL OR (device IS NULL AND gpu_uuid IS NULL))";

/// Slot number of a CI slot lane, set exactly when `ci_class` is
const RESOURCE_CI_SLOT: &str = "ci_slot INTEGER \
    CHECK ((ci_slot IS NULL) = (ci_class IS NULL) AND (ci_slot IS NULL OR ci_slot BETWEEN 1 AND 32))";

/// A slot lane above its class's current capacity: it finishes its run and
/// takes no new one
const RESOURCE_CI_RETIRED: &str = "ci_retired INTEGER NOT NULL DEFAULT 0 \
    CHECK (ci_retired IN (0, 1) AND (ci_retired = 0 OR ci_class IS NOT NULL))";

/// Drained machines, run timeouts, and job timings of the CI queue
///
/// A timeout row is written in the transaction that stops the run, so the
/// run's end reads it to fail the job instead of cancelling it. A timing row
/// is written when the authority accepts a CI job and closed by its final
/// event
const CI_TABLES: &str = "
CREATE TABLE ci_drain (
    machine TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    since TEXT NOT NULL
);
CREATE TABLE ci_run_timeouts (
    task_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    limit_secs INTEGER NOT NULL CHECK (limit_secs >= 1),
    ran_secs INTEGER NOT NULL CHECK (ran_secs >= 0),
    requested_at TEXT NOT NULL
);
CREATE INDEX ci_run_timeouts_job ON ci_run_timeouts (job_id);
CREATE TABLE ci_job_timings (
    job_id TEXT PRIMARY KEY,
    machine TEXT NOT NULL,
    class TEXT NOT NULL,
    submitted_at TEXT NOT NULL,
    accepted_at TEXT NOT NULL,
    started_at TEXT,
    ended_at TEXT,
    outcome TEXT CHECK (outcome IN ('succeeded', 'failed', 'timed_out', 'cancelled')),
    CHECK ((ended_at IS NULL) = (outcome IS NULL))
);
CREATE INDEX ci_job_timings_ended ON ci_job_timings (ended_at);
";

/// The worker's whole-attempt Netdata read, saved just before the exit
/// commit, and the summary that commit computes once; the summary is never
/// rewritten, since final job events carry it
const RUN_GPU_SUMMARY: &str = "gpu_end_json TEXT,\n    gpu_summary_json TEXT";

/// The highest bytes the memory actor saw the run's process tree hold; only
/// ever raised
const RUN_HOST_PEAK: &str =
    "host_peak_bytes INTEGER CHECK (host_peak_bytes IS NULL OR host_peak_bytes >= 0)";

/// Cluster protocol of the request that submitted the job; `NULL` for jobs
/// accepted before version 11
const JOB_ORIGIN_PROTOCOL: &str = "origin_protocol INTEGER CHECK (origin_protocol >= 1)";

/// Kinds of replayable queue operation
const OPERATION_KINDS: &str = "'move', 'cancel', 'release', 'gpu_idle', 'preempt'";

/// Idle accounting of each watched attempt, and each job's agent controls
///
/// The attempt row keeps its counters as columns for summaries and its
/// rolling episode in `watch_json`. A control row is never changed: the latest
/// one decides the silence, and the history is the record of why
const GPU_IDLE_TABLES: &str = "
CREATE TABLE resource_gpu_idle_attempts (
    task_id TEXT PRIMARY KEY REFERENCES tasks(id),
    job_id TEXT NOT NULL REFERENCES resource_jobs(id),
    started_at TEXT NOT NULL,
    first_busy_at TEXT,
    episode INTEGER NOT NULL CHECK (episode >= 1),
    idle_buckets INTEGER NOT NULL CHECK (idle_buckets >= 0),
    busy_buckets INTEGER NOT NULL CHECK (busy_buckets >= 0),
    unknown_buckets INTEGER NOT NULL CHECK (unknown_buckets >= 0),
    alerts INTEGER NOT NULL CHECK (alerts >= 0),
    source TEXT CHECK (source IN ('netdata', 'nvidia_smi')),
    watch_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX resource_gpu_idle_attempts_job ON resource_gpu_idle_attempts(job_id);

CREATE TABLE resource_gpu_idle_controls (
    id INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES resource_jobs(id),
    action TEXT NOT NULL CHECK (action IN ('snooze', 'off', 'clear')),
    until TEXT,
    reason TEXT,
    created_at TEXT NOT NULL,
    CHECK ((action = 'snooze') = (until IS NOT NULL)),
    CHECK ((action = 'clear') = (reason IS NULL))
);
CREATE INDEX resource_gpu_idle_controls_job ON resource_gpu_idle_controls(job_id);
";

/// UUID of the GPU at the resource's device index, from the last detection
/// that listed devices; `NULL` for an unindexed resource or an unlisted index
const RESOURCE_GPU_UUID: &str = "gpu_uuid TEXT CHECK (gpu_uuid IS NULL OR device IS NOT NULL)";

/// UUID the attempt's resource had when the attempt was reserved
const RUN_GPU_UUID: &str = "gpu_uuid TEXT";

/// Each GPU the last listing detection found on a machine, by device index
///
/// A resource registered by hand after startup reads its UUID here, so it
/// needs no probe of its own
const DETECTED_GPUS_TABLE: &str = "
CREATE TABLE detected_gpus (
    machine TEXT NOT NULL,
    device INTEGER NOT NULL CHECK (device >= 0),
    uuid TEXT NOT NULL,
    PRIMARY KEY (machine, device)
);
";

/// Thread watches of `homebased thread watch` and the events each one owes its
/// caller, delivered like a job's
///
/// One live watch per caller, target, limit, and action: the same request again
/// is the same watch, and another limit or action on that thread is another one
const THREAD_WATCH_TABLES: &str = "
CREATE TABLE thread_watches (
    id TEXT PRIMARY KEY,
    caller_thread TEXT NOT NULL,
    watch_key TEXT NOT NULL,
    watch_json TEXT NOT NULL,
    armed INTEGER NOT NULL CHECK (armed IN (0, 1)),
    event_seq INTEGER NOT NULL CHECK (event_seq >= 0),
    created_at TEXT NOT NULL,
    ended_at TEXT,
    end_reason TEXT CHECK ((ended_at IS NULL) = (end_reason IS NULL))
);
CREATE UNIQUE INDEX thread_watches_live ON thread_watches (caller_thread, watch_key)
    WHERE ended_at IS NULL;

CREATE TABLE thread_watch_events (
    watch_id TEXT NOT NULL REFERENCES thread_watches(id),
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    settled_at TEXT,
    delivery TEXT CHECK ((settled_at IS NULL) = (delivery IS NULL)),
    PRIMARY KEY (watch_id, seq)
);
CREATE INDEX thread_watch_events_pending ON thread_watch_events (watch_id, seq)
    WHERE settled_at IS NULL;
";

/// Display nickname of a resource; specs and commands keep using its name
const RESOURCE_LABEL: &str = "label TEXT";

/// Version 6: remote routes that wait for their machine, and their coalesce keys
fn add_machine_waits(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(&format!(
        "ALTER TABLE origin_routes ADD COLUMN {ROUTE_WAIT_FOR_MACHINE};
         ALTER TABLE origin_routes ADD COLUMN {ROUTE_COALESCE_KEY};
         {ROUTE_COALESCE_INDEX}"
    ))
}

/// Whether the route was submitted with `wait_for_machine`, so it may be held
/// with no dependencies until its execution machine answers
const ROUTE_WAIT_FOR_MACHINE: &str =
    "wait_for_machine INTEGER NOT NULL DEFAULT 0 CHECK (wait_for_machine IN (0, 1))";

/// `coalesce` key of a route submitted with `wait_for_machine`
const ROUTE_COALESCE_KEY: &str =
    "coalesce_key TEXT CHECK (coalesce_key IS NULL OR wait_for_machine = 1)";

/// Finds the older waiting routes that a newer submit with the same key cancels
const ROUTE_COALESCE_INDEX: &str = "
CREATE INDEX origin_routes_coalesce ON origin_routes (coalesce_key)
    WHERE coalesce_key IS NOT NULL;
";

/// Tasks submitted with `--hold`, which version 7 drops
const T3_HOLD_TABLE: &str = "
CREATE TABLE t3_hold_tasks (
    task_id TEXT PRIMARY KEY
);
";

/// Usage of a finished task, read from its output. `models_json` is a JSON
/// array of `ModelUsage`, empty when the output held no usage, so the
/// backfill never reads that task again
const TASK_USAGE_TABLE: &str = "
CREATE TABLE task_usage (
    task_id TEXT PRIMARY KEY REFERENCES tasks(id),
    complete INTEGER NOT NULL CHECK (complete IN (0, 1)),
    turns INTEGER NOT NULL CHECK (turns >= 0),
    models_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
";

/// When a queue job route was saved, as RFC 3339 UTC with milliseconds
///
/// Nothing closes a job route whose queue owner never reports an ending, so
/// readers that wait on unfinished jobs bound them by this age
const JOB_ROUTE_CREATED_AT: &str = "created_at TEXT";

/// Targets of a `waiting` report, as a JSON array; set exactly on waiting reports
const REPORT_WAITING_ON: &str =
    "waiting_on TEXT CHECK ((outcome = 'waiting') = (waiting_on IS NOT NULL))";

/// Notes of a `waiting` report; set exactly on waiting reports
const REPORT_NOTES: &str = "notes TEXT CHECK ((outcome = 'waiting') = (notes IS NOT NULL))";

/// Which endings of `after_json` release a held route: public `after` needs
/// success, and a continuation is released by any ending
const ROUTE_AFTER_RULE: &str = "after_rule TEXT NOT NULL DEFAULT 'succeeded'
    CHECK (after_rule IN ('succeeded', 'ended'))";

/// A chain owns the logical work of an agent that parked at least once. Its
/// id is the first run's task id, `state_json` is a `ChainState`, and each
/// run task, including a held continuation, has one numbered row
const CHAIN_TABLES: &str = "
CREATE TABLE task_chains (
    id TEXT PRIMARY KEY,
    state_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE chain_runs (
    task_id TEXT PRIMARY KEY,
    chain_id TEXT NOT NULL REFERENCES task_chains(id),
    run_number INTEGER NOT NULL CHECK (run_number >= 1),
    UNIQUE (chain_id, run_number)
);
";

const _: () = assert!(
    MIGRATIONS.len() as i64 == SCHEMA_VERSION - 1,
    "every schema version above 1 needs exactly one migration step"
);

/// Bring the database inside `conn` to [`SCHEMA_VERSION`]
///
/// The caller holds an immediate transaction, so a failed step leaves the
/// database at its old version
pub(super) fn migrate(conn: &Connection) -> Result<(), AppError> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == SCHEMA_VERSION {
        return Ok(());
    }
    if version == 0 {
        conn.execute_batch(&schema())?;
        conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        return Ok(());
    }
    if !(1..SCHEMA_VERSION).contains(&version) {
        return Err(AppError::SchemaTooNew {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }

    let first = usize::try_from(version - 1).map_err(|_| AppError::Internal {
        message: format!("invalid schema version {version}"),
    })?;
    for step in &MIGRATIONS[first..] {
        step(conn)?;
    }
    conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    Ok(())
}

/// Every table of the current schema version
fn schema() -> String {
    SCHEMA
        .replace("{REPORT_WAITING_ON}", REPORT_WAITING_ON)
        .replace("{REPORT_NOTES}", REPORT_NOTES)
        .replace("{ROUTE_AFTER_RULE}", ROUTE_AFTER_RULE)
        .replace("{ROUTE_WAIT_FOR_MACHINE}", ROUTE_WAIT_FOR_MACHINE)
        .replace("{ROUTE_COALESCE_KEY}", ROUTE_COALESCE_KEY)
        .replace("{ROUTE_MEM_PEAK}", ROUTE_MEM_PEAK)
        .replace("{ROUTE_PRIORITY}", ROUTE_PRIORITY)
        .replace("{ROUTE_GATE_HOLD}", ROUTE_GATE_HOLD)
        .replace("{ROUTE_LOWERED_PEAK}", ROUTE_LOWERED_PEAK)
        .replace("{TASK_MEMORY_REVIEW}", TASK_MEMORY_REVIEW)
        .replace("{ROUTE_COALESCE_INDEX}", ROUTE_COALESCE_INDEX)
        .replace("{CHAIN_TABLES}", CHAIN_TABLES)
        .replace("{RESOURCE_LABEL}", RESOURCE_LABEL)
        .replace("{JOB_ROUTE_CREATED_AT}", JOB_ROUTE_CREATED_AT)
        .replace("{TASK_USAGE_TABLE}", TASK_USAGE_TABLE)
        .replace("{THREAD_WATCH_TABLES}", THREAD_WATCH_TABLES)
        .replace("{RESOURCE_GPU_UUID}", RESOURCE_GPU_UUID)
        .replace("{RUN_GPU_UUID}", RUN_GPU_UUID)
        .replace("{RUN_GPU_SUMMARY}", RUN_GPU_SUMMARY)
        .replace("{RUN_HOST_PEAK}", RUN_HOST_PEAK)
        .replace("{DETECTED_GPUS_TABLE}", DETECTED_GPUS_TABLE)
        .replace("{JOB_ORIGIN_PROTOCOL}", JOB_ORIGIN_PROTOCOL)
        .replace("{OPERATION_KINDS}", OPERATION_KINDS)
        .replace("{GPU_IDLE_TABLES}", GPU_IDLE_TABLES)
        .replace("{LEASE_IDLE_TABLE}", LEASE_IDLE_TABLE)
        .replace("{SERVICES_TABLE}", SERVICES_TABLE)
        .replace("{POOL_TABLES}", POOL_TABLES)
        .replace("{SCHEDULED_MESSAGES_TABLE}", SCHEDULED_MESSAGES_TABLE)
        .replace("{RESOURCE_CI_CLASS}", RESOURCE_CI_CLASS)
        .replace("{RESOURCE_CI_SLOT}", RESOURCE_CI_SLOT)
        .replace("{RESOURCE_CI_RETIRED}", RESOURCE_CI_RETIRED)
        .replace("{CI_TABLES}", CI_TABLES)
        .replace("{SLEEP_HOLDS_TABLE}", SLEEP_HOLDS_TABLE)
        .replace("{THREAD_LINEAGE_TABLE}", THREAD_LINEAGE_TABLE)
        .replace("{THREAD_LINEAGE_DETACH}", THREAD_LINEAGE_DETACH)
        .replace("{THREAD_REPORTS_TABLE}", THREAD_REPORTS_TABLE)
        .replace("{PRUNED_OUTPUTS_TABLE}", PRUNED_OUTPUTS_TABLE)
        .replace("{RECEIPT_ACKNOWLEDGED_AT}", RECEIPT_ACKNOWLEDGED_AT)
        .replace("{RECEIPT_SETTLED_AT}", RECEIPT_SETTLED_AT)
        .replace("{JOB_ACKNOWLEDGED_SEQ}", JOB_ACKNOWLEDGED_SEQ)
        .replace("{CANCELLATION_SETTLED_AT}", CANCELLATION_SETTLED_AT)
        + &poll_indexes()
        + &wakeup_indexes()
}

/// Every table of the current schema, with the columns and tables shared with
/// [`add_waiting_handoff`], [`add_job_route_created_at`],
/// [`add_task_usage`], and [`add_machine_waits`] as placeholders
///
/// `timeout_secs` is decimal TEXT, not INTEGER: the inactivity timer has no
/// product maximum, and a `Duration` above `i64::MAX` seconds cannot be stored
/// in SQLite's signed INTEGER without a lossy cast.
///
/// `child_pid` and `child_start_time` identify the worker's child, so cleanup
/// after a lost worker can tell its process group from a later process that
/// reused the PID. They are set together, once, at spawn.
///
/// A queue run is an ordinary task row with `resource_job_id`, `run_number`,
/// and `step_index`, set together, and `(resource_job_id, run_number)` is
/// unique. Only run reservation writes them, in the transaction that checks
/// the job, so `resource_job_id` needs no foreign key.
///
/// `resources` holds each resource's single active run in its `run_*`
/// columns, so one active run per resource is structural, and a unique index
/// on `run_job` keeps one active run per job. The CHECKs tie each run column
/// to the phases that use it. Jobs reference resources, and resources their
/// active job, through `(id, machine)` keys, so a run, its job, and a pinned
/// target always share one machine queue.
///
/// Every non-terminal job holds a slot `(priority, position)` that is unique
/// in its machine queue; terminal jobs hold none. The store keeps positions
/// dense by renumbering the affected levels in each transaction
pub(super) const SCHEMA: &str = r"
CREATE TABLE tasks (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    name TEXT NOT NULL,
    workload_json TEXT NOT NULL,
    cwd TEXT NOT NULL,
    timeout_secs TEXT NOT NULL,
    env_path TEXT NOT NULL,
    env_home TEXT NOT NULL,
    binary TEXT NOT NULL,
    status TEXT NOT NULL,
    exit_reason TEXT,
    check_due_at TEXT,
    pid INTEGER,
    cancel_requested_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    project_root TEXT,
    process_group_exit_evidence TEXT NOT NULL
        CHECK (process_group_exit_evidence IN ('unconfirmed', 'confirmed_exited', 'no_child_spawned')),
    container_exit_evidence TEXT,
    worker_thread TEXT,
    child_pid INTEGER CHECK (child_pid > 0),
    child_start_time INTEGER CHECK (
        (child_start_time IS NULL) = (child_pid IS NULL)
        AND (child_start_time IS NULL OR child_start_time >= 0)
    ),
    resource_job_id TEXT,
    run_number INTEGER CHECK (
        (run_number IS NULL) = (resource_job_id IS NULL)
        AND (run_number IS NULL OR run_number >= 1)
    ),
    step_index INTEGER CHECK (
        (step_index IS NULL) = (resource_job_id IS NULL)
        AND (step_index IS NULL OR step_index >= 0)
    ),
    {TASK_MEMORY_REVIEW}
);
CREATE INDEX tasks_status ON tasks(status);
CREATE INDEX tasks_thread ON tasks(thread_id);
CREATE UNIQUE INDEX tasks_resource_run
    ON tasks(resource_job_id, run_number) WHERE resource_job_id IS NOT NULL;

CREATE TABLE reports (
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    summary TEXT NOT NULL,
    reported_at TEXT NOT NULL,
    notified_at TEXT,
    {REPORT_WAITING_ON},
    {REPORT_NOTES},
    PRIMARY KEY (task_id, seq),
    FOREIGN KEY (task_id) REFERENCES tasks(id)
);

CREATE TABLE task_containers (
    task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
    container_id TEXT CHECK (
        container_id IS NULL
        OR (length(container_id) = 64 AND container_id NOT GLOB '*[^0-9a-f]*')
    ),
    started_at TEXT,
    adoptions INTEGER NOT NULL DEFAULT 0 CHECK (adoptions >= 0)
);

CREATE TABLE origin_routes (
    request_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL UNIQUE,
    route_json TEXT NOT NULL,
    after_json TEXT,
    outcome TEXT
        CHECK (outcome IN ('succeeded', 'failed', 'blocked', 'cancelled', 'lost', 'preempted')),
    {ROUTE_AFTER_RULE},
    {ROUTE_WAIT_FOR_MACHINE},
    {ROUTE_COALESCE_KEY},
    {ROUTE_MEM_PEAK},
    {ROUTE_PRIORITY},
    {ROUTE_LOWERED_PEAK},
    {ROUTE_GATE_HOLD}
);
{ROUTE_COALESCE_INDEX}

CREATE TABLE executor_identities (
    task_id TEXT PRIMARY KEY,
    origin_machine TEXT NOT NULL,
    identity_json TEXT NOT NULL
);

CREATE TABLE executor_outbox (
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'acknowledged')),
    acknowledged_at TEXT,
    PRIMARY KEY (task_id, seq)
);
CREATE INDEX executor_outbox_pending ON executor_outbox(state, task_id, seq);
CREATE INDEX executor_outbox_retention ON executor_outbox(acknowledged_at, task_id, seq);

CREATE TABLE executor_event_cursors (
    task_id TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL CHECK (last_seq >= 0)
);

CREATE TABLE executor_event_routes (
    task_id TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK (state = 'orphaned'),
    reason TEXT NOT NULL
);

CREATE TABLE origin_inbox (
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_json TEXT NOT NULL,
    delivery_json TEXT NOT NULL,
    settled_at TEXT,
    PRIMARY KEY (task_id, seq)
);
CREATE INDEX origin_inbox_order ON origin_inbox(task_id, seq);
CREATE INDEX origin_inbox_retention ON origin_inbox(settled_at, task_id, seq);

CREATE TABLE executor_event_receipts (
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_digest TEXT NOT NULL,
    result_json TEXT NOT NULL,
    terminal_callback INTEGER NOT NULL CHECK (terminal_callback IN (0, 1)),
    {RECEIPT_ACKNOWLEDGED_AT},
    PRIMARY KEY (task_id, seq)
);

CREATE TABLE origin_event_receipts (
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_digest TEXT NOT NULL,
    delivery_json TEXT NOT NULL,
    terminal_callback INTEGER NOT NULL CHECK (terminal_callback IN (0, 1)),
    {RECEIPT_SETTLED_AT},
    PRIMARY KEY (task_id, seq)
);

CREATE TABLE cancellation_requests (
    task_id TEXT PRIMARY KEY,
    request_json TEXT NOT NULL
);

CREATE TABLE executor_cancellations (
    cancellation_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    {CANCELLATION_SETTLED_AT}
);
CREATE INDEX executor_cancellations_task ON executor_cancellations(task_id);

CREATE TABLE message_attempts (
    message_id TEXT PRIMARY KEY,
    attempt_json TEXT NOT NULL
);

CREATE TABLE message_receipts (
    message_id TEXT PRIMARY KEY REFERENCES message_attempts(message_id),
    receipt_json TEXT NOT NULL
);

CREATE TABLE outbound_message_bindings (
    message_id TEXT PRIMARY KEY,
    binding_json TEXT NOT NULL
);

CREATE TABLE resources (
    id TEXT PRIMARY KEY,
    machine TEXT NOT NULL,
    name TEXT NOT NULL,
    device INTEGER CHECK (device IS NULL OR device >= 0),
    origin TEXT NOT NULL
        CHECK (origin IN ('manual', 'detected_fallback', 'detected_device'))
        CHECK ((origin != 'detected_fallback' OR device IS NULL)
            AND (origin != 'detected_device' OR device IS NOT NULL)),
    created_at TEXT NOT NULL,
    run_job TEXT,
    run_task TEXT UNIQUE REFERENCES tasks(id),
    run_number INTEGER CHECK (run_number IS NULL OR run_number >= 1),
    run_step INTEGER CHECK (run_step IS NULL OR run_step >= 0),
    run_resume INTEGER CHECK (run_resume IN (0, 1)),
    run_phase TEXT
        CHECK (run_phase IN ('launching', 'executing', 'stopping', 'cleaning', 'attention')),
    run_reserved_at TEXT,
    run_started_at TEXT,
    run_stop_cause TEXT CHECK (run_stop_cause IN ('yield', 'restart', 'user_cancel')),
    run_stop_requested_at TEXT,
    run_cleanup_attempt INTEGER CHECK (run_cleanup_attempt IS NULL OR run_cleanup_attempt >= 1),
    run_attention_id TEXT UNIQUE,
    run_attention_failure TEXT,
    {RESOURCE_LABEL},
    {RESOURCE_GPU_UUID},
    {RESOURCE_CI_CLASS},
    {RESOURCE_CI_SLOT},
    {RESOURCE_CI_RETIRED},
    UNIQUE (machine, name),
    UNIQUE (id, machine),
    FOREIGN KEY (run_job, machine) REFERENCES resource_jobs(id, machine),
    CHECK ((run_phase IS NULL) = (run_job IS NULL)),
    CHECK ((run_phase IS NULL) = (run_task IS NULL)),
    CHECK ((run_phase IS NULL) = (run_number IS NULL)),
    CHECK ((run_phase IS NULL) = (run_step IS NULL)),
    CHECK ((run_phase IS NULL) = (run_resume IS NULL)),
    CHECK ((COALESCE(run_phase, '') = 'launching') = (run_reserved_at IS NOT NULL)),
    CHECK (CASE COALESCE(run_phase, '')
        WHEN 'executing' THEN run_started_at IS NOT NULL
        WHEN 'stopping' THEN 1
        ELSE run_started_at IS NULL
    END),
    CHECK ((COALESCE(run_phase, '') = 'stopping') = (run_stop_cause IS NOT NULL)),
    CHECK ((COALESCE(run_phase, '') = 'stopping') = (run_stop_requested_at IS NOT NULL)),
    CHECK ((COALESCE(run_phase, '') = 'cleaning') = (run_cleanup_attempt IS NOT NULL)),
    CHECK ((COALESCE(run_phase, '') = 'attention') = (run_attention_id IS NOT NULL)),
    CHECK ((COALESCE(run_phase, '') = 'attention') = (run_attention_failure IS NOT NULL))
);
CREATE UNIQUE INDEX resources_device ON resources(machine, device) WHERE device IS NOT NULL;
CREATE UNIQUE INDEX resources_run_job ON resources(run_job) WHERE run_job IS NOT NULL;

CREATE TABLE resource_jobs (
    id TEXT PRIMARY KEY,
    machine TEXT NOT NULL,
    origin_machine TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    spec_digest TEXT NOT NULL,
    env_path TEXT NOT NULL,
    env_home TEXT NOT NULL,
    target_resource TEXT,
    priority INTEGER NOT NULL CHECK (priority IN (0, 1, 2)),
    position INTEGER CHECK (position IS NULL OR position >= 1),
    state TEXT NOT NULL
        CHECK (state IN ('queued', 'active', 'succeeded', 'failed', 'cancelled')),
    active_resource TEXT,
    failed_run TEXT REFERENCES tasks(id),
    step INTEGER NOT NULL CHECK (step >= 0),
    resume INTEGER CHECK (resume IN (0, 1)),
    last_run_number INTEGER NOT NULL CHECK (last_run_number >= 0),
    event_seq INTEGER NOT NULL CHECK (event_seq >= 0),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    {JOB_ORIGIN_PROTOCOL},
    {JOB_ACKNOWLEDGED_SEQ},
    UNIQUE (id, machine),
    FOREIGN KEY (target_resource, machine) REFERENCES resources(id, machine),
    FOREIGN KEY (active_resource, machine) REFERENCES resources(id, machine),
    CHECK ((state IN ('queued', 'active')) = (position IS NOT NULL)),
    CHECK ((state = 'active') = (active_resource IS NOT NULL)),
    CHECK ((state = 'failed') = (failed_run IS NOT NULL)),
    CHECK ((state = 'queued') = (resume IS NOT NULL)),
    CHECK (
        target_resource IS NULL OR active_resource IS NULL OR active_resource = target_resource
    )
);
CREATE UNIQUE INDEX resource_jobs_slot
    ON resource_jobs(machine, priority, position) WHERE position IS NOT NULL;

CREATE TABLE resource_job_events (
    job_id TEXT NOT NULL REFERENCES resource_jobs(id),
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    suppressed_at TEXT,
    PRIMARY KEY (job_id, seq)
);

CREATE TABLE resource_operations (
    id TEXT PRIMARY KEY,
    machine TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ({OPERATION_KINDS})),
    content_digest TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE resource_blocked_notices (
    id INTEGER PRIMARY KEY,
    machine TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES resource_jobs(id),
    blocked_since TEXT NOT NULL,
    notified_at TEXT,
    ended_at TEXT
);
CREATE UNIQUE INDEX resource_blocked_notices_open
    ON resource_blocked_notices(machine) WHERE ended_at IS NULL;

CREATE TABLE resource_run_history (
    task_id TEXT PRIMARY KEY REFERENCES tasks(id),
    resource_id TEXT NOT NULL REFERENCES resources(id),
    stop_cause TEXT,
    cleanup_json TEXT,
    {RUN_GPU_UUID},
    {RUN_GPU_SUMMARY},
    {RUN_HOST_PEAK}
);

CREATE TABLE resource_job_routes (
    job_id TEXT PRIMARY KEY,
    route_json TEXT NOT NULL,
    accepted_seq INTEGER NOT NULL DEFAULT 0 CHECK (accepted_seq >= 0),
    settled_seq INTEGER NOT NULL DEFAULT 0 CHECK (settled_seq >= 0 AND settled_seq <= accepted_seq),
    {JOB_ROUTE_CREATED_AT}
);

CREATE TABLE resource_job_inbox (
    job_id TEXT NOT NULL REFERENCES resource_job_routes(job_id),
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_json TEXT NOT NULL,
    suppressed_at TEXT,
    PRIMARY KEY (job_id, seq)
);
{CHAIN_TABLES}
{TASK_USAGE_TABLE}
{THREAD_WATCH_TABLES}
{DETECTED_GPUS_TABLE}
{GPU_IDLE_TABLES}
{LEASE_IDLE_TABLE}
{SERVICES_TABLE}
{CI_TABLES}
{SLEEP_HOLDS_TABLE}
{THREAD_LINEAGE_TABLE}
{THREAD_LINEAGE_DETACH}
{THREAD_REPORTS_TABLE}
{PRUNED_OUTPUTS_TABLE}
{POOL_TABLES}
{SCHEDULED_MESSAGES_TABLE}";

#[cfg(test)]
mod tests {
    /// Where versions 1 through 30 kept each job's acknowledged event
    const JOB_DELIVERY_TABLE_V30: &str = "
CREATE TABLE resource_job_delivery (
    job_id TEXT PRIMARY KEY REFERENCES resource_jobs(id),
    acknowledged_seq INTEGER NOT NULL CHECK (acknowledged_seq >= 0)
);";

    use rusqlite::Connection;
    use tempfile::tempdir;

    use super::{SCHEMA_VERSION, migrate, schema};
    use crate::error::AppError;
    use crate::store::Store;

    fn user_version(conn: &Connection) -> i64 {
        conn.pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap()
    }

    fn table_names(conn: &Connection) -> Vec<String> {
        let mut statement = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn a_fresh_database_starts_at_the_current_version_and_reopens_unchanged() {
        let directory = tempdir().unwrap();
        let path = directory.path().join(crate::home::DB_NAME);
        drop(Store::open(&path).unwrap());

        let conn = Connection::open(&path).unwrap();
        assert_eq!(user_version(&conn), SCHEMA_VERSION);
        let tables = table_names(&conn);
        for table in ["tasks", "origin_routes", "executor_outbox", "resource_jobs"] {
            assert!(
                tables.iter().any(|name| name == table),
                "{table}: {tables:?}"
            );
        }
        drop(conn);

        drop(Store::open(&path).unwrap());
        let conn = Connection::open(&path).unwrap();
        assert_eq!(user_version(&conn), SCHEMA_VERSION);
        assert_eq!(table_names(&conn), tables);
    }

    #[test]
    fn a_database_from_a_newer_build_is_refused_and_left_unchanged() {
        let directory = tempdir().unwrap();
        let path = directory.path().join(crate::home::DB_NAME);
        let newer = SCHEMA_VERSION + 1;
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE future (id INTEGER PRIMARY KEY);")
            .unwrap();
        conn.pragma_update(None, "user_version", newer).unwrap();
        drop(conn);

        let Err(error) = Store::open(&path) else {
            panic!("a newer schema must be refused");
        };
        assert!(
            matches!(
                error,
                AppError::SchemaTooNew { found, supported }
                    if found == newer && supported == SCHEMA_VERSION
            ),
            "{error:?}"
        );
        assert_eq!(error.code(), "schema_too_new");

        let conn = Connection::open(&path).unwrap();
        assert_eq!(user_version(&conn), newer);
        assert_eq!(table_names(&conn), ["future"]);
    }

    fn columns(conn: &Connection, table: &str) -> Vec<String> {
        let mut statement = conn
            .prepare(&format!(
                "SELECT name FROM pragma_table_info('{table}') ORDER BY name"
            ))
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn a_version_1_database_migrates_to_the_fresh_schema_and_keeps_its_reports() {
        let fresh = Connection::open_in_memory().unwrap();
        migrate(&fresh).unwrap();

        // version 1 is the current schema without what version 2 added
        let v1 = schema()
            .replace(&super::poll_indexes(), "")
            .replace(&super::wakeup_indexes(), "")
            .replace(&format!(",\n    {}", super::JOB_ACKNOWLEDGED_SEQ), "")
            .replace(
                &format!(",\n    {}\n)", super::CANCELLATION_SETTLED_AT),
                "\n)",
            )
            .replace(&format!(",\n    {}", super::ROUTE_MEM_PEAK), "")
            .replace(&format!(",\n    {}", super::ROUTE_LOWERED_PEAK), "")
            .replace(&format!(",\n    {}", super::ROUTE_PRIORITY), "")
            .replace(&format!(",\n    {}", super::ROUTE_GATE_HOLD), "")
            .replace(&format!(",\n    {}", super::TASK_MEMORY_REVIEW), "")
            .replace(&format!(",\n    {}", super::REPORT_WAITING_ON), "")
            .replace(&format!(",\n    {}", super::REPORT_NOTES), "")
            .replace(&format!(",\n    {}", super::ROUTE_WAIT_FOR_MACHINE), "")
            .replace(&format!(",\n    {}", super::ROUTE_COALESCE_KEY), "")
            .replace(super::ROUTE_COALESCE_INDEX, "")
            .replace(&format!(",\n    {}", super::ROUTE_AFTER_RULE), "")
            .replace(super::CHAIN_TABLES, "")
            .replace(super::TASK_USAGE_TABLE, "")
            .replace(super::THREAD_WATCH_TABLES, "")
            .replace(&format!(",\n    {}", super::RESOURCE_LABEL), "")
            .replace(&format!(",\n    {}", super::RESOURCE_GPU_UUID), "")
            .replace(&format!(",\n    {}", super::RUN_GPU_SUMMARY), "")
            .replace(&format!(",\n    {}", super::RUN_HOST_PEAK), "")
            .replace(&format!(",\n    {}", super::RUN_GPU_UUID), "")
            .replace(super::DETECTED_GPUS_TABLE, "")
            .replace(&format!(",\n    {}", super::JOB_ORIGIN_PROTOCOL), "")
            .replace(super::GPU_IDLE_TABLES, "")
            .replace(super::LEASE_IDLE_TABLE, "")
            .replace(super::SERVICES_TABLE, "")
            .replace(&format!(",\n    {}", super::RESOURCE_CI_CLASS), "")
            .replace(&format!(",\n    {}", super::RESOURCE_CI_SLOT), "")
            .replace(&format!(",\n    {}", super::RESOURCE_CI_RETIRED), "")
            .replace(super::CI_TABLES, "")
            .replace(super::SLEEP_HOLDS_TABLE, "")
            .replace(super::THREAD_LINEAGE_TABLE, "")
            .replace(super::THREAD_LINEAGE_DETACH, "")
            .replace(super::THREAD_REPORTS_TABLE, "")
            .replace(super::PRUNED_OUTPUTS_TABLE, "")
            .replace(super::POOL_TABLES, "")
            .replace(super::SCHEDULED_MESSAGES_TABLE, "")
            // `executor_outbox` and `origin_inbox` have columns of the same text
            .replace(
                &format!("(0, 1)),\n    {},", super::RECEIPT_ACKNOWLEDGED_AT),
                "(0, 1)),",
            )
            .replace(
                &format!("(0, 1)),\n    {},", super::RECEIPT_SETTLED_AT),
                "(0, 1)),",
            )
            // the last column of its table, unlike the `created_at` of tasks
            .replace(&format!(",\n    {}\n)", super::JOB_ROUTE_CREATED_AT), "\n)");
        let old = Connection::open_in_memory().unwrap();
        old.execute_batch(&v1).unwrap();
        old.execute_batch(JOB_DELIVERY_TABLE_V30).unwrap();
        assert!(!columns(&old, "reports").contains(&"notes".to_string()));
        old.pragma_update(None, "user_version", 1).unwrap();
        old.execute_batch(
            "INSERT INTO tasks (id,thread_id,name,workload_json,cwd,timeout_secs,env_path,
                 env_home,binary,status,created_at,updated_at,process_group_exit_evidence)
             VALUES ('t','th','n','{}','/','1','/','/','/b','running','x','x','unconfirmed');
             INSERT INTO reports (task_id,seq,outcome,summary,reported_at)
             VALUES ('t',1,'blocked','old','x');
             INSERT INTO resource_job_routes (job_id,route_json) VALUES ('j','{}');",
        )
        .unwrap();

        migrate(&old).unwrap();
        assert_eq!(user_version(&old), SCHEMA_VERSION);
        assert_eq!(table_names(&old), table_names(&fresh));
        for table in [
            "reports",
            "origin_routes",
            "task_chains",
            "chain_runs",
            "resource_job_routes",
            "task_usage",
            "resources",
            "resource_run_history",
            "detected_gpus",
            "resource_jobs",
            "resource_operations",
            "resource_gpu_idle_attempts",
            "resource_gpu_idle_controls",
            "services",
            "sleep_holds",
            "thread_lineage",
            "thread_reports",
            "executor_event_receipts",
            "origin_event_receipts",
            "cancellation_requests",
            "executor_cancellations",
        ] {
            assert_eq!(columns(&old, table), columns(&fresh, table), "{table}");
        }
        let kept: String = old
            .query_row("SELECT summary FROM reports WHERE task_id='t'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(kept, "old");
        // a job running at the upgrade is dated then, not left undated
        let dated: Option<String> = old
            .query_row(
                "SELECT created_at FROM resource_job_routes WHERE job_id='j'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(dated.unwrap().ends_with('Z'));
        // a waiting report must carry its targets and notes
        assert!(
            old.execute(
                "INSERT INTO reports (task_id,seq,outcome,summary,reported_at)
                 VALUES ('t',2,'waiting','w','x')",
                [],
            )
            .is_err()
        ); // the rebuilt operations table takes a manual preempt
        old.execute(
            "INSERT INTO resource_operations
                 (id,machine,kind,content_digest,result_json,created_at)
             VALUES ('o','m','preempt','d','{}','x')",
            [],
        )
        .unwrap();
    }

    #[test]
    fn a_context_watch_saved_before_conditions_still_reads() {
        use crate::thread_watch::{ThreadWatch, Threshold, WatchCondition};

        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        // version 12 had no lease guard, services, CI slots, memory peaks,
        // sleep holds, or child-thread links
        conn.execute_batch(
            "ALTER TABLE tasks DROP COLUMN memory_review; DROP TABLE pruned_outputs; DROP TABLE pool_machines; DROP TABLE pools;
             ALTER TABLE executor_event_receipts DROP COLUMN acknowledged_at;
             ALTER TABLE origin_event_receipts DROP COLUMN settled_at;
             DROP TABLE thread_reports; DROP TABLE thread_lineage;
             ALTER TABLE origin_routes DROP COLUMN lowered_peak_mib;
             ALTER TABLE origin_routes DROP COLUMN priority;
             ALTER TABLE origin_routes DROP COLUMN mem_peak_mib;
             DROP TABLE sleep_holds;
             DROP TABLE lease_idle_trips; DROP TABLE services;
             DROP TABLE ci_drain; DROP TABLE ci_run_timeouts; DROP TABLE ci_job_timings;
             ALTER TABLE resources DROP COLUMN ci_retired;
             ALTER TABLE resources DROP COLUMN ci_slot;
             ALTER TABLE resources DROP COLUMN ci_class;",
        )
        .unwrap();
        conn.pragma_update(None, "user_version", 12).unwrap();
        // the shape version 12 saved: `threshold` where `condition` is now
        let old = serde_json::json!({
            "id": "01a1c0f8-575f-75f7-8f4b-a012f78dedeb",
            "caller": "4d9345d7-e506-40af-8d67-78de08bc397f",
            "callback": {
                "env": { "path": "/bin", "home": "/tmp" },
                "cwd": "/tmp",
                "codex": { "type": "available", "path": "/bin/true" },
            },
            "target": { "type": "t3", "machine": "01a0d117-07b3-76a8-ad09-60bf243f0014", "t3_thread": "child" },
            "reference": "thread_child",
            "title": null,
            "threshold": { "unit": "tokens", "value": 150_000 },
            "action": "compact",
            "once": false,
            "created_at": "2026-11-08T12:00:00Z",
        });
        conn.execute(
            "INSERT INTO thread_watches
             (id, caller_thread, watch_key, watch_json, armed, event_seq, created_at)
             VALUES ('w', 'c', 'k', ?1, 1, 0, 'x')",
            [old.to_string()],
        )
        .unwrap();

        migrate(&conn).unwrap();
        let json: String = conn
            .query_row("SELECT watch_json FROM thread_watches", [], |row| {
                row.get(0)
            })
            .unwrap();
        let watch: ThreadWatch = serde_json::from_str(&json).unwrap();
        assert_eq!(
            watch.condition,
            WatchCondition::ContextAbove(Threshold::Tokens(150_000))
        );
    }

    #[test]
    fn a_report_saved_before_follow_ups_becomes_report_zero_of_its_link() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        conn.execute_batch(&format!(
            "ALTER TABLE tasks DROP COLUMN memory_review; DROP TABLE thread_reports;
             DROP TABLE pruned_outputs; DROP TABLE pool_machines; DROP TABLE pools; ALTER TABLE thread_lineage DROP COLUMN detached_at;
             ALTER TABLE executor_event_receipts DROP COLUMN acknowledged_at;
             ALTER TABLE origin_event_receipts DROP COLUMN settled_at; ALTER TABLE origin_routes DROP COLUMN priority; {}",
            super::THREAD_REPORTS_V20
        ))
        .unwrap();
        conn.pragma_update(None, "user_version", 20).unwrap();
        conn.execute_batch(
            "INSERT INTO thread_lineage (id, parent_machine, parent_thread, child_machine,
                 child_thread, report_message_id, created_at)
             VALUES ('l', 'pm', 'p', 'cm', 'c', 'm', 'x');
             INSERT INTO thread_reports (link_id, body, source_session, run_id, stage,
                 created_at, sent_at, settled_at)
             VALUES ('l', 'done', 's', 'run-1', 'settled', 'x', 'y', 'z');",
        )
        .unwrap();

        migrate(&conn).unwrap();
        let kept: (u32, String, String) = conn
            .query_row(
                "SELECT seq, body, stage FROM thread_reports WHERE link_id = 'l'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(kept, (0, "done".into(), "settled".into()));
        let follow_up = |seq: u32, run: &str| {
            conn.execute(
                "INSERT INTO thread_reports (link_id, seq, body, source_session, run_id, stage,
                     created_at)
                 VALUES ('l', ?1, 'more', 's', ?2, 'sending', 'x')",
                rusqlite::params![seq, run],
            )
        };
        // one report per run, numbered after the first
        assert!(follow_up(1, "run-1").is_err());
        follow_up(1, "run-2").unwrap();
        assert!(follow_up(1, "run-3").is_err());
    }

    #[test]
    fn a_service_saved_before_standing_services_keeps_its_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        {
            let conn = Connection::open(&path).unwrap();
            migrate(&conn).unwrap();
            conn.execute_batch(&format!(
                "DROP TABLE services; {}",
                super::SERVICES_TABLE_V15
            ))
            .unwrap();
            conn.pragma_update(None, "user_version", 26).unwrap();
            let service = serde_json::json!({
                "id": "01a1c0f8-575f-75f7-8f4b-a012f78dedeb",
                "name": "api",
                "owner": "4d9345d7-e506-40af-8d67-78de08bc397f",
                "callback": {
                    "env": { "path": "/bin", "home": "/tmp" },
                    "cwd": "/tmp",
                    "codex": { "type": "available", "path": "/bin/true" },
                },
                "cwd": "/tmp",
                "command": ["pnpm", "dev"],
                "readiness": { "kind": "spawned" },
                "ready_timeout": "2m",
                "max": "12h",
                "created_at": "2026-11-08T12:00:00Z",
            });
            conn.execute(
                "INSERT INTO services (id, owner_thread, service_json, created_at, stop_request)
                 VALUES (?1, ?2, ?3, 'x', 'owner_done')",
                rusqlite::params![
                    service["id"].as_str(),
                    service["owner"].as_str(),
                    service.to_string()
                ],
            )
            .unwrap();
        }

        let store = crate::store::Store::open_migrating(&path).unwrap();
        let records = store.service_records(None, false).unwrap();
        assert_eq!(records.len(), 1);
        let owned = records[0].service.owned().unwrap();
        assert_eq!(
            owned.owner.to_string(),
            "4d9345d7-e506-40af-8d67-78de08bc397f"
        );
        assert_eq!(
            records[0].stop_request,
            Some(crate::service::StopRequest::OwnerDone)
        );
        let fresh = Connection::open_in_memory().unwrap();
        migrate(&fresh).unwrap();
        let conn = Connection::open(&path).unwrap();
        assert_eq!(columns(&conn, "services"), columns(&fresh, "services"));
        // a row has an owner or a standing name, never both or neither
        for (owner, standing) in [(Some("o"), Some("s")), (None, None)] {
            assert!(
                conn.execute(
                    "INSERT INTO services (id, owner_thread, standing, service_json, created_at)
                     VALUES ('n', ?1, ?2, '{}', 'x')",
                    rusqlite::params![owner, standing],
                )
                .is_err()
            );
        }
        conn.execute(
            "INSERT INTO services (id, standing, service_json, created_at, stop_request)
             VALUES ('n', 'watcher', '{}', 'x', 'reconciled')",
            [],
        )
        .unwrap();
    }

    #[test]
    fn migrate_is_a_no_op_at_the_current_version() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        let tables = table_names(&conn);
        migrate(&conn).unwrap();
        assert_eq!(table_names(&conn), tables);
        assert_eq!(user_version(&conn), SCHEMA_VERSION);
    }

    fn plan(conn: &Connection, sql: &str) -> String {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        // the plan does not depend on the bound values
        let unbound = vec![rusqlite::types::Null; statement.parameter_count()];
        statement
            .query_map(rusqlite::params_from_iter(unbound), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .join("\n")
    }

    #[test]
    fn the_polled_queries_read_their_partial_indexes_after_an_upgrade() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        conn.execute_batch(
            "DROP INDEX origin_routes_held;
             DROP INDEX resource_job_routes_owed;
             DROP INDEX resource_job_routes_unsettled;",
        )
        .unwrap();
        conn.pragma_update(None, "user_version", 27).unwrap();
        migrate(&conn).unwrap();

        let held = crate::store::dependency::dependent_routes_sql(super::HELD_ROUTE);
        assert!(plan(&conn, &held).contains("USING INDEX origin_routes_held"));
        let owed = crate::store::queue::delivery::held_job_routes_sql();
        assert!(plan(&conn, &owed).contains("USING INDEX resource_job_routes_owed"));
        let inbox = crate::store::queue::delivery::pending_job_inbox_sql();
        assert!(plan(&conn, &inbox).contains("USING INDEX resource_job_routes_unsettled"));
    }

    /// A version 30 database: the version 31 columns and indexes stripped,
    /// and acknowledgements kept in `resource_job_delivery`
    fn version_30() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        conn.execute_batch(
            "DROP INDEX resource_jobs_outbox;
             DROP INDEX cancellation_requests_pending;
             DROP INDEX executor_cancellations_pending;
             DROP INDEX executor_cancellations_settled;
             DROP INDEX origin_inbox_unsettled;
             DROP INDEX origin_routes_owed;
             DROP INDEX origin_routes_unknown;
             DROP INDEX resource_job_routes_created;
             DROP INDEX tasks_worker_threads;
             ALTER TABLE resource_jobs DROP COLUMN acknowledged_seq;
             ALTER TABLE executor_cancellations DROP COLUMN settled_at;",
        )
        .unwrap();
        conn.execute_batch(JOB_DELIVERY_TABLE_V30).unwrap();
        conn.pragma_update(None, "user_version", 30).unwrap();
        conn
    }

    fn index_names(conn: &Connection) -> Vec<String> {
        let mut statement = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='index' ORDER BY name")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn the_idle_loops_read_partial_indexes_after_an_upgrade_from_version_30() {
        let conn = version_30();
        migrate(&conn).unwrap();
        let fresh = Connection::open_in_memory().unwrap();
        migrate(&fresh).unwrap();
        assert_eq!(index_names(&conn), index_names(&fresh));

        let cases = [
            (
                crate::store::queue::delivery::pending_job_outbox_sql(),
                "SCAN j USING INDEX resource_jobs_outbox",
            ),
            (
                crate::store::cancellation::pending_requests_sql(),
                "SCAN cancellation_requests USING INDEX cancellation_requests_pending",
            ),
            (
                crate::store::cancellation::pending_receipts_sql(),
                "SCAN executor_cancellations USING INDEX executor_cancellations_pending",
            ),
            (
                crate::store::events::inbox::pending_inbox_tasks_sql(),
                "USING INDEX origin_inbox_unsettled",
            ),
            (
                crate::store::thread_watch::worker_threads_sql(),
                "USING COVERING INDEX tasks_worker_threads",
            ),
            (
                crate::store::identity::owed_routes_sql(),
                "USING INDEX origin_routes_owed",
            ),
            (
                crate::store::identity::unknown_routes_sql(),
                "USING INDEX origin_routes_unknown",
            ),
            (
                crate::store::service::service_records_sql(true, false),
                "USING INDEX services_live",
            ),
            (
                crate::store::service::service_records_sql(false, false),
                "USING INDEX services_live",
            ),
        ];
        for (sql, expected) in cases {
            let plan = plan(&conn, &sql);
            assert!(plan.contains(expected), "{expected}:\n{plan}\n{sql}");
            // a scan reads only a partial index, never a whole table
            assert!(
                !plan
                    .lines()
                    .any(|step| step.starts_with("SCAN ") && !step.contains(" USING ")),
                "{plan}\n{sql}"
            );
        }
    }

    #[test]
    fn version_31_moves_job_acknowledgements_and_dates_settled_receipts() {
        let conn = version_30();
        conn.execute_batch(
            "INSERT INTO cancellation_requests (task_id, request_json) VALUES
                 ('t1', '{\"delivery\":{\"state\":\"pending\"}}'),
                 ('t2', '{\"delivery\":{\"state\":\"acknowledged\"}}');
             INSERT INTO resource_jobs (id,machine,origin_machine,thread_id,spec_json,
                 spec_digest,env_path,env_home,priority,state,step,last_run_number,
                 event_seq,created_at,updated_at)
             VALUES ('j1','m','o','th','{}','d','/','/',1,'succeeded',0,1,3,'x','x'),
                    ('j2','m','o','th','{}','d','/','/',1,'succeeded',0,1,2,'x','x');
             INSERT INTO resource_job_delivery (job_id, acknowledged_seq)
             VALUES ('j1', 3), ('j2', 1);
             INSERT INTO executor_cancellations (cancellation_id, task_id, receipt_json) VALUES
                 ('c1', 't1', '{\"state\":{\"state\":\"pending_application\"}}'),
                 ('c2', 't2', '{\"state\":{\"state\":\"applied\"}}');",
        )
        .unwrap();

        migrate(&conn).unwrap();
        assert_eq!(user_version(&conn), SCHEMA_VERSION);
        assert!(!table_names(&conn).contains(&"resource_job_delivery".to_string()));
        let acknowledged: Vec<(String, i64)> = conn
            .prepare("SELECT id, acknowledged_seq FROM resource_jobs ORDER BY id")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(acknowledged, [("j1".into(), 3), ("j2".into(), 1)]);
        let owing: Vec<String> = conn
            .prepare(&format!(
                "SELECT id FROM resource_jobs WHERE {}",
                super::UNACKNOWLEDGED_JOB
            ))
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(owing, ["j2"]);

        let settled: Vec<(String, Option<String>)> = conn
            .prepare(
                "SELECT cancellation_id, settled_at FROM executor_cancellations
                 ORDER BY cancellation_id",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(settled[0], ("c1".into(), None));
        assert_eq!(settled[1].0, "c2");
        assert!(settled[1].1.as_deref().is_some_and(|at| at.ends_with('Z')));
        // a requester's record is the saved answer to a repeated cancel, so
        // nothing dates it for pruning
        assert!(!columns(&conn, "cancellation_requests").contains(&"settled_at".to_string()));
    }

    #[test]
    fn version_32_adds_host_peaks_to_runs_and_keeps_earlier_runs() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = OFF;
             ALTER TABLE resource_run_history DROP COLUMN host_peak_bytes;
             INSERT INTO resource_run_history (task_id, resource_id) VALUES ('t1', 'r1');",
        )
        .unwrap();
        // the bare row has no task or resource behind it, so the migrated
        // CHECK alone is what refuses a negative peak below
        conn.pragma_update(None, "user_version", 31).unwrap();

        migrate(&conn).unwrap();
        assert_eq!(user_version(&conn), SCHEMA_VERSION);
        let fresh = Connection::open_in_memory().unwrap();
        migrate(&fresh).unwrap();
        assert_eq!(
            columns(&conn, "resource_run_history"),
            columns(&fresh, "resource_run_history")
        );
        let peak: Option<i64> = conn
            .query_row(
                "SELECT host_peak_bytes FROM resource_run_history WHERE task_id = 't1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(peak, None);
        assert!(
            conn.execute(
                "UPDATE resource_run_history SET host_peak_bytes = -1 WHERE task_id = 't1'",
                [],
            )
            .is_err()
        );
    }

    #[test]
    fn version_33_adds_gate_holds_and_reads_earlier_routes_as_not_held_there() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        conn.execute_batch(
            "ALTER TABLE origin_routes DROP COLUMN gate_hold;
             INSERT INTO origin_routes (request_id, task_id, route_json) VALUES ('q1', 't1', '{}');",
        )
        .unwrap();
        conn.pragma_update(None, "user_version", 32).unwrap();

        migrate(&conn).unwrap();
        assert_eq!(user_version(&conn), SCHEMA_VERSION);
        let fresh = Connection::open_in_memory().unwrap();
        migrate(&fresh).unwrap();
        assert_eq!(
            columns(&conn, "origin_routes"),
            columns(&fresh, "origin_routes")
        );
        let held: i64 = conn
            .query_row(
                "SELECT gate_hold FROM origin_routes WHERE task_id = 't1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(held, 0);
        assert!(
            conn.execute(
                "UPDATE origin_routes SET gate_hold = 2 WHERE task_id = 't1'",
                []
            )
            .is_err()
        );
    }
}
