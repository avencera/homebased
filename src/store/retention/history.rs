//! Bounded retention pruning of terminal, settled, unreferenced SQLite history
//!
//! Each category runs in small `BEGIN IMMEDIATE` batches in strict foreign-key
//! and logical-reference order:
//! 1. `thread_lineage` + `thread_reports` (releases `report_message_id` refs)
//! 2. `thread_watches` + `thread_watch_events`
//! 3. `task_chains` + `chain_runs` (atomic closed-chain cleanup before tasks)
//! 4. `resource_jobs` + job child tables (releases `failed_run` FK to `tasks`)
//! 5. `resource_job_routes` + `resource_job_inbox`
//! 6. `resource_operations` + orphaned queue timing/trip/timeout rows
//! 7. `tasks` + task child & logical tables
//! 8. Remote-only / orphan task routes, identities, receipts, cancellations, tombstones
//! 9. `scheduled_messages`, `message_receipts`, `message_attempts`, `outbound_message_bindings`

use std::collections::HashSet;

use chrono::{DateTime, TimeDelta, Utc};
use rusqlite::{Connection, params};
use serde_json::Value;
use uuid::{Uuid, Version};

use super::{OPEN_CHAINS, TERMINAL_TASK, column, job_facts, job_route_facts, uuids_in};
use crate::error::AppError;
use crate::queue::delivery::{JobRoute, JobSubmission};
use crate::store::identity::JOB_WAIT_LIMIT;
use crate::store::schema::{
    OWED_JOB_ROUTE, OWED_ROUTE, PENDING_CANCELLATION_REQUEST, UNACKNOWLEDGED_JOB,
};
use crate::store::{Store, fmt_time, parse_time};

/// Maximum primary records pruned in a single write transaction
const HISTORY_BATCH_SIZE: usize = 128;

/// Maximum batches per category in one retention pass so large backlogs drain
/// across passes without monopolizing the database
const HISTORY_MAX_BATCHES: usize = 16;

/// Summary of one bounded history-pruning pass
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HistoryPruneReport {
    /// Total rows deleted (or eligible in dry-run)
    pub(crate) total: usize,
    /// Whether any category reached its per-pass batch cap and has more rows
    pub(crate) has_more: bool,
}

impl HistoryPruneReport {
    fn absorb(&mut self, rows: usize, hit_cap: bool) {
        self.total = self.total.saturating_add(rows);
        self.has_more |= hit_cap;
    }
}

/// Shared age cutoffs for one history-pruning pass
struct Cutoffs {
    cutoff: DateTime<Utc>,
    /// `cutoff + 1s` formatted with milliseconds so SQL string comparisons never
    /// exclude a valid RFC 3339 UTC timestamp with differing fractional digits
    sql: String,
    /// Upper-bound canonical UUIDv7 string for `cutoff`, matching any UUIDv7
    /// created at or before `cutoff`
    v7_max: Option<String>,
    /// Cutoff for accepted remote job routes that never received a final event
    orphan_job_cutoff: DateTime<Utc>,
}

impl Cutoffs {
    fn new(cutoff: DateTime<Utc>, now: DateTime<Utc>) -> Self {
        Self {
            cutoff,
            sql: fmt_time(cutoff + TimeDelta::seconds(1)),
            v7_max: uuid_v7_max_at(cutoff),
            orphan_job_cutoff: cutoff.min(now - JOB_WAIT_LIMIT),
        }
    }
}

/// One batch-pruning step returning `(deleted_rows, batch_was_full)`
type BatchPruner = fn(&Connection, &Cutoffs, usize) -> Result<(usize, bool), AppError>;

impl Store {
    /// Prune terminal, settled, unreferenced historical rows older than `cutoff`
    /// in bounded batches
    ///
    /// When `dry_run` is true, counts eligible rows inside a read transaction
    /// without taking a write lock or deleting anything
    pub(crate) fn prune_history(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
        dry_run: bool,
        stop: &dyn Fn() -> bool,
    ) -> Result<HistoryPruneReport, AppError> {
        let cutoffs = Cutoffs::new(cutoff, now);
        if dry_run {
            return self.plan_history_prune(&cutoffs, stop);
        }

        let mut report = HistoryPruneReport::default();
        let steps: [BatchPruner; 9] = [
            prune_lineage_batch,
            prune_watches_batch,
            prune_chains_batch,
            prune_jobs_batch,
            prune_job_routes_batch,
            prune_operations_and_orphans_batch,
            prune_tasks_batch,
            prune_remote_task_orphans_batch,
            prune_messages_batch,
        ];

        for step in steps {
            if stop() {
                break;
            }
            for batch in 0..HISTORY_MAX_BATCHES {
                if stop() {
                    break;
                }
                let (deleted, filled) =
                    self.immediate(|| step(&self.conn, &cutoffs, HISTORY_BATCH_SIZE))?;
                let hit_cap = filled && batch + 1 == HISTORY_MAX_BATCHES;
                report.absorb(deleted, hit_cap);
                if !filled {
                    break;
                }
            }
        }
        Ok(report)
    }

    fn plan_history_prune(
        &self,
        cutoffs: &Cutoffs,
        stop: &dyn Fn() -> bool,
    ) -> Result<HistoryPruneReport, AppError> {
        self.conn.execute_batch("BEGIN DEFERRED")?;
        let planned = count_history_prune(&self.conn, cutoffs, stop);
        let end = if planned.is_ok() {
            "COMMIT"
        } else {
            "ROLLBACK"
        };
        self.conn.execute_batch(end)?;
        planned
    }
}

fn count_history_prune(
    conn: &Connection,
    cutoffs: &Cutoffs,
    stop: &dyn Fn() -> bool,
) -> Result<HistoryPruneReport, AppError> {
    let cap = HISTORY_BATCH_SIZE * HISTORY_MAX_BATCHES;
    let mut report = HistoryPruneReport::default();
    let needed = history_needed(conn)?;

    if !stop() {
        let ids = eligible_lineage_ids(conn, cutoffs, cap)?;
        let count = ids.len() + count_child_rows(conn, "thread_reports", "link_id", &ids)?;
        report.absorb(count, ids.len() >= cap);
    }
    if !stop() {
        let ids = eligible_watch_ids(conn, cutoffs, cap)?;
        let count = ids.len() + count_child_rows(conn, "thread_watch_events", "watch_id", &ids)?;
        report.absorb(count, ids.len() >= cap);
    }
    if !stop() {
        let ids = eligible_chain_ids(conn, cutoffs, &needed, cap)?;
        let count = ids.len() + count_child_rows(conn, "chain_runs", "chain_id", &ids)?;
        report.absorb(count, ids.len() >= cap);
    }
    if !stop() {
        let ids = eligible_job_ids(conn, cutoffs, &needed, cap)?;
        let mut count = ids.len();
        for (table, col) in [
            ("resource_job_events", "job_id"),
            ("resource_blocked_notices", "job_id"),
            ("resource_gpu_idle_attempts", "job_id"),
            ("resource_gpu_idle_controls", "job_id"),
            ("lease_idle_trips", "job_id"),
            ("ci_run_timeouts", "job_id"),
            ("ci_job_timings", "job_id"),
        ] {
            count += count_child_rows(conn, table, col, &ids)?;
        }
        report.absorb(count, ids.len() >= cap);
    }
    if !stop() {
        let ids = eligible_job_route_ids(conn, cutoffs, &needed, cap)?;
        let count = ids.len() + count_child_rows(conn, "resource_job_inbox", "job_id", &ids)?;
        report.absorb(count, ids.len() >= cap);
    }
    if !stop() {
        let ops = eligible_operation_ids(conn, cutoffs, cap)?;
        report.absorb(ops.len(), ops.len() >= cap);
    }
    if !stop() {
        let ids = eligible_task_ids(conn, cutoffs, &needed, cap)?;
        let mut count = ids.len();
        for (table, col) in [
            ("reports", "task_id"),
            ("task_containers", "task_id"),
            ("task_usage", "task_id"),
            ("resource_gpu_idle_attempts", "task_id"),
            ("resource_run_history", "task_id"),
            ("executor_outbox", "task_id"),
            ("executor_event_cursors", "task_id"),
            ("executor_event_routes", "task_id"),
            ("executor_event_receipts", "task_id"),
            ("executor_identities", "task_id"),
            ("executor_cancellations", "task_id"),
            ("origin_inbox", "task_id"),
            ("origin_event_receipts", "task_id"),
            ("origin_routes", "task_id"),
            ("cancellation_requests", "task_id"),
        ] {
            count += count_child_rows(conn, table, col, &ids)?;
        }
        report.absorb(count, ids.len() >= cap);
    }
    if !stop() {
        let routes = eligible_orphan_origin_routes(conn, cutoffs, &needed, cap)?;
        let idents = eligible_orphan_executor_identities(conn, cutoffs, &needed, cap)?;
        let cancels = eligible_orphan_cancellation_requests(conn, cutoffs, cap)?;
        let exec_cancels = eligible_settled_executor_cancellations(conn, cutoffs, cap)?;
        let receipts_exec = eligible_orphan_executor_receipts(conn, cutoffs, cap)?;
        let receipts_orig = eligible_orphan_origin_receipts(conn, cutoffs, cap)?;
        let tombstones = eligible_orphan_pruned_outputs(conn, cutoffs, cap)?;
        let count = routes.len()
            + idents.len()
            + cancels.len()
            + exec_cancels.len()
            + receipts_exec.len()
            + receipts_orig.len()
            + tombstones.len();
        let hit = routes.len() >= cap
            || idents.len() >= cap
            || cancels.len() >= cap
            || exec_cancels.len() >= cap
            || receipts_exec.len() >= cap
            || receipts_orig.len() >= cap
            || tombstones.len() >= cap;
        report.absorb(count, hit);
    }
    if !stop() {
        let scheduled = eligible_scheduled_messages(conn, cutoffs, cap)?;
        let receipted = eligible_receipted_messages(conn, cutoffs, cap)?;
        let attempts = eligible_unreceipted_attempts(conn, cutoffs, cap)?;
        let bindings = eligible_outbound_bindings(conn, cutoffs, cap)?;
        // each receipted message deletes both `message_receipts` and `message_attempts`
        let count = scheduled.len() + receipted.len() * 2 + attempts.len() + bindings.len();
        let hit = scheduled.len() >= cap
            || receipted.len() >= cap
            || attempts.len() >= cap
            || bindings.len() >= cap;
        report.absorb(count, hit);
    }
    Ok(report)
}

fn count_child_rows(
    conn: &Connection,
    table: &str,
    col: &str,
    ids: &[String],
) -> Result<usize, AppError> {
    if ids.is_empty() {
        return Ok(0);
    }
    let sql = format!("SELECT COUNT(*) FROM {table} WHERE {col} = ?1");
    let mut stmt = conn.prepare(&sql)?;
    let mut total = 0usize;
    for id in ids {
        let count: i64 = stmt.query_row([id], |row| row.get(0))?;
        total += usize::try_from(count).unwrap_or(0);
    }
    Ok(total)
}

/// Task and job UUIDs currently needed by live/open work (excluding unread
/// Claude usage logs, which cannot keep 90-day-old history rows forever)
fn history_needed(conn: &Connection) -> Result<HashSet<Uuid>, AppError> {
    let mut needed = HashSet::new();

    let jobs = job_facts(conn)?;
    let (_, route_after) = job_route_facts(conn, &jobs)?;
    needed.extend(route_after);

    let mut stmt = conn.prepare(
        "SELECT after_json FROM origin_routes WHERE outcome IS NULL AND after_json IS NOT NULL",
    )?;
    let lists = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for list in lists {
        if let Ok(value) = serde_json::from_str::<Value>(&list) {
            needed.extend(uuids_in(&value));
        }
    }

    let mut stmt = conn.prepare(&format!(
        "SELECT r.waiting_on FROM reports r
         WHERE r.waiting_on IS NOT NULL AND (
             r.task_id IN (SELECT id FROM tasks WHERE status IN ('queued', 'running'))
             OR r.task_id IN (SELECT task_id FROM chain_runs WHERE chain_id IN ({OPEN_CHAINS})))"
    ))?;
    let targets = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for target in targets {
        if let Ok(value) = serde_json::from_str::<Value>(&target) {
            needed.extend(uuids_in(&value));
        }
    }

    let mut stmt = conn.prepare(&format!(
        "SELECT task_id FROM chain_runs WHERE chain_id IN ({OPEN_CHAINS})"
    ))?;
    needed.extend(column(&mut stmt)?);

    let mut stmt = conn.prepare(
        "SELECT target_id FROM sleep_holds
         UNION SELECT parked_under FROM sleep_holds WHERE parked_under IS NOT NULL",
    )?;
    needed.extend(column(&mut stmt)?);

    let mut stmt = conn.prepare(
        "SELECT t.id FROM tasks t JOIN resource_jobs j ON j.id = t.resource_job_id
         WHERE j.state IN ('queued', 'active')",
    )?;
    needed.extend(column(&mut stmt)?);

    Ok(needed)
}

// -----------------------------------------------------------------------------
// 1. thread_lineage + thread_reports
// -----------------------------------------------------------------------------

fn eligible_lineage_ids(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT l.id, l.created_at, l.closed_at, l.detached_at,
                (SELECT json_extract(m.receipt_json, '$.delivered_at')
                 FROM message_receipts m WHERE m.message_id = l.report_message_id),
                (SELECT MAX(COALESCE(r.settled_at, r.sent_at, r.created_at))
                 FROM thread_reports r WHERE r.link_id = l.id)
         FROM thread_lineage l
         WHERE l.created_at <= ?1
           AND (l.closed_at IS NULL OR l.closed_at <= ?1)
           AND (l.detached_at IS NULL OR l.detached_at <= ?1)
           AND NOT EXISTS (
               SELECT 1 FROM thread_reports r
               WHERE r.link_id = l.id
                 AND (r.stage IN ('sending', 'settle_pending')
                      OR COALESCE(r.settled_at, r.sent_at, r.created_at) > ?1))
           AND (l.detached_at IS NOT NULL
                OR l.closed_at IS NOT NULL
                OR EXISTS (SELECT 1 FROM message_receipts m
                           WHERE m.message_id = l.report_message_id
                             AND json_extract(m.receipt_json, '$.delivered_at') <= ?1)
                OR EXISTS (SELECT 1 FROM thread_reports r
                           WHERE r.link_id = l.id AND r.seq = 0
                             AND r.stage IN ('sent', 'settled')))
         ORDER BY l.created_at, l.id
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut eligible = Vec::new();
    for (id, created, closed, detached, receipt_at, report_at) in rows {
        let Some(mut latest) = parse_ts(&created) else {
            continue;
        };
        let mut valid = true;
        for raw in [closed, detached, receipt_at, report_at]
            .into_iter()
            .flatten()
        {
            match parse_ts(&raw) {
                Some(ts) => latest = latest.max(ts),
                None => {
                    valid = false;
                    break;
                }
            }
        }
        if valid && latest <= cutoffs.cutoff {
            eligible.push(id);
        }
    }
    Ok(eligible)
}

fn prune_lineage_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let ids = eligible_lineage_ids(conn, cutoffs, limit)?;
    let filled = ids.len() >= limit;
    let mut deleted = 0;
    let mut del_reports = conn.prepare("DELETE FROM thread_reports WHERE link_id = ?1")?;
    let mut del_lineage = conn.prepare("DELETE FROM thread_lineage WHERE id = ?1")?;
    for id in &ids {
        deleted += del_reports.execute([id])?;
        deleted += del_lineage.execute([id])?;
    }
    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 2. thread_watches + thread_watch_events
// -----------------------------------------------------------------------------

fn eligible_watch_ids(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT w.id, w.ended_at,
                (SELECT MAX(e.settled_at) FROM thread_watch_events e WHERE e.watch_id = w.id)
         FROM thread_watches w
         WHERE w.ended_at IS NOT NULL
           AND w.ended_at <= ?1
           AND NOT EXISTS (
               SELECT 1 FROM thread_watch_events e
               WHERE e.watch_id = w.id AND (e.settled_at IS NULL OR e.settled_at > ?1))
         ORDER BY w.ended_at, w.id
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut eligible = Vec::new();
    for (id, ended_at, settled_at) in rows {
        let Some(ended) = parse_ts(&ended_at) else {
            continue;
        };
        let settled_ok = match settled_at {
            Some(raw) => parse_ts(&raw).is_some_and(|ts| ts <= cutoffs.cutoff),
            None => true,
        };
        if ended <= cutoffs.cutoff && settled_ok {
            eligible.push(id);
        }
    }
    Ok(eligible)
}

fn prune_watches_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let ids = eligible_watch_ids(conn, cutoffs, limit)?;
    let filled = ids.len() >= limit;
    let mut deleted = 0;
    let mut del_events = conn.prepare("DELETE FROM thread_watch_events WHERE watch_id = ?1")?;
    let mut del_watch = conn.prepare("DELETE FROM thread_watches WHERE id = ?1")?;
    for id in &ids {
        deleted += del_events.execute([id])?;
        deleted += del_watch.execute([id])?;
    }
    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 3. task_chains + chain_runs
// -----------------------------------------------------------------------------

fn eligible_chain_ids(
    conn: &Connection,
    cutoffs: &Cutoffs,
    needed: &HashSet<Uuid>,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let sql = format!(
        "SELECT c.id, c.updated_at FROM task_chains c
         WHERE c.updated_at <= ?1
           AND c.id NOT IN ({OPEN_CHAINS})
           AND NOT EXISTS (
               SELECT 1 FROM chain_runs cr
               WHERE cr.chain_id = c.id
                 AND (EXISTS (SELECT 1 FROM tasks t
                              WHERE t.id = cr.task_id
                                AND (t.status IN ('queued', 'running') OR t.updated_at > ?1))
                      OR EXISTS (SELECT 1 FROM resources r WHERE r.run_task = cr.task_id)
                      OR EXISTS (SELECT 1 FROM resource_jobs j WHERE j.failed_run = cr.task_id)
                      OR EXISTS (SELECT 1 FROM executor_outbox o
                                 WHERE o.task_id = cr.task_id
                                   AND (o.state = 'pending' OR o.acknowledged_at > ?1))
                      OR EXISTS (SELECT 1 FROM origin_inbox i
                                 WHERE i.task_id = cr.task_id
                                   AND (i.settled_at IS NULL OR i.settled_at > ?1))
                      OR EXISTS (SELECT 1 FROM executor_event_receipts er
                                 WHERE er.task_id = cr.task_id AND er.acknowledged_at > ?1)
                      OR EXISTS (SELECT 1 FROM origin_event_receipts er
                                 WHERE er.task_id = cr.task_id AND er.settled_at > ?1)
                      OR EXISTS (SELECT 1 FROM origin_routes r
                                 WHERE r.task_id = cr.task_id AND ({OWED_ROUTE}))
                      OR EXISTS (SELECT 1 FROM cancellation_requests cq
                                 WHERE cq.task_id = cr.task_id
                                   AND ({PENDING_CANCELLATION_REQUEST}))
                      OR EXISTS (SELECT 1 FROM executor_cancellations ec
                                 WHERE ec.task_id = cr.task_id
                                   AND (ec.settled_at IS NULL OR ec.settled_at > ?1))))
         ORDER BY c.updated_at, c.id
         LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut runs_stmt = conn.prepare("SELECT task_id FROM chain_runs WHERE chain_id = ?1")?;
    let mut eligible = Vec::new();
    for (chain_id, updated_at) in rows {
        if parse_ts(&updated_at).is_none_or(|ts| ts > cutoffs.cutoff) {
            continue;
        }
        if is_needed(&chain_id, needed) {
            continue;
        }
        let run_ids = runs_stmt
            .query_map([&chain_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        if run_ids.iter().any(|task_id| is_needed(task_id, needed)) {
            continue;
        }
        eligible.push(chain_id);
    }
    Ok(eligible)
}

fn prune_chains_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let needed = history_needed(conn)?;
    let ids = eligible_chain_ids(conn, cutoffs, &needed, limit)?;
    let filled = ids.len() >= limit;
    let mut deleted = 0;
    let mut del_runs = conn.prepare("DELETE FROM chain_runs WHERE chain_id = ?1")?;
    let mut del_chain = conn.prepare("DELETE FROM task_chains WHERE id = ?1")?;
    for id in &ids {
        deleted += del_runs.execute([id])?;
        deleted += del_chain.execute([id])?;
    }
    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 4. resource_jobs + job child tables
// -----------------------------------------------------------------------------

fn eligible_job_ids(
    conn: &Connection,
    cutoffs: &Cutoffs,
    needed: &HashSet<Uuid>,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let sql = format!(
        "SELECT j.id, j.updated_at FROM resource_jobs j
         WHERE j.state IN ('succeeded', 'failed', 'cancelled')
           AND j.updated_at <= ?1
           AND NOT ({UNACKNOWLEDGED_JOB})
           AND NOT EXISTS (SELECT 1 FROM resources r WHERE r.run_job = j.id)
           AND NOT EXISTS (SELECT 1 FROM resource_blocked_notices b
                           WHERE b.job_id = j.id AND b.ended_at IS NULL)
           AND NOT EXISTS (SELECT 1 FROM resource_job_routes r
                           WHERE r.job_id = j.id
                             AND (r.settled_seq < r.accepted_seq OR ({OWED_JOB_ROUTE})))
           AND NOT EXISTS (SELECT 1 FROM resource_job_events e
                           WHERE e.job_id = j.id AND e.created_at > ?1)
           AND NOT EXISTS (SELECT 1 FROM ci_job_timings ct
                           WHERE ct.job_id = j.id AND (ct.ended_at IS NULL OR ct.ended_at > ?1))
           AND NOT EXISTS (SELECT 1 FROM tasks t
                           WHERE t.resource_job_id = j.id AND t.status IN ('queued', 'running'))
         ORDER BY j.updated_at, j.id
         LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut eligible = Vec::new();
    for (id, updated_at) in rows {
        if !is_needed(&id, needed) && parse_ts(&updated_at).is_some_and(|ts| ts <= cutoffs.cutoff) {
            eligible.push(id);
        }
    }
    Ok(eligible)
}

fn prune_jobs_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let needed = history_needed(conn)?;
    let ids = eligible_job_ids(conn, cutoffs, &needed, limit)?;
    let filled = ids.len() >= limit;
    let mut deleted = 0;

    let mut del_events = conn.prepare("DELETE FROM resource_job_events WHERE job_id = ?1")?;
    let mut del_blocked = conn.prepare("DELETE FROM resource_blocked_notices WHERE job_id = ?1")?;
    let mut del_gpu_att =
        conn.prepare("DELETE FROM resource_gpu_idle_attempts WHERE job_id = ?1")?;
    let mut del_gpu_ctl =
        conn.prepare("DELETE FROM resource_gpu_idle_controls WHERE job_id = ?1")?;
    let mut del_lease = conn.prepare("DELETE FROM lease_idle_trips WHERE job_id = ?1")?;
    let mut del_timeout = conn.prepare("DELETE FROM ci_run_timeouts WHERE job_id = ?1")?;
    let mut del_timing = conn.prepare("DELETE FROM ci_job_timings WHERE job_id = ?1")?;
    let mut del_pruned =
        conn.prepare("DELETE FROM pruned_outputs WHERE kind = 'job' AND id = ?1")?;
    let mut del_job = conn.prepare("DELETE FROM resource_jobs WHERE id = ?1")?;

    for id in &ids {
        deleted += del_events.execute([id])?;
        deleted += del_blocked.execute([id])?;
        deleted += del_gpu_att.execute([id])?;
        deleted += del_gpu_ctl.execute([id])?;
        deleted += del_lease.execute([id])?;
        deleted += del_timeout.execute([id])?;
        deleted += del_timing.execute([id])?;
        deleted += del_pruned.execute([id])?;
        deleted += del_job.execute([id])?;
    }
    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 5. resource_job_routes + resource_job_inbox
// -----------------------------------------------------------------------------

fn eligible_job_route_ids(
    conn: &Connection,
    cutoffs: &Cutoffs,
    needed: &HashSet<Uuid>,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let sql = format!(
        "SELECT r.job_id, r.route_json, r.created_at, r.settled_seq
         FROM resource_job_routes r
         WHERE NOT EXISTS (SELECT 1 FROM resource_jobs j WHERE j.id = r.job_id)
           AND r.settled_seq >= r.accepted_seq
           AND NOT ({OWED_JOB_ROUTE})
           AND r.created_at IS NOT NULL
           AND r.created_at <= ?1
           AND NOT EXISTS (
               SELECT 1 FROM resource_job_inbox i
               WHERE i.job_id = r.job_id
                 AND json_valid(i.event_json)
                 AND json_extract(i.event_json, '$.event.at') > ?1)
         ORDER BY r.created_at, r.job_id
         LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut inbox_stmt = conn.prepare(
        "SELECT seq, json_extract(event_json, '$.event.event'), json_extract(event_json, '$.event.at')
         FROM resource_job_inbox WHERE job_id = ?1",
    )?;
    let mut eligible = Vec::new();
    for (job_id, route_json, created_at, settled_seq) in rows {
        if is_needed(&job_id, needed) {
            continue;
        }
        let Some(created) = parse_ts(&created_at) else {
            continue;
        };
        if created > cutoffs.cutoff {
            continue;
        }
        let Ok(route) = serde_json::from_str::<JobRoute>(&route_json) else {
            continue;
        };
        if matches!(
            route.submission,
            JobSubmission::Held | JobSubmission::Unknown
        ) {
            continue;
        }
        let inbox_rows = inbox_stmt
            .query_map([&job_id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut recent_event = false;
        let mut has_settled_final = false;
        for (seq, kind, at) in inbox_rows {
            if let Some(at) = at
                && parse_ts(&at).is_none_or(|ts| ts > cutoffs.cutoff)
            {
                recent_event = true;
                break;
            }
            if seq <= settled_seq
                && matches!(
                    kind.as_deref(),
                    Some("JOB_SUCCEEDED" | "JOB_FAILED" | "JOB_CANCELLED")
                )
            {
                has_settled_final = true;
            }
        }
        if recent_event {
            continue;
        }
        let terminal = match route.submission {
            JobSubmission::Rejected { .. } | JobSubmission::Ended { .. } => true,
            JobSubmission::Accepted => {
                !route.owes_final_event || has_settled_final || created <= cutoffs.orphan_job_cutoff
            }
            JobSubmission::Held | JobSubmission::Unknown => false,
        };
        if terminal {
            eligible.push(job_id);
        }
    }
    Ok(eligible)
}

fn prune_job_routes_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let needed = history_needed(conn)?;
    let ids = eligible_job_route_ids(conn, cutoffs, &needed, limit)?;
    let filled = ids.len() >= limit;
    let mut deleted = 0;
    let mut del_inbox = conn.prepare("DELETE FROM resource_job_inbox WHERE job_id = ?1")?;
    let mut del_pruned =
        conn.prepare("DELETE FROM pruned_outputs WHERE kind = 'job' AND id = ?1")?;
    let mut del_route = conn.prepare("DELETE FROM resource_job_routes WHERE job_id = ?1")?;
    for id in &ids {
        deleted += del_inbox.execute([id])?;
        deleted += del_pruned.execute([id])?;
        deleted += del_route.execute([id])?;
    }
    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 6. resource_operations + orphaned queue timing/trip/timeout rows
// -----------------------------------------------------------------------------

fn eligible_operation_ids(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT id, created_at FROM resource_operations
         WHERE created_at <= ?1 ORDER BY created_at, id LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(_, ts)| parse_ts(ts).is_some_and(|at| at <= cutoffs.cutoff))
        .map(|(id, _)| id)
        .collect())
}

fn prune_operations_and_orphans_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let ops = eligible_operation_ids(conn, cutoffs, limit)?;
    let mut filled = ops.len() >= limit;
    let mut deleted = 0;

    let mut del_op = conn.prepare("DELETE FROM resource_operations WHERE id = ?1")?;
    for id in &ops {
        deleted += del_op.execute([id])?;
    }

    // orphaned CI job timings, lease idle trips, and CI run timeouts whose
    // parent job/task rows are already gone
    let timing_ids = select_dated_ids(
        conn,
        "SELECT job_id, ended_at FROM ci_job_timings
         WHERE ended_at IS NOT NULL AND ended_at <= ?1
           AND NOT EXISTS (SELECT 1 FROM resource_jobs j WHERE j.id = ci_job_timings.job_id)
         ORDER BY ended_at, job_id LIMIT ?2",
        cutoffs,
        limit,
    )?;
    filled |= timing_ids.len() >= limit;
    let mut del_timing = conn.prepare("DELETE FROM ci_job_timings WHERE job_id = ?1")?;
    for id in &timing_ids {
        deleted += del_timing.execute([id])?;
    }

    let trip_ids = select_dated_ids(
        conn,
        "SELECT task_id, created_at FROM lease_idle_trips
         WHERE created_at <= ?1
           AND NOT EXISTS (SELECT 1 FROM resource_jobs j WHERE j.id = lease_idle_trips.job_id)
           AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = lease_idle_trips.task_id)
         ORDER BY created_at, task_id LIMIT ?2",
        cutoffs,
        limit,
    )?;
    filled |= trip_ids.len() >= limit;
    let mut del_trip = conn.prepare("DELETE FROM lease_idle_trips WHERE task_id = ?1")?;
    for id in &trip_ids {
        deleted += del_trip.execute([id])?;
    }

    let timeout_ids = select_dated_ids(
        conn,
        "SELECT task_id, requested_at FROM ci_run_timeouts
         WHERE requested_at <= ?1
           AND NOT EXISTS (SELECT 1 FROM resource_jobs j WHERE j.id = ci_run_timeouts.job_id)
           AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = ci_run_timeouts.task_id)
         ORDER BY requested_at, task_id LIMIT ?2",
        cutoffs,
        limit,
    )?;
    filled |= timeout_ids.len() >= limit;
    let mut del_timeout = conn.prepare("DELETE FROM ci_run_timeouts WHERE task_id = ?1")?;
    for id in &timeout_ids {
        deleted += del_timeout.execute([id])?;
    }

    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 7. tasks + task children & logical tables
// -----------------------------------------------------------------------------

fn eligible_task_ids(
    conn: &Connection,
    cutoffs: &Cutoffs,
    needed: &HashSet<Uuid>,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let sql = format!(
        "SELECT t.id, t.updated_at,
                (SELECT json_extract(r.route_json, '$.last_updated_at')
                 FROM origin_routes r WHERE r.task_id = t.id AND json_valid(r.route_json))
         FROM tasks t
         WHERE t.{TERMINAL_TASK}
           AND t.updated_at <= ?1
           AND NOT EXISTS (SELECT 1 FROM resources r WHERE r.run_task = t.id)
           AND NOT EXISTS (SELECT 1 FROM resource_jobs j
                           WHERE j.failed_run = t.id
                              OR (t.resource_job_id IS NOT NULL AND j.id = t.resource_job_id))
           AND NOT EXISTS (SELECT 1 FROM chain_runs cr WHERE cr.task_id = t.id)
           AND NOT EXISTS (SELECT 1 FROM executor_outbox o
                           WHERE o.task_id = t.id
                             AND (o.state = 'pending' OR o.acknowledged_at > ?1))
           AND NOT EXISTS (SELECT 1 FROM origin_inbox i
                           WHERE i.task_id = t.id
                             AND (i.settled_at IS NULL OR i.settled_at > ?1))
           AND NOT EXISTS (SELECT 1 FROM executor_event_receipts er
                           WHERE er.task_id = t.id AND er.acknowledged_at > ?1)
           AND NOT EXISTS (SELECT 1 FROM origin_event_receipts er
                           WHERE er.task_id = t.id AND er.settled_at > ?1)
           AND NOT EXISTS (SELECT 1 FROM origin_routes r
                           WHERE r.task_id = t.id AND ({OWED_ROUTE}))
           AND NOT EXISTS (SELECT 1 FROM cancellation_requests cq
                           WHERE cq.task_id = t.id AND ({PENDING_CANCELLATION_REQUEST}))
           AND NOT EXISTS (SELECT 1 FROM executor_cancellations ec
                           WHERE ec.task_id = t.id
                             AND (ec.settled_at IS NULL OR ec.settled_at > ?1))
         ORDER BY t.updated_at, t.id
         LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut eligible = Vec::new();
    for (id, updated_at, route_updated) in rows {
        if is_needed(&id, needed) {
            continue;
        }
        if parse_ts(&updated_at).is_none_or(|ts| ts > cutoffs.cutoff) {
            continue;
        }
        if let Some(route_at) = route_updated
            && parse_ts(&route_at).is_none_or(|ts| ts > cutoffs.cutoff)
        {
            continue;
        }
        eligible.push(id);
    }
    Ok(eligible)
}

fn prune_tasks_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let needed = history_needed(conn)?;
    let ids = eligible_task_ids(conn, cutoffs, &needed, limit)?;
    let filled = ids.len() >= limit;
    let mut deleted = 0;

    let mut del_reports = conn.prepare("DELETE FROM reports WHERE task_id = ?1")?;
    let mut del_containers = conn.prepare("DELETE FROM task_containers WHERE task_id = ?1")?;
    let mut del_usage = conn.prepare("DELETE FROM task_usage WHERE task_id = ?1")?;
    let mut del_gpu_att =
        conn.prepare("DELETE FROM resource_gpu_idle_attempts WHERE task_id = ?1")?;
    let mut del_run_hist = conn.prepare("DELETE FROM resource_run_history WHERE task_id = ?1")?;
    let mut del_lease = conn.prepare("DELETE FROM lease_idle_trips WHERE task_id = ?1")?;
    let mut del_timeout = conn.prepare("DELETE FROM ci_run_timeouts WHERE task_id = ?1")?;
    let mut del_outbox = conn.prepare("DELETE FROM executor_outbox WHERE task_id = ?1")?;
    let mut del_cursors = conn.prepare("DELETE FROM executor_event_cursors WHERE task_id = ?1")?;
    let mut del_ev_routes = conn.prepare("DELETE FROM executor_event_routes WHERE task_id = ?1")?;
    let mut del_exec_rec =
        conn.prepare("DELETE FROM executor_event_receipts WHERE task_id = ?1")?;
    let mut del_ident = conn.prepare("DELETE FROM executor_identities WHERE task_id = ?1")?;
    let mut del_exec_can = conn.prepare("DELETE FROM executor_cancellations WHERE task_id = ?1")?;
    let mut del_inbox = conn.prepare("DELETE FROM origin_inbox WHERE task_id = ?1")?;
    let mut del_orig_rec = conn.prepare("DELETE FROM origin_event_receipts WHERE task_id = ?1")?;
    let mut del_route = conn.prepare("DELETE FROM origin_routes WHERE task_id = ?1")?;
    let mut del_can_req = conn.prepare("DELETE FROM cancellation_requests WHERE task_id = ?1")?;
    let mut del_pruned =
        conn.prepare("DELETE FROM pruned_outputs WHERE kind = 'task' AND id = ?1")?;
    let mut del_task = conn.prepare("DELETE FROM tasks WHERE id = ?1")?;

    for id in &ids {
        deleted += del_reports.execute([id])?;
        deleted += del_containers.execute([id])?;
        deleted += del_usage.execute([id])?;
        deleted += del_gpu_att.execute([id])?;
        deleted += del_run_hist.execute([id])?;
        deleted += del_lease.execute([id])?;
        deleted += del_timeout.execute([id])?;
        deleted += del_outbox.execute([id])?;
        deleted += del_cursors.execute([id])?;
        deleted += del_ev_routes.execute([id])?;
        deleted += del_exec_rec.execute([id])?;
        deleted += del_ident.execute([id])?;
        deleted += del_exec_can.execute([id])?;
        deleted += del_inbox.execute([id])?;
        deleted += del_orig_rec.execute([id])?;
        deleted += del_route.execute([id])?;
        deleted += del_can_req.execute([id])?;
        deleted += del_pruned.execute([id])?;
        deleted += del_task.execute([id])?;
    }
    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 8. Remote-only / orphan task-keyed tables
// -----------------------------------------------------------------------------

fn eligible_orphan_origin_routes(
    conn: &Connection,
    cutoffs: &Cutoffs,
    needed: &HashSet<Uuid>,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let sql = format!(
        "SELECT r.task_id,
                CASE WHEN json_valid(r.route_json)
                     THEN json_extract(r.route_json, '$.last_updated_at') END,
                (SELECT MAX(settled_at) FROM (
                    SELECT settled_at FROM origin_inbox WHERE task_id = r.task_id
                    UNION ALL
                    SELECT settled_at FROM origin_event_receipts WHERE task_id = r.task_id))
         FROM origin_routes r
         WHERE NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = r.task_id)
           AND NOT EXISTS (SELECT 1 FROM chain_runs cr WHERE cr.task_id = r.task_id)
           AND NOT ({OWED_ROUTE})
           AND NOT EXISTS (SELECT 1 FROM origin_inbox i
                           WHERE i.task_id = r.task_id
                             AND (i.settled_at IS NULL OR i.settled_at > ?1))
           AND NOT EXISTS (SELECT 1 FROM origin_event_receipts er
                           WHERE er.task_id = r.task_id AND er.settled_at > ?1)
           AND NOT EXISTS (SELECT 1 FROM cancellation_requests cq
                           WHERE cq.task_id = r.task_id
                             AND ({PENDING_CANCELLATION_REQUEST}))
           AND (CASE WHEN json_valid(r.route_json)
                     THEN json_extract(r.route_json, '$.last_updated_at') END <= ?1
                OR (CASE WHEN json_valid(r.route_json)
                         THEN json_extract(r.route_json, '$.last_updated_at') END IS NULL
                    AND SUBSTR(r.task_id, 15, 1) = '7'
                    AND ?2 IS NOT NULL AND r.task_id <= ?2))
         ORDER BY r.task_id
         LIMIT ?3"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(
            params![cutoffs.sql, cutoffs.v7_max, sql_limit(limit)],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;

    let mut eligible = Vec::new();
    for (task_id, updated_at, settled_at) in rows {
        if is_needed(&task_id, needed) {
            continue;
        }
        let primary = match updated_at.as_deref() {
            Some(raw) => parse_ts(raw),
            None => uuid_v7_time(&task_id),
        };
        let Some(mut at) = primary else {
            continue;
        };
        if let Some(raw) = settled_at.as_deref() {
            let Some(settled) = parse_ts(raw) else {
                continue;
            };
            at = at.max(settled);
        }
        if at <= cutoffs.cutoff {
            eligible.push(task_id);
        }
    }
    Ok(eligible)
}

fn eligible_orphan_executor_identities(
    conn: &Connection,
    cutoffs: &Cutoffs,
    needed: &HashSet<Uuid>,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let Some(v7_max) = cutoffs.v7_max.as_deref() else {
        return Ok(Vec::new());
    };
    let mut stmt = conn.prepare(
        "SELECT e.task_id FROM executor_identities e
         WHERE SUBSTR(e.task_id, 15, 1) = '7' AND e.task_id <= ?1
           AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = e.task_id)
           AND NOT EXISTS (SELECT 1 FROM executor_outbox o
                           WHERE o.task_id = e.task_id
                             AND (o.state = 'pending' OR o.acknowledged_at > ?2))
           AND NOT EXISTS (SELECT 1 FROM executor_event_receipts er
                           WHERE er.task_id = e.task_id AND er.acknowledged_at > ?2)
           AND NOT EXISTS (SELECT 1 FROM executor_cancellations ec
                           WHERE ec.task_id = e.task_id
                             AND (ec.settled_at IS NULL OR ec.settled_at > ?2))
         ORDER BY e.task_id
         LIMIT ?3",
    )?;
    let rows = stmt
        .query_map(params![v7_max, cutoffs.sql, sql_limit(limit)], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|id| {
            !is_needed(id, needed) && uuid_v7_time(id).is_some_and(|ts| ts <= cutoffs.cutoff)
        })
        .collect())
}

fn eligible_orphan_executor_receipts(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<(String, i64)>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT r.task_id, r.seq, r.acknowledged_at FROM executor_event_receipts r
         WHERE NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = r.task_id)
           AND NOT EXISTS (SELECT 1 FROM executor_identities e WHERE e.task_id = r.task_id)
           AND NOT EXISTS (SELECT 1 FROM executor_outbox o WHERE o.task_id = r.task_id)
           AND ((r.acknowledged_at IS NOT NULL AND r.acknowledged_at <= ?1)
                OR (r.acknowledged_at IS NULL AND SUBSTR(r.task_id, 15, 1) = '7'
                    AND ?2 IS NOT NULL AND r.task_id <= ?2))
         ORDER BY r.task_id, r.seq
         LIMIT ?3",
    )?;
    let rows = stmt
        .query_map(
            params![cutoffs.sql, cutoffs.v7_max, sql_limit(limit)],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(task_id, _, ack)| {
            let at = match ack.as_deref() {
                Some(raw) => parse_ts(raw),
                None => uuid_v7_time(task_id),
            };
            at.is_some_and(|ts| ts <= cutoffs.cutoff)
        })
        .map(|(task_id, seq, _)| (task_id, seq))
        .collect())
}

fn eligible_orphan_origin_receipts(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<(String, i64)>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT r.task_id, r.seq, r.settled_at FROM origin_event_receipts r
         WHERE NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = r.task_id)
           AND NOT EXISTS (SELECT 1 FROM origin_routes o WHERE o.task_id = r.task_id)
           AND NOT EXISTS (SELECT 1 FROM origin_inbox i WHERE i.task_id = r.task_id)
           AND ((r.settled_at IS NOT NULL AND r.settled_at <= ?1)
                OR (r.settled_at IS NULL AND SUBSTR(r.task_id, 15, 1) = '7'
                    AND ?2 IS NOT NULL AND r.task_id <= ?2))
         ORDER BY r.task_id, r.seq
         LIMIT ?3",
    )?;
    let rows = stmt
        .query_map(
            params![cutoffs.sql, cutoffs.v7_max, sql_limit(limit)],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(task_id, _, settled)| {
            let at = match settled.as_deref() {
                Some(raw) => parse_ts(raw),
                None => uuid_v7_time(task_id),
            };
            at.is_some_and(|ts| ts <= cutoffs.cutoff)
        })
        .map(|(task_id, seq, _)| (task_id, seq))
        .collect())
}

fn eligible_orphan_cancellation_requests(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let Some(v7_max) = cutoffs.v7_max.as_deref() else {
        return Ok(Vec::new());
    };
    let sql = format!(
        "SELECT c.task_id,
                CASE WHEN json_valid(c.request_json)
                     THEN json_extract(c.request_json, '$.cancellation') END
         FROM cancellation_requests c
         WHERE NOT ({PENDING_CANCELLATION_REQUEST})
           AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = c.task_id)
           AND NOT EXISTS (SELECT 1 FROM origin_routes r WHERE r.task_id = c.task_id)
           AND SUBSTR(c.task_id, 15, 1) = '7' AND c.task_id <= ?1
         ORDER BY c.task_id
         LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![v7_max, sql_limit(limit)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(task_id, cancel_id)| {
            let task_ok = uuid_v7_time(task_id).is_some_and(|ts| ts <= cutoffs.cutoff);
            let cancel_ok = match cancel_id.as_deref().and_then(uuid_v7_time) {
                Some(ts) => ts <= cutoffs.cutoff,
                None => true,
            };
            task_ok && cancel_ok
        })
        .map(|(task_id, _)| task_id)
        .collect())
}

fn eligible_settled_executor_cancellations(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    select_dated_ids(
        conn,
        "SELECT cancellation_id, settled_at FROM executor_cancellations
         WHERE settled_at IS NOT NULL AND settled_at <= ?1
         ORDER BY settled_at, cancellation_id
         LIMIT ?2",
        cutoffs,
        limit,
    )
}

fn eligible_orphan_pruned_outputs(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<(String, String)>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT kind, id, pruned_at FROM pruned_outputs
         WHERE pruned_at <= ?1
           AND ((kind = 'task'
                 AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = pruned_outputs.id)
                 AND NOT EXISTS (SELECT 1 FROM origin_routes r WHERE r.task_id = pruned_outputs.id))
                OR (kind = 'job'
                    AND NOT EXISTS (SELECT 1 FROM resource_jobs j WHERE j.id = pruned_outputs.id)
                    AND NOT EXISTS (SELECT 1 FROM resource_job_routes r
                                    WHERE r.job_id = pruned_outputs.id)))
         ORDER BY pruned_at, kind, id
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(_, _, pruned_at)| parse_ts(pruned_at).is_some_and(|ts| ts <= cutoffs.cutoff))
        .map(|(kind, id, _)| (kind, id))
        .collect())
}

fn prune_remote_task_orphans_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let needed = history_needed(conn)?;
    let mut deleted = 0;
    let mut filled = false;

    let routes = eligible_orphan_origin_routes(conn, cutoffs, &needed, limit)?;
    filled |= routes.len() >= limit;
    let mut del_inbox = conn.prepare("DELETE FROM origin_inbox WHERE task_id = ?1")?;
    let mut del_orig_rec = conn.prepare("DELETE FROM origin_event_receipts WHERE task_id = ?1")?;
    let mut del_can_req = conn.prepare("DELETE FROM cancellation_requests WHERE task_id = ?1")?;
    let mut del_pruned =
        conn.prepare("DELETE FROM pruned_outputs WHERE kind = 'task' AND id = ?1")?;
    let mut del_route = conn.prepare("DELETE FROM origin_routes WHERE task_id = ?1")?;
    for id in &routes {
        deleted += del_inbox.execute([id])?;
        deleted += del_orig_rec.execute([id])?;
        deleted += del_can_req.execute([id])?;
        deleted += del_pruned.execute([id])?;
        deleted += del_route.execute([id])?;
    }

    let idents = eligible_orphan_executor_identities(conn, cutoffs, &needed, limit)?;
    filled |= idents.len() >= limit;
    let mut del_outbox = conn.prepare("DELETE FROM executor_outbox WHERE task_id = ?1")?;
    let mut del_cursors = conn.prepare("DELETE FROM executor_event_cursors WHERE task_id = ?1")?;
    let mut del_ev_routes = conn.prepare("DELETE FROM executor_event_routes WHERE task_id = ?1")?;
    let mut del_exec_rec =
        conn.prepare("DELETE FROM executor_event_receipts WHERE task_id = ?1")?;
    let mut del_exec_can = conn.prepare("DELETE FROM executor_cancellations WHERE task_id = ?1")?;
    let mut del_ident = conn.prepare("DELETE FROM executor_identities WHERE task_id = ?1")?;
    for id in &idents {
        deleted += del_outbox.execute([id])?;
        deleted += del_cursors.execute([id])?;
        deleted += del_ev_routes.execute([id])?;
        deleted += del_exec_rec.execute([id])?;
        deleted += del_exec_can.execute([id])?;
        deleted += del_ident.execute([id])?;
    }

    let exec_rec = eligible_orphan_executor_receipts(conn, cutoffs, limit)?;
    filled |= exec_rec.len() >= limit;
    let mut del_exec_rec_one =
        conn.prepare("DELETE FROM executor_event_receipts WHERE task_id = ?1 AND seq = ?2")?;
    for (task_id, seq) in &exec_rec {
        deleted += del_exec_rec_one.execute(params![task_id, seq])?;
    }

    let orig_rec = eligible_orphan_origin_receipts(conn, cutoffs, limit)?;
    filled |= orig_rec.len() >= limit;
    let mut del_orig_rec_one =
        conn.prepare("DELETE FROM origin_event_receipts WHERE task_id = ?1 AND seq = ?2")?;
    for (task_id, seq) in &orig_rec {
        deleted += del_orig_rec_one.execute(params![task_id, seq])?;
    }

    let cancels = eligible_orphan_cancellation_requests(conn, cutoffs, limit)?;
    filled |= cancels.len() >= limit;
    for id in &cancels {
        deleted += del_can_req.execute([id])?;
    }

    let exec_cancels = eligible_settled_executor_cancellations(conn, cutoffs, limit)?;
    filled |= exec_cancels.len() >= limit;
    let mut del_exec_can_id =
        conn.prepare("DELETE FROM executor_cancellations WHERE cancellation_id = ?1")?;
    for id in &exec_cancels {
        deleted += del_exec_can_id.execute([id])?;
    }

    let tombstones = eligible_orphan_pruned_outputs(conn, cutoffs, limit)?;
    filled |= tombstones.len() >= limit;
    let mut del_tomb = conn.prepare("DELETE FROM pruned_outputs WHERE kind = ?1 AND id = ?2")?;
    for (kind, id) in &tombstones {
        deleted += del_tomb.execute(params![kind, id])?;
    }

    // clean up executor cursor / orphan-route metadata left with no task, outbox, or receipt
    if let Some(v7_max) = cutoffs.v7_max.as_deref() {
        for table in ["executor_event_cursors", "executor_event_routes"] {
            let select_sql = format!(
                "SELECT task_id FROM {table}
                 WHERE SUBSTR(task_id, 15, 1) = '7' AND task_id <= ?1
                   AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = {table}.task_id)
                   AND NOT EXISTS (SELECT 1 FROM executor_outbox o WHERE o.task_id = {table}.task_id)
                   AND NOT EXISTS (SELECT 1 FROM executor_event_receipts r
                                   WHERE r.task_id = {table}.task_id)
                   AND NOT EXISTS (SELECT 1 FROM executor_identities e
                                   WHERE e.task_id = {table}.task_id)
                 ORDER BY task_id LIMIT ?2"
            );
            let mut stmt = conn.prepare(&select_sql)?;
            let orphan_ids = stmt
                .query_map(params![v7_max, sql_limit(limit)], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            filled |= orphan_ids.len() >= limit;
            let del_sql = format!("DELETE FROM {table} WHERE task_id = ?1");
            let mut del_stmt = conn.prepare(&del_sql)?;
            for id in &orphan_ids {
                if uuid_v7_time(id).is_some_and(|ts| ts <= cutoffs.cutoff) {
                    deleted += del_stmt.execute([id])?;
                }
            }
        }
    }

    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// 9. scheduled_messages, message_receipts, message_attempts, outbound_message_bindings
// -----------------------------------------------------------------------------

fn eligible_scheduled_messages(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT message_id, deliver_at,
                CASE WHEN json_valid(record_json) THEN COALESCE(
                    json_extract(record_json, '$.state.delivered_at'),
                    json_extract(record_json, '$.state.failed_at'),
                    json_extract(record_json, '$.state.cancelled_at')
                ) END AS ended_at
         FROM scheduled_messages
         WHERE state IN ('delivered', 'failed', 'cancelled')
           AND COALESCE(
               CASE WHEN json_valid(record_json) THEN COALESCE(
                   json_extract(record_json, '$.state.delivered_at'),
                   json_extract(record_json, '$.state.failed_at'),
                   json_extract(record_json, '$.state.cancelled_at')
               ) END,
               deliver_at
           ) <= ?1
         ORDER BY deliver_at, message_id
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(_, deliver_at, ended_at)| {
            let raw = ended_at.as_deref().unwrap_or(deliver_at.as_str());
            parse_ts(raw).is_some_and(|ts| ts <= cutoffs.cutoff)
        })
        .map(|(id, _, _)| id)
        .collect())
}

fn eligible_receipted_messages(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let mut stmt = conn.prepare(
        "SELECT r.message_id, json_extract(r.receipt_json, '$.delivered_at')
         FROM message_receipts r
         WHERE json_valid(r.receipt_json)
           AND json_extract(r.receipt_json, '$.delivered_at') <= ?1
           AND NOT EXISTS (SELECT 1 FROM thread_lineage l WHERE l.report_message_id = r.message_id)
           AND NOT EXISTS (SELECT 1 FROM scheduled_messages s
                           WHERE s.message_id = r.message_id AND s.state IN ('waiting', 'sending'))
         ORDER BY r.message_id
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(_, delivered_at)| {
            delivered_at
                .as_deref()
                .and_then(parse_ts)
                .is_some_and(|ts| ts <= cutoffs.cutoff)
        })
        .map(|(id, _)| id)
        .collect())
}

fn eligible_unreceipted_attempts(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let Some(v7_max) = cutoffs.v7_max.as_deref() else {
        return Ok(Vec::new());
    };
    let mut stmt = conn.prepare(
        "SELECT a.message_id FROM message_attempts a
         WHERE SUBSTR(a.message_id, 15, 1) = '7' AND a.message_id <= ?1
           AND NOT EXISTS (SELECT 1 FROM message_receipts r WHERE r.message_id = a.message_id)
           AND NOT EXISTS (SELECT 1 FROM thread_lineage l WHERE l.report_message_id = a.message_id)
           AND NOT EXISTS (SELECT 1 FROM scheduled_messages s
                           WHERE s.message_id = a.message_id AND s.state IN ('waiting', 'sending'))
         ORDER BY a.message_id
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![v7_max, sql_limit(limit)], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|id| uuid_v7_time(id).is_some_and(|ts| ts <= cutoffs.cutoff))
        .collect())
}

fn eligible_outbound_bindings(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let Some(v7_max) = cutoffs.v7_max.as_deref() else {
        return Ok(Vec::new());
    };
    let mut stmt = conn.prepare(
        "SELECT b.message_id FROM outbound_message_bindings b
         WHERE SUBSTR(b.message_id, 15, 1) = '7' AND b.message_id <= ?1
           AND NOT EXISTS (SELECT 1 FROM message_attempts a WHERE a.message_id = b.message_id)
           AND NOT EXISTS (SELECT 1 FROM thread_lineage l WHERE l.report_message_id = b.message_id)
           AND NOT EXISTS (SELECT 1 FROM scheduled_messages s
                           WHERE s.message_id = b.message_id AND s.state IN ('waiting', 'sending'))
         ORDER BY b.message_id
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![v7_max, sql_limit(limit)], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|id| uuid_v7_time(id).is_some_and(|ts| ts <= cutoffs.cutoff))
        .collect())
}

fn prune_messages_batch(
    conn: &Connection,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<(usize, bool), AppError> {
    let mut deleted = 0;
    let mut filled = false;

    let scheduled = eligible_scheduled_messages(conn, cutoffs, limit)?;
    filled |= scheduled.len() >= limit;
    let mut del_sched = conn.prepare("DELETE FROM scheduled_messages WHERE message_id = ?1")?;
    for id in &scheduled {
        deleted += del_sched.execute([id])?;
    }

    let receipted = eligible_receipted_messages(conn, cutoffs, limit)?;
    filled |= receipted.len() >= limit;
    let mut del_receipt = conn.prepare("DELETE FROM message_receipts WHERE message_id = ?1")?;
    let mut del_attempt = conn.prepare("DELETE FROM message_attempts WHERE message_id = ?1")?;
    let mut del_binding =
        conn.prepare("DELETE FROM outbound_message_bindings WHERE message_id = ?1")?;
    for id in &receipted {
        deleted += del_receipt.execute([id])?;
        deleted += del_attempt.execute([id])?;
        deleted += del_binding.execute([id])?;
    }

    let attempts = eligible_unreceipted_attempts(conn, cutoffs, limit)?;
    filled |= attempts.len() >= limit;
    for id in &attempts {
        deleted += del_attempt.execute([id])?;
    }

    let bindings = eligible_outbound_bindings(conn, cutoffs, limit)?;
    filled |= bindings.len() >= limit;
    for id in &bindings {
        deleted += del_binding.execute([id])?;
    }

    Ok((deleted, filled))
}

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

fn select_dated_ids(
    conn: &Connection,
    sql: &str,
    cutoffs: &Cutoffs,
    limit: usize,
) -> Result<Vec<String>, AppError> {
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt
        .query_map(params![cutoffs.sql, sql_limit(limit)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows
        .into_iter()
        .filter(|(_, raw)| parse_ts(raw).is_some_and(|ts| ts <= cutoffs.cutoff))
        .map(|(id, _)| id)
        .collect())
}

fn is_needed(raw_id: &str, needed: &HashSet<Uuid>) -> bool {
    Uuid::parse_str(raw_id).is_ok_and(|id| needed.contains(&id))
}

fn parse_ts(raw: &str) -> Option<DateTime<Utc>> {
    parse_time(raw).ok()
}

fn sql_limit(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

/// Extract the Unix timestamp embedded in a canonical UUIDv7 string
fn uuid_v7_time(raw: &str) -> Option<DateTime<Utc>> {
    let id = Uuid::parse_str(raw).ok()?;
    if id.get_version() != Some(Version::SortRand) {
        return None;
    }
    let (secs, nanos) = id.get_timestamp()?.to_unix();
    DateTime::from_timestamp(i64::try_from(secs).ok()?, nanos)
}

/// Maximum canonical UUIDv7 string whose embedded timestamp is at or before `at`
fn uuid_v7_max_at(at: DateTime<Utc>) -> Option<String> {
    let millis = u64::try_from(at.timestamp_millis()).ok()?;
    if millis >= (1_u64 << 48) {
        return None;
    }
    let raw = (u128::from(millis) << 80) | 0x0000_0000_0000_7fff_bfff_ffff_ffff_ffff;
    Some(Uuid::from_u128(raw).to_string())
}
