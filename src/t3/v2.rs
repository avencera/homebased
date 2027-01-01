//! T3 orchestration protocol 2, the orchestrator from pingdotgg/t3code#2829
//!
//! Pinned at T3 Code `v0.1.0`, the first stable release with V2; every
//! contract below is unchanged from `main` commit `e9298af6`, where it was
//! first verified. When `homebased t3 check` fails after a T3 update, compare
//! these files in pingdotgg/t3code: `packages/contracts/src/environmentHttp.ts`
//! (HTTP routes), `packages/contracts/src/orchestrationV2.ts`
//! (`message.dispatch` and `ORCHESTRATION_V2_WS_METHODS`),
//! `apps/server/src/persistence/Migrations/055_OrchestrationV2.ts`, and
//! `apps/server/src/persistence/Migrations/OrchestrationV2/Foundation.ts`
//! (tables).
//! V2 removed `POST /api/orchestration/dispatch`, which is why a turn goes over
//! the client WebSocket in [`super::rpc`]. If `environmentHttp.ts` gains an
//! authenticated HTTP route that dispatches commands or wakes a thread, use it
//! and delete the WebSocket client
//!
//! - `statev2.sqlite` replaces the previous orchestrator's `state.sqlite`, which
//!   V2 copies once at its first start and never writes again.
//!   `orchestration_v2_projection_provider_threads`
//!   maps `driver` (`claudeAgent` or `codex`) and
//!   `payload_json.$.nativeThreadRef.nativeId` (the Claude session or Codex
//!   thread id) to `thread_id`; `orchestration_v2_projection_threads` has
//!   `archived_at` and `deleted_at`. `provider` holds the provider instance id,
//!   which equals the driver only for the default instance. `driver` is
//!   nullable, so a lookup falls back to `provider`
//! - Threads imported from the previous orchestrator keep their ids but get no
//!   provider thread, so their sessions resolve only through the copied
//!   `provider_session_runtime` table. A turn there starts a new provider session with a context handoff
//! - `orchestration.dispatchCommand` takes `message.dispatch` and returns integer
//!   `sequence`; a repeated `commandId` returns the first result without a second
//!   turn. An unknown thread fails with `OrchestrationV2DispatchCommandError`
//! - `orchestration_v2_projection_turn_items` holds a thread's items, with
//!   `ordinal` growing within the thread: run `n` numbers its items from
//!   `n * 1_000_000 + 1`. `user_message` and `assistant_message` items carry
//!   `text`, `createdBy`, `creationSource`, `senderThreadId`, `startedAt`, and
//!   `completedAt` in `payload_json`, which `thread read` shows as the
//!   thread's messages
//! - T3's thread read (`t3_thread_read`) numbers a thread's items from 0 as
//!   `position`, in ordinal order. A thread whose `payload_json.forkedFrom` is
//!   `{"type": "run", "threadId", "runId"}` first shows its parent's items
//!   through that run as `inherited`, then one synthetic `fork` item, then its
//!   own; a `node` fork, as a subagent is, inherits nothing. `thread read`
//!   gives the same positions; checked against T3 Code `v0.1.9` on a plain
//!   thread and a run fork, while a fork of a fork is unverified
//! - V2 runs a turn in an archived thread and leaves it archived, where nobody
//!   sees it, so homebased sends `thread.unarchive` first
//! - A `message.dispatch` whose text is exactly `/compact` runs as a
//!   compaction turn (`RunExecutionService.ts`). T3 rejects a message that
//!   would steer into it, so the message after it uses `queue_after_active`
//!   without `deliveryIntent`, like the web client's "compact first" send
//! - `run.interrupt` (`commandId`, `threadId`, `runId`, `reason`) ends one
//!   run, as the composer's stop does; `thread.stop` (`commandId`, `threadId`,
//!   `reason`, `stopDelegatedTasks`) is the thread's Stop button: it ends the
//!   active run, holds queued messages, and stops the thread's delegated tasks.
//!   Both are in T3 Code `0.1.11`
//! - `orchestration_v2_projection_runtime_requests` holds what a run waits on:
//!   `kind` (`user_input` for a question, `command`, `file-read`,
//!   `file-change`, `permission`, and others for an approval) and `status`
//!   (`pending`, `resolved`, `expired`, `cancelled`). The turn item of type
//!   `user_input_request` or `approval_request` whose `payload_json.requestId`
//!   is the request carries what T3 shows: `questions` (`id`, `header`,
//!   `question`, `options[].label`) or an approval's `title`, `requestKind`,
//!   and `reason`. `runtime-request.respond` (`commandId`, `threadId`,
//!   `requestId`, `answers`) answers a question, with `answers` keyed by
//!   question id; a Claude question's id is its text. Checked against T3 Code
//!   `0.1.11` state
//! - A `/compact` with `deliveryIntent: "auto"` resolves to a steer while a
//!   run is active, which T3 refuses (`Orchestrator.ts`), while one with
//!   `queue_after_active` and no intent waits behind that run and starts as a
//!   compaction turn once it ends; checked against T3 Code `v0.1.9`
//! - The client WebSocket replaces a dispatch's `createdBy` with `user` but
//!   keeps its `creationSource`, so T3 takes homebased's messages for a
//!   person's and holds them after a failed or stopped run. See [`held`];
//!   checked against T3 Code `0.1.17`

use std::path::Path;
use std::time::Duration;

use chrono::DateTime;
use rusqlite::{Connection, OptionalExtension, Row};
use serde_json::{Value, json};
use uuid::Uuid;

use super::client::ClientHandle;
use super::held;
use super::rpc::Exit;
use super::state::with_db;
use super::{
    ApiFailure, COMPACT_COMMAND, MessageReadError, ProbeCheck, ProbeStatus, ProviderThread,
    TurnStart, deterministic_id, failed, passed,
};
use crate::thread_read::{MessagePage, MessageRole, MessageWindow, MessagesPage, ThreadMessage};

const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const DISPATCH_METHOD: &str = "orchestration.dispatchCommand";
const DISPATCH_ERROR: &str = "OrchestrationV2DispatchCommandError";
const NATIVE_THREAD_SQL: &str = "
    SELECT t.thread_id
    FROM orchestration_v2_projection_provider_threads p
    JOIN orchestration_v2_projection_threads t ON t.thread_id = p.thread_id
    WHERE t.deleted_at IS NULL
      AND COALESCE(p.driver, p.provider) = ?1
      AND CASE WHEN json_valid(p.payload_json)
          THEN json_extract(p.payload_json, '$.nativeThreadRef.nativeId') IN (?2, ?3)
          ELSE 0 END
    ORDER BY p.updated_at DESC
    LIMIT 1";
const LEGACY_THREAD_SQL: &str = "
    SELECT t.thread_id
    FROM provider_session_runtime r
    JOIN orchestration_v2_projection_threads t ON t.thread_id = r.thread_id
    WHERE t.deleted_at IS NULL
      AND r.provider_name = ?1
      AND CASE WHEN json_valid(r.resume_cursor_json)
          THEN json_extract(r.resume_cursor_json, ?2) = ?3
          ELSE 0 END
    ORDER BY r.last_seen_at DESC
    LIMIT 1";
// T3 runs the next turn, `/compact` included, in the active provider thread
// while it is of the instance the thread selects; a switch picks its thread
// only when the next message is dispatched
// a row from before instances keeps only `provider` and `default_provider`
const ACTIVE_THREAD_SQL: &str = "
    SELECT COALESCE(p.driver, p.provider),
           CASE WHEN json_valid(p.payload_json)
                 AND json_type(p.payload_json, '$.nativeThreadRef.nativeId') = 'text'
               THEN json_extract(p.payload_json, '$.nativeThreadRef.nativeId') END,
           COALESCE(p.provider_instance_id, p.provider)
               IS COALESCE(t.provider_instance_id, t.default_provider),
           COALESCE(p.provider_instance_id, p.provider), p.thread_id
    FROM orchestration_v2_projection_threads t
    JOIN orchestration_v2_projection_provider_threads p
      ON p.provider_thread_id = t.active_provider_thread_id
    WHERE t.thread_id = ?1 AND t.deleted_at IS NULL";
// T3's composer context records: `contextId` is the chip's `ref`, unique
// only within the message that carried it
macro_rules! chip_records_sql {
    ($messages:literal, $tail:literal) => {
        concat!(
            "SELECT json_extract(r.value, '$.threadId'), json_extract(r.value, '$.environmentId'),
                    json_extract(r.value, '$.title')
             FROM (", $messages, ") m,
                  json_each(CASE WHEN json_valid(m.payload_json) THEN m.payload_json ELSE '{}' END,
                            '$.context.records') r
             WHERE instr(m.payload_json, ?1) > 0
               AND json_extract(r.value, '$.kind') = 'thread'
               AND json_extract(r.value, '$.contextId') = ?1
               AND json_type(r.value, '$.threadId') = 'text' ",
            $tail
        )
    };
}
// the carrying thread's newest user message with the record carried the chip;
// T3's latest-user index serves the inner query
const CARRIED_CHIP_SQL: &str = chip_records_sql!(
    "SELECT payload_json, updated_at, message_id FROM orchestration_v2_projection_messages
     WHERE thread_id = ?2 AND role = 'user'
     ORDER BY updated_at DESC, message_id DESC LIMIT 200",
    "ORDER BY m.updated_at DESC, m.message_id DESC LIMIT 1"
);
// with no carrier, every distinct target the ref names in any user message;
// the scan is complete, since a capped one could miss the older target that
// makes the ref ambiguous, and grouping comes before the limit so repeats of
// one target never crowd out another
// a full scan reads 7183 user messages (12 MB) in 30 ms
const ANY_CHIP_SQL: &str = chip_records_sql!(
    "SELECT payload_json FROM orchestration_v2_projection_messages WHERE role = 'user'",
    "GROUP BY 1, 2 LIMIT 16"
);
const LEGACY_TABLE_SQL: &str =
    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'provider_session_runtime'";
const ARCHIVED_SQL: &str =
    "SELECT archived_at IS NOT NULL FROM orchestration_v2_projection_threads WHERE thread_id = ?1";
const PUT_AWAY_SQL: &str = "SELECT archived_at IS NOT NULL OR deleted_at IS NOT NULL
     FROM orchestration_v2_projection_threads WHERE thread_id = ?1";
// every request a person must answer, with the turn item that shows it
const PENDING_REQUESTS_SQL: &str = "
    SELECT r.runtime_request_id, r.thread_id, r.kind, r.created_at, i.payload_json
    FROM orchestration_v2_projection_runtime_requests r
    LEFT JOIN orchestration_v2_projection_turn_items i
      ON i.thread_id = r.thread_id
     AND i.type IN ('user_input_request', 'approval_request')
     AND json_valid(i.payload_json)
     AND json_extract(i.payload_json, '$.requestId') = r.runtime_request_id
    WHERE r.status = 'pending'
    ORDER BY r.created_at, r.runtime_request_id";
// the statuses of T3's `isActiveRun`, the run a queued message waits behind
const ACTIVE_RUN_SQL: &str = "
    SELECT run_id FROM orchestration_v2_projection_runs
    WHERE thread_id = ?1 AND status IN ('preparing', 'starting', 'running', 'waiting')
    ORDER BY ordinal DESC LIMIT 1";
// a compaction run is one whose user message is the compact command, whether
// homebased or T3's own idle compaction dispatched it
const COMPACTION_RUN_SQL: &str = "
    SELECT 1 FROM orchestration_v2_projection_runs r
    JOIN orchestration_v2_projection_messages m
      ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
    WHERE r.thread_id = ?1 AND r.status IN ('preparing', 'starting', 'running', 'waiting')
      AND json_valid(r.payload_json) AND json_valid(m.payload_json)
      AND json_extract(m.payload_json, '$.text') = ?2
    LIMIT 1";
// what a child thread's deferred settle waits on: the thread row, the newest
// run of any status, and whether a user message came after the report. T3
// writes ISO 8601 times with a `Z` suffix, which `julianday` reads. T3's
// partial index of user messages serves the lookup and skips the far more
// numerous assistant messages that a time bound on all messages would read
pub(super) const SETTLE_CHECK_SQL: &str = "
    SELECT t.archived_at IS NOT NULL OR t.deleted_at IS NOT NULL,
           CASE WHEN json_valid(t.payload_json)
               THEN COALESCE(json_extract(t.payload_json, '$.settledOverride') = 'settled', 0)
               ELSE 0 END,
           latest.run_id,
           COALESCE(latest.status IN ('queued', 'preparing', 'starting', 'running', 'waiting'), 0),
           EXISTS (SELECT 1 FROM orchestration_v2_projection_messages m
                   WHERE m.thread_id = t.thread_id AND m.role = 'user'
                     AND julianday(m.created_at) > julianday(?2))
    FROM orchestration_v2_projection_threads t
    LEFT JOIN (SELECT run_id, status FROM orchestration_v2_projection_runs
               WHERE thread_id = ?1 ORDER BY ordinal DESC LIMIT 1) latest ON 1
    WHERE t.thread_id = ?1";
const REQUIRED_STATE_SQL: &str = "
    SELECT p.thread_id, p.provider, p.driver, p.payload_json, p.updated_at,
           t.thread_id, t.title, t.archived_at, t.deleted_at
    FROM orchestration_v2_projection_provider_threads p
    JOIN orchestration_v2_projection_threads t ON t.thread_id = p.thread_id
    LIMIT 0";

const DRIVER_SESSIONS_SQL: &str = "
    SELECT json_extract(p.payload_json, '$.nativeThreadRef.nativeId')
    FROM orchestration_v2_projection_provider_threads p
    JOIN orchestration_v2_projection_threads t ON t.thread_id = p.thread_id
    WHERE t.deleted_at IS NULL
      AND COALESCE(p.driver, p.provider) = ?1
      AND json_valid(p.payload_json)
      AND json_type(p.payload_json, '$.nativeThreadRef.nativeId') = 'text'
    ORDER BY p.updated_at DESC";

const SESSION_WORKSPACE_SQL: &str = "
    SELECT COALESCE(
        CASE WHEN json_valid(t.payload_json)
             THEN json_extract(t.payload_json, '$.worktreePath') END,
        pr.workspace_root
    )
    FROM orchestration_v2_projection_provider_threads p
    JOIN orchestration_v2_projection_threads t ON t.thread_id = p.thread_id
    LEFT JOIN projection_projects pr ON pr.project_id = t.project_id
    WHERE t.deleted_at IS NULL
      AND COALESCE(p.driver, p.provider) = ?1
      AND json_valid(p.payload_json)
      AND json_extract(p.payload_json, '$.nativeThreadRef.nativeId') IN (?2, ?3)
    ORDER BY (t.active_provider_thread_id = p.provider_thread_id) DESC, p.updated_at DESC
    LIMIT 1";

const HAS_PROVIDER_SESSION_SQL: &str = "
    SELECT 1
    FROM orchestration_v2_projection_provider_threads p
    WHERE COALESCE(p.driver, p.provider) = ?1
      AND json_valid(p.payload_json)
      AND json_extract(p.payload_json, '$.nativeThreadRef.nativeId') IN (?2, ?3)
    LIMIT 1";

const PROVIDER_CONTEXT_SQL: &str = "
    SELECT t.thread_id,
           p.provider_thread_id,
           json_extract(p.payload_json, '$.contextUsage.usedTokens'),
           json_extract(p.payload_json, '$.contextUsage.maxTokens'),
           p.updated_at
    FROM orchestration_v2_projection_provider_threads p
    JOIN orchestration_v2_projection_threads t ON t.thread_id = p.thread_id
    WHERE t.deleted_at IS NULL
      AND COALESCE(p.driver, p.provider) = ?1
      AND json_valid(p.payload_json)
      AND json_extract(p.payload_json, '$.nativeThreadRef.nativeId') IN (?2, ?3)
    ORDER BY (t.active_provider_thread_id = p.provider_thread_id) DESC, p.updated_at DESC
    LIMIT 1";

const LAST_COMPACTION_SQL: &str = "
    SELECT COALESCE(
        CASE WHEN json_valid(payload_json)
             THEN COALESCE(json_extract(payload_json, '$.completedAt'),
                           json_extract(payload_json, '$.updatedAt')) END,
        updated_at
    )
    FROM orchestration_v2_projection_turn_items
    WHERE thread_id = ?1
      AND provider_thread_id = ?2
      AND type = 'compaction'
      AND status = 'completed'
    ORDER BY ordinal DESC
    LIMIT 1";

/// T3 thread that owns `provider_thread`, if any
pub(super) fn find_thread(
    path: &Path,
    provider_thread: ProviderThread,
) -> Result<Option<String>, String> {
    with_db(path, |db| {
        let (provider, cursor, session) = provider_thread.mapping();
        let (primary, fallback) = provider_thread.native_id_candidates();
        let native = db
            .query_row(NATIVE_THREAD_SQL, [provider, &primary, &fallback], |row| {
                row.get(0)
            })
            .optional()
            .map_err(|_| "statev2.sqlite thread lookup failed".to_string())?;
        if native.is_some() {
            return Ok(native);
        }
        let Some(cursor) = cursor else {
            return Ok(None);
        };
        if !has_legacy_table(db)? {
            return Ok(None);
        }

        let session = session.to_string();
        db.query_row(
            LEGACY_THREAD_SQL,
            rusqlite::params![provider, cursor, session],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| "statev2.sqlite legacy thread lookup failed".to_string())
    })
}

/// Every non-deleted session UUID of `driver` recorded in T3's state
pub(super) fn driver_session_ids(
    path: &Path,
    driver: &str,
) -> Result<Vec<crate::domain::ThreadId>, String> {
    with_db(path, |db| {
        let mut statement = db
            .prepare(DRIVER_SESSIONS_SQL)
            .map_err(|_| format!("statev2.sqlite {driver} session query failed"))?;
        let rows = statement
            .query_map([driver], |row| row.get::<_, String>(0))
            .map_err(|_| format!("statev2.sqlite {driver} session query failed"))?;
        let mut ids = Vec::new();
        for row in rows {
            let raw = row.map_err(|_| format!("statev2.sqlite {driver} session query failed"))?;
            if let Ok(id) = ProviderThread::canonical_native(driver, &raw).parse() {
                ids.push(id);
            }
        }
        Ok(ids)
    })
}

/// Workspace path of the non-deleted T3 thread owning `provider_thread`, if any
///
/// Outer `None` means T3 does not own `provider_thread`; inner `None` means T3
/// owns it without a recorded workspace path
pub(super) fn session_workspace(
    path: &Path,
    provider_thread: ProviderThread,
) -> Result<Option<Option<String>>, String> {
    with_db(path, |db| {
        let (driver, _, _) = provider_thread.mapping();
        let (primary, fallback) = provider_thread.native_id_candidates();
        db.query_row(
            SESSION_WORKSPACE_SQL,
            [driver, &primary, &fallback],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| "statev2.sqlite session workspace lookup failed".to_string())
    })
}

/// Whether `statev2.sqlite` has any provider-thread row for `provider_thread`,
/// including one whose owning T3 thread was deleted
pub(super) fn has_provider_session(
    path: &Path,
    provider_thread: ProviderThread,
) -> Result<bool, String> {
    with_db(path, |db| {
        let (driver, _, _) = provider_thread.mapping();
        let (primary, fallback) = provider_thread.native_id_candidates();
        db.query_row(
            HAS_PROVIDER_SESSION_SQL,
            [driver, &primary, &fallback],
            |_| Ok(()),
        )
        .optional()
        .map(|row| row.is_some())
        .map_err(|_| "statev2.sqlite provider session lookup failed".to_string())
    })
}

/// Context usage T3 records on the provider thread row for `provider_thread`
pub(super) fn provider_context_usage(
    path: &Path,
    provider_thread: ProviderThread,
    with_compaction: bool,
) -> Result<Option<super::T3ContextUsage>, String> {
    with_db(path, |db| {
        let (driver, _, _) = provider_thread.mapping();
        let (primary, fallback) = provider_thread.native_id_candidates();
        let row = db
            .query_row(PROVIDER_CONTEXT_SQL, [driver, &primary, &fallback], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .optional()
            .map_err(|_| "statev2.sqlite context usage lookup failed".to_string())?;
        let Some((t3_thread, provider_thread_id, used, max, updated_at)) = row else {
            return Ok(None);
        };
        let Some(tokens) = used
            .and_then(|value| u64::try_from(value).ok())
            .filter(|&n| n > 0)
        else {
            return Ok(None);
        };
        let window = max
            .and_then(|value| u64::try_from(value).ok())
            .filter(|&n| n > 0);
        let Ok(last_active) = DateTime::parse_from_rfc3339(&updated_at).map(|at| at.to_utc())
        else {
            return Ok(None);
        };
        let compacted_at = if with_compaction {
            compaction_time(db, &t3_thread, &provider_thread_id)
        } else {
            None
        };
        Ok(Some(super::T3ContextUsage {
            tokens,
            window,
            last_active,
            compacted_at,
        }))
    })
}

/// When T3 last finished compacting provider thread `provider_thread` of T3
/// thread `t3_thread`, if it did and the time reads
pub(super) fn last_compaction(
    path: &Path,
    t3_thread: &str,
    provider_thread: &str,
) -> Option<DateTime<chrono::Utc>> {
    with_db(path, |db| {
        Ok::<_, String>(compaction_time(db, t3_thread, provider_thread))
    })
    .ok()
    .flatten()
}

fn compaction_time(
    db: &Connection,
    t3_thread: &str,
    provider_thread: &str,
) -> Option<DateTime<chrono::Utc>> {
    db.prepare_cached(LAST_COMPACTION_SQL)
        .and_then(|mut statement| {
            statement
                .query_row([t3_thread, provider_thread], |row| {
                    row.get::<_, Option<String>>(0)
                })
                .optional()
        })
        .ok()
        .flatten()
        .flatten()
        .and_then(|at| DateTime::parse_from_rfc3339(&at).ok().map(|at| at.to_utc()))
}

// whether one thread runs a task another delegated to it, as `delegate_task`
// children do; T3 records that only in the thread's own lineage
const DELEGATED_THREAD_SQL: &str = "
    SELECT CASE WHEN json_valid(payload_json)
               THEN COALESCE(json_extract(payload_json, '$.lineage.relationshipToParent')
                             = 'subagent', 0)
               ELSE 0 END
    FROM orchestration_v2_projection_threads
    WHERE thread_id = ?1 AND deleted_at IS NULL";

/// Whether T3 thread `t3_thread` runs a delegated task; a missing or deleted
/// thread runs none
pub(super) fn is_delegated_thread(path: &Path, t3_thread: &str) -> Result<bool, String> {
    with_db(path, |db| {
        db.query_row(DELEGATED_THREAD_SQL, [t3_thread], |row| row.get(0))
            .optional()
            .map(|delegated| delegated.unwrap_or(false))
            .map_err(|_| "statev2.sqlite delegated thread lookup failed".to_string())
    })
}

/// Active provider thread of T3 thread `t3_thread`: its driver, its native id
/// once it has one, and whether it is of the instance the thread selects
pub(super) fn active_thread(path: &Path, t3_thread: &str) -> Result<Option<ActiveThread>, String> {
    with_db(path, |db| {
        db.query_row(ACTIVE_THREAD_SQL, [t3_thread], ActiveThread::from_row)
            .optional()
            .map_err(|_| "statev2.sqlite active provider thread lookup failed".to_string())
    })
}

/// Run of T3 thread `t3_thread` that holds its provider turn, if any
pub(super) fn active_run(path: &Path, t3_thread: &str) -> Result<Option<String>, String> {
    with_db(path, |db| {
        db.query_row(ACTIVE_RUN_SQL, [t3_thread], |row| row.get(0))
            .optional()
            .map_err(|_| "statev2.sqlite active run lookup failed".to_string())
    })
}

/// Whether T3 thread `t3_thread` runs a compaction now, a run whose message
/// is `command`
pub(super) fn compaction_running(
    path: &Path,
    t3_thread: &str,
    command: &str,
) -> Result<bool, String> {
    with_db(path, |db| {
        db.query_row(COMPACTION_RUN_SQL, [t3_thread, command], |_| Ok(()))
            .optional()
            .map(|run| run.is_some())
            .map_err(|_| "statev2.sqlite compaction run lookup failed".to_string())
    })
}

/// What the deferred settle of `t3_thread` sees, for a report saved at `since`
///
/// A thread with no row reads as put away, as in [`is_put_away`]
pub(super) fn settle_state(
    path: &Path,
    t3_thread: &str,
    since: &str,
) -> Result<super::SettleState, String> {
    with_db(path, |db| {
        let row = db
            .query_row(SETTLE_CHECK_SQL, [t3_thread, since], |row| {
                Ok(super::SettleState {
                    put_away: row.get(0)?,
                    settled: row.get(1)?,
                    latest_run: row.get(2)?,
                    run_active: row.get(3)?,
                    later_message: row.get(4)?,
                })
            })
            .optional()
            .map_err(|_| "statev2.sqlite settle lookup failed".to_string())?;
        Ok(row.unwrap_or(super::SettleState {
            put_away: true,
            settled: false,
            latest_run: None,
            run_active: false,
            later_message: false,
        }))
    })
}

/// One row of [`ACTIVE_THREAD_SQL`]: the provider thread a T3 thread runs next
pub(super) struct ActiveThread {
    /// Driver of the provider thread
    pub(super) driver: String,
    /// Its native id, once it has one
    pub(super) native: Option<String>,
    /// Whether it is of the instance the thread selects
    pub(super) selected: bool,
}

impl ActiveThread {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            driver: row.get(0)?,
            native: row.get(1)?,
            selected: row.get(2)?,
        })
    }
}

fn has_legacy_table(db: &Connection) -> Result<bool, String> {
    db.query_row(LEGACY_TABLE_SQL, [], |_| Ok(()))
        .optional()
        .map(|table| table.is_some())
        .map_err(|_| "statev2.sqlite table lookup failed".to_string())
}

/// The threads the thread context record `context`, the `ref` of a T3 chip,
/// names
///
/// T3 keeps the chip's record in the message that carried it, at
/// `$.context.records[]`, and the id is unique only in that message. With
/// `carrier`, the T3 thread whose message carried the chip, the result is the
/// target of that thread's newest user message with the record. Otherwise,
/// or when none of its recent messages has it, it is every distinct target
/// the id names in any user message, for the caller to accept only when there
/// is one
pub(super) fn chip_targets(
    path: &Path,
    context: &str,
    carrier: Option<&str>,
) -> Result<Vec<super::ChipTarget>, String> {
    with_db(path, |db| {
        let failed = |_| "statev2.sqlite chip lookup failed".to_string();
        let target = |row: &Row<'_>| {
            Ok(super::ChipTarget {
                thread: row.get(0)?,
                environment: row.get(1)?,
                title: row.get(2)?,
            })
        };
        if let Some(carrier) = carrier
            && let Some(carried) = db
                .query_row(CARRIED_CHIP_SQL, [context, carrier], target)
                .optional()
                .map_err(failed)?
        {
            return Ok(vec![carried]);
        }
        let mut statement = db.prepare(ANY_CHIP_SQL).map_err(failed)?;
        statement
            .query_map([context], target)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(failed)
    })
}

/// Check that an existing state has the tables homebased reads
///
/// Every failure is an error, whether the database is locked now or its
/// schema is one homebased does not read, so a lookup that cannot read T3 is
/// never taken for one that found no threads
pub(super) fn check_schema(path: &Path) -> Result<(), String> {
    with_db(path, check_connection)
}

/// [`check_schema`] on an open connection
pub(super) fn check_connection(db: &Connection) -> Result<(), String> {
    match db.prepare_cached(REQUIRED_STATE_SQL) {
        Ok(_) => Ok(()),
        Err(rusqlite::Error::SqliteFailure(failure, _))
            if matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ) =>
        {
            Err("statev2.sqlite is locked".into())
        }
        Err(_) => Err("statev2.sqlite lacks the thread tables homebased reads".into()),
    }
}

pub(super) fn schema_matches(path: &Path) -> bool {
    with_db(path, |db| {
        Ok::<_, String>(db.prepare_cached(REQUIRED_STATE_SQL).is_ok())
    })
    .unwrap_or(false)
}

const THREAD_FORK_SQL: &str = "
    SELECT deleted_at IS NULL,
           CASE WHEN json_valid(payload_json)
               THEN json_extract(payload_json, '$.forkedFrom.type') END,
           CASE WHEN json_valid(payload_json)
               THEN json_extract(payload_json, '$.forkedFrom.threadId') END,
           CASE WHEN json_valid(payload_json)
               THEN json_extract(payload_json, '$.forkedFrom.runId') END
    FROM orchestration_v2_projection_threads WHERE thread_id = ?1";
const RUN_ORDINAL_SQL: &str =
    "SELECT ordinal FROM orchestration_v2_projection_runs WHERE run_id = ?1";
// every item counts toward a position, so the scan reads all of them; the
// largest thread here, 18,542 items, scans in 30 ms
const SEGMENT_ITEMS_SQL: &str = "
    SELECT ordinal, type IN ('user_message', 'assistant_message')
    FROM orchestration_v2_projection_turn_items
    WHERE thread_id = ?1 AND ordinal < ?2
    ORDER BY ordinal";
const MESSAGE_SQL: &str = "
    SELECT type, status,
           json_extract(payload_json, '$.text'),
           json_extract(payload_json, '$.createdBy'),
           json_extract(payload_json, '$.creationSource'),
           json_extract(payload_json, '$.senderThreadId'),
           COALESCE(json_extract(payload_json, '$.completedAt'),
                    json_extract(payload_json, '$.startedAt'), updated_at)
    FROM orchestration_v2_projection_turn_items
    WHERE thread_id = ?1 AND ordinal = ?2 AND json_valid(payload_json)";

/// Turn item ordinals of one run: run `n` numbers its items from
/// `n * RUN_ORDINAL_STRIDE + 1`
const RUN_ORDINAL_STRIDE: i64 = 1_000_000;
/// Most forks a thread's view follows back, against a cycle in bad state
const MAX_FORK_DEPTH: usize = 16;

/// One stretch of a thread's view: the items of `thread` below `below`
struct Segment {
    thread: String,
    below: i64,
}

/// One message of a thread's view, before its text is read
struct MessageEntry {
    position: i64,
    /// Index into the view's segments
    segment: usize,
    ordinal: i64,
}

/// One row of [`THREAD_FORK_SQL`]
struct ForkRow {
    /// Whether the thread is not deleted
    live: bool,
    /// `forkedFrom.type`: `run`, `node`, or none for a thread never forked
    kind: Option<String>,
    parent: Option<String>,
    run: Option<String>,
}

impl ForkRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            live: row.get(0)?,
            kind: row.get(1)?,
            parent: row.get(2)?,
            run: row.get(3)?,
        })
    }
}

/// The stretches T3 shows as `t3_thread`'s items, oldest first
///
/// A thread forked from a run shows its parent's items through that run, as
/// `inherited`, then its own; a thread forked from a node, as a subagent is,
/// inherits nothing
fn view_segments(db: &Connection, t3_thread: &str) -> Result<Vec<Segment>, MessageReadError> {
    let mut segments = vec![Segment {
        thread: t3_thread.to_owned(),
        below: i64::MAX,
    }];
    let mut current = t3_thread.to_owned();
    while segments.len() <= MAX_FORK_DEPTH {
        let fork = db
            .query_row(THREAD_FORK_SQL, [&current], ForkRow::from_row)
            .optional()
            .map_err(message_query_failed)?;
        let fork = match fork {
            Some(fork) => fork,
            None if current == t3_thread => return Err(MessageReadError::ThreadMissing),
            // a parent T3 no longer has leaves nothing to inherit
            None => break,
        };
        if !fork.live && current == t3_thread {
            return Err(MessageReadError::ThreadMissing);
        }
        let (Some("run"), Some(parent), Some(run)) = (fork.kind.as_deref(), fork.parent, fork.run)
        else {
            break;
        };
        let Some(run_ordinal) = run_ordinal(db, &run)? else {
            break;
        };
        if segments.iter().any(|segment| segment.thread == parent) {
            break;
        }
        segments.push(Segment {
            thread: parent.clone(),
            below: (run_ordinal + 1).saturating_mul(RUN_ORDINAL_STRIDE),
        });
        current = parent;
    }
    segments.reverse();
    Ok(segments)
}

/// Ordinal of `run`, from its row or else from the `:ordinal:<n>` its id ends with
fn run_ordinal(db: &Connection, run: &str) -> Result<Option<i64>, MessageReadError> {
    let stored: Option<i64> = db
        .query_row(RUN_ORDINAL_SQL, [run], |row| row.get(0))
        .optional()
        .map_err(message_query_failed)?;
    Ok(stored.or_else(|| run.rsplit_once(":ordinal:")?.1.parse().ok()))
}

/// Every message of a thread's view, with the position T3 gives it
///
/// T3 numbers every item of the view from 0, messages or not, with one
/// synthetic `fork` item after each inherited stretch
fn view_messages(
    db: &Connection,
    segments: &[Segment],
) -> Result<Vec<MessageEntry>, MessageReadError> {
    let mut statement = db
        .prepare(SEGMENT_ITEMS_SQL)
        .map_err(message_query_failed)?;
    let mut entries = Vec::new();
    let mut position = 0_i64;
    for (index, segment) in segments.iter().enumerate() {
        if index > 0 {
            position += 1;
        }
        let items = statement
            .query_map(rusqlite::params![segment.thread, segment.below], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?))
            })
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .map_err(message_query_failed)?;
        for (ordinal, is_message) in items {
            if is_message {
                entries.push(MessageEntry {
                    position,
                    segment: index,
                    ordinal,
                });
            }
            position += 1;
        }
    }
    Ok(entries)
}

fn message_query_failed(error: rusqlite::Error) -> MessageReadError {
    MessageReadError::Unreadable(format!("T3 message query failed: {error}"))
}

/// The messages of T3 thread `t3_thread` that `page` asks for, oldest first,
/// numbered by T3's positions, the same that `t3_thread_read` gives
///
/// # Errors
///
/// [`MessageReadError::ThreadMissing`] for a thread that is gone or deleted,
/// [`MessageReadError::ItemMissing`] for an item position with no message, and
/// [`MessageReadError::Unreadable`] when the state cannot be read
pub(super) fn thread_messages(
    path: &Path,
    t3_thread: &str,
    page: MessagePage,
) -> Result<MessagesPage, MessageReadError> {
    with_db(path, |db| {
        let segments = view_segments(db, t3_thread)?;
        let entries = view_messages(db, &segments)?;

        let limit = usize::from(page.limit.get());
        let before = |position: i64| entries.partition_point(|entry| entry.position < position);
        let after = |position: i64| entries.partition_point(|entry| entry.position <= position);
        // `chosen` is a range of `entries`; `floor` and `ceiling` bound it in
        // positions when it is empty, so the page still says what lies around it
        let (chosen, floor, ceiling, offset) = match page.window {
            MessageWindow::Newest => (entries.len().saturating_sub(limit)..entries.len(), 0, 0, 0),
            MessageWindow::Oldest => (0..limit.min(entries.len()), 0, 0, 0),
            MessageWindow::Before { position } => {
                let end = before(position);
                (end.saturating_sub(limit)..end, position, position - 1, 0)
            }
            MessageWindow::After { position } => {
                let start = after(position);
                (
                    start..(start + limit).min(entries.len()),
                    position + 1,
                    position,
                    0,
                )
            }
            MessageWindow::Item { position, offset } => {
                let start = before(position);
                if entries
                    .get(start)
                    .is_none_or(|entry| entry.position != position)
                {
                    return Err(MessageReadError::ItemMissing(position));
                }
                (start..start + 1, position, position, offset)
            }
        };
        let window = &entries[chosen.clone()];
        let floor = window.first().map_or(floor, |entry| entry.position);
        let ceiling = window.last().map_or(ceiling, |entry| entry.position);
        let earlier = entries
            .first()
            .filter(|entry| entry.position < floor)
            .map(|_| floor);
        let later = entries
            .last()
            .filter(|entry| entry.position > ceiling)
            .map(|_| ceiling);

        let mut statement = db.prepare(MESSAGE_SQL).map_err(message_query_failed)?;
        let max_chars = page.max_chars.get();
        let mut messages = Vec::with_capacity(window.len());
        for entry in window {
            let segment = &segments[entry.segment];
            let inherited_from =
                (entry.segment + 1 < segments.len()).then(|| segment.thread.clone());
            let message = statement
                .query_row(rusqlite::params![segment.thread, entry.ordinal], |row| {
                    message_from_row(row, entry.position, offset, max_chars, inherited_from)
                })
                .optional()
                .map_err(message_query_failed)?;
            // an item whose payload is not JSON has no text to show
            messages.extend(message);
        }
        Ok(MessagesPage {
            messages,
            earlier,
            later,
        })
    })
}

/// One row of [`MESSAGE_SQL`], its text cut to `max_chars` from `offset`
fn message_from_row(
    row: &Row<'_>,
    position: i64,
    offset: u32,
    max_chars: u32,
    inherited_from: Option<String>,
) -> rusqlite::Result<ThreadMessage> {
    let role = match row.get::<_, String>(0)?.as_str() {
        "user_message" => MessageRole::User,
        _ => MessageRole::Assistant,
    };
    let full: Option<String> = row.get(2)?;
    let full = full.unwrap_or_default();
    // a message over `u32::MAX` characters cannot fit T3's state anyway
    let chars = u32::try_from(full.chars().count()).unwrap_or(u32::MAX);
    let text: String = full
        .chars()
        .skip(offset as usize)
        .take(max_chars as usize)
        .collect();
    let end = offset.saturating_add(max_chars);
    let at: Option<String> = row.get(6)?;
    let (created_by, source, sender_thread) = match role {
        MessageRole::User => (row.get(3)?, row.get(4)?, row.get(5)?),
        // T3 records no sender on the agent's own text
        MessageRole::Assistant => (None, None, None),
    };
    Ok(ThreadMessage {
        position,
        role,
        created_by,
        source,
        sender_thread,
        inherited_from,
        status: row.get(1)?,
        at: at.and_then(|at| DateTime::parse_from_rfc3339(&at).ok().map(|at| at.to_utc())),
        text,
        chars,
        next_offset: (end < chars).then_some(end),
    })
}

/// Send `text` to `thread_id` as a message that T3 starts, steers, or queues
///
/// An archived thread is unarchived first. V2 would run the turn while the
/// thread stays archived, where nobody sees it. Once T3 has the message, a queue
/// that holds only unattended messages is resumed; see [`held`]
pub(super) async fn start_turn(
    client: &ClientHandle,
    state: &Path,
    archived: bool,
    thread_id: &str,
    text: &str,
    before_send: Option<&crate::callback::send_check::SendCheck>,
    start: TurnStart,
) -> Result<(), ApiFailure> {
    // the turn reaches the agent either way, so a failed unarchive only costs visibility
    if archived {
        let command_id = deterministic_id("homebased-t3-unarchive", thread_id, text);
        let unarchive = json!({
            "type": "thread.unarchive",
            "commandId": command_id,
            "threadId": thread_id
        });
        let _ = client
            .call_rpc(DISPATCH_METHOD, &unarchive, RPC_TIMEOUT)
            .await;
    }

    let command_id = deterministic_id("homebased-t3-command", thread_id, text);
    let message_id = held::message_id(thread_id, text);
    let payload = dispatch_payload(thread_id, &command_id, &message_id, text, start);
    dispatch(client, &payload, before_send).await?;
    held::release(client, state, thread_id).await;
    Ok(())
}

/// Send a `/compact` turn, keyed by `key`
///
/// The ids derive from `key`, so a retry for the same message, idle period, or
/// run does not compact twice, while a later one can compact again. With
/// [`TurnStart::Auto`] T3 refuses it while a run is active; with
/// [`TurnStart::AfterActive`] it waits behind that run
pub(super) async fn compact(
    client: &ClientHandle,
    thread_id: &str,
    key: &str,
    start: TurnStart,
) -> Result<(), ApiFailure> {
    let command_id = deterministic_id("homebased-t3-compact-command", thread_id, key);
    let message_id = deterministic_id("homebased-t3-compact-message", thread_id, key);
    let payload = dispatch_payload(thread_id, &command_id, &message_id, COMPACT_COMMAND, start);
    // no `held::release`: compacting an idle thread must not restart work someone stopped
    dispatch(client, &payload, None).await
}

/// Settle `thread_id` unless a run after `run` has started
///
/// The command id derives from the run, so a retried settle for the same
/// report is one command to T3
pub(super) async fn settle(
    client: &ClientHandle,
    thread_id: &str,
    run: &str,
) -> Result<(), ApiFailure> {
    let command_id = deterministic_id("homebased-t3-settle", thread_id, run);
    let payload = json!({
        "type": "thread.settle",
        "commandId": command_id,
        "threadId": thread_id,
        "expectedLatestRunId": run,
    });
    dispatch(client, &payload, None).await
}

/// End `run` of `thread_id`
///
/// The command id derives from the run, so a retry is one command to T3
pub(super) async fn interrupt(
    client: &ClientHandle,
    thread_id: &str,
    run: &str,
    reason: &str,
) -> Result<(), ApiFailure> {
    let payload = json!({
        "type": "run.interrupt",
        "commandId": deterministic_id("homebased-t3-interrupt", thread_id, run),
        "threadId": thread_id,
        "runId": run,
        "reason": reason,
    });
    dispatch(client, &payload, None).await
}

/// Stop `thread_id` as its Stop button does, delegated tasks included
///
/// `key` names the state stopped, such as the active run, so a retry is one
/// command while a stop after a later run is another
pub(super) async fn stop(
    client: &ClientHandle,
    thread_id: &str,
    key: &str,
    reason: &str,
) -> Result<(), ApiFailure> {
    let payload = json!({
        "type": "thread.stop",
        "commandId": deterministic_id("homebased-t3-stop", thread_id, key),
        "threadId": thread_id,
        "reason": reason,
        "stopDelegatedTasks": true,
    });
    dispatch(client, &payload, None).await
}

/// Answer the pending question `request` of `thread_id`
pub(super) async fn respond(
    client: &ClientHandle,
    thread_id: &str,
    request: &str,
    answers: &Value,
) -> Result<(), ApiFailure> {
    let payload = json!({
        "type": "runtime-request.respond",
        "commandId": deterministic_id("homebased-t3-respond", thread_id, request),
        "threadId": thread_id,
        "requestId": request,
        "answers": answers,
    });
    dispatch(client, &payload, None).await
}

/// Every request a person must answer in any thread, oldest first
///
/// # Errors
///
/// When the state cannot be read, or predates runtime requests
pub(super) fn pending_requests(path: &Path) -> Result<Vec<super::PendingRequest>, String> {
    with_db(path, |db| {
        let mut statement = db
            .prepare(PENDING_REQUESTS_SQL)
            .map_err(|_| "statev2.sqlite has no runtime requests to read".to_string())?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            })
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .map_err(|_| "statev2.sqlite pending request query failed".to_string())?;

        let mut requests: Vec<super::PendingRequest> = Vec::new();
        for (id, thread, kind, created_at, card) in rows {
            // a request shown by two cards is one request
            if requests.iter().any(|request| request.id == id) {
                continue;
            }
            let card: Value = card
                .and_then(|text| serde_json::from_str(&text).ok())
                .unwrap_or(Value::Null);
            requests.push(super::PendingRequest::from_card(
                id, thread, kind, created_at, &card,
            ));
        }
        Ok(requests)
    })
}

pub(super) async fn dispatch(
    client: &ClientHandle,
    payload: &Value,
    before_send: Option<&crate::callback::send_check::SendCheck>,
) -> Result<(), ApiFailure> {
    match client
        .call_rpc_checked(DISPATCH_METHOD, payload, RPC_TIMEOUT, before_send)
        .await
    {
        Ok(Exit::Success(_)) => Ok(()),
        // only T3's typed refusal proves it did not take the message
        Ok(Exit::Failure(cause)) => match dispatch_failure(&cause) {
            ApiFailure::Refused(detail) => Err(ApiFailure::Refused(detail)),
            failure => Err(ApiFailure::Uncertain(failure.detail())),
        },
        Err(error) if error.sent => Err(ApiFailure::Uncertain(error.failure.detail())),
        Err(error) => Err(error.failure),
    }
}

/// Whether `thread_id` is archived or deleted; a thread with no row counts as
/// deleted
pub(super) fn is_put_away(state: &Path, thread_id: &str) -> Result<bool, String> {
    with_db(state, |db| {
        let put_away = db
            .prepare_cached(PUT_AWAY_SQL)
            .and_then(|mut statement| {
                statement
                    .query_row([thread_id], |row| row.get::<_, bool>(0))
                    .optional()
            })
            .map_err(|error| format!("T3 thread state cannot be read: {error}"))?;
        Ok(put_away.unwrap_or(true))
    })
}

pub(super) fn is_archived(state: &Path, thread_id: &str) -> bool {
    with_db(state, |db| {
        db.query_row(ARCHIVED_SQL, [thread_id], |row| row.get::<_, bool>(0))
            .optional()
            .map_err(|error| error.to_string())
    })
    .ok()
    .flatten()
    .unwrap_or(false)
}

/// Check the dispatch contract with an unknown thread, which starts no turn
pub(super) async fn probe_api(client: &ClientHandle, checks: &mut Vec<ProbeCheck>) -> ProbeStatus {
    let payload = dispatch_payload(
        &Uuid::now_v7().to_string(),
        &Uuid::now_v7().to_string(),
        &Uuid::now_v7().to_string(),
        "homebased compatibility probe",
        TurnStart::Auto,
    );
    let failure = match client
        .call_rpc(DISPATCH_METHOD, &payload, RPC_TIMEOUT)
        .await
    {
        Ok(Exit::Failure(cause)) => dispatch_failure(&cause),
        Ok(Exit::Success(_)) => {
            ApiFailure::Changed("message dispatch accepted an unknown thread".into())
        }
        Err(error) => error.failure,
    };
    match failure {
        ApiFailure::Delivery(_) | ApiFailure::Refused(_) => {
            checks.push(passed(
                "dispatch",
                "unknown thread returned OrchestrationV2DispatchCommandError",
            ));
            ProbeStatus::Compatible
        }
        ApiFailure::Unavailable(detail) | ApiFailure::Uncertain(detail) => {
            checks.push(failed("dispatch", detail));
            ProbeStatus::Unavailable
        }
        ApiFailure::Changed(detail) => {
            checks.push(failed("dispatch", detail));
            ProbeStatus::Changed
        }
    }
}

// matches what the T3 web client sends for a user message
pub(super) fn dispatch_payload(
    thread_id: &str,
    command_id: &str,
    message_id: &str,
    text: &str,
    start: TurnStart,
) -> Value {
    let mut payload = json!({
        "type": "message.dispatch",
        "commandId": command_id,
        "createdBy": "user",
        "creationSource": "server",
        "threadId": thread_id,
        "messageId": message_id,
        "text": text,
        "attachments": [],
    });
    // with `deliveryIntent` set, T3 decides whether the message starts a turn,
    // steers the active run, or waits for it; T3's web client queues a message
    // behind its own compaction with `queue_after_active` and no intent
    match start {
        TurnStart::Auto => {
            payload["deliveryIntent"] = json!("auto");
            payload["dispatchMode"] = json!({ "type": "start_immediately" });
        }
        TurnStart::AfterActive => {
            payload["dispatchMode"] = json!({ "type": "queue_after_active" });
        }
    }
    payload
}

/// A typed dispatch refusal, or a changed contract for any other failure
///
/// Details stay free of ids so probe fingerprints are stable
fn dispatch_failure(cause: &[Value]) -> ApiFailure {
    let Some(first) = cause.first() else {
        return ApiFailure::Changed("message dispatch failed with an empty cause".into());
    };
    match first.get("_tag").and_then(Value::as_str) {
        Some("Fail") => {
            let tag = first
                .get("error")
                .and_then(|error| error.get("_tag"))
                .and_then(Value::as_str)
                .unwrap_or("an untagged error");
            if tag == DISPATCH_ERROR {
                ApiFailure::Refused("T3 could not dispatch the message to this thread".into())
            } else {
                ApiFailure::Changed(format!("message dispatch failed with {tag}"))
            }
        }
        Some("Interrupt") => ApiFailure::Unavailable("message dispatch was interrupted".into()),
        _ => ApiFailure::Changed("message dispatch failed with a defect".into()),
    }
}

/// A fresh, positive answer about one T3 desktop owner
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DesktopMapping {
    Closed,
    Current {
        provider: ProviderThread,
        instance: String,
    },
}

// compare parsed IDs so a different UUID spelling cannot conceal a second owner
#[cfg(target_os = "linux")]
fn matching_sessions(db: &Connection, provider: ProviderThread, sql: &str) -> Option<usize> {
    let driver = provider.mapping().0;
    let mut query = db.prepare(sql).ok()?;
    let mut rows = query.query([driver]).ok()?;
    let mut matches = 0;
    while let Some(row) = rows.next().ok()? {
        if let Some(id) = row.get::<_, Option<String>>(0).ok()?
            && ProviderThread::from_driver_native(driver, &id) == Some(provider)
        {
            matches += 1;
        }
    }
    Some(matches)
}

/// Check a standalone claim without trusting a missing thread variable
#[cfg(target_os = "linux")]
pub(crate) fn desktop_standalone(env: &super::T3Env, provider: ProviderThread) -> Option<bool> {
    let data = env.userdata();
    if !data.try_exists().ok()? {
        return Some(true);
    }
    let db = super::state_connection(&super::state_path(&data)).ok()?;
    let (driver, cursor, id) = provider.mapping();
    let known = matching_sessions(
        &db,
        provider,
        "SELECT CASE WHEN json_valid(p.payload_json)
                     AND json_type(p.payload_json, '$.nativeThreadRef.nativeId') = 'text'
                THEN json_extract(p.payload_json, '$.nativeThreadRef.nativeId') END
         FROM orchestration_v2_projection_provider_threads p
         WHERE COALESCE(p.driver,p.provider) = ?1",
    )? != 0;
    if known || !has_legacy_table(&db).ok()? {
        return Some(!known);
    }
    let imported = db
        .query_row(
            LEGACY_THREAD_SQL,
            [driver, cursor?, &id.to_string()],
            |_| Ok(()),
        )
        .optional()
        .ok()?;
    Some(imported.is_none())
}

/// Read the lifecycle, current selection and reverse mapping in one snapshot
///
/// A missing projection or a switch in progress cannot attest either ownership
/// or deletion. Never use the cached last good snapshot to grant access
#[cfg(target_os = "linux")]
pub(crate) fn desktop_mapping(env: &super::T3Env, thread: &str) -> Option<(Uuid, DesktopMapping)> {
    let environment = super::environment_id(env)?
        .parse::<Uuid>()
        .ok()
        .filter(|v| !v.is_nil())?;
    let mut db = super::state_connection(&super::state_path(&env.userdata())).ok()?;
    let db = db.transaction().ok()?;
    let ended = db
        .query_row(PUT_AWAY_SQL, [thread], |row| row.get::<_, bool>(0))
        .ok()?;
    if ended {
        return Some((environment, DesktopMapping::Closed));
    }
    let (active, instance, owner) = db
        .query_row(ACTIVE_THREAD_SQL, [thread], |row| {
            Ok((
                ActiveThread::from_row(row)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .ok()?;
    if owner != thread || instance.trim().is_empty() {
        return None;
    }
    let provider = super::resumed(&active).filter(|p| !p.id().is_detached())?;
    // a fork must get its own native session before either side can attach
    let owners = matching_sessions(
        &db,
        provider,
        "SELECT CASE WHEN json_valid(p.payload_json)
                     AND json_type(p.payload_json, '$.nativeThreadRef.nativeId') = 'text'
                THEN json_extract(p.payload_json, '$.nativeThreadRef.nativeId') END
         FROM orchestration_v2_projection_threads t
         JOIN orchestration_v2_projection_provider_threads p
           ON p.provider_thread_id = t.active_provider_thread_id
         WHERE t.deleted_at IS NULL AND t.archived_at IS NULL
           AND COALESCE(p.driver,p.provider) = ?1",
    )?;
    (owners == 1).then_some((environment, DesktopMapping::Current { provider, instance }))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{ApiFailure, dispatch_failure};

    #[test]
    fn only_the_typed_dispatch_error_is_a_refusal() {
        let refused = dispatch_failure(&[json!({
            "_tag": "Fail",
            "error": { "_tag": "OrchestrationV2DispatchCommandError", "message": "No projection" }
        })]);
        let decode = dispatch_failure(&[json!({
            "_tag": "Fail",
            "error": { "_tag": "SchemaError" }
        })]);
        let defect = dispatch_failure(&[json!({ "_tag": "Die", "defect": "boom" })]);

        assert!(matches!(refused, ApiFailure::Refused(_)));
        assert!(
            matches!(decode, ApiFailure::Changed(detail) if detail == "message dispatch failed with SchemaError")
        );
        assert!(matches!(defect, ApiFailure::Changed(_)));
    }
}
