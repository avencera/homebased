//! Let a turn already handling a Homebased event take the next events too
//!
//! T3 normally gives each queued event its own turn. A burst of results can
//! then delay a person's next message by the sum of all those turns. T3's
//! unattended promotion moves an existing queued message to a specific live
//! turn without interrupting tools or starting a replacement turn

use std::path::Path;

use serde_json::json;

use super::client::ClientHandle;
use super::state::with_db;
use super::v2::dispatch;
use super::{deterministic_id, held};

// start with the recovery index, then read just the running and queued
// messages of those threads. Keep non-events in order as boundaries
pub(super) const BATCH_SQL: &str = "
    WITH pending AS (
        SELECT q.thread_id
        FROM orchestration_v2_projection_runs q
        WHERE q.status = 'queued'
          AND q.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
        GROUP BY q.thread_id
        HAVING max(json_extract(q.payload_json, '$.queueHeld') IS 1) = 0
    )
    SELECT r.thread_id, r.run_id, r.status = 'running',
           m.message_id, json_extract(m.payload_json, '$.text')
    FROM pending p
    CROSS JOIN orchestration_v2_projection_threads t ON t.thread_id = p.thread_id
    CROSS JOIN orchestration_v2_projection_runs r ON r.thread_id = p.thread_id
    LEFT JOIN orchestration_v2_projection_messages m
      ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
    WHERE t.archived_at IS NULL AND t.deleted_at IS NULL
      AND r.status IN ('running', 'queued')
      AND r.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
      AND (r.status = 'queued' OR NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_turn_items i
          WHERE i.thread_id = r.thread_id AND i.run_id = r.run_id
            AND i.type = 'run_interrupt_request' AND i.status <> 'cancelled'))
    ORDER BY p.thread_id, r.status = 'running' DESC,
             coalesce(json_extract(r.payload_json, '$.queuePosition'), r.ordinal), r.ordinal";

pub(super) struct EventBatch {
    thread: String,
    target: String,
    queued: Vec<String>,
}

enum Entry {
    Running(String),
    Queued(String),
    Boundary,
}

impl Entry {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, Self)> {
        let thread: String = row.get(0)?;
        let id: Option<String> = row.get(3)?;
        let text: Option<String> = row.get(4)?;
        let entry = match (id, text) {
            (Some(id), Some(text))
                if text.starts_with("HOMEBASED_EVENT ")
                    && id == held::message_id(&thread, &text) =>
            {
                if row.get(2)? {
                    Self::Running(row.get(1)?)
                } else {
                    Self::Queued(row.get(1)?)
                }
            }
            _ => Self::Boundary,
        };
        Ok((thread, entry))
    }
}

/// The uninterrupted prefix of events behind each running event
pub(super) fn pending(state: &Path) -> Result<Vec<EventBatch>, String> {
    let entries = with_db(state, |db| {
        db.prepare_cached(BATCH_SQL)
            .and_then(|mut statement| {
                statement
                    .query_map([], Entry::read)?
                    .collect::<Result<Vec<_>, _>>()
            })
            .map_err(|error| format!("T3 event queues cannot be read: {error}"))
    })?;
    let mut batches = Vec::new();
    for entries in entries.chunk_by(|a, b| a.0 == b.0) {
        let [(thread, Entry::Running(target)), rest @ ..] = entries else {
            continue;
        };
        let mut queued = Vec::new();
        for (_, entry) in rest {
            let Entry::Queued(run) = entry else { break };
            queued.push(run.clone());
        }
        if !queued.is_empty() {
            batches.push(EventBatch {
                thread: thread.clone(),
                target: target.clone(),
                queued,
            });
        }
    }
    Ok(batches)
}

impl EventBatch {
    /// Stop at the first refusal so later events cannot pass an earlier one
    pub(super) async fn deliver(self, client: &ClientHandle) {
        let Self {
            thread,
            target,
            queued,
        } = self;
        for run in queued {
            let payload = json!({
                "type": "queued-message.promote-to-steer",
                "commandId": deterministic_id("homebased-t3-event-batch", &target, &run),
                "threadId": thread,
                "queuedRunId": run,
                "targetRunId": target,
                "unattended": true,
            });
            if let Err(failure) = dispatch(client, &payload, None).await {
                tracing::debug!(thread, target, run, detail = %failure.detail(), "T3 event batch stopped");
                break;
            }
        }
    }
}
