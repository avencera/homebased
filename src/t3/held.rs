//! Messages from homebased that T3 holds in a thread's queue
//!
//! When a run fails, is stopped, or is cut off by a restart, T3 marks every
//! queued run `queueHeld` so a person can review what they queued. A message
//! that joins a queue with a held run is held too, so one hold keeps every
//! later message. T3 releases holds on messages nobody reviews once a later run
//! completes (`releaseUnattendedHolds` in `Orchestrator.ts`), but only for
//! those not `createdBy` a user. Its client WebSocket stamps `createdBy: "user"`
//! on every dispatch, whatever the payload says (`withCreationProvenance` in
//! `ws.ts`), so homebased's messages would wait for a person forever
//!
//! `queue.resume` (`commandId`, `threadId`) ends every hold in a thread, a
//! person's included, so it is sent only when no held message is a person's.
//! Checked against T3 Code `0.1.17`

use std::path::Path;

use rusqlite::Row;
use serde_json::json;
use uuid::Uuid;

use super::client::ClientHandle;
use super::state::with_db;
use super::v2::dispatch;
use super::{COMPACT_COMMAND, deterministic_id};

pub(super) const HELD_SQL: &str = "
    SELECT m.message_id,
           json_extract(m.payload_json, '$.text'),
           json_extract(m.payload_json, '$.createdBy'),
           json_extract(m.payload_json, '$.creationSource'),
           json_extract(m.payload_json, '$.scheduledTaskId') IS NOT NULL
    FROM orchestration_v2_projection_runs r
    LEFT JOIN orchestration_v2_projection_messages m
      ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
    WHERE r.thread_id = ?1 AND r.status = 'queued'
      AND json_extract(r.payload_json, '$.queueHeld') IS 1";

// the literal type lets SQLite use T3's partial index of stop requests
pub(super) const STOPPING_SQL: &str = "
    SELECT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs r
        JOIN orchestration_v2_projection_turn_items i
          ON i.thread_id = r.thread_id AND i.run_id = r.run_id
        WHERE r.thread_id = ?1
          AND r.status IN ('preparing', 'starting', 'running', 'waiting')
          AND i.type = 'run_interrupt_request' AND i.status <> 'cancelled')";

/// What T3 holds in a thread's queue
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeldQueue {
    /// Nothing is held
    Empty,
    /// Every held message came from homebased, an agent, or a scheduled task
    Unattended,
    /// A person sent at least one held message, so they decide when it runs
    Attended,
    /// Someone just stopped the active run, which must not start the next one
    Stopping,
}

impl HeldQueue {
    fn read(state: &Path, thread: &str) -> Result<Self, String> {
        with_db(state, |db| {
            let held = db
                .prepare_cached(HELD_SQL)
                .and_then(|mut statement| {
                    statement
                        .query_map([thread], |row| is_unattended(row, thread))?
                        .collect::<Result<Vec<bool>, _>>()
                })
                .map_err(|error| format!("T3 held queue cannot be read: {error}"))?;
            if held.is_empty() {
                return Ok(Self::Empty);
            }
            if held.contains(&false) {
                return Ok(Self::Attended);
            }
            let stopping: bool = db
                .prepare_cached(STOPPING_SQL)
                .and_then(|mut statement| statement.query_row([thread], |row| row.get(0)))
                .map_err(|error| format!("T3 stop requests cannot be read: {error}"))?;
            Ok(if stopping {
                Self::Stopping
            } else {
                Self::Unattended
            })
        })
    }
}

/// Id that homebased gives the T3 message carrying `text`
pub(super) fn message_id(thread: &str, text: &str) -> String {
    deterministic_id("homebased-t3-message", thread, text)
}

/// Whether nobody reviews this held message
///
/// A row without a message or a sender counts as a person's
fn is_unattended(row: &Row<'_>, thread: &str) -> rusqlite::Result<bool> {
    let id: Option<String> = row.get(0)?;
    let text: Option<String> = row.get(1)?;
    let created_by: Option<String> = row.get(2)?;
    let source: Option<String> = row.get(3)?;
    let scheduled: bool = row.get(4)?;
    let (Some(id), Some(text), Some(created_by)) = (id, text, created_by) else {
        return Ok(false);
    };
    if created_by != "user" || scheduled {
        return Ok(true);
    }
    // a compaction's id comes from its idle period, which the message does not
    // carry; T3's own clients send `web` or `mobile`
    let compaction = text == COMPACT_COMMAND && source.as_deref() == Some("server");
    Ok(compaction || id == message_id(thread, &text))
}

/// Let T3 run the held messages in `thread` when none of them is a person's
///
/// The message just sent is already with T3, so a failure here only leaves the
/// queue held until the next one
pub(super) async fn release(client: &ClientHandle, state: &Path, thread: &str) {
    match HeldQueue::read(state, thread) {
        Ok(HeldQueue::Empty) => return,
        Ok(HeldQueue::Unattended) => {}
        Ok(held @ (HeldQueue::Attended | HeldQueue::Stopping)) => {
            tracing::debug!(thread, ?held, "T3 queue stays held");
            return;
        }
        Err(detail) => {
            tracing::warn!(thread, %detail, "held T3 queue was not checked");
            return;
        }
    }
    // a fresh id each time: T3 replays a repeated command without ending a new hold
    let payload = json!({
        "type": "queue.resume",
        "commandId": Uuid::now_v7().to_string(),
        "threadId": thread,
    });
    match dispatch(client, &payload, None).await {
        Ok(()) => tracing::info!(
            thread,
            "Resumed a T3 queue that held only unattended messages"
        ),
        Err(failure) => {
            tracing::warn!(thread, detail = %failure.detail(), "held T3 queue was not resumed");
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::message_id;
    use crate::t3::test_support::{
        FakeResponse, FakeT3Server, Fixture, SESSION_ID, T3_THREAD_ID, V2State, dispatched,
        live_pid, ticket,
    };
    use crate::t3::{ProviderThread, TurnStart, WakeOutcome, compact_thread, wake_thread_checked};

    const EVENT: &str = "HOMEBASED_EVENT {\"event\":\"TASK_SUCCEEDED\"}";

    fn session() -> ProviderThread {
        ProviderThread::Claude(SESSION_ID.parse().unwrap())
    }

    /// Hold run `ordinal`, whose message is `id` with `payload`
    fn hold(state: &V2State, ordinal: i64, id: &str, payload: &Value) {
        state.execute(
            "INSERT INTO orchestration_v2_projection_messages (message_id, thread_id, payload_json)
             VALUES (?1, ?2, ?3)",
            [id, T3_THREAD_ID, &payload.to_string()],
        );
        state.execute(
            "INSERT INTO orchestration_v2_projection_runs
             (run_id, thread_id, ordinal, status, payload_json)
             VALUES (?1, ?2, ?3, 'queued', ?4)",
            rusqlite::params![
                format!("held-{ordinal}"),
                T3_THREAD_ID,
                ordinal,
                json!({ "userMessageId": id, "queueHeld": true }).to_string()
            ],
        );
    }

    /// Hold an event as T3 records one from homebased
    fn hold_event(state: &V2State, ordinal: i64) {
        let payload = json!({ "text": EVENT, "createdBy": "user", "creationSource": "server" });
        hold(state, ordinal, &message_id(T3_THREAD_ID, EVENT), &payload);
    }

    fn state(fixture: &Fixture) -> V2State {
        let state = fixture
            .v2_state()
            .thread(T3_THREAD_ID, "Thread", false)
            .native("claudeAgent", SESSION_ID, T3_THREAD_ID);
        state.execute(
            "CREATE TABLE orchestration_v2_projection_turn_items (
                turn_item_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, run_id TEXT,
                type TEXT NOT NULL, status TEXT NOT NULL)",
            [],
        );
        state
    }

    fn wake(fixture: &Fixture) -> WakeOutcome {
        wake_thread_checked(&fixture.env, session(), "wake up", None, TurnStart::Auto).unwrap()
    }

    fn woken() -> WakeOutcome {
        WakeOutcome::Woken {
            t3_thread: T3_THREAD_ID.into(),
        }
    }

    /// Commands T3 got, in order
    fn commands(server: &FakeT3Server) -> Vec<Value> {
        server
            .requests()
            .iter()
            .filter(|request| request.method == "WS")
            .map(|request| serde_json::from_str::<Value>(&request.body).unwrap()["payload"].clone())
            .collect()
    }

    /// Types of the commands one wake sends after `arrange` sets up the queue
    fn wake_types(arrange: impl FnOnce(&V2State)) -> Vec<Value> {
        let server = FakeT3Server::start(
            Some(2),
            vec![ticket(), dispatched(), ticket(), dispatched()],
        );
        let fixture = Fixture::empty(Some(&server), live_pid());
        arrange(&state(&fixture));
        assert_eq!(wake(&fixture), woken());
        commands(&server)
            .iter()
            .map(|command| command["type"].clone())
            .collect()
    }

    #[test]
    fn a_wake_resumes_a_queue_that_holds_only_unattended_messages() {
        let types = wake_types(|state| {
            hold_event(state, 1);
            let agent = json!({ "text": "root", "createdBy": "agent", "creationSource": "mcp" });
            hold(state, 2, "message:mcp:1", &agent);
            let compact =
                json!({ "text": "/compact", "createdBy": "user", "creationSource": "server" });
            hold(state, 3, "compact-1", &compact);
            let scheduled = json!({
                "text": "daily", "createdBy": "user", "creationSource": "web",
                "scheduledTaskId": "task-1"
            });
            hold(state, 4, "scheduled-1", &scheduled);
        });
        assert_eq!(types, ["message.dispatch", "queue.resume"]);
    }

    #[test]
    fn a_queue_with_a_persons_message_stays_held() {
        for person in [
            json!({ "text": "wait", "createdBy": "user", "creationSource": "web" }),
            // someone who pastes an event still typed it, so its id is not homebased's
            json!({ "text": EVENT, "createdBy": "user", "creationSource": "server" }),
            json!({ "text": "/compact", "createdBy": "user", "creationSource": "web" }),
            json!({ "text": "no sender" }),
        ] {
            let types = wake_types(|state| {
                hold_event(state, 1);
                hold(state, 2, "typed-1", &person);
            });
            assert_eq!(types, ["message.dispatch"], "{person}");
        }
    }

    #[test]
    fn a_queue_that_is_not_held_is_left_alone() {
        let types = wake_types(|state| {
            hold_event(state, 1);
            state.execute(
                "UPDATE orchestration_v2_projection_runs
                 SET payload_json = json_remove(payload_json, '$.queueHeld')",
                [],
            );
        });
        assert_eq!(types, ["message.dispatch"]);
    }

    #[test]
    fn a_stop_keeps_the_queue_held_only_while_its_run_is_active() {
        for (status, expected) in [
            ("running", vec!["message.dispatch"]),
            ("interrupted", vec!["message.dispatch", "queue.resume"]),
        ] {
            let types = wake_types(|state| {
                hold_event(state, 2);
                state.execute(
                    "INSERT INTO orchestration_v2_projection_runs
                     (run_id, thread_id, ordinal, status, payload_json)
                     VALUES ('stopped', ?1, 1, ?2, '{}')",
                    [T3_THREAD_ID, status],
                );
                state.execute(
                    "INSERT INTO orchestration_v2_projection_turn_items
                     VALUES ('stop', ?1, 'stopped', 'run_interrupt_request', 'completed')",
                    [T3_THREAD_ID],
                );
            });
            assert_eq!(types, expected, "{status}");
        }
    }

    #[test]
    fn a_failed_resume_keeps_the_accepted_message_and_a_later_wake_tries_again() {
        let lost = FakeResponse::WebSocket(Vec::new());
        let server = FakeT3Server::start(
            Some(2),
            vec![
                ticket(),
                dispatched(),
                ticket(),
                lost,
                ticket(),
                dispatched(),
                ticket(),
                dispatched(),
            ],
        );
        let fixture = Fixture::empty(Some(&server), live_pid());
        hold_event(&state(&fixture), 1);

        assert_eq!(wake(&fixture), woken());
        assert_eq!(wake(&fixture), woken());

        let resumes: Vec<Value> = commands(&server)
            .into_iter()
            .filter(|command| command["type"] == "queue.resume")
            .collect();
        assert_eq!(resumes.len(), 2);
        assert!(
            resumes
                .iter()
                .all(|command| command["threadId"] == T3_THREAD_ID)
        );
        // T3 would replay a repeated id and leave the queue held
        assert_ne!(resumes[0]["commandId"], resumes[1]["commandId"]);
    }

    #[test]
    fn a_compaction_leaves_the_queue_held() {
        let server = FakeT3Server::start(
            Some(2),
            vec![ticket(), dispatched(), ticket(), dispatched()],
        );
        let fixture = Fixture::empty(Some(&server), live_pid());
        hold_event(&state(&fixture), 1);

        assert_eq!(compact_thread(&fixture.env, session(), "idle"), woken());
        let sent = commands(&server);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0]["text"], "/compact");
    }
}
