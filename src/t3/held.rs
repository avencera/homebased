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
//!
//! A send resumes the queue at once with [`release`]. The daemon's scan covers
//! a queue that no later send comes for: [`release_finished`] applies T3's own
//! rule, so a queue resumes once the thread's latest run completes

use std::collections::HashMap;
use std::path::Path;

use rusqlite::{OptionalExtension, Row};
use serde_json::json;
use uuid::Uuid;

use super::client::ClientHandle;
use super::state::with_db;
use super::v2::dispatch;
use super::{ApiFailure, COMPACT_COMMAND, deterministic_id};

// the status list repeats the condition of T3's partial run recovery index, so
// SQLite reads only the few queued runs, not every run. `CROSS JOIN` keeps it
// from starting at the thread table, which has far more rows
pub(super) const HELD_THREADS_SQL: &str = "
    SELECT DISTINCT r.thread_id
    FROM orchestration_v2_projection_runs r
    CROSS JOIN orchestration_v2_projection_threads t ON t.thread_id = r.thread_id
    WHERE r.status = 'queued'
      AND r.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
      AND json_extract(r.payload_json, '$.queueHeld') IS 1
      AND t.archived_at IS NULL AND t.deleted_at IS NULL";

// the latest run by T3's `latestExecutedRun`, in the order of its partial index
// of executed runs, and whether it completed without a stop. A compaction is
// skipped: it says nothing about the failure or stop before it
pub(super) const LATEST_RUN_SQL: &str = "
    SELECT r.run_id,
           r.status = 'completed' AND NOT EXISTS (
               SELECT 1 FROM orchestration_v2_projection_turn_items i
               WHERE i.thread_id = r.thread_id AND i.run_id = r.run_id
                 AND i.type = 'run_interrupt_request' AND i.status <> 'cancelled')
    FROM orchestration_v2_projection_runs r
    LEFT JOIN orchestration_v2_projection_messages m
      ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
    WHERE r.thread_id = ?1 AND r.status <> 'queued'
      AND NOT (r.status = 'cancelled' AND json_extract(r.payload_json, '$.startedAt') IS NULL)
      AND coalesce(lower(trim(json_extract(m.payload_json, '$.text'))), '') <> '/compact'
    ORDER BY (r.completed_at IS NULL) DESC, r.completed_at DESC, r.ordinal DESC, r.run_id DESC
    LIMIT 1";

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
    match resume(client, thread).await {
        Ok(()) => tracing::info!(
            thread,
            "Resumed a T3 queue that held only unattended messages"
        ),
        Err(failure) => {
            tracing::warn!(thread, detail = %failure.detail(), "held T3 queue was not resumed");
        }
    }
}

async fn resume(client: &ClientHandle, thread: &str) -> Result<(), ApiFailure> {
    // a fresh id each time: T3 replays a repeated command without ending a new hold
    let payload = json!({
        "type": "queue.resume",
        "commandId": Uuid::now_v7().to_string(),
        "threadId": thread,
    });
    dispatch(client, &payload, None).await
}

/// Completed run each held thread's queue was last resumed after
///
/// T3 may hold a resumed queue again, or refuse to resume it, without a new
/// run. One try for each completed run keeps the scan from repeating itself
#[derive(Debug, Default, Clone)]
pub(crate) struct ResumeMemory(HashMap<String, String>);

/// A held queue whose thread has moved on
#[derive(Debug, PartialEq, Eq)]
pub(super) struct FinishedQueue {
    thread: String,
    run: String,
}

/// Held queues to resume: only unattended messages, in a thread whose latest
/// run completed, and not tried since that run
pub(super) fn finished(
    state: &Path,
    memory: &mut ResumeMemory,
) -> Result<Vec<FinishedQueue>, String> {
    let threads: Vec<String> = with_db(state, |db| {
        db.prepare_cached(HELD_THREADS_SQL)
            .and_then(|mut statement| {
                statement
                    .query_map([], |row| row.get(0))?
                    .collect::<Result<_, _>>()
            })
            .map_err(|error| format!("T3 held threads cannot be read: {error}"))
    })?;
    memory.0.retain(|thread, _| threads.contains(thread));

    let mut queues = Vec::new();
    for thread in threads {
        let latest: Option<(String, bool)> = with_db(state, |db| {
            db.prepare_cached(LATEST_RUN_SQL)
                .and_then(|mut statement| {
                    statement
                        .query_row([&thread], |row| Ok((row.get(0)?, row.get(1)?)))
                        .optional()
                })
                .map_err(|error| format!("latest T3 run cannot be read: {error}"))
        })?;
        let Some((run, true)) = latest else { continue };
        if memory.0.get(&thread) == Some(&run) {
            continue;
        }
        if HeldQueue::read(state, &thread)? == HeldQueue::Unattended {
            queues.push(FinishedQueue { thread, run });
        }
    }
    Ok(queues)
}

/// Resume each queue [`finished`] found, and return how many T3 resumed
pub(super) async fn release_finished(
    client: &ClientHandle,
    queues: Vec<FinishedQueue>,
    memory: &mut ResumeMemory,
) -> usize {
    let mut resumed = 0;
    for FinishedQueue { thread, run } in queues {
        match resume(client, &thread).await {
            Ok(()) => {
                tracing::info!(thread, "Resumed a held T3 queue after a completed run");
                resumed += 1;
            }
            Err(failure) => {
                tracing::warn!(thread, detail = %failure.detail(), "held T3 queue was not resumed");
                // T3 may not have seen the command, so the next scan tries again
                if matches!(
                    failure,
                    ApiFailure::Unavailable(_) | ApiFailure::Uncertain(_)
                ) {
                    continue;
                }
            }
        }
        memory.0.insert(thread, run);
    }
    resumed
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::message_id;
    use crate::t3::test_support::{
        FakeResponse, FakeT3Server, Fixture, SESSION_ID, T3_THREAD_ID, V2State, dispatched,
        live_pid, rpc_exit, ticket,
    };
    use crate::t3::{
        ProviderThread, ResumeMemory, TurnStart, WakeOutcome, compact_thread, scan_queues,
        wake_thread_checked,
    };

    const EVENT: &str = "HOMEBASED_EVENT {\"event\":\"TASK_SUCCEEDED\"}";

    fn session() -> ProviderThread {
        ProviderThread::Claude(SESSION_ID.parse().unwrap())
    }

    /// Hold run `ordinal`, whose message is `id` with `payload`
    fn hold(state: &V2State, ordinal: i64, id: &str, payload: &Value) {
        queue_entry(
            state,
            ordinal,
            id,
            payload,
            "queued",
            json!({"queueHeld": true}),
        );
    }

    fn queue_entry(
        state: &V2State,
        ordinal: i64,
        id: &str,
        payload: &Value,
        status: &str,
        mut run: Value,
    ) {
        run["userMessageId"] = json!(id);
        state.execute(
            "INSERT INTO orchestration_v2_projection_messages (message_id, thread_id, payload_json)
             VALUES (?1, ?2, ?3)",
            [id, T3_THREAD_ID, &payload.to_string()],
        );
        state.execute(
            "INSERT INTO orchestration_v2_projection_runs
             (run_id, thread_id, ordinal, status, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                format!("run-{ordinal}"),
                T3_THREAD_ID,
                ordinal,
                status,
                run.to_string()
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

    /// Add the executed run `id` of the thread, whose message is `text`
    fn executed(state: &V2State, ordinal: i64, id: &str, status: &str, text: &str) {
        let message = format!("message-{id}");
        state.execute(
            "INSERT INTO orchestration_v2_projection_messages (message_id, thread_id, payload_json)
             VALUES (?1, ?2, ?3)",
            [&message, T3_THREAD_ID, &json!({ "text": text }).to_string()],
        );
        let completed_at =
            (status != "running").then(|| format!("2026-10-02T21:00:{ordinal:02}.000Z"));
        let payload = json!({ "userMessageId": message, "startedAt": "2026-10-02T20:59:00.000Z" });
        state.execute(
            "INSERT INTO orchestration_v2_projection_runs
             (run_id, thread_id, ordinal, status, completed_at, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![
                id,
                T3_THREAD_ID,
                ordinal,
                status,
                completed_at,
                payload.to_string()
            ],
        );
    }

    /// Requests T3 got, of any kind, in one scan after `arrange` sets up the thread
    fn scan_types(arrange: impl FnOnce(&V2State)) -> (usize, Vec<Value>, usize) {
        let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
        let fixture = Fixture::empty(Some(&server), live_pid());
        arrange(&state(&fixture));
        let resumed = scan_queues(&fixture.env, &mut ResumeMemory::default()).unwrap();
        let types = commands(&server)
            .iter()
            .map(|command| command["type"].clone())
            .collect();
        (resumed, types, server.requests().len())
    }

    fn event_run(state: &V2State, ordinal: i64, status: &str, position: i64) {
        let text = format!(r#"HOMEBASED_EVENT {{"event":"TASK_SUCCEEDED","seq":{ordinal}}}"#);
        let id = message_id(T3_THREAD_ID, &text);
        queue_entry(
            state,
            ordinal,
            &id,
            &json!({
                "text": text, "createdBy": "user", "creationSource": "server"
            }),
            status,
            json!({"queuePosition": position}),
        );
    }

    #[test]
    fn a_busy_event_turn_takes_only_the_events_at_the_front_in_queue_order() {
        let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched(), dispatched()]);
        let fixture = Fixture::empty(Some(&server), live_pid());
        let state = state(&fixture);
        event_run(&state, 1, "running", 0);
        event_run(&state, 2, "queued", 2);
        event_run(&state, 3, "queued", 1);
        // a pasted event is a person's message even when more events follow
        queue_entry(
            &state,
            4,
            "typed",
            &json!({"text": EVENT, "createdBy": "user", "creationSource": "mobile"}),
            "queued",
            json!({}),
        );
        event_run(&state, 5, "queued", 5);

        scan_queues(&fixture.env, &mut ResumeMemory::default()).unwrap();
        let sent = commands(&server);
        assert_eq!(sent.len(), 2, "{sent:?}");
        for (command, queued) in sent.iter().zip(["run-3", "run-2"]) {
            assert_eq!(command["type"], "queued-message.promote-to-steer");
            assert_eq!(command["threadId"], T3_THREAD_ID);
            assert_eq!(command["targetRunId"], "run-1");
            assert_eq!(command["queuedRunId"], queued);
            assert_eq!(command["unattended"], true);
        }
        assert_ne!(sent[0]["commandId"], sent[1]["commandId"]);
    }

    #[test]
    fn a_refusal_leaves_the_rest_of_the_event_queue_alone() {
        let refused = FakeResponse::WebSocket(vec![rpc_exit(json!({
            "_tag": "Failure",
            "cause": [{"_tag": "Fail", "error": {"_tag": "OrchestrationV2DispatchCommandError"}}]
        }))]);
        let server = FakeT3Server::start(Some(2), vec![ticket(), refused, dispatched()]);
        let fixture = Fixture::empty(Some(&server), live_pid());
        let state = state(&fixture);
        event_run(&state, 1, "running", 0);
        event_run(&state, 2, "queued", 1);
        event_run(&state, 3, "queued", 2);
        scan_queues(&fixture.env, &mut ResumeMemory::default()).unwrap();
        let sent = commands(&server);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["queuedRunId"], "run-2");
    }

    #[test]
    fn routine_events_wait_for_other_work_stops_and_holds() {
        let sent = scan_types(|state| {
            executed(state, 1, "work", "running", "keep working");
            event_run(state, 2, "queued", 1);
        });
        assert_eq!(sent, (0, vec![], 0));

        let sent = scan_types(|state| {
            event_run(state, 1, "running", 0);
            event_run(state, 2, "queued", 1);
            state.execute(
                "INSERT INTO orchestration_v2_projection_turn_items
                 VALUES ('stop', ?1, 'run-1', 'run_interrupt_request', 'pending')",
                [T3_THREAD_ID],
            );
        });
        assert_eq!(sent, (0, vec![], 0));

        let sent = scan_types(|state| {
            event_run(state, 1, "running", 0);
            event_run(state, 2, "queued", 1);
            hold_event(state, 3);
        });
        assert_eq!(sent, (0, vec![], 0));
    }

    #[test]
    fn a_scan_resumes_a_held_queue_once_the_latest_run_completed() {
        // the held run is older than the completed one, which a send while idle started
        let (resumed, types, _) = scan_types(|state| {
            executed(state, 1, "failed", "failed", "work");
            hold_event(state, 2);
            executed(state, 3, "done", "completed", "more work");
        });
        assert_eq!((resumed, types), (1, vec![json!("queue.resume")]));
    }

    #[test]
    fn a_scan_sends_nothing_while_the_queue_should_stay_held() {
        for status in ["failed", "interrupted", "cancelled", "running"] {
            let sent = scan_types(|state| {
                executed(state, 1, "done", "completed", "work");
                executed(state, 2, "last", status, "work");
                hold_event(state, 3);
            });
            assert_eq!(sent, (0, vec![], 0), "{status}");
        }

        // a compaction after the failure does not show that the thread works again
        let sent = scan_types(|state| {
            executed(state, 1, "last", "failed", "work");
            executed(state, 2, "compaction", "completed", "/compact");
            hold_event(state, 3);
        });
        assert_eq!(sent, (0, vec![], 0), "compaction");

        let sent = scan_types(|state| {
            executed(state, 1, "stopped", "completed", "work");
            state.execute(
                "INSERT INTO orchestration_v2_projection_turn_items
                 VALUES ('stop', ?1, 'stopped', 'run_interrupt_request', 'completed')",
                [T3_THREAD_ID],
            );
            hold_event(state, 2);
        });
        assert_eq!(sent, (0, vec![], 0), "stopped");

        let sent = scan_types(|state| {
            executed(state, 1, "done", "completed", "work");
            hold_event(state, 2);
            let person = json!({ "text": "wait", "createdBy": "user", "creationSource": "web" });
            hold(state, 3, "typed-1", &person);
        });
        assert_eq!(sent, (0, vec![], 0), "a person's message");

        let sent = scan_types(|state| {
            executed(state, 1, "done", "completed", "work");
            hold_event(state, 2);
            state.execute(
                "UPDATE orchestration_v2_projection_threads
                 SET archived_at = '2026-10-02T22:00:00.000Z'",
                [],
            );
        });
        assert_eq!(sent, (0, vec![], 0), "archived");
    }

    #[test]
    fn each_completed_run_resumes_a_queue_once() {
        let lost = FakeResponse::WebSocket(Vec::new());
        let server = FakeT3Server::start(
            Some(2),
            vec![
                ticket(),
                lost,
                ticket(),
                dispatched(),
                ticket(),
                dispatched(),
            ],
        );
        let fixture = Fixture::empty(Some(&server), live_pid());
        let state = state(&fixture);
        executed(&state, 1, "first", "completed", "work");
        hold_event(&state, 2);
        let mut memory = ResumeMemory::default();
        let mut scan = || scan_queues(&fixture.env, &mut memory).unwrap();

        // T3 may not have seen a command it did not answer
        assert_eq!(scan(), 0);
        assert_eq!(scan(), 1);
        // the queue is still held, as if its next run had failed before it started
        assert_eq!(scan(), 0);
        assert_eq!(commands(&server).len(), 2);

        executed(&state, 3, "second", "completed", "work");
        assert_eq!(scan(), 1);
        assert_eq!(commands(&server).len(), 3);
    }
}
