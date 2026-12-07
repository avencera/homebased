use std::collections::HashSet;
use std::io::{Cursor, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tempfile::TempDir;
use tungstenite::Message;
use uuid::Uuid;

use super::session::{DeleteError, command_id};
use super::{
    Deleter, References, T3KeepReason, T3Pass, T3Report, T3Rule, apply, plan, read_snapshot, run,
};
use crate::child_thread::{Lineage, LinkEnd, LinkId};
use crate::domain::{TaskEnv, TaskId, ThreadId};
use crate::machine::MachineId;
use crate::queue::JobId;
use crate::queue::delivery::{JobRoute, JobSubmission};
use crate::queue::spec::JobSpec;
use crate::retention::PassMode;
use crate::spec::NormalizedSpec;
use crate::store::Store;
use crate::submission::{
    CallbackContext, CallbackExecutable, OriginRoute, RequestId, SubmissionState,
};
use crate::t3::T3Env;
use crate::t3::test_support::{Fixture as T3Fixture, live_pid, write_runtime};
use crate::thread_watch::{ThreadWatch, WatchAction, WatchCondition, WatchId, WatchTarget};

fn curl_available() -> bool {
    std::process::Command::new("curl")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn days_ago(days: i64) -> DateTime<Utc> {
    Utc::now() - chrono::Duration::days(days)
}

fn stamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// `statev2.sqlite` with the columns of T3 Code `0.1.14` a pass reads
struct State(Connection);

impl State {
    fn create(path: &Path) -> Self {
        let db = Connection::open(path).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE orchestration_v2_projection_threads (
                thread_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, title TEXT NOT NULL,
                default_provider TEXT NOT NULL DEFAULT 'codex',
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                archived_at TEXT, deleted_at TEXT, payload_json TEXT NOT NULL);
             CREATE TABLE orchestration_v2_projection_messages (
                message_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, role TEXT NOT NULL,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL, payload_json TEXT NOT NULL);
             CREATE INDEX messages_thread_created_idx
                ON orchestration_v2_projection_messages(thread_id, created_at, message_id);
             CREATE TABLE orchestration_v2_projection_runs (
                run_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
                status TEXT NOT NULL, requested_at TEXT NOT NULL, completed_at TEXT,
                payload_json TEXT NOT NULL DEFAULT '{}');
             CREATE TABLE orchestration_v2_projection_runtime_requests (
                runtime_request_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL,
                kind TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL,
                payload_json TEXT NOT NULL DEFAULT '{}');
             CREATE TABLE orchestration_v2_projection_subagents (
                subagent_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, child_thread_id TEXT,
                status TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}');
             CREATE TABLE orchestration_v2_effect_outbox (
                effect_id TEXT PRIMARY KEY, thread_id TEXT, effect_type TEXT NOT NULL,
                status TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}');
             CREATE TABLE orchestration_v2_projection_context_transfers (
                context_transfer_id TEXT PRIMARY KEY, source_thread_id TEXT NOT NULL,
                target_thread_id TEXT, type TEXT NOT NULL, status TEXT NOT NULL,
                payload_json TEXT NOT NULL DEFAULT '{}');
             CREATE TABLE orchestration_v2_projection_provider_threads (
                provider_thread_id TEXT PRIMARY KEY, thread_id TEXT, provider TEXT NOT NULL,
                updated_at TEXT NOT NULL, payload_json TEXT NOT NULL);
             CREATE TABLE provider_session_runtime (
                thread_id TEXT PRIMARY KEY, provider_name TEXT NOT NULL,
                resume_cursor_json TEXT, last_seen_at TEXT NOT NULL);
             CREATE TABLE orchestration_v2_projection_turn_items (
                turn_item_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, type TEXT NOT NULL,
                status TEXT NOT NULL, updated_at TEXT NOT NULL,
                payload_json TEXT NOT NULL DEFAULT '{}');
             CREATE TABLE scheduled_tasks (
                task_id TEXT PRIMARY KEY, enabled INTEGER NOT NULL, thread_id TEXT);",
        )
        .unwrap();
        Self(db)
    }

    fn thread_with(&self, id: &str, days: i64, payload: &Value) -> &Self {
        let at = stamp(days_ago(days));
        self.0
            .execute(
                "INSERT INTO orchestration_v2_projection_threads
                 (thread_id, project_id, title, created_at, updated_at, payload_json)
                 VALUES (?1, 'project', ?2, ?3, ?3, ?4)",
                params![id, format!("title of {id}"), at, payload.to_string()],
            )
            .unwrap();
        self
    }

    fn thread(&self, id: &str, days: i64) -> &Self {
        self.thread_with(id, days, &json!({}))
    }

    fn subagent(&self, id: &str, parent: &str, days: i64) -> &Self {
        self.thread_with(
            id,
            days,
            &json!({ "lineage": {
                "parentThreadId": parent, "rootThreadId": parent,
                "relationshipToParent": "subagent"
            }}),
        )
    }

    fn sql(&self, sql: &str, args: &[&str]) -> &Self {
        self.0
            .execute(sql, rusqlite::params_from_iter(args.iter()))
            .unwrap();
        self
    }

    fn session(&self, thread: &str, session: &str) -> &Self {
        self.sql(
            "INSERT INTO orchestration_v2_projection_provider_threads
             (provider_thread_id, thread_id, provider, updated_at, payload_json)
             VALUES (?1, ?2, 'claudeAgent', '2026-10-01T00:00:00Z',
                     json_object('nativeThreadRef', json_object('nativeId', ?3)))",
            &[&format!("provider-{thread}"), thread, session],
        )
    }

    /// A thread imported from an agent session, which names the session only
    /// in the copied runtime table
    fn imported_session(&self, thread: &str, session: &str) -> &Self {
        self.sql(
            "INSERT INTO provider_session_runtime
             (thread_id, provider_name, resume_cursor_json, last_seen_at)
             VALUES (?1, 'claudeAgent', json_object('resume', ?2), '2026-10-01T00:00:00Z')",
            &[thread, session],
        )
    }

    fn link_card(&self, id: &str, thread: &str, status: &str) -> &Self {
        self.sql(
            "INSERT INTO orchestration_v2_projection_turn_items
             (turn_item_id, thread_id, type, status, updated_at)
             VALUES (?1, ?2, 'link_request', ?3, '2026-10-01T00:00:00Z')",
            &[id, thread, status],
        )
    }

    fn schedule(&self, id: &str, thread: &str, enabled: bool) -> &Self {
        self.sql(
            "INSERT INTO scheduled_tasks (task_id, enabled, thread_id) VALUES (?1, ?2, ?3)",
            &[id, if enabled { "1" } else { "0" }, thread],
        )
    }

    fn deleted(&self) -> HashSet<String> {
        let mut statement = self
            .0
            .prepare(
                "SELECT thread_id FROM orchestration_v2_projection_threads
                 WHERE deleted_at IS NOT NULL",
            )
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }
}

/// What the mock T3 server saw
#[derive(Debug, Default, Clone)]
struct Seen {
    /// Bearer tokens of WebSocket ticket requests
    tickets: Vec<String>,
    /// WebSocket connections
    sockets: usize,
    /// `thread.delete` payloads, in order
    deletes: Vec<Value>,
}

/// A T3 server that answers many RPC calls on one WebSocket and applies each
/// `thread.delete` to the state database, as T3 does
struct MockT3 {
    origin: String,
    seen: Arc<Mutex<Seen>>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl MockT3 {
    fn start(state: PathBuf, refuse: &[&str]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Seen::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let refuse: HashSet<String> = refuse.iter().map(|id| (*id).to_owned()).collect();
        let (record, stopped) = (Arc::clone(&seen), Arc::clone(&stop));
        let worker = thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => serve(stream, &state, &refuse, &record),
                    Err(_) => thread::sleep(Duration::from_millis(5)),
                }
            }
        });
        Self {
            origin,
            seen,
            stop,
            worker: Some(worker),
        }
    }

    fn seen(&self) -> Seen {
        self.seen.lock().unwrap().clone()
    }

    fn deleted_ids(&self) -> Vec<String> {
        self.seen()
            .deletes
            .iter()
            .map(|payload| payload["threadId"].as_str().unwrap().to_owned())
            .collect()
    }
}

impl Drop for MockT3 {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve(mut stream: TcpStream, state: &Path, refuse: &HashSet<String>, seen: &Mutex<Seen>) {
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).is_err() {
            return;
        }
        head.push(byte[0]);
    }
    let text = String::from_utf8_lossy(&head).into_owned();
    let path = text
        .split_whitespace()
        .nth(1)
        .unwrap_or_default()
        .to_owned();
    let header = |name: &str| {
        text.split("\r\n")
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_owned())
    };
    if path.starts_with("/.well-known/t3/environment") {
        respond(&mut stream, &json!({ "orchestrationProtocolVersion": 2 }));
    } else if path.starts_with("/api/auth/websocket-ticket") {
        let length = header("content-length").map_or(0, |value| value.parse().unwrap());
        let mut body = vec![0; length];
        let _ = stream.read_exact(&mut body);
        let bearer = header("authorization").unwrap_or_default();
        seen.lock().unwrap().tickets.push(bearer);
        respond(&mut stream, &json!({ "ticket": "fake ticket/+" }));
    } else if path.starts_with("/ws?") {
        assert!(path.contains("wsTicket=fake%20ticket%2F%2B"), "{path}");
        assert!(path.contains("orchestrationProtocol=2"), "{path}");
        seen.lock().unwrap().sockets += 1;
        let replay = Replay {
            head: Cursor::new(head),
            stream,
        };
        let Ok(mut socket) = tungstenite::accept(replay) else {
            return;
        };
        let db = Connection::open(state).unwrap();
        let mut sequence = 0;
        while let Ok(message) = socket.read() {
            let Message::Text(text) = message else {
                continue;
            };
            let request: Value = serde_json::from_str(text.as_str()).unwrap();
            if request["_tag"] != "Request" {
                continue;
            }
            assert_eq!(request["tag"], "orchestration.dispatchCommand");
            let payload = request["payload"].clone();
            let thread = payload["threadId"].as_str().unwrap().to_owned();
            seen.lock().unwrap().deletes.push(payload);
            // a ping before each reply, which the client must answer
            let _ = socket.send(Message::text(json!({ "_tag": "Ping" }).to_string()));
            let exit = if refuse.contains(&thread) {
                json!({ "_tag": "Failure", "cause": [{ "_tag": "Fail", "error": {
                    "_tag": "OrchestrationV2DispatchCommandError", "message": "no such thread"
                }}]})
            } else {
                db.execute(
                    "UPDATE orchestration_v2_projection_threads SET deleted_at = ?2
                     WHERE thread_id = ?1",
                    params![thread, stamp(Utc::now())],
                )
                .unwrap();
                sequence += 1;
                json!({ "_tag": "Success", "value": { "sequence": sequence } })
            };
            let reply = json!({ "_tag": "Exit", "requestId": request["id"], "exit": exit });
            let _ = socket.send(Message::text(reply.to_string()));
        }
    }
}

fn respond(stream: &mut TcpStream, body: &Value) {
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

/// A stream that first replays the header bytes routing already read
struct Replay {
    head: Cursor<Vec<u8>>,
    stream: TcpStream,
}

impl Read for Replay {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self.head.read(buf)? {
            0 => self.stream.read(buf),
            read => Ok(read),
        }
    }
}

impl Write for Replay {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.stream.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }
}

/// A T3 home with a fake `t3` CLI, a state database, and a homebased store
struct Setup {
    t3: T3Fixture,
    store: Store,
    store_conn: Connection,
    _state_dir: TempDir,
}

impl Setup {
    fn new() -> Self {
        let t3 = T3Fixture::empty(None, live_pid());
        let state_dir = TempDir::new().unwrap();
        let db_path = state_dir.path().join("homebased.sqlite");
        let store = Store::open(&db_path).unwrap();
        let store_conn = Connection::open(&db_path).unwrap();
        Self {
            t3,
            store,
            store_conn,
            _state_dir: state_dir,
        }
    }

    fn state_path(&self) -> PathBuf {
        self.t3.userdata().join("statev2.sqlite")
    }

    fn state(&self) -> State {
        State::create(&self.state_path())
    }

    fn serve(&self, refuse: &[&str]) -> MockT3 {
        let server = MockT3::start(self.state_path(), refuse);
        write_runtime(&self.t3.userdata(), &server.origin, live_pid());
        server
    }

    fn env(&self) -> &T3Env {
        &self.t3.env
    }

    fn pass(&self, rule: &T3Rule, mode: PassMode) -> T3Report {
        let facts = self
            .store
            .retention_facts(&self.t3.dir.path().join("checkouts"))
            .unwrap();
        run(self.env(), &self.store, &facts, rule, mode, &|| false)
    }

    fn running_task(&self, thread: &str) {
        self.store_conn
            .execute(
                "INSERT INTO tasks (id, thread_id, name, workload_json, cwd, timeout_secs,
                     env_path, env_home, binary, status, created_at, updated_at,
                     process_group_exit_evidence)
                 VALUES (?1, ?2, 'job', '{\"type\":\"task\",\"command\":[\"true\"]}', '/tmp',
                     '60', '/bin', '/tmp', '/bin/true', 'running', ?3, ?3, 'unconfirmed')",
                params![Uuid::now_v7().to_string(), thread, stamp(days_ago(20))],
            )
            .unwrap();
    }

    /// A task running on another machine, which has only its route here
    fn remote_task(&self, thread: &str) {
        self.remote_task_as(thread, SubmissionState::AcceptanceUnknown);
    }

    fn remote_task_as(&self, thread: &str, submission: SubmissionState) {
        self.remote_task_with(thread, submission, false);
    }

    /// `undelivered` ends the task with an event still in the origin inbox,
    /// as a held launch the executor refused does
    fn remote_task_with(&self, thread: &str, submission: SubmissionState, undelivered: bool) {
        let spec: NormalizedSpec = serde_json::from_value(json!({
            "api_version": 1,
            "thread": thread,
            "name": "remote task",
            "cwd": "/tmp",
            "timeout": "4h",
            "workload": { "type": "task", "command": ["true"] }
        }))
        .unwrap();
        let route = OriginRoute {
            request: RequestId::new(),
            task: TaskId::new(),
            origin_machine: MachineId::new(),
            execution_machine: MachineId::new(),
            thread: spec.thread,
            callback: callback(),
            spec,
            submission,
            last_execution_state: None,
            last_updated_at: Utc::now(),
            last_accepted_seq: 0,
            last_settled_seq: 0,
        };
        self.store_conn
            .execute(
                "INSERT INTO origin_routes (request_id, task_id, route_json) VALUES (?1, ?2, ?3)",
                params![
                    route.request.0.to_string(),
                    route.task.to_string(),
                    serde_json::to_string(&route).unwrap()
                ],
            )
            .unwrap();
        if undelivered {
            self.store_conn
                .execute_batch(&format!(
                    "INSERT INTO origin_inbox (task_id, seq, event_json, delivery_json)
                     VALUES ('{task}', 1, '{{}}', '{{}}');
                     UPDATE origin_routes SET outcome = 'failed' WHERE task_id = '{task}';",
                    task = route.task
                ))
                .unwrap();
        }
    }

    /// A job accepted by a queue on another machine; `finished` stores its
    /// final event in the inbox, and `delivered` settles every event stored
    fn remote_job(&self, thread: &str, finished: bool, delivered: bool) {
        let spec = JobSpec::parse_value(&json!({
            "api_version": 1, "thread": thread,
            "name": "remote job", "cwd": "/tmp", "priority": "low", "preempt": { "mode": "wait" },
            "workload": { "type": "task", "command": ["/bin/true"] }
        }))
        .unwrap();
        let route = JobRoute {
            job: JobId::new(),
            origin: MachineId::new(),
            authority: MachineId::new(),
            thread: spec.thread,
            digest: spec.digest().unwrap(),
            spec,
            callback: callback(),
            target: None,
            submission: JobSubmission::Accepted,
            after: None,
            owes_final_event: false,
            submitted_at: None,
            placement: None,
            rerun: None,
            cancel_requested: false,
        };
        let accepted = i64::from(finished);
        let settled = if delivered { accepted } else { 0 };
        self.store_conn
            .execute(
                "INSERT INTO resource_job_routes (job_id, route_json, accepted_seq, settled_seq)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    route.job.to_string(),
                    serde_json::to_string(&route).unwrap(),
                    accepted,
                    settled
                ],
            )
            .unwrap();
        if finished {
            let event = json!({
                "origin": route.origin, "authority": route.authority, "digest": route.digest,
                "event": { "job": route.job, "seq": 1, "event": "JOB_SUCCEEDED",
                           "at": stamp(days_ago(15)) }
            });
            self.store_conn
                .execute(
                    "INSERT INTO resource_job_inbox (job_id, seq, event_json) VALUES (?1, 1, ?2)",
                    params![route.job.to_string(), event.to_string()],
                )
                .unwrap();
        }
    }

    fn live_service(&self, owner: &str) {
        self.store_conn
            .execute(
                "INSERT INTO services (id, owner_thread, service_json, created_at)
                 VALUES (?1, ?2, '{}', ?3)",
                params![Uuid::now_v7().to_string(), owner, stamp(days_ago(20))],
            )
            .unwrap();
    }

    fn watch(&self, t3_thread: &str) {
        let watch = ThreadWatch {
            id: WatchId::new(),
            caller: ThreadId(Uuid::now_v7()),
            caller_t3: None,
            callback: callback(),
            target: WatchTarget::T3 {
                machine: MachineId::new(),
                t3_thread: t3_thread.into(),
            },
            reference: format!("thread_{t3_thread}"),
            title: None,
            condition: WatchCondition::ContextAbove(crate::thread_watch::Threshold::Tokens(
                100_000,
            )),
            action: WatchAction::Notify,
            once: false,
            created_at: Utc::now(),
        };
        self.store.upsert_watch(&watch).unwrap();
    }

    fn open_link(&self, parent: &str, child: &str) {
        let machine = MachineId::new();
        self.store
            .insert_lineage(&Lineage {
                id: LinkId::from_launch(Uuid::now_v7()),
                parent: LinkEnd {
                    machine,
                    t3_thread: parent.into(),
                },
                child: LinkEnd {
                    machine,
                    t3_thread: child.into(),
                },
                created_at: Utc::now(),
            })
            .unwrap();
    }
}

fn callback() -> CallbackContext {
    CallbackContext {
        env: TaskEnv {
            path: "/bin".into(),
            home: "/tmp".into(),
        },
        cwd: "/tmp".into(),
        codex: CallbackExecutable::available("/bin/true".into()),
    }
}

fn planned(report: T3Report) -> T3Pass {
    match report {
        T3Report::Planned(pass) => pass,
        other => panic!("expected a planned pass, got {other:?}"),
    }
}

fn ids(pass: &T3Pass) -> Vec<&str> {
    pass.deleted
        .iter()
        .map(|deleted| deleted.thread.as_str())
        .collect()
}

const TASK_SESSION: &str = "4b0c3a52-9d5b-4c6e-8a14-3f7e2d1c0b9a";
const SERVICE_SESSION: &str = "6a1d2e3f-4b5c-4d6e-8f70-81a2b3c4d5e6";
const IMPORTED_SESSION: &str = "7b2e3f40-5c6d-4e7f-8091-a2b3c4d5e6f7";
const REMOTE_SESSION: &str = "8c3f4051-6d7e-4f80-91a2-b3c4d5e6f708";

/// Five threads a 7-day rule deletes, and one kept for every reason
fn mixed_state(setup: &Setup) -> State {
    let state = setup.state();
    state
        .thread("older", 30)
        .thread("old", 21)
        .subagent("old-sub", "old", 25)
        .thread_with("woke", 22, &json!({ "snoozedUntil": stamp(days_ago(10)) }))
        .thread_with(
            "slept",
            20,
            &json!({ "snoozedUntil": stamp(Utc::now() + chrono::Duration::days(2)) }),
        )
        .thread("archived", 15)
        .sql(
            "UPDATE orchestration_v2_projection_threads SET archived_at = updated_at
             WHERE thread_id = 'archived'",
            &[],
        )
        .thread("recent", 2)
        .thread_with("pinned", 20, &json!({ "pinnedAt": stamp(days_ago(19)) }))
        .thread("running", 20)
        .sql(
            "INSERT INTO orchestration_v2_projection_runs
             (run_id, thread_id, ordinal, status, requested_at)
             VALUES ('run-1', 'running', 1, 'running', ?1)",
            &[&stamp(days_ago(20))],
        )
        .thread("asking", 20)
        .sql(
            "INSERT INTO orchestration_v2_projection_runtime_requests
             (runtime_request_id, thread_id, kind, status, created_at)
             VALUES ('request-1', 'asking', 'user_input', 'pending', ?1)",
            &[&stamp(days_ago(20))],
        )
        .thread("boss", 20)
        .subagent("worker", "boss", 20)
        .sql(
            "INSERT INTO orchestration_v2_projection_subagents
             (subagent_id, thread_id, child_thread_id, status)
             VALUES ('task-1', 'boss', 'worker', 'idle')",
            &[],
        )
        .thread("effects", 20)
        .sql(
            "INSERT INTO orchestration_v2_effect_outbox (effect_id, thread_id, effect_type, status)
             VALUES ('effect-1', 'effects', 'provider-turn.start', 'pending')",
            &[],
        )
        .thread("parent-of-fresh", 20)
        .subagent("fresh-child", "parent-of-fresh", 1)
        .thread("forked-from", 20)
        .thread_with(
            "fork",
            1,
            &json!({ "forkedFrom": { "type": "run", "threadId": "forked-from" } }),
        )
        .thread("side-source", 20)
        .thread("side-chat", 1)
        .sql(
            "INSERT INTO orchestration_v2_projection_context_transfers
             (context_transfer_id, source_thread_id, target_thread_id, type, status)
             VALUES ('transfer-1', 'side-source', 'side-chat', 'fork', 'consumed')",
            &[],
        )
        .thread("linked", 20)
        .thread("watched", 20)
        .thread("tasked", 20)
        .session("tasked", TASK_SESSION)
        .thread("served", 20)
        .session("served", SERVICE_SESSION)
        .thread("imported", 20)
        .imported_session("imported", IMPORTED_SESSION)
        .thread("remote", 20)
        .session("remote", REMOTE_SESSION)
        // a disabled schedule is removed with its thread too
        .thread("scheduled", 20)
        .schedule("schedule-1", "scheduled", false)
        .thread("linking", 20)
        .link_card("card-1", "linking", "waiting")
        // an answered card asks nothing
        .link_card("card-2", "old", "linked")
        .thread("broken", 20)
        .sql(
            "UPDATE orchestration_v2_projection_threads SET payload_json = '{not json'
             WHERE thread_id = 'broken'",
            &[],
        )
        .thread("gone", 40)
        .sql(
            "UPDATE orchestration_v2_projection_threads SET deleted_at = updated_at
             WHERE thread_id = 'gone'",
            &[],
        );
    setup.open_link("someone", "linked");
    setup.watch("watched");
    setup.running_task(TASK_SESSION);
    setup.live_service(SERVICE_SESSION);
    setup.running_task(IMPORTED_SESSION);
    setup.remote_task(REMOTE_SESSION);
    state
}

const DELETE_ORDER: [&str; 5] = ["older", "old-sub", "woke", "old", "archived"];

#[test]
fn a_dry_run_sends_nothing_and_a_pass_deletes_the_same_threads_over_one_session() {
    if !curl_available() {
        return;
    }
    let setup = Setup::new();
    let state = mixed_state(&setup);
    let server = setup.serve(&[]);
    let rule = T3Rule::default();

    let dry = planned(setup.pass(&rule, PassMode::DryRun));
    assert_eq!(ids(&dry), DELETE_ORDER);
    assert_eq!(dry.eligible, 5);
    assert_eq!(dry.deferred, 0);
    assert_eq!(dry.threads, 28, "the deleted thread is not counted");
    let kept = |reason| dry.kept.get(&reason).copied().unwrap_or_default();
    assert_eq!(kept(T3KeepReason::Unreadable), 1);
    assert_eq!(kept(T3KeepReason::Pinned), 1);
    assert_eq!(kept(T3KeepReason::Snoozed), 1);
    assert_eq!(kept(T3KeepReason::Scheduled), 1);
    assert_eq!(kept(T3KeepReason::ActiveRun), 1);
    // asking, linking
    assert_eq!(kept(T3KeepReason::PendingRequest), 2);
    assert_eq!(kept(T3KeepReason::OpenDelegatedTask), 1);
    assert_eq!(kept(T3KeepReason::PendingEffects), 1);
    // linked, watched, tasked, served, imported, remote
    assert_eq!(kept(T3KeepReason::Homebased), 6);
    // recent, fresh-child, fork, side-chat
    assert_eq!(kept(T3KeepReason::Recent), 4);
    // boss, parent-of-fresh, forked-from, side-source
    assert_eq!(kept(T3KeepReason::Dependent), 4);
    assert_eq!(dry.unavailable, None);
    let seen = server.seen();
    assert!(seen.deletes.is_empty() && seen.sockets == 0 && seen.tickets.is_empty());
    assert!(
        setup.t3.revocations().is_empty(),
        "a dry run issues no session"
    );

    let applied = planned(setup.pass(&rule, PassMode::Apply));
    assert_eq!(ids(&applied), DELETE_ORDER);
    assert!(applied.failures.is_empty(), "{:?}", applied.failures);
    assert_eq!(server.deleted_ids(), DELETE_ORDER);
    let seen = server.seen();
    assert_eq!(seen.tickets, ["Bearer fake-secret-token"], "one session");
    assert_eq!(seen.sockets, 1, "one socket");
    assert_eq!(
        setup.t3.revocations(),
        ["fake-session"],
        "revoked at the end"
    );
    for payload in &seen.deletes {
        let thread = payload["threadId"].as_str().unwrap();
        assert_eq!(
            payload,
            &json!({ "type": "thread.delete", "commandId": command_id(thread), "threadId": thread })
        );
    }
    let mut expected: HashSet<String> = DELETE_ORDER.iter().map(|id| (*id).to_owned()).collect();
    expected.insert("gone".into());
    assert_eq!(
        state.deleted(),
        expected,
        "only eligible threads are deleted"
    );

    // nothing is left to delete, so the next pass opens no session
    let again = planned(setup.pass(&rule, PassMode::Apply));
    assert!(again.deleted.is_empty());
    assert_eq!(server.seen().sockets, 1);
    assert_eq!(setup.t3.revocations(), ["fake-session"]);
}

#[test]
fn a_batch_limit_deletes_the_oldest_leaves_first_and_leaves_the_rest_for_later_passes() {
    if !curl_available() {
        return;
    }
    let setup = Setup::new();
    let _state = mixed_state(&setup);
    let server = setup.serve(&[]);
    let rule = T3Rule {
        batch_limit: 2,
        ..T3Rule::default()
    };

    let first = planned(setup.pass(&rule, PassMode::Apply));
    assert_eq!(ids(&first), ["older", "old-sub"]);
    assert_eq!(first.deferred, 3);
    let second = planned(setup.pass(&rule, PassMode::Apply));
    assert_eq!(ids(&second), ["woke", "old"]);
    let third = planned(setup.pass(&rule, PassMode::Apply));
    assert_eq!(ids(&third), ["archived"]);
    assert_eq!(third.deferred, 0);
    assert_eq!(server.deleted_ids(), DELETE_ORDER);
    assert_eq!(server.seen().sockets, 3, "one session per pass");
    assert_eq!(setup.t3.revocations().len(), 3);
}

#[test]
fn a_refused_delete_keeps_its_parent_and_the_pass_goes_on() {
    if !curl_available() {
        return;
    }
    let setup = Setup::new();
    let state = mixed_state(&setup);
    let server = setup.serve(&["old-sub"]);

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::Apply));
    assert_eq!(ids(&pass), ["older", "woke", "archived"]);
    assert_eq!(pass.failures.len(), 1);
    assert_eq!(pass.failures[0].thread, "old-sub");
    assert!(
        pass.failures[0].error.contains("refused"),
        "{:?}",
        pass.failures
    );
    // the parent would have taken its child with it
    assert_eq!(
        server.deleted_ids(),
        ["older", "old-sub", "woke", "archived"]
    );
    assert!(!state.deleted().contains("old"));
}

#[test]
fn an_unreachable_server_deletes_nothing_without_failing() {
    let setup = Setup::new();
    let state = mixed_state(&setup);
    // a live pid at an origin nothing listens on
    write_runtime(&setup.t3.userdata(), "http://127.0.0.1:1", live_pid());

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::Apply));
    assert!(pass.deleted.is_empty());
    assert!(pass.failures.is_empty());
    assert!(pass.unavailable.is_some());
    assert_eq!(pass.eligible, 5);
    assert_eq!(state.deleted(), HashSet::from(["gone".to_owned()]));
}

#[test]
fn a_missing_or_foreign_state_database_and_a_disabled_rule_skip_t3() {
    let setup = Setup::new();
    assert!(matches!(
        setup.pass(&T3Rule::default(), PassMode::Apply),
        T3Report::Skipped { reason } if reason.contains("not installed")
    ));

    // a database without T3's tables is never guessed at
    Connection::open(setup.state_path())
        .unwrap()
        .execute_batch("CREATE TABLE unrelated (id INTEGER)")
        .unwrap();
    assert!(matches!(
        setup.pass(&T3Rule::default(), PassMode::Apply),
        T3Report::Skipped { reason } if reason.contains("threads")
    ));

    let disabled = T3Rule {
        enabled: false,
        ..T3Rule::default()
    };
    assert_eq!(setup.pass(&disabled, PassMode::Apply), T3Report::Disabled);
}

/// Records deletes, and lets a test change the state between them
struct Recorder<'a> {
    deleted: Vec<String>,
    on_delete: &'a dyn Fn(&str),
}

impl Deleter for Recorder<'_> {
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    fn delete(&mut self, thread: &str) -> Result<(), DeleteError> {
        self.deleted.push(thread.to_owned());
        (self.on_delete)(thread);
        Ok(())
    }
}

#[test]
fn a_thread_that_wakes_or_gains_a_child_schedule_or_link_card_after_the_plan_is_not_deleted() {
    let setup = Setup::new();
    let state = setup.state();
    state
        .thread("first", 30)
        .thread("wakes", 25)
        .thread("adopts", 24)
        .thread("messaged", 23)
        .thread("pinned-later", 22)
        .thread("scheduled-later", 21)
        .thread("asks-later", 20);
    let snapshot = read_snapshot(&setup.state_path()).unwrap();
    let rule = T3Rule::default();
    let now = Utc::now();
    let plan = plan(&rule, now, &snapshot, &References::default());
    assert_eq!(plan.order.len(), 7);

    let writer = Connection::open(setup.state_path()).unwrap();
    let on_delete = |thread: &str| {
        if thread != "first" {
            return;
        }
        let recent = stamp(Utc::now());
        writer
            .execute_batch(&format!(
                "INSERT INTO orchestration_v2_projection_runs
                 (run_id, thread_id, ordinal, status, requested_at)
                 VALUES ('woke', 'wakes', 1, 'queued', '{recent}');
                 INSERT INTO orchestration_v2_projection_threads
                 (thread_id, project_id, title, created_at, updated_at, payload_json)
                 VALUES ('new-sub', 'project', 'new', '{recent}', '{recent}',
                         json_object('lineage', json_object('parentThreadId', 'adopts')));
                 INSERT INTO orchestration_v2_projection_messages
                 (message_id, thread_id, role, created_at, updated_at, payload_json)
                 VALUES ('message-1', 'messaged', 'user', '{recent}', '{recent}', '{{}}');
                 UPDATE orchestration_v2_projection_threads
                 SET payload_json = json_object('pinnedAt', '{recent}')
                 WHERE thread_id = 'pinned-later';
                 INSERT INTO scheduled_tasks (task_id, enabled, thread_id)
                 VALUES ('schedule-1', 1, 'scheduled-later');
                 INSERT INTO orchestration_v2_projection_turn_items
                 (turn_item_id, thread_id, type, status, updated_at)
                 VALUES ('card-1', 'asks-later', 'link_request', 'waiting', '{recent}');"
            ))
            .unwrap();
    };
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &on_delete,
    };
    let cutoff = now - chrono::Duration::days(7);
    let applied = apply(
        &setup.state_path(),
        &snapshot,
        &plan,
        &plan.order,
        cutoff,
        &mut recorder,
        &|| false,
    );
    assert_eq!(recorder.deleted, ["first"]);
    assert_eq!(applied.deleted.len(), 1);
    assert!(applied.failures.is_empty());
}

#[test]
fn keep_last_keeps_each_projects_newest_top_level_threads() {
    let setup = Setup::new();
    let state = setup.state();
    state
        .thread("a-new", 10)
        .thread("a-mid", 20)
        .thread("a-old", 30)
        .subagent("a-sub", "a-old", 9)
        .sql(
            "UPDATE orchestration_v2_projection_threads SET project_id = 'other'
             WHERE thread_id = 'a-mid'",
            &[],
        );
    let snapshot = read_snapshot(&setup.state_path()).unwrap();
    let rule = T3Rule {
        keep_last: 1,
        ..T3Rule::default()
    };
    let plan = plan(&rule, Utc::now(), &snapshot, &References::default());
    let reason = |id: &str| {
        let at = snapshot.threads.iter().position(|t| t.id == id).unwrap();
        plan.kept[at]
    };
    assert_eq!(reason("a-new"), Some(T3KeepReason::KeptLast));
    assert_eq!(
        reason("a-mid"),
        Some(T3KeepReason::KeptLast),
        "its own project"
    );
    assert_eq!(reason("a-old"), None);
    assert_eq!(
        reason("a-sub"),
        None,
        "subagents do not count toward keep_last"
    );
}

#[test]
fn every_status_t3_may_add_keeps_its_thread_busy() {
    let setup = Setup::new();
    let state = setup.state();
    state
        .thread("new-run-status", 20)
        .sql(
            "INSERT INTO orchestration_v2_projection_runs
             (run_id, thread_id, ordinal, status, requested_at)
             VALUES ('run-1', 'new-run-status', 1, 'paused_for_review', '2026-10-01T00:00:00Z')",
            &[],
        )
        .thread("done", 20)
        .sql(
            "INSERT INTO orchestration_v2_projection_runs
             (run_id, thread_id, ordinal, status, requested_at)
             VALUES ('run-2', 'done', 1, 'rolled_back', '2026-10-01T00:00:00Z')",
            &[],
        );
    let snapshot = read_snapshot(&setup.state_path()).unwrap();
    let plan = plan(
        &T3Rule::default(),
        Utc::now(),
        &snapshot,
        &References::default(),
    );
    let reason = |id: &str| {
        let at = snapshot.threads.iter().position(|t| t.id == id).unwrap();
        plan.kept[at]
    };
    assert_eq!(reason("new-run-status"), Some(T3KeepReason::ActiveRun));
    assert_eq!(reason("done"), None);
}

#[test]
fn remote_work_keeps_its_thread_until_it_ends_or_is_refused() {
    let setup = Setup::new();
    let sessions = [
        ("running-job", "11111111-1111-4111-8111-111111111111"),
        ("finished-job", "22222222-2222-4222-8222-222222222222"),
        ("accepted-task", "33333333-3333-4333-8333-333333333333"),
        ("refused-task", "44444444-4444-4444-8444-444444444444"),
        ("finishing-job", "55555555-5555-4555-8555-555555555555"),
        ("refusal-pending", "66666666-6666-4666-8666-666666666666"),
    ];
    let state = setup.state();
    for (thread, session) in sessions {
        state.thread(thread, 20).session(thread, session);
    }
    setup.remote_job(sessions[0].1, false, true);
    setup.remote_job(sessions[1].1, true, true);
    // the final event is stored but not yet delivered
    setup.remote_job(sessions[4].1, true, false);
    // a held task the executor refused, whose failure is not yet delivered
    setup.remote_task_with(
        sessions[5].1,
        SubmissionState::Rejected {
            reason: "invalid_spec".into(),
        },
        true,
    );
    setup.remote_task_as(sessions[2].1, SubmissionState::Accepted);
    setup.remote_task_as(
        sessions[3].1,
        SubmissionState::Rejected {
            reason: "invalid_spec".into(),
        },
    );

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::DryRun));
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(deleted, ["finished-job", "refused-task"]);
    assert_eq!(pass.kept.get(&T3KeepReason::Homebased), Some(&4));
}
