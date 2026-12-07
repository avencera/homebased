use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::{SinkExt, StreamExt};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_websockets::{Message, ServerBuilder};
use uuid::Uuid;

use super::session::{DeleteError, command_id};
use super::{
    Deleter, Guard, References, T3KeepReason, T3Pass, T3Report, T3Rule, apply, plan, read_snapshot,
    run,
};
use crate::child_thread::{Lineage, LinkEnd, LinkId};
use crate::domain::{TaskEnv, TaskId, ThreadId};
use crate::machine::MachineId;
use crate::queue::JobId;
use crate::queue::delivery::{JobRoute, JobSubmission};
use crate::queue::spec::JobSpec;
use crate::retention::PassMode;
use crate::spec::NormalizedSpec;
use crate::store::{Store, WatchUpdate};
use crate::submission::{
    CallbackContext, CallbackExecutable, OriginRoute, RequestId, SubmissionState,
};
use crate::t3::T3Env;
use crate::t3::test_support::{Fixture as T3Fixture, live_pid, write_runtime};
use crate::thread_watch::{
    ThreadWatch, WatchAction, WatchCondition, WatchEndReason, WatchEventKind, WatchId, WatchTarget,
};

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
                status TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}',
                completion_delivery_state TEXT);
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
                turn_item_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, run_id TEXT,
                type TEXT NOT NULL, status TEXT NOT NULL, updated_at TEXT NOT NULL,
                payload_json TEXT NOT NULL DEFAULT '{}');
             CREATE INDEX orchestration_v2_projection_turn_items_shell_pending_idx
                ON orchestration_v2_projection_turn_items(thread_id, run_id)
                WHERE type IN ('command_execution', 'dynamic_tool', 'subagent')
                  AND status NOT IN ('completed', 'interrupted', 'failed', 'cancelled');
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

    /// A delegated task of `parent`, with T3 `0.1.14`'s delivery state of its
    /// result to `parent`
    fn task(
        &self,
        id: &str,
        parent: &str,
        child: Option<&str>,
        status: &str,
        delivery: Option<&str>,
    ) -> &Self {
        self.0
            .execute(
                "INSERT INTO orchestration_v2_projection_subagents
                 (subagent_id, thread_id, child_thread_id, status, completion_delivery_state)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![id, parent, child, status, delivery],
            )
            .unwrap();
        self
    }

    fn turn_item(
        &self,
        id: &str,
        thread: &str,
        kind: &str,
        status: &str,
        payload: &Value,
    ) -> &Self {
        self.sql(
            "INSERT INTO orchestration_v2_projection_turn_items
             (turn_item_id, thread_id, type, status, updated_at, payload_json)
             VALUES (?1, ?2, ?3, ?4, '2026-10-01T00:00:00Z', ?5)",
            &[id, thread, kind, status, &payload.to_string()],
        )
    }

    /// A run of `thread`, and a command it started that T3 still has running
    fn command_in_run(&self, item: &str, thread: &str, run: &str, status: &str) -> &Self {
        self.sql(
            "INSERT INTO orchestration_v2_projection_runs
             (run_id, thread_id, ordinal, status, requested_at)
             VALUES (?1, ?2, 1, ?3, '2026-10-01T00:00:00Z')",
            &[run, thread, status],
        )
        .sql(
            "INSERT INTO orchestration_v2_projection_turn_items
             (turn_item_id, thread_id, run_id, type, status, updated_at)
             VALUES (?1, ?2, ?3, 'command_execution', 'running', '2026-10-01T00:00:00Z')",
            &[item, thread, run],
        )
    }

    /// A provider thread of `thread` with the background tasks its provider
    /// reports still running
    fn background_tasks(&self, thread: &str, tasks: &Value) -> &Self {
        self.sql(
            "INSERT INTO orchestration_v2_projection_provider_threads
             (provider_thread_id, thread_id, provider, updated_at, payload_json)
             VALUES (?1, ?2, 'claudeAgent', '2026-10-01T00:00:00Z', ?3)",
            &[
                &format!("background-{thread}"),
                thread,
                &json!({ "pendingBackgroundTasks": tasks }).to_string(),
            ],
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
    refuse: Arc<Mutex<HashSet<String>>>,
    stop: Option<oneshot::Sender<()>>,
    worker: Option<JoinHandle<()>>,
}

/// What the mock keeps between connections, as T3 keeps it in its database
struct Server {
    state: PathBuf,
    /// Threads whose delete T3 refuses for now
    refuse: Arc<Mutex<HashSet<String>>>,
    /// Whether each `commandId` T3 has seen was accepted; T3 replays a stored
    /// receipt, refusal included, for a command id it has seen
    receipts: Mutex<HashMap<String, bool>>,
    seen: Arc<Mutex<Seen>>,
    /// `serverVersion` of the environment descriptor, omitted when `None`
    version: Option<String>,
}

impl MockT3 {
    fn start(state: PathBuf, refuse: &[&str], version: Option<&str>) -> Self {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let origin = format!("http://{}", std_listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Seen::default()));
        let refuse = Arc::new(Mutex::new(
            refuse.iter().map(|id| (*id).to_owned()).collect(),
        ));
        let server = Arc::new(Server {
            state,
            refuse: Arc::clone(&refuse),
            receipts: Mutex::new(HashMap::new()),
            seen: Arc::clone(&seen),
            version: version.map(str::to_owned),
        });
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        let worker = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = TcpListener::from_std(std_listener).unwrap();
                loop {
                    tokio::select! {
                        _ = &mut stop_rx => break,
                        accepted = listener.accept() => {
                            let Ok((stream, _)) = accepted else {
                                break;
                            };
                            let server = Arc::clone(&server);
                            tokio::spawn(async move {
                                serve(stream, server).await;
                            });
                        }
                    }
                }
            });
        });
        Self {
            origin,
            seen,
            refuse,
            stop: Some(stop_tx),
            worker: Some(worker),
        }
    }

    /// Stop refusing the delete of `thread`
    fn allow(&self, thread: &str) {
        self.refuse.lock().unwrap().remove(thread);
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
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

async fn read_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).await?;
        head.push(byte[0]);
    }
    Ok(head)
}

async fn serve(mut stream: TcpStream, server: Arc<Server>) {
    let seen = &server.seen;
    let Ok(Ok(head)) = tokio::time::timeout(Duration::from_secs(5), read_head(&mut stream)).await
    else {
        return;
    };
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
        let mut descriptor = json!({ "orchestrationProtocolVersion": 2 });
        if let Some(version) = &server.version {
            descriptor["serverVersion"] = json!(version);
        }
        respond(&mut stream, &descriptor).await;
    } else if path.starts_with("/api/auth/websocket-ticket") {
        let length = header("content-length").map_or(0, |value| value.parse().unwrap());
        let mut body = vec![0; length];
        let _ = stream.read_exact(&mut body).await;
        let bearer = header("authorization").unwrap_or_default();
        seen.lock().unwrap().tickets.push(bearer);
        respond(&mut stream, &json!({ "ticket": "fake ticket/+" })).await;
    } else if path.starts_with("/ws?") {
        assert!(path.contains("wsTicket=fake%20ticket%2F%2B"), "{path}");
        assert!(path.contains("orchestrationProtocol=2"), "{path}");
        seen.lock().unwrap().sockets += 1;
        let replay = Replay {
            head,
            offset: 0,
            stream,
        };
        let Ok((_, mut socket)) = ServerBuilder::new().accept(replay).await else {
            return;
        };
        let db = Connection::open(&server.state).unwrap();
        let mut sequence = 0;
        while let Some(Ok(message)) = socket.next().await {
            if message.is_close() {
                break;
            }
            let Some(text) = message.as_text() else {
                continue;
            };
            let request: Value = serde_json::from_str(text).unwrap();
            if request["_tag"] != "Request" {
                continue;
            }
            assert_eq!(request["tag"], "orchestration.dispatchCommand");
            let payload = request["payload"].clone();
            let thread = payload["threadId"].as_str().unwrap().to_owned();
            let command = payload["commandId"].as_str().unwrap().to_owned();
            seen.lock().unwrap().deletes.push(payload);
            // a ping before each reply, which the client must answer
            let _ = socket
                .send(Message::text(json!({ "_tag": "Ping" }).to_string()))
                .await;
            let accepted = {
                let mut receipts = server.receipts.lock().unwrap();
                match receipts.get(&command) {
                    Some(&accepted) => accepted,
                    None => {
                        let accepted = !server.refuse.lock().unwrap().contains(&thread);
                        if accepted {
                            db.execute(
                                "UPDATE orchestration_v2_projection_threads SET deleted_at = ?2
                                 WHERE thread_id = ?1",
                                params![thread, stamp(Utc::now())],
                            )
                            .unwrap();
                        }
                        receipts.insert(command, accepted);
                        accepted
                    }
                }
            };
            let exit = if accepted {
                sequence += 1;
                json!({ "_tag": "Success", "value": { "sequence": sequence } })
            } else {
                json!({ "_tag": "Failure", "cause": [{ "_tag": "Fail", "error": {
                    "_tag": "OrchestrationV2DispatchCommandError", "message": "no such thread"
                }}]})
            };
            let reply = json!({ "_tag": "Exit", "requestId": request["id"], "exit": exit });
            let _ = socket.send(Message::text(reply.to_string())).await;
        }
    }
}

async fn respond(stream: &mut TcpStream, body: &Value) {
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
}

/// A stream that first replays the header bytes routing already read
struct Replay {
    head: Vec<u8>,
    offset: usize,
    stream: TcpStream,
}

impl AsyncRead for Replay {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.offset < self.head.len() {
            let remaining = &self.head[self.offset..];
            let take = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..take]);
            self.offset += take;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Replay {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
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
        self.serve_version(refuse, Some("0.1.14"))
    }

    /// A server that reports `version` as its `serverVersion`
    fn serve_version(&self, refuse: &[&str], version: Option<&str>) -> MockT3 {
        let server = MockT3::start(self.state_path(), refuse, version);
        write_runtime(&self.t3.userdata(), &server.origin, live_pid());
        server
    }

    fn env(&self) -> &T3Env {
        &self.t3.env
    }

    fn pass(&self, rule: &T3Rule, mode: PassMode) -> T3Report {
        let checkouts = self.t3.dir.path().join("checkouts");
        run(self.env(), &self.store, &checkouts, rule, mode, &|| false)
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

    /// A `--once` watch of `target` whose caller is the T3 thread `caller`,
    /// which fired and ended in the same check; `settled` delivers its event
    fn ended_watch(&self, caller: &str, target: &str, settled: bool) {
        let id = WatchId::new();
        let watch = ThreadWatch {
            id,
            caller: ThreadId(Uuid::now_v7()),
            caller_t3: Some(caller.into()),
            callback: callback(),
            target: WatchTarget::T3 {
                machine: MachineId::new(),
                t3_thread: target.into(),
            },
            reference: format!("thread_{target}"),
            title: None,
            condition: WatchCondition::ContextAbove(crate::thread_watch::Threshold::Tokens(
                100_000,
            )),
            action: WatchAction::Notify,
            once: true,
            created_at: Utc::now(),
        };
        self.store.upsert_watch(&watch).unwrap();
        let update = WatchUpdate {
            armed: false,
            events: vec![(
                WatchEventKind::ContextOver,
                json!({ "event": "THREAD_CONTEXT_OVER", "watch_ended": true }),
            )],
            end: Some(WatchEndReason::Once),
            caller_t3: None,
        };
        let added = self.store.update_watch(id, update, Utc::now()).unwrap();
        assert_eq!(added.len(), 1);
        if settled {
            self.store
                .settle_watch_event(id, 1, "delivered", Utc::now())
                .unwrap();
        }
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

    let report = setup.pass(&rule, PassMode::Apply);
    assert!(report.completed(), "{report:?}");
    let applied = planned(report);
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
    let mut commands = HashSet::new();
    for payload in &seen.deletes {
        let thread = payload["threadId"].as_str().unwrap();
        let command = payload["commandId"].as_str().unwrap();
        assert!(Uuid::parse_str(command).is_ok(), "{command}");
        assert!(commands.insert(command.to_owned()), "one id per delete");
        assert_eq!(
            payload,
            &json!({ "type": "thread.delete", "commandId": command, "threadId": thread })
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

    let report = setup.pass(&T3Rule::default(), PassMode::Apply);
    assert!(!report.completed());
    let pass = planned(report);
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
fn an_unreachable_server_deletes_nothing_and_leaves_the_pass_incomplete() {
    let setup = Setup::new();
    let state = mixed_state(&setup);
    // a live pid at an origin nothing listens on
    write_runtime(&setup.t3.userdata(), "http://127.0.0.1:1", live_pid());

    let report = setup.pass(&T3Rule::default(), PassMode::Apply);
    assert!(!report.completed(), "gc fails when it could not delete");
    let pass = planned(report);
    assert!(pass.deleted.is_empty());
    assert!(pass.failures.is_empty());
    assert!(pass.unavailable.is_some());
    assert_eq!(pass.eligible, 5);
    assert_eq!(state.deleted(), HashSet::from(["gone".to_owned()]));

    // with nothing to delete, the server is never needed
    let patient = T3Rule {
        max_age: 365 * crate::retention::DAY,
        ..T3Rule::default()
    };
    let idle = setup.pass(&patient, PassMode::Apply);
    assert!(idle.completed(), "{idle:?}");
    assert_eq!(planned(idle).unavailable, None);
    // nor by a dry run
    assert!(setup.pass(&T3Rule::default(), PassMode::DryRun).completed());
}

#[test]
fn a_machine_without_t3_completes_and_an_unreadable_state_database_does_not() {
    let setup = Setup::new();
    let absent = setup.pass(&T3Rule::default(), PassMode::Apply);
    assert_eq!(absent, T3Report::Absent);
    assert!(absent.completed(), "gc succeeds where T3 is not installed");

    // something there that is not a database is not the same as nothing
    std::fs::create_dir(setup.state_path()).unwrap();
    let odd = setup.pass(&T3Rule::default(), PassMode::Apply);
    assert!(matches!(&odd, T3Report::Skipped { .. }), "{odd:?}");
    assert!(!odd.completed());
    std::fs::remove_dir(setup.state_path()).unwrap();

    // nor is a link to a database that is gone
    std::os::unix::fs::symlink(
        setup.state_path().with_extension("moved"),
        setup.state_path(),
    )
    .unwrap();
    let dangling = setup.pass(&T3Rule::default(), PassMode::Apply);
    assert!(
        matches!(&dangling, T3Report::Skipped { .. }),
        "{dangling:?}"
    );
    assert!(!dangling.completed());
    std::fs::remove_file(setup.state_path()).unwrap();

    // a database without T3's tables is never guessed at
    Connection::open(setup.state_path())
        .unwrap()
        .execute_batch("CREATE TABLE unrelated (id INTEGER)")
        .unwrap();
    let foreign = setup.pass(&T3Rule::default(), PassMode::Apply);
    assert!(
        matches!(&foreign, T3Report::Skipped { reason } if reason.contains("threads")),
        "{foreign:?}"
    );
    assert!(
        !foreign.completed(),
        "gc fails when T3's state is unreadable"
    );

    let disabled = T3Rule {
        enabled: false,
        ..T3Rule::default()
    };
    let off = setup.pass(&disabled, PassMode::Apply);
    assert_eq!(off, T3Report::Disabled);
    assert!(off.completed());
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
        &mut Guard {
            state: &setup.state_path(),
            cutoff,
            homebased: &mut || Ok(References::default()),
        },
        &snapshot,
        &plan,
        &plan.order,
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

/// A pull request link of T3 `0.1.14`'s thread payload, watched when `watch`
fn pull_request(number: u64, source: &str, watch: bool) -> Value {
    let mut link = json!({
        "host": "github.com", "repository": "owner/repo", "number": number,
        "url": format!("https://github.com/owner/repo/pull/{number}"),
        "source": source, "linkedAt": "2026-10-01T00:00:00Z", "snapshot": null
    });
    if watch {
        link["watch"] = json!({ "until": "merged", "checksPending": true });
    }
    link
}

#[test]
fn a_result_not_yet_delivered_or_fetched_keeps_its_task_and_parent() {
    let setup = Setup::new();
    let state = setup.state();
    for (name, status, delivery) in [
        ("pending", "completed", Some("pending")),
        ("claimed", "failed", Some("claimed")),
        // a delivery state a later T3 adds counts as not delivered
        ("future", "completed", Some("redelivering")),
        ("delivered", "completed", Some("delivered")),
        ("acknowledged", "cancelled", Some("acknowledged")),
        ("disposed", "interrupted", Some("disposed")),
        // a provider-native subagent has no delivery of its own
        ("native", "completed", None),
    ] {
        let (parent, child) = (format!("boss-{name}"), format!("sub-{name}"));
        state
            .thread(&parent, 20)
            .subagent(&child, &parent, 20)
            .task(
                &format!("task-{name}"),
                &parent,
                Some(&child),
                status,
                delivery,
            );
    }
    // a result owed to a parent whose child thread is gone
    state.thread("owed-parent", 20).task(
        "task-orphan",
        "owed-parent",
        None,
        "completed",
        Some("claimed"),
    );
    // a task delegated from another machine, whose parent reads its result
    // from here whenever that machine is back
    state.thread_with(
        "remote-child",
        20,
        &json!({ "delegatedFrom": {
            "environmentId": "elsewhere", "threadId": "parent-there", "title": "parent"
        }}),
    );

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::DryRun));
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(
        deleted,
        [
            "boss-acknowledged",
            "boss-delivered",
            "boss-disposed",
            "boss-native",
            "sub-acknowledged",
            "sub-delivered",
            "sub-disposed",
            "sub-native",
        ]
    );
    // each owed result keeps its child and its parent, the parent owed one
    // without a child thread, and the child of another machine's task
    assert_eq!(pass.kept.get(&T3KeepReason::OpenDelegatedTask), Some(&8));
    assert_eq!(pass.kept.get(&T3KeepReason::Dependent), None);
}

#[test]
fn background_work_keeps_its_thread() {
    let setup = Setup::new();
    let state = setup.state();
    state
        .thread("monitor", 20)
        .turn_item("item-1", "monitor", "command_execution", "running", &json!({ "monitor": true }))
        .thread("tool", 20)
        .turn_item("item-2", "tool", "dynamic_tool", "waiting", &json!({}))
        .thread("native-task", 20)
        .background_tasks("native-task", &json!([{ "taskId": "bg-1", "kind": "background_task" }]))
        .thread_with(
            "pr-watch",
            20,
            &json!({ "pullRequests": [pull_request(1, "created", false), pull_request(2, "agent", true)] }),
        )
        // ended work, an idle subagent T3 counts as no work, no background
        // tasks, an unwatched or dismissed link
        .thread("idle-subagent", 20)
        .turn_item("item-4", "idle-subagent", "subagent", "idle", &json!({}))
        .thread("finished-command", 20)
        .turn_item("item-3", "finished-command", "command_execution", "completed", &json!({}))
        .thread("no-tasks", 20)
        .background_tasks("no-tasks", &json!([]))
        .thread_with("pr-link", 20, &json!({ "pullRequests": [pull_request(3, "created", false)] }))
        .thread_with(
            "pr-dismissed",
            20,
            &json!({ "pullRequests": [pull_request(4, "stack-dismissed", true)] }),
        );

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::DryRun));
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(
        deleted,
        [
            "finished-command",
            "idle-subagent",
            "no-tasks",
            "pr-dismissed",
            "pr-link"
        ]
    );
    assert_eq!(pass.kept.get(&T3KeepReason::BackgroundWork), Some(&4));
}

#[test]
fn a_thread_owed_a_result_or_given_background_work_after_the_plan_is_not_deleted() {
    let setup = Setup::new();
    let state = setup.state();
    state
        .thread("first", 30)
        .thread("keeper", 1)
        .subagent("owed-child", "keeper", 25)
        .thread("owed-parent", 24)
        .thread("monitors", 23)
        .thread("background", 22)
        .thread("watches", 21);
    let snapshot = read_snapshot(&setup.state_path()).unwrap();
    let now = Utc::now();
    let plan = plan(&T3Rule::default(), now, &snapshot, &References::default());
    assert_eq!(plan.order.len(), 6);

    let watched = json!({ "pullRequests": [pull_request(5, "agent", true)] }).to_string();
    let writer = State(Connection::open(setup.state_path()).unwrap());
    let on_delete = |thread: &str| {
        if thread != "first" {
            return;
        }
        writer
            .task(
                "task-1",
                "keeper",
                Some("owed-child"),
                "completed",
                Some("pending"),
            )
            .task("task-2", "owed-parent", None, "completed", Some("claimed"))
            .turn_item(
                "item-1",
                "monitors",
                "command_execution",
                "running",
                &json!({ "monitor": true }),
            )
            .background_tasks(
                "background",
                &json!([{ "taskId": "bg-1", "kind": "subagent" }]),
            )
            .sql(
                "UPDATE orchestration_v2_projection_threads SET payload_json = ?1
                 WHERE thread_id = 'watches'",
                &[&watched],
            );
    };
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &on_delete,
    };
    let applied = apply(
        &mut Guard {
            state: &setup.state_path(),
            cutoff: now - chrono::Duration::days(7),
            homebased: &mut || Ok(References::default()),
        },
        &snapshot,
        &plan,
        &plan.order,
        &mut recorder,
        &|| false,
    );
    assert_eq!(recorder.deleted, ["first"]);
    assert!(applied.failures.is_empty(), "{:?}", applied.failures);
}

#[test]
fn a_refusal_is_not_replayed_to_a_later_pass() {
    if !curl_available() {
        return;
    }
    let setup = Setup::new();
    let state = mixed_state(&setup);
    let server = setup.serve(&["old-sub"]);

    let first = planned(setup.pass(&T3Rule::default(), PassMode::Apply));
    assert_eq!(ids(&first), ["older", "woke", "archived"]);
    assert_eq!(first.failures.len(), 1);

    // T3 would now accept it, and keeps the refusal under the first command id
    server.allow("old-sub");
    let second = planned(setup.pass(&T3Rule::default(), PassMode::Apply));
    assert!(second.failures.is_empty(), "{:?}", second.failures);
    assert_eq!(ids(&second), ["old-sub", "old"]);
    assert!(state.deleted().contains("old"));

    let attempts: Vec<Value> = server
        .seen()
        .deletes
        .into_iter()
        .filter(|payload| payload["threadId"] == "old-sub")
        .map(|payload| payload["commandId"].clone())
        .collect();
    assert_eq!(attempts.len(), 2);
    assert_ne!(
        attempts[0], attempts[1],
        "each pass sends its own command id"
    );
}

#[test]
fn a_delete_command_id_is_stable_within_a_pass_and_new_in_the_next() {
    let (pass, next) = (Uuid::now_v7(), Uuid::now_v7());
    assert_eq!(command_id(pass, "thread-1"), command_id(pass, "thread-1"));
    assert_ne!(command_id(pass, "thread-1"), command_id(pass, "thread-2"));
    assert_ne!(command_id(pass, "thread-1"), command_id(next, "thread-1"));
}

#[test]
fn a_command_of_a_rolled_back_run_is_no_background_work() {
    let setup = Setup::new();
    let state = setup.state();
    state
        .thread("first", 30)
        .thread("rolled-back", 25)
        .command_in_run("item-1", "rolled-back", "run-1", "rolled_back")
        .thread("run-gone", 24)
        .sql(
            "INSERT INTO orchestration_v2_projection_turn_items
             (turn_item_id, thread_id, run_id, type, status, updated_at)
             VALUES ('item-2', 'run-gone', 'run-missing', 'command_execution', 'running',
                     '2026-10-01T00:00:00Z')",
            &[],
        )
        .thread("ended-run", 23)
        .command_in_run("item-3", "ended-run", "run-3", "completed")
        .thread("runless", 22)
        .turn_item(
            "item-4",
            "runless",
            "command_execution",
            "running",
            &json!({}),
        );

    // T3 counts a command as running only while its run was not rolled back
    let pass = planned(setup.pass(&T3Rule::default(), PassMode::DryRun));
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(deleted, ["first", "rolled-back", "run-gone"]);
    assert_eq!(pass.kept.get(&T3KeepReason::BackgroundWork), Some(&2));

    // the recheck reads it the same way
    let fresh = Setup::new();
    fresh
        .state()
        .thread("first", 30)
        .thread("rolled-back", 25)
        .thread("ended-run", 23);
    let snapshot = read_snapshot(&fresh.state_path()).unwrap();
    let now = Utc::now();
    let plan = plan(&T3Rule::default(), now, &snapshot, &References::default());
    assert_eq!(plan.order.len(), 3);
    let writer = State(Connection::open(fresh.state_path()).unwrap());
    let on_delete = |thread: &str| {
        if thread == "first" {
            writer
                .command_in_run("item-1", "rolled-back", "run-1", "rolled_back")
                .command_in_run("item-3", "ended-run", "run-3", "completed");
        }
    };
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &on_delete,
    };
    apply(
        &mut Guard {
            state: &fresh.state_path(),
            cutoff: now - chrono::Duration::days(7),
            homebased: &mut || Ok(References::default()),
        },
        &snapshot,
        &plan,
        &plan.order,
        &mut recorder,
        &|| false,
    );
    assert_eq!(recorder.deleted, ["first", "rolled-back"]);
}

#[test]
fn an_older_t3_without_delivery_state_is_still_cleaned() {
    let setup = Setup::new();
    let state = setup.state();
    // T3 before 0.1.13 has no delivery state for a task's result
    state
        .sql(
            "ALTER TABLE orchestration_v2_projection_subagents
             DROP COLUMN completion_delivery_state",
            &[],
        )
        .thread("old", 30)
        .thread("parent", 1)
        .subagent("running-child", "parent", 25)
        .subagent("done-child", "parent", 24)
        .sql(
            "INSERT INTO orchestration_v2_projection_subagents
             (subagent_id, thread_id, child_thread_id, status)
             VALUES ('task-1', 'parent', 'running-child', 'running'),
                    ('task-2', 'parent', 'done-child', 'completed')",
            &[],
        );

    let report = setup.pass(&T3Rule::default(), PassMode::DryRun);
    assert!(report.completed(), "{report:?}");
    let pass = planned(report);
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(deleted, ["done-child", "old"]);
    assert_eq!(pass.kept.get(&T3KeepReason::OpenDelegatedTask), Some(&1));

    let snapshot = read_snapshot(&setup.state_path()).unwrap();
    let now = Utc::now();
    let plan = plan(&T3Rule::default(), now, &snapshot, &References::default());
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &|_| {},
    };
    let applied = apply(
        &mut Guard {
            state: &setup.state_path(),
            cutoff: now - chrono::Duration::days(7),
            homebased: &mut || Ok(References::default()),
        },
        &snapshot,
        &plan,
        &plan.order,
        &mut recorder,
        &|| false,
    );
    assert!(applied.failures.is_empty(), "{:?}", applied.failures);
    recorder.deleted.sort_unstable();
    assert_eq!(recorder.deleted, ["done-child", "old"]);
}

/// A plan of `state`'s threads that homebased names none of
fn plan_all(setup: &Setup) -> (super::Snapshot, super::Plan) {
    let snapshot = read_snapshot(&setup.state_path()).unwrap();
    let plan = plan(
        &T3Rule::default(),
        Utc::now(),
        &snapshot,
        &References::default(),
    );
    (snapshot, plan)
}

#[test]
fn an_older_t3_keeps_a_result_its_payload_still_owes() {
    let setup = Setup::new();
    let state = setup.state();
    // a T3 database before migration 075 keeps a task's delivery state only
    // in its payload
    state.sql(
        "ALTER TABLE orchestration_v2_projection_subagents
         DROP COLUMN completion_delivery_state",
        &[],
    );
    for (name, delivery) in [
        ("pending", Some("pending")),
        ("claimed", Some("claimed")),
        // a delivery state a later T3 adds counts as not delivered
        ("future", Some("redelivering")),
        ("delivered", Some("delivered")),
        // a provider-native subagent has no delivery of its own
        ("native", None),
    ] {
        let (parent, child) = (format!("boss-{name}"), format!("sub-{name}"));
        let payload = delivery.map_or_else(
            || json!({}),
            |delivery| json!({ "completionDelivery": { "state": delivery } }),
        );
        state.thread(&parent, 20).subagent(&child, &parent, 20).sql(
            "INSERT INTO orchestration_v2_projection_subagents
             (subagent_id, thread_id, child_thread_id, status, payload_json)
             VALUES (?1, ?2, ?3, 'completed', ?4)",
            &[
                &format!("task-{name}"),
                &parent,
                &child,
                &payload.to_string(),
            ],
        );
    }

    let report = setup.pass(&T3Rule::default(), PassMode::DryRun);
    assert!(report.completed(), "{report:?}");
    let pass = planned(report);
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(
        deleted,
        [
            "boss-delivered",
            "boss-native",
            "sub-delivered",
            "sub-native"
        ]
    );
    assert_eq!(pass.kept.get(&T3KeepReason::OpenDelegatedTask), Some(&6));

    // a result owed after the plan keeps both threads at their recheck
    state
        .thread("first", 30)
        .thread("late-owed", 20)
        .thread("late-boss", 20)
        .subagent("late-sub", "late-boss", 20);
    let (snapshot, plan) = plan_all(&setup);
    let writer = Connection::open(setup.state_path()).unwrap();
    let on_delete = |thread: &str| {
        if thread == "first" {
            writer
                .execute(
                    "INSERT INTO orchestration_v2_projection_subagents
                     (subagent_id, thread_id, child_thread_id, status, payload_json)
                     VALUES ('task-late', 'late-boss', 'late-sub', 'completed',
                             json_object('completionDelivery', json_object('state', 'claimed'))),
                            ('task-owed', 'late-owed', NULL, 'completed',
                             json_object('completionDelivery', json_object('state', 'pending')))",
                    [],
                )
                .unwrap();
        }
    };
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &on_delete,
    };
    let applied = apply(
        &mut Guard {
            state: &setup.state_path(),
            cutoff: Utc::now() - chrono::Duration::days(7),
            homebased: &mut || Ok(References::default()),
        },
        &snapshot,
        &plan,
        &plan.order,
        &mut recorder,
        &|| false,
    );
    assert!(applied.failures.is_empty(), "{:?}", applied.failures);
    assert_eq!(recorder.deleted.first().map(String::as_str), Some("first"));
    assert!(
        !recorder
            .deleted
            .iter()
            .any(|thread| thread.starts_with("late-")),
        "{:?}",
        recorder.deleted
    );
}

#[test]
fn a_watch_that_ended_with_its_callback_still_owed_keeps_its_caller() {
    let setup = Setup::new();
    setup
        .state()
        .thread("owed-caller", 20)
        .thread("settled-caller", 20)
        .thread("target", 20);
    setup.ended_watch("owed-caller", "target", false);
    setup.ended_watch("settled-caller", "target", true);

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::DryRun));
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(deleted, ["settled-caller", "target"]);
    assert_eq!(pass.kept.get(&T3KeepReason::Homebased), Some(&1));
}

#[test]
fn a_pending_merge_back_keeps_its_source_and_target() {
    let setup = Setup::new();
    let state = setup.state();
    state
        .thread("merge-source", 20)
        .thread("merge-target", 20)
        .thread("merged-source", 20)
        .thread("merged-target", 20)
        // the user deleted the target, which can never consume the transfer
        .thread("stranded-source", 20)
        .thread("deleted-target", 20)
        .sql(
            "UPDATE orchestration_v2_projection_threads SET deleted_at = updated_at
             WHERE thread_id = 'deleted-target'",
            &[],
        )
        .sql(
            "INSERT INTO orchestration_v2_projection_context_transfers
             (context_transfer_id, source_thread_id, target_thread_id, type, status)
             VALUES ('t-1', 'merge-source', 'merge-target', 'merge_back', 'pending'),
                    ('t-2', 'merged-source', 'merged-target', 'merge_back', 'consumed'),
                    ('t-4', 'stranded-source', 'deleted-target', 'merge_back', 'pending')",
            &[],
        );

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::DryRun));
    let mut deleted = ids(&pass);
    deleted.sort_unstable();
    assert_eq!(
        deleted,
        ["merged-source", "merged-target", "stranded-source"]
    );
    assert_eq!(pass.kept.get(&T3KeepReason::PendingMergeBack), Some(&2));

    // a merge-back started after the plan keeps both threads at their recheck
    state
        .thread("first", 30)
        .thread("late-source", 20)
        .thread("late-target", 20);
    let (snapshot, plan) = plan_all(&setup);
    let writer = Connection::open(setup.state_path()).unwrap();
    let on_delete = |thread: &str| {
        if thread == "first" {
            writer
                .execute(
                    "INSERT INTO orchestration_v2_projection_context_transfers
                     (context_transfer_id, source_thread_id, target_thread_id, type, status)
                     VALUES ('t-3', 'late-source', 'late-target', 'merge_back', 'pending')",
                    [],
                )
                .unwrap();
        }
    };
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &on_delete,
    };
    let applied = apply(
        &mut Guard {
            state: &setup.state_path(),
            cutoff: Utc::now() - chrono::Duration::days(7),
            homebased: &mut || Ok(References::default()),
        },
        &snapshot,
        &plan,
        &plan.order,
        &mut recorder,
        &|| false,
    );
    assert!(applied.failures.is_empty(), "{:?}", applied.failures);
    assert_eq!(recorder.deleted.first().map(String::as_str), Some("first"));
    assert!(
        recorder
            .deleted
            .iter()
            .any(|thread| thread == "stranded-source"),
        "{:?}",
        recorder.deleted
    );
    assert!(
        !recorder
            .deleted
            .iter()
            .any(|thread| thread.starts_with("late-")),
        "{:?}",
        recorder.deleted
    );
}

#[test]
fn a_t3_too_old_to_purge_deletes_nothing_and_leaves_the_pass_incomplete() {
    if !curl_available() {
        return;
    }
    // T3 0.1.11 speaks protocol 2 but deletes without purging the history
    for version in [Some("0.1.11"), Some("0.1.12-beta.1"), Some("next"), None] {
        let setup = Setup::new();
        let state = mixed_state(&setup);
        let server = setup.serve_version(&[], version);

        let report = setup.pass(&T3Rule::default(), PassMode::Apply);
        assert!(!report.completed(), "{version:?}: {report:?}");
        let pass = planned(report);
        assert!(pass.deleted.is_empty(), "{version:?}");
        assert!(pass.unavailable.is_some(), "{version:?}");
        assert_eq!(server.seen().sockets, 0, "{version:?}");
        assert_eq!(state.deleted(), HashSet::from(["gone".to_owned()]));
    }

    for version in ["0.1.12", "0.2.0"] {
        let setup = Setup::new();
        let _state = mixed_state(&setup);
        let _server = setup.serve_version(&[], Some(version));
        let report = setup.pass(&T3Rule::default(), PassMode::Apply);
        assert!(report.completed(), "{version}: {report:?}");
        assert_eq!(planned(report).deleted.len(), 5, "{version}");
    }
}

#[test]
fn a_thread_homebased_names_after_the_plan_is_not_deleted() {
    let setup = Setup::new();
    setup
        .state()
        .thread("first", 30)
        .thread("watched-later", 25)
        .thread("tasked-later", 24)
        .session("tasked-later", TASK_SESSION)
        .thread("middle", 22)
        .thread("last", 20);
    let (snapshot, plan) = plan_all(&setup);
    assert_eq!(plan.order.len(), 5);

    // a watch and a task submitted while the pass deletes, and a watch after
    // a later delete
    let on_delete = |thread: &str| match thread {
        "first" => {
            setup.watch("watched-later");
            setup.running_task(TASK_SESSION);
        }
        "middle" => setup.watch("last"),
        _ => {}
    };
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &on_delete,
    };
    let checkouts = setup.t3.dir.path().join("checkouts");
    let applied = apply(
        &mut Guard {
            state: &setup.state_path(),
            cutoff: Utc::now() - chrono::Duration::days(7),
            homebased: &mut || {
                let facts = setup
                    .store
                    .retention_facts(&checkouts)
                    .map_err(|error| error.to_string())?;
                References::read(&setup.store, &facts)
            },
        },
        &snapshot,
        &plan,
        &plan.order,
        &mut recorder,
        &|| false,
    );
    assert!(applied.failures.is_empty(), "{:?}", applied.failures);
    assert_eq!(recorder.deleted, ["first", "middle"]);
}

#[test]
fn a_rolled_back_subagent_and_its_parent_age_out() {
    let setup = Setup::new();
    setup
        .state()
        .thread("parent", 30)
        .subagent("child", "parent", 29)
        .task("task-1", "parent", Some("child"), "rolled_back", None);

    let pass = planned(setup.pass(&T3Rule::default(), PassMode::DryRun));
    assert_eq!(ids(&pass), ["child", "parent"]);

    // the pre-delete check treats rolled_back as ended too
    let fresh = Setup::new();
    let state = fresh.state();
    state.thread("parent", 30).subagent("child", "parent", 29);
    let (snapshot, plan) = plan_all(&fresh);
    assert_eq!(plan.order.len(), 2);
    state.task("task-1", "parent", Some("child"), "rolled_back", None);
    let noop = |_: &str| {};
    let mut recorder = Recorder {
        deleted: Vec::new(),
        on_delete: &noop,
    };
    let applied = apply(
        &mut Guard {
            state: &fresh.state_path(),
            cutoff: Utc::now() - chrono::Duration::days(7),
            homebased: &mut || Ok(References::default()),
        },
        &snapshot,
        &plan,
        &plan.order,
        &mut recorder,
        &|| false,
    );
    assert!(applied.failures.is_empty(), "{:?}", applied.failures);
    assert_eq!(recorder.deleted, ["child", "parent"]);
}
