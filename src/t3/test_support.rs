//! Fake T3 server and state databases for tests

use std::collections::VecDeque;
use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_websockets::{Message, ServerBuilder};

use super::T3Env;

/// One canned reply, used in order; the environment descriptor is answered
/// separately and never consumes a reply
pub(crate) enum FakeResponse {
    /// Plain HTTP response
    Http { status: u16, body: String },
    /// Accept a WebSocket, read one message, and send these frames; with no
    /// frames, close at once as if the reply were lost
    WebSocket(Vec<Value>),
}

impl FakeResponse {
    pub(crate) fn http(status: u16, body: &Value) -> Self {
        Self::Http {
            status,
            body: body.to_string(),
        }
    }
}

/// Request the fake server received, except environment descriptor reads
#[derive(Debug, Clone)]
pub(crate) struct RecordedRequest {
    /// HTTP method, or `WS` for a WebSocket message
    pub(crate) method: String,
    /// Request path with query
    pub(crate) path: String,
    /// Raw header lines
    pub(crate) headers: String,
    /// Request body, or the WebSocket message text
    pub(crate) body: String,
}

/// Local HTTP and WebSocket server that answers like T3
pub(crate) struct FakeT3Server {
    /// `http://127.0.0.1:<port>`
    pub(crate) origin: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Option<oneshot::Sender<()>>,
    worker: Option<JoinHandle<()>>,
}

impl FakeT3Server {
    /// Serve `responses` in order to a server reporting `protocol`; `None`
    /// omits the field as T3 `0.0.42` and earlier do
    pub(crate) fn start(protocol: Option<u32>, responses: Vec<FakeResponse>) -> Self {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = std_listener.local_addr().unwrap();
        std_listener.set_nonblocking(true).unwrap();

        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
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
                            let queue = Arc::clone(&queue);
                            let recorded = Arc::clone(&recorded);
                            tokio::spawn(async move {
                                serve(stream, protocol, queue, recorded).await;
                            });
                        }
                    }
                }
            });
        });
        Self {
            origin: format!("http://{address}"),
            requests,
            stop: Some(stop_tx),
            worker: Some(worker),
        }
    }

    pub(crate) fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for FakeT3Server {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

async fn serve(
    mut stream: TcpStream,
    protocol: Option<u32>,
    responses: Arc<Mutex<VecDeque<FakeResponse>>>,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
) {
    let Ok(Ok(head)) = tokio::time::timeout(Duration::from_secs(5), read_head(&mut stream)).await
    else {
        return;
    };
    let text = String::from_utf8_lossy(&head).into_owned();
    let mut lines = text.split("\r\n");
    let mut first_line = lines.next().unwrap_or_default().split_whitespace();
    let method = first_line.next().unwrap_or_default().to_owned();
    let path = first_line.next().unwrap_or_default().to_owned();
    let headers = lines
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\r\n");
    if path.starts_with("/.well-known/t3/environment") {
        let body = protocol.map_or_else(
            || json!({ "serverVersion": "0.0.42" }),
            |protocol| json!({ "orchestrationProtocolVersion": protocol, "serverVersion": "0.1.17" }),
        );
        let _ = respond(&mut stream, 200, &body.to_string()).await;
        return;
    }

    let next = responses.lock().unwrap().pop_front();
    let (status, body) = match next {
        Some(FakeResponse::WebSocket(frames)) => {
            let replay = Replay {
                head,
                offset: 0,
                stream,
            };
            serve_websocket(replay, path, frames, responses, recorded).await;
            return;
        }
        Some(FakeResponse::Http { status, body }) => (status, body),
        None => (500, "{}".to_string()),
    };
    let Ok(request_body) = read_body(&mut stream, &headers).await else {
        return;
    };
    recorded.lock().unwrap().push(RecordedRequest {
        method,
        path,
        headers,
        body: request_body,
    });
    let _ = respond(&mut stream, status, &body).await;
}

/// Request bytes through the blank line that ends the header
async fn read_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).await?;
        head.push(byte[0]);
    }
    Ok(head)
}

async fn read_body(stream: &mut TcpStream, headers: &str) -> io::Result<String> {
    let length = headers
        .split("\r\n")
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await?;
    Ok(String::from_utf8(body).unwrap())
}

async fn respond(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status} Fake\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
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

fn pop_next_ws_frames(responses: &Mutex<VecDeque<FakeResponse>>) -> Option<Vec<Value>> {
    let mut queue = responses.lock().unwrap();
    match queue.front() {
        Some(FakeResponse::WebSocket(_)) => match queue.pop_front() {
            Some(FakeResponse::WebSocket(frames)) => Some(frames),
            _ => None,
        },
        // legacy tests queued `[ticket(), ws1, ticket(), ws2]` when each RPC
        // opened a new socket; skip the unused ticket so persistent WS reuses
        // the next WebSocket frame list
        Some(FakeResponse::Http { status: 200, body })
            if body.contains("\"ticket\"")
                && matches!(queue.get(1), Some(FakeResponse::WebSocket(_))) =>
        {
            let _ = queue.pop_front();
            match queue.pop_front() {
                Some(FakeResponse::WebSocket(frames)) => Some(frames),
                _ => None,
            }
        }
        _ => None,
    }
}

async fn serve_websocket(
    stream: Replay,
    path: String,
    initial_frames: Vec<Value>,
    responses: Arc<Mutex<VecDeque<FakeResponse>>>,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
) {
    let Ok((_, mut socket)) = ServerBuilder::new().accept(stream).await else {
        return;
    };
    let mut next_frames = Some(initial_frames);
    while let Some(Ok(message)) = socket.next().await {
        if message.is_close() {
            break;
        }
        let Some(text) = message.as_text() else {
            continue;
        };
        let parsed = serde_json::from_str::<Value>(text).ok();
        if matches!(
            parsed
                .as_ref()
                .and_then(|v| v.get("_tag"))
                .and_then(Value::as_str),
            Some("Pong" | "Interrupt")
        ) {
            continue;
        }
        recorded.lock().unwrap().push(RecordedRequest {
            method: "WS".into(),
            path: path.clone(),
            headers: String::new(),
            body: text.to_owned(),
        });
        let frames = next_frames
            .take()
            .or_else(|| pop_next_ws_frames(&responses))
            .unwrap_or_default();
        if frames.is_empty() {
            let _ = socket.close().await;
            break;
        }
        let req_id = parsed.as_ref().and_then(|value| value.get("id")).cloned();
        for mut frame in frames {
            if frame.get("_tag").and_then(Value::as_str) == Some("Exit")
                && frame.get("requestId").and_then(Value::as_str) == Some("1")
                && let Some(id) = &req_id
            {
                frame["requestId"] = id.clone();
            }
            if socket.send(Message::text(frame.to_string())).await.is_err() {
                return;
            }
        }
    }
}

/// `Exit` frame for request `1`
pub(crate) fn rpc_exit(exit: Value) -> Value {
    json!({ "_tag": "Exit", "requestId": "1", "exit": exit })
}

/// Write a service-managed `server-runtime.json`
pub(crate) fn write_runtime(userdata: &Path, origin: &str, pid: i32) {
    let port = origin
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse::<u16>().ok())
        .unwrap_or(1);
    let runtime = json!({
        "version": 1,
        "pid": pid,
        "port": port,
        "origin": origin,
        "startedAt": "2026-09-26T17:03:50.514Z",
        "serviceManaged": true
    });
    std::fs::write(userdata.join("server-runtime.json"), runtime.to_string()).unwrap();
}

/// Builder for the tables of `statev2.sqlite` that homebased reads
pub(crate) struct V2State(Connection);

impl V2State {
    pub(crate) fn create(path: &Path) -> Self {
        let db = Connection::open(path).unwrap();
        db.execute_batch(
            "CREATE TABLE orchestration_v2_projection_threads (
                thread_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL DEFAULT 'project',
                title TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT '2026-10-02T19:00:00Z',
                default_provider TEXT NOT NULL DEFAULT 'codex',
                active_provider_thread_id TEXT,
                provider_instance_id TEXT,
                archived_at TEXT,
                deleted_at TEXT,
                payload_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
             );
             CREATE TABLE projection_projects (
                project_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                workspace_root TEXT NOT NULL,
                deleted_at TEXT,
                default_model_selection_json TEXT
             );
             CREATE TABLE orchestration_v2_projection_provider_threads (
                provider_thread_id TEXT PRIMARY KEY,
                thread_id TEXT,
                provider TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                driver TEXT,
                provider_instance_id TEXT
             );
             -- T3 moves a thread's `updated_at` with every write to it and its
             -- provider threads, which a refresh of the shared snapshot relies on
             CREATE TRIGGER thread_touched AFTER UPDATE ON orchestration_v2_projection_threads
             WHEN NEW.updated_at IS OLD.updated_at BEGIN
                UPDATE orchestration_v2_projection_threads
                SET updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE rowid = NEW.rowid;
             END;
             CREATE TRIGGER provider_added AFTER INSERT
             ON orchestration_v2_projection_provider_threads BEGIN
                UPDATE orchestration_v2_projection_threads
                SET updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                WHERE thread_id = NEW.thread_id;
             END;
             CREATE TRIGGER provider_changed AFTER UPDATE
             ON orchestration_v2_projection_provider_threads BEGIN
                UPDATE orchestration_v2_projection_threads
                SET updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                WHERE thread_id IN (NEW.thread_id, OLD.thread_id);
             END;
             CREATE TABLE orchestration_v2_projection_runs (
                run_id TEXT PRIMARY KEY,
                thread_id TEXT NOT NULL,
                ordinal INTEGER NOT NULL,
                provider TEXT NOT NULL DEFAULT 'codex',
                status TEXT NOT NULL,
                requested_at TEXT NOT NULL DEFAULT '2026-10-02T20:00:00Z',
                completed_at TEXT,
                payload_json TEXT NOT NULL
             );
             CREATE TABLE orchestration_v2_projection_messages (
                message_id TEXT PRIMARY KEY,
                thread_id TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'user',
                created_at TEXT NOT NULL DEFAULT '2026-10-02T20:00:00Z',
                payload_json TEXT NOT NULL
             );",
        )
        .unwrap();
        Self(db)
    }

    /// Run `sql` on the state, for a change no builder makes
    pub(crate) fn execute(&self, sql: &str, params: impl rusqlite::Params) {
        self.0.execute(sql, params).unwrap();
    }

    pub(crate) fn thread(self, thread_id: &str, title: &str, archived: bool) -> Self {
        let archived_at = archived.then_some("2026-10-02T20:02:28.417Z");
        self.0
            .execute(
                "INSERT INTO orchestration_v2_projection_threads (thread_id, title, archived_at)
                 VALUES (?1, ?2, ?3)",
                rusqlite::params![thread_id, title, archived_at],
            )
            .unwrap();
        self
    }

    /// The project that threads join by default
    pub(crate) fn project(self, title: &str, workspace_root: &str) -> Self {
        self.0
            .execute(
                "INSERT INTO projection_projects (project_id, title, workspace_root)
                 VALUES ('project', ?1, ?2)",
                rusqlite::params![title, workspace_root],
            )
            .unwrap();
        self
    }

    /// A project with its own id and, optionally, its own default model
    pub(crate) fn launch_project(
        self,
        project_id: &str,
        title: &str,
        workspace_root: &str,
        default_model: Option<&serde_json::Value>,
    ) -> Self {
        self.0
            .execute(
                "INSERT INTO projection_projects
                 (project_id, title, workspace_root, default_model_selection_json)
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![
                    project_id,
                    title,
                    workspace_root,
                    default_model.map(ToString::to_string)
                ],
            )
            .unwrap();
        self
    }

    /// Replace the T3 payload of `thread_id`
    pub(crate) fn payload(self, thread_id: &str, payload: &serde_json::Value) -> Self {
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_threads SET payload_json = ?2
                 WHERE thread_id = ?1",
                rusqlite::params![thread_id, payload.to_string()],
            )
            .unwrap();
        self
    }

    /// Run `ordinal` of `thread_id` in `status`, started by the user message `text`
    pub(crate) fn run(self, thread_id: &str, ordinal: i64, status: &str, text: &str) -> Self {
        let message_id = format!("message-{thread_id}-{ordinal}");
        self.run_with_message(thread_id, ordinal, status, text, &message_id)
    }

    /// Like [`Self::run`], with the user message's id
    pub(crate) fn run_with_message(
        self,
        thread_id: &str,
        ordinal: i64,
        status: &str,
        text: &str,
        message_id: &str,
    ) -> Self {
        self.0
            .execute(
                "INSERT INTO orchestration_v2_projection_messages (message_id, thread_id, payload_json)
                 VALUES (?1, ?2, ?3)",
                rusqlite::params![message_id, thread_id, json!({ "text": text }).to_string()],
            )
            .unwrap();
        self.0
            .execute(
                "INSERT INTO orchestration_v2_projection_runs
                 (run_id, thread_id, ordinal, status, payload_json)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![
                    format!("run-{thread_id}-{ordinal}"),
                    thread_id,
                    ordinal,
                    status,
                    json!({ "userMessageId": message_id }).to_string()
                ],
            )
            .unwrap();
        self
    }

    /// A provider thread of the default instance of `driver`, whose native id
    /// is the Claude session or Codex thread
    pub(crate) fn native(self, driver: &str, native_id: &str, thread_id: &str) -> Self {
        self.instance(driver, driver, native_id, thread_id)
    }

    /// A provider thread of a configured provider `instance` of `driver`,
    /// which becomes the active one of its thread, of the instance the thread
    /// selects, as T3 makes the thread a run starts in
    pub(crate) fn instance(
        self,
        instance: &str,
        driver: &str,
        native_id: &str,
        thread_id: &str,
    ) -> Self {
        let id = format!("provider-thread:{native_id}");
        let payload = json!({ "nativeThreadRef": { "driver": driver, "nativeId": native_id } });
        self.0
            .execute(
                "INSERT INTO orchestration_v2_projection_provider_threads
                 (provider_thread_id, thread_id, provider, driver, provider_instance_id,
                  updated_at, payload_json)
                 VALUES (?1, ?2, ?3, ?4, ?3, '2026-10-02T20:00:00Z', ?5)",
                rusqlite::params![id, thread_id, instance, driver, payload.to_string()],
            )
            .unwrap();
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_threads
                 SET active_provider_thread_id = ?1, provider_instance_id = ?2
                 WHERE thread_id = ?3",
                rusqlite::params![id, instance, thread_id],
            )
            .unwrap();
        self
    }

    /// Set `contextUsage` and `updated_at` on the provider thread row for `native_id`
    pub(crate) fn context_usage(
        self,
        native_id: &str,
        used_tokens: u64,
        max_tokens: Option<u64>,
        updated_at: &str,
    ) -> Self {
        let id = format!("provider-thread:{native_id}");
        let usage = json!({ "usedTokens": used_tokens, "maxTokens": max_tokens });
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_provider_threads
                 SET updated_at = ?2,
                     payload_json = json_set(payload_json, '$.contextUsage', json(?3))
                 WHERE provider_thread_id = ?1",
                rusqlite::params![id, updated_at, usage.to_string()],
            )
            .unwrap();
        self
    }

    /// Select provider `instance` for the next turn of thread `thread_id`,
    /// which switches provider at that turn when its active provider thread
    /// is of another instance
    pub(crate) fn select(self, instance: &str, thread_id: &str) -> Self {
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_threads SET provider_instance_id = ?1
                 WHERE thread_id = ?2",
                rusqlite::params![instance, thread_id],
            )
            .unwrap();
        self
    }

    /// A delegated task `node_id` that `parent` gave `child`, in `status`,
    /// started at `started_at`, as T3 records it in a subagent node and row
    pub(crate) fn task(
        self,
        parent: &str,
        child: &str,
        node_id: &str,
        status: &str,
        started_at: &str,
    ) -> Self {
        add_task(&self.0, parent, child, node_id, status, started_at);
        self
    }

    /// The delivery `state` T3 records for the report of task `node_id`, and
    /// its `wake` setting
    pub(crate) fn delivery(self, node_id: &str, state: Option<&str>, wake: &str) -> Self {
        let delivery = state.map(|state| json!({ "state": state }));
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_subagents
                 SET payload_json = json_set(payload_json, '$.completionDelivery', json(?2),
                                             '$.completionWake', ?3)
                 WHERE subagent_id = ?1",
                rusqlite::params![node_id, serde_json::to_string(&delivery).unwrap(), wake],
            )
            .unwrap();
        self
    }

    /// The parent run `run_id` that owns task `node_id`
    pub(crate) fn task_run(self, node_id: &str, run_id: &str) -> Self {
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_subagents SET run_id = ?2 WHERE subagent_id = ?1",
                rusqlite::params![node_id, run_id],
            )
            .unwrap();
        self
    }

    /// The `disposition` of the delegated task cohort of run `run_id`
    pub(crate) fn cohort(self, run_id: &str, disposition: &str) -> Self {
        let cohort = json!({ "disposition": disposition, "nextGeneration": 1, "delivery": null });
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_runs
                 SET payload_json = json_set(payload_json, '$.delegatedCompletion', json(?2))
                 WHERE run_id = ?1",
                rusqlite::params![run_id, cohort.to_string()],
            )
            .unwrap();
        self
    }

    /// The node status of task `node_id`
    pub(crate) fn task_status(self, node_id: &str, status: &str) -> Self {
        self.0
            .execute(
                "UPDATE orchestration_v2_projection_nodes SET status = ?2 WHERE node_id = ?1",
                rusqlite::params![node_id, status],
            )
            .unwrap();
        self
    }

    /// The copied session table that maps a thread imported from the previous
    /// orchestrator
    pub(crate) fn legacy(
        self,
        provider: &str,
        cursor: &str,
        session: &str,
        thread_id: &str,
    ) -> Self {
        self.0
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS provider_session_runtime (
                    thread_id TEXT PRIMARY KEY,
                    provider_name TEXT,
                    last_seen_at TEXT,
                    resume_cursor_json TEXT
                 );",
            )
            .unwrap();
        self.0
            .execute(
                "INSERT INTO provider_session_runtime
                 (thread_id, provider_name, last_seen_at, resume_cursor_json)
                 VALUES (?1, ?2, '2026-09-26T17:00:00Z', ?3)",
                rusqlite::params![
                    thread_id,
                    provider,
                    json!({ (cursor): session }).to_string()
                ],
            )
            .unwrap();
        self
    }
}

/// Record a delegated task in the node and subagent tables, creating them as
/// T3's migration does when a state predates them
pub(crate) fn add_task(
    db: &Connection,
    parent: &str,
    child: &str,
    node_id: &str,
    status: &str,
    started_at: &str,
) {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS orchestration_v2_projection_nodes (
            node_id TEXT PRIMARY KEY,
            thread_id TEXT NOT NULL,
            run_id TEXT,
            root_node_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            status TEXT NOT NULL,
            provider_thread_id TEXT,
            started_at TEXT,
            completed_at TEXT,
            payload_json TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS orchestration_v2_projection_subagents (
            subagent_id TEXT PRIMARY KEY,
            thread_id TEXT NOT NULL,
            run_id TEXT,
            parent_node_id TEXT NOT NULL,
            provider TEXT NOT NULL,
            child_thread_id TEXT,
            origin TEXT NOT NULL,
            status TEXT NOT NULL,
            started_at TEXT,
            updated_at TEXT NOT NULL,
            payload_json TEXT NOT NULL
         );",
    )
    .unwrap();
    // as T3 does, each write to a task moves its parent; a state without
    // thread times, as some fixtures build, has nothing to move
    let timed = db
        .query_row(
            "SELECT 1 FROM pragma_table_info('orchestration_v2_projection_threads')
             WHERE name = 'updated_at'",
            [],
            |_| Ok(()),
        )
        .optional()
        .unwrap()
        .is_some();
    if timed {
        db.execute_batch(
            "CREATE TRIGGER IF NOT EXISTS task_added AFTER INSERT
             ON orchestration_v2_projection_subagents BEGIN
                UPDATE orchestration_v2_projection_threads
                SET updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                WHERE thread_id = NEW.thread_id;
             END;
             CREATE TRIGGER IF NOT EXISTS task_changed AFTER UPDATE
             ON orchestration_v2_projection_subagents BEGIN
                UPDATE orchestration_v2_projection_threads
                SET updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                WHERE thread_id = NEW.thread_id;
             END;",
        )
        .unwrap();
    }
    let completed_at = (status != "running").then_some(started_at);
    // the node payload names the parent only; the child is on the subagent row
    let node = json!({
        "id": node_id, "threadId": parent, "kind": "subagent", "status": status,
        "providerThreadId": null, "startedAt": started_at, "completedAt": completed_at
    });
    db.execute(
        "INSERT INTO orchestration_v2_projection_nodes
         (node_id, thread_id, root_node_id, kind, status, started_at, completed_at, payload_json)
         VALUES (?1, ?2, 'root', 'subagent', ?3, ?4, ?5, ?6)",
        rusqlite::params![
            node_id,
            parent,
            status,
            started_at,
            completed_at,
            node.to_string()
        ],
    )
    .unwrap();
    let row = json!({ "id": node_id, "threadId": parent, "childThreadId": child });
    db.execute(
        "INSERT INTO orchestration_v2_projection_subagents
         (subagent_id, thread_id, parent_node_id, provider, child_thread_id, origin, status,
          started_at, updated_at, payload_json)
         VALUES (?1, ?2, 'root', 'claudeAgent', ?3, 'app_owned', ?4, ?5, ?5, ?6)",
        rusqlite::params![node_id, parent, child, status, started_at, row.to_string()],
    )
    .unwrap();
}

pub(crate) const SESSION_ID: &str = "d74100ef-c9c2-4d79-85f2-62712b391e88";
pub(crate) const T3_THREAD_ID: &str = "31c5fd73-3cc4-4ecb-a1cd-8f01c39fcb85";
pub(crate) const TOKEN: &str = "fake-secret-token";

pub(crate) fn ticket() -> FakeResponse {
    FakeResponse::http(
        200,
        &json!({ "ticket": "fake-ticket", "expiresAt": "later" }),
    )
}

pub(crate) fn dispatched() -> FakeResponse {
    FakeResponse::WebSocket(vec![rpc_exit(
        json!({ "_tag": "Success", "value": { "sequence": 47 } }),
    )])
}

/// User data, a runtime file and a fake `t3` CLI in a temporary home
pub(crate) struct Fixture {
    pub(crate) dir: TempDir,
    pub(crate) env: T3Env,
    revoke_log: PathBuf,
}

impl Fixture {
    /// User data whose state database maps the Claude session to a T3 thread
    pub(crate) fn mapped(server: Option<&FakeT3Server>, pid: i32) -> Self {
        let fixture = Self::empty(server, pid);
        fixture
            .v2_state()
            .thread(T3_THREAD_ID, "Fake thread", false)
            .native("claudeAgent", SESSION_ID, T3_THREAD_ID);
        fixture
    }

    /// User data with a runtime file and a fake `t3` CLI, but no state database
    pub(crate) fn empty(server: Option<&FakeT3Server>, pid: i32) -> Self {
        let dir = TempDir::new().unwrap();
        let userdata = dir.path().join(".t3/userdata");
        fs::create_dir_all(&userdata).unwrap();
        let origin = server.map_or("http://127.0.0.1:1", |server| server.origin.as_str());
        write_runtime(&userdata, origin, pid);

        let bin = dir.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        let revoke_log = dir.path().join("revocations.log");
        let script_path = bin.join("t3");
        let script = format!(
            "#!/bin/sh\ncase \"$1 $2 $3\" in\n  'auth session issue') printf '%s\\n' '{{\"sessionId\":\"fake-session\",\"token\":\"{TOKEN}\",\"method\":\"bearer-access-token\",\"scopes\":[]}}' ;;\n  'auth session revoke') printf '%s\\n' \"$4\" >> {} ;;\n  *) if [ \"$1\" = '--version' ]; then printf '%s\\n' 't3 1.2.3'; else exit 3; fi ;;\nesac\n",
            shell_quote(&revoke_log.to_string_lossy())
        );
        fs::write(&script_path, script).unwrap();
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();

        Self {
            env: T3Env::new(dir.path().to_path_buf(), bin.into_os_string()),
            dir,
            revoke_log,
        }
    }

    pub(crate) fn userdata(&self) -> PathBuf {
        self.dir.path().join(".t3/userdata")
    }

    pub(crate) fn v2_state(&self) -> V2State {
        V2State::create(&self.userdata().join("statev2.sqlite"))
    }

    pub(crate) fn revocations(&self) -> Vec<String> {
        fs::read_to_string(&self.revoke_log)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub(crate) fn live_pid() -> i32 {
    i32::try_from(std::process::id()).unwrap()
}
