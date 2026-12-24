//! A fake T3 server and the T3 user data that points a daemon at it
//!
//! It answers the environment descriptor, websocket tickets, `server.getConfig`,
//! `orchestration.launchThread`, and `orchestration.dispatchCommand`, and
//! records each RPC. With a state database it also does what T3 would to it:
//! a launch adds the thread, and `thread.settle` settles it, so the daemon's
//! own reads see the change

// each test binary that includes this uses only part of it
#![allow(dead_code)]

use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_websockets::{Message, ServerBuilder};

/// What the fake does with requests, which a test can change while it runs
#[derive(Default)]
pub struct Behavior {
    /// Close each launch socket without a reply, as if the reply were lost
    pub drop_launch_replies: AtomicBool,
    /// Close each `message.dispatch` socket without a reply
    pub drop_message_replies: AtomicBool,
    /// Refuse `thread.settle` with T3's typed dispatch error
    pub refuse_settle: AtomicBool,
}

/// One running fake T3 server
pub struct FakeT3 {
    /// `http://127.0.0.1:<port>`
    pub origin: String,
    pub behavior: Arc<Behavior>,
    requests: Arc<Mutex<Vec<Value>>>,
    stop: Option<oneshot::Sender<()>>,
    worker: Option<JoinHandle<()>>,
}

impl FakeT3 {
    /// Serve, applying launches and settles to the state database at
    /// `state` when given
    pub fn start(state: Option<PathBuf>) -> Self {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let origin = format!("http://{}", std_listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let behavior = Arc::new(Behavior::default());
        let server = Arc::new(Server {
            requests: Arc::clone(&requests),
            behavior: Arc::clone(&behavior),
            state,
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
                                server.serve(stream).await;
                            });
                        }
                    }
                }
            });
        });
        Self {
            origin,
            behavior,
            requests,
            stop: Some(stop_tx),
            worker: Some(worker),
        }
    }

    /// Every launch request, in order
    pub fn launches(&self) -> Vec<Value> {
        self.rpcs("orchestration.launchThread")
    }

    /// Every dispatched command payload of `kind`, such as `thread.settle`
    pub fn dispatched(&self, kind: &str) -> Vec<Value> {
        self.rpcs("orchestration.dispatchCommand")
            .into_iter()
            .map(|request| request["payload"].clone())
            .filter(|payload| payload["type"] == kind)
            .collect()
    }

    fn rpcs(&self, tag: &str) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["tag"] == tag)
            .cloned()
            .collect()
    }
}

impl Drop for FakeT3 {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

struct Server {
    requests: Arc<Mutex<Vec<Value>>>,
    behavior: Arc<Behavior>,
    state: Option<PathBuf>,
}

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

async fn read_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).await?;
        head.push(byte[0]);
    }
    Ok(head)
}

impl Server {
    async fn serve(&self, mut stream: TcpStream) {
        let Ok(Ok(head_bytes)) =
            tokio::time::timeout(Duration::from_secs(5), read_head(&mut stream)).await
        else {
            return;
        };
        let head = String::from_utf8_lossy(&head_bytes).into_owned();
        if head.starts_with("GET /ws?") {
            let replay = Replay {
                head: head_bytes,
                offset: 0,
                stream,
            };
            self.serve_rpc(replay).await;
            return;
        }

        let body = if head.starts_with("GET /.well-known/t3/environment") {
            json!({ "orchestrationProtocolVersion": 2 })
        } else if head.starts_with("POST /api/auth/websocket-ticket") {
            json!({ "ticket": "fake-ticket" })
        } else {
            json!({ "error": "unexpected request" })
        };
        respond(stream, &head, &body).await;
    }

    async fn serve_rpc(&self, stream: Replay) {
        let Ok((_, mut socket)) = ServerBuilder::new().accept(stream).await else {
            return;
        };
        while let Some(Ok(message)) = socket.next().await {
            if message.is_close() {
                break;
            }
            let Some(text) = message.as_text() else {
                continue;
            };
            let request: Value = serde_json::from_str(text).unwrap();
            if request.get("_tag").and_then(Value::as_str) != Some("Request") {
                continue;
            }
            let req_id = request["id"].clone();
            self.requests.lock().unwrap().push(request.clone());
            let payload = &request["payload"];
            let reply = match request["tag"].as_str() {
                Some("server.getConfig") => Some(success(
                    &req_id,
                    json!({ "providers": [
                        { "instanceId": "codex", "driver": "codex", "enabled": true },
                        { "instanceId": "claudeAgent", "driver": "claudeAgent", "enabled": false },
                        { "instanceId": "claudeGmail", "driver": "claudeAgent", "enabled": true }
                    ]}),
                )),
                Some("orchestration.launchThread") => {
                    if self.behavior.drop_launch_replies.load(Ordering::Relaxed) {
                        None
                    } else {
                        self.launched(payload);
                        Some(success(
                            &req_id,
                            json!({
                                "threadId": payload["threadId"], "projection": {}, "resumed": false
                            }),
                        ))
                    }
                }
                Some("orchestration.dispatchCommand") => self.dispatch(&req_id, payload),
                _ => Some(json!({ "_tag": "Exit", "requestId": req_id, "exit": {
                    "_tag": "Failure", "cause": [{ "_tag": "Die" }]
                }})),
            };
            if let Some(reply) = reply {
                if socket.send(Message::text(reply.to_string())).await.is_err() {
                    break;
                }
            } else {
                let _ = socket.close().await;
                break;
            }
        }
    }

    fn dispatch(&self, req_id: &Value, payload: &Value) -> Option<Value> {
        match payload["type"].as_str() {
            Some("message.dispatch")
                if self.behavior.drop_message_replies.load(Ordering::Relaxed) =>
            {
                None
            }
            Some("thread.settle") if self.behavior.refuse_settle.load(Ordering::Relaxed) => {
                Some(json!({ "_tag": "Exit", "requestId": req_id, "exit": {
                    "_tag": "Failure",
                    "cause": [{ "_tag": "Fail", "error": {
                        "_tag": "OrchestrationV2DispatchCommandError"
                    }}]
                }}))
            }
            Some("thread.settle") => {
                self.with_state(|db| {
                    db.execute(
                        "UPDATE orchestration_v2_projection_threads
                         SET payload_json = json_set(payload_json, '$.settledOverride', 'settled')
                         WHERE thread_id = ?1",
                        [payload["threadId"].as_str().unwrap_or_default()],
                    )
                });
                Some(success(req_id, json!({})))
            }
            // T3 ends the run, as its stop buttons do
            Some("run.interrupt" | "thread.stop") => {
                self.with_state(|db| {
                    db.execute(
                        "UPDATE orchestration_v2_projection_runs SET status = 'interrupted'
                         WHERE thread_id = ?1 AND status IN ('preparing', 'starting', 'running', 'waiting')",
                        [payload["threadId"].as_str().unwrap_or_default()],
                    )
                });
                Some(success(req_id, json!({})))
            }
            Some("runtime-request.respond") => {
                self.with_state(|db| {
                    db.execute(
                        "UPDATE orchestration_v2_projection_runtime_requests SET status = 'resolved'
                         WHERE runtime_request_id = ?1",
                        [payload["requestId"].as_str().unwrap_or_default()],
                    )
                });
                Some(success(req_id, json!({})))
            }
            _ => Some(success(req_id, json!({}))),
        }
    }

    /// Add the launched thread to the state, as T3 does before it replies
    fn launched(&self, payload: &Value) {
        let thread = payload["threadId"].as_str().unwrap_or_default();
        let title = payload["title"].as_str().unwrap_or("launched");
        self.with_state(|db| {
            db.execute(
                "INSERT OR IGNORE INTO orchestration_v2_projection_threads (thread_id, title)
                 VALUES (?1, ?2)",
                [thread, title],
            )
        });
    }

    fn with_state(&self, change: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<usize>) {
        let Some(path) = &self.state else {
            return;
        };
        let db = rusqlite::Connection::open(path).unwrap();
        change(&db).unwrap();
    }
}

fn success(req_id: &Value, value: Value) -> Value {
    json!({
        "_tag": "Exit",
        "requestId": req_id,
        "exit": { "_tag": "Success", "value": value }
    })
}

async fn respond(mut stream: TcpStream, head: &str, body: &Value) {
    // drain any request body so closing the socket does not reset it
    let length = head
        .split("\r\n")
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    if length > 0 {
        let mut req_body = vec![0_u8; length];
        let _ = stream.read_exact(&mut req_body).await;
    }
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
}

/// The tables of T3's state database that homebased reads, laid out as T3's
/// projections lay them out
pub const STATE_TABLES: &str = "
    CREATE TABLE IF NOT EXISTS orchestration_v2_projection_threads (
        thread_id TEXT PRIMARY KEY,
        project_id TEXT NOT NULL DEFAULT 'project',
        title TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT '2026-10-02T19:00:00Z',
        default_provider TEXT NOT NULL DEFAULT 'codex',
        active_provider_thread_id TEXT,
        provider_instance_id TEXT,
        archived_at TEXT,
        deleted_at TEXT,
        payload_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE TABLE IF NOT EXISTS projection_projects (
        project_id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        workspace_root TEXT NOT NULL,
        deleted_at TEXT,
        default_model_selection_json TEXT
    );
    CREATE TABLE IF NOT EXISTS orchestration_v2_projection_provider_threads (
        provider_thread_id TEXT PRIMARY KEY,
        thread_id TEXT,
        provider TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        driver TEXT,
        provider_instance_id TEXT
    );
    CREATE TABLE IF NOT EXISTS orchestration_v2_projection_runs (
        run_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        ordinal INTEGER NOT NULL,
        provider TEXT NOT NULL DEFAULT 'codex',
        status TEXT NOT NULL,
        requested_at TEXT NOT NULL DEFAULT '2026-10-02T20:00:00Z',
        completed_at TEXT,
        payload_json TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS orchestration_v2_projection_runtime_requests (
        runtime_request_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        node_id TEXT,
        kind TEXT NOT NULL,
        status TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT '2026-10-02T20:00:00Z',
        payload_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE TABLE IF NOT EXISTS orchestration_v2_projection_turn_items (
        item_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        run_id TEXT,
        type TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'completed',
        payload_json TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS orchestration_v2_projection_messages (
        message_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'user',
        created_at TEXT NOT NULL DEFAULT '2026-10-02T20:00:00Z',
        updated_at TEXT NOT NULL DEFAULT '2026-10-02T20:00:00Z',
        payload_json TEXT NOT NULL
    );";

/// T3's state database at `path`, with [`STATE_TABLES`] made where missing
pub fn open_state(path: &Path) -> rusqlite::Connection {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch(STATE_TABLES).unwrap();
    db
}

/// Make the Codex thread `session` the one T3 runs `thread` in next
pub fn set_session(db: &rusqlite::Connection, thread: &str, session: &str) {
    let id = format!("provider-thread:{session}");
    let payload = json!({ "nativeThreadRef": { "driver": "codex", "nativeId": session } });
    db.execute(
        "INSERT INTO orchestration_v2_projection_provider_threads
         (provider_thread_id, thread_id, provider, driver, provider_instance_id, updated_at, payload_json)
         VALUES (?1, ?2, 'codex', 'codex', 'codex', '2026-10-02T20:00:00Z', ?3)",
        rusqlite::params![id, thread, payload.to_string()],
    )
    .unwrap();
    db.execute(
        "UPDATE orchestration_v2_projection_threads
         SET active_provider_thread_id = ?1, provider_instance_id = 'codex' WHERE thread_id = ?2",
        rusqlite::params![id, thread],
    )
    .unwrap();
}

/// Attach Antigravity conversation `session` to `thread`, with context usage
pub fn set_antigravity_session(
    db: &rusqlite::Connection,
    thread: &str,
    session: &str,
    used_tokens: u64,
    max_tokens: u64,
) {
    let id = format!("provider-thread:{session}");
    let payload = json!({
        "nativeThreadRef": { "driver": "antigravity", "nativeId": session },
        "contextUsage": { "usedTokens": used_tokens, "maxTokens": max_tokens }
    });
    db.execute(
        "INSERT INTO orchestration_v2_projection_provider_threads
         (provider_thread_id, thread_id, provider, driver, provider_instance_id, updated_at, payload_json)
         VALUES (?1, ?2, 'antigravity', 'antigravity', 'antigravity', '2026-10-02T20:00:00Z', ?3)",
        rusqlite::params![id, thread, payload.to_string()],
    )
    .unwrap();
    db.execute(
        "UPDATE orchestration_v2_projection_threads
         SET active_provider_thread_id = ?1, provider_instance_id = 'antigravity' WHERE thread_id = ?2",
        rusqlite::params![id, thread],
    )
    .unwrap();
}

/// Attach Cursor agent session `session` (stored as `agent-<session>`) to `thread`
pub fn set_cursor_session(
    db: &rusqlite::Connection,
    thread: &str,
    session: &str,
    used_tokens: u64,
    max_tokens: u64,
) {
    let native_id = format!("agent-{session}");
    let id = format!("provider-thread:{native_id}");
    let payload = json!({
        "nativeThreadRef": { "driver": "cursor", "nativeId": native_id },
        "contextUsage": { "usedTokens": used_tokens, "maxTokens": max_tokens }
    });
    db.execute(
        "INSERT INTO orchestration_v2_projection_provider_threads
         (provider_thread_id, thread_id, provider, driver, provider_instance_id, updated_at, payload_json)
         VALUES (?1, ?2, 'cursor', 'cursor', 'cursor', '2026-10-02T20:00:00Z', ?3)",
        rusqlite::params![id, thread, payload.to_string()],
    )
    .unwrap();
    db.execute(
        "UPDATE orchestration_v2_projection_threads
         SET active_provider_thread_id = ?1, provider_instance_id = 'cursor' WHERE thread_id = ?2",
        rusqlite::params![id, thread],
    )
    .unwrap();
}

/// Add the run `run` of `thread` after its others, or move it to `status`
pub fn set_run(db: &rusqlite::Connection, thread: &str, run: &str, status: &str) {
    db.execute(
        "INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, status, payload_json)
         VALUES (?1, ?2,
                 (SELECT COALESCE(MAX(ordinal), 0) + 1 FROM orchestration_v2_projection_runs
                  WHERE thread_id = ?2),
                 ?3, '{}')
         ON CONFLICT (run_id) DO UPDATE SET status = excluded.status",
        [run, thread, status],
    )
    .unwrap();
}

/// Make `thread` wait on the question `request`, with T3's card for it
pub fn ask(db: &rusqlite::Connection, thread: &str, request: &str, questions: &Value) {
    db.execute(
        "INSERT INTO orchestration_v2_projection_runtime_requests
         (runtime_request_id, thread_id, kind, status) VALUES (?1, ?2, 'user_input', 'pending')",
        [request, thread],
    )
    .unwrap();
    let card = json!({ "requestId": request, "questions": questions });
    db.execute(
        "INSERT INTO orchestration_v2_projection_turn_items (item_id, thread_id, type, payload_json)
         VALUES (?1, ?2, 'user_input_request', ?3)",
        rusqlite::params![format!("item-{request}"), thread, card.to_string()],
    )
    .unwrap();
}

/// T3 user data for `home`: a running server at `origin`, one project at
/// `~/code/app`, a default model, and a `t3` CLI that issues fake tokens.
/// Returns the state database's path
pub fn install_t3(home: &Path, origin: &str) -> PathBuf {
    let userdata = home.join(".t3/userdata");
    fs::create_dir_all(&userdata).unwrap();
    let runtime = json!({
        "version": 1,
        "pid": std::process::id(),
        "origin": origin,
        "startedAt": "2026-10-20T12:00:00.000Z",
        "serviceManaged": true
    });
    fs::write(userdata.join("server-runtime.json"), runtime.to_string()).unwrap();
    fs::write(userdata.join("environment-id"), "executor-env\n").unwrap();
    fs::write(
        userdata.join("settings.json"),
        json!({ "defaultModelSelection": { "instanceId": "codex", "model": "gpt-6.1-sol" } })
            .to_string(),
    )
    .unwrap();

    let root = home.join("code/app");
    fs::create_dir_all(&root).unwrap();
    let state = userdata.join("statev2.sqlite");
    let db = rusqlite::Connection::open(&state).unwrap();
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS projection_projects (
            project_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            workspace_root TEXT NOT NULL,
            deleted_at TEXT,
            default_model_selection_json TEXT
         );",
    )
    .unwrap();
    db.execute(
        "INSERT OR IGNORE INTO projection_projects (project_id, title, workspace_root)
         VALUES ('project-app', 'app', ?1)",
        [root.to_string_lossy()],
    )
    .unwrap();

    // the desktop app's CLI launcher, which homebased uses when the server
    // process is not a `t3` binary
    let bin = home.join(".t3/bin");
    fs::create_dir_all(&bin).unwrap();
    let cli = bin.join("t3");
    fs::write(
        &cli,
        "#!/bin/sh\ncase \"$1 $2 $3\" in\n  'auth session issue') printf '%s\\n' '{\"sessionId\":\"fake-session\",\"token\":\"fake-token\",\"method\":\"bearer-access-token\",\"scopes\":[]}' ;;\n  'auth session revoke') exit 0 ;;\n  *) exit 3 ;;\nesac\n",
    )
    .unwrap();
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o755)).unwrap();
    state
}
