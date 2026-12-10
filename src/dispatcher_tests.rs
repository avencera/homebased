//! Origin inbox dispatcher tests with a fake saved Codex executable

use std::io::Read;
use std::num::NonZeroU64;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ractor::Actor;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

use crate::daemon::actors::WaiterRegistry;
use crate::daemon::actors::callback::{
    CallbackActor, CallbackArgs, CallbackMsg, ThreadDoor, WakeFailure, dispatch_inbox,
};
use crate::daemon::actors::{StoreActor, StoreMsg, call};
use crate::daemon::idle_compaction::{Attempts, scan};
use crate::daemon::thread_api::local::{LocalIndex, LocalSources};
use crate::domain::{ProcessStatus, TaskEnv, TaskId, ThreadId};
use crate::events::{DeliveryState, EventPayload, TaskEvent};
use crate::home::Home;
use crate::machine::MachineId;
use crate::store::Store;
use crate::submission::{CallbackContext, OriginRoute, RequestId, SubmissionState};
use crate::t3::T3Env;
use crate::t3::test_support::{
    FakeResponse, FakeT3Server, V2State, dispatched, rpc_exit, ticket, write_runtime,
};
use crate::task_wait::WaitKey;

const T3_THREAD_ID: &str = "31c5fd73-3cc4-4ecb-a1cd-8f01c39fcb85";

/// T3 user data with a runtime file and a fake `t3` CLI, but no state database
fn configure_t3(route: &mut OriginRoute, origin: &str, pid: i32) -> PathBuf {
    let callback_home = PathBuf::from(&route.callback.env.home);
    let userdata = callback_home.join(".t3/userdata");
    std::fs::create_dir_all(&userdata).unwrap();
    write_runtime(&userdata, origin, pid);

    let bin = callback_home.join("t3-bin");
    std::fs::create_dir_all(&bin).unwrap();
    let t3 = bin.join("t3");
    std::fs::write(
        &t3,
        "#!/bin/sh\nif [ \"$1 $2 $3\" = 'auth session issue' ]; then printf '%s\\n' '{\"sessionId\":\"fake-session\",\"token\":\"fake-token\",\"method\":\"bearer-access-token\",\"scopes\":[]}'; exit 0; fi\nexit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&t3, std::fs::Permissions::from_mode(0o700)).unwrap();
    route.callback.env.path = bin.to_string_lossy().into_owned();
    userdata
}

fn configure_t3_codex(route: &mut OriginRoute, origin: &str, pid: i32) -> PathBuf {
    let userdata = configure_t3(route, origin, pid);
    V2State::create(&userdata.join("statev2.sqlite"))
        .thread(T3_THREAD_ID, "V2 thread", false)
        .native("codex", &route.thread.to_string(), T3_THREAD_ID);
    PathBuf::from(&route.callback.env.home).join("commands")
}

/// Register a live Claude session for `route.thread` and return its socket
fn live_claude_session(route: &OriginRoute) -> UnixListener {
    let callback_home = PathBuf::from(&route.callback.env.home);
    let socket = callback_home.join("inbox.sock");
    register_live_claude_session(&callback_home, &route.thread.to_string(), &socket);
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

/// Messages a live session socket received, without blocking
fn socket_messages(listener: &UnixListener) -> Vec<String> {
    let mut messages = Vec::new();
    while let Ok((mut stream, _)) = listener.accept() {
        stream.set_nonblocking(false).unwrap();
        let mut body = String::new();
        stream.read_to_string(&mut body).unwrap();
        messages.push(body);
    }
    messages
}

fn fixture(script: &str) -> (TempDir, Home, OriginRoute) {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
    home.ensure().unwrap();
    let callback_home = dir.path().join("saved-home");
    let callback_cwd = dir.path().join("saved-cwd");
    std::fs::create_dir(&callback_home).unwrap();
    std::fs::create_dir(&callback_cwd).unwrap();
    let codex = dir.path().join("fake-codex");
    std::fs::write(&codex, script).unwrap();
    std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o700)).unwrap();
    let spec: crate::spec::NormalizedSpec = serde_json::from_value(serde_json::json!({
        "api_version": 1,
        "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
        "name": "origin inbox",
        "cwd": "/tmp",
        "timeout": "4h",
        "workload": { "type": "task", "command": ["echo", "remote"] }
    }))
    .unwrap();
    let route = OriginRoute {
        request: RequestId::new(),
        task: TaskId::new(),
        origin_machine: MachineId::new(),
        execution_machine: MachineId::new(),
        thread: spec.thread,
        callback: CallbackContext {
            env: TaskEnv {
                path: "saved-path".into(),
                home: callback_home.to_string_lossy().into_owned(),
            },
            cwd: callback_cwd,
            codex: codex.into(),
        },
        spec,
        submission: SubmissionState::AcceptanceUnknown,
        last_execution_state: None,
        last_updated_at: chrono::Utc::now(),
        last_accepted_seq: 0,
        last_settled_seq: 0,
    };
    (dir, home, route)
}

fn event(route: &OriginRoute, seq: u64, callback: bool) -> TaskEvent {
    if callback {
        return callback_event(route, seq, "TASK_REPORTED");
    }
    TaskEvent {
        task: route.task,
        seq: NonZeroU64::new(seq).unwrap(),
        origin_machine: route.origin_machine,
        execution_machine: route.execution_machine,
        payload: EventPayload::State {
            status: ProcessStatus::Running,
        },
    }
}

/// Callback event `seq` of the route's task, named `kind`
fn callback_event(route: &OriginRoute, seq: u64, kind: &str) -> TaskEvent {
    let payload = EventPayload::Callback {
        event: Box::new(
            serde_json::from_value(serde_json::json!({
                "api_version": 1, "event": kind, "task": route.task,
                "name": "origin inbox", "workload": { "type": "task", "command": ["echo", "remote"] },
                "thread": route.thread, "cwd": "/tmp", "evidence": "/tmp/evidence",
                "reports": [], "process": null, "next_action": "read_report"
            }))
            .unwrap(),
        ),
        state: None,
    };
    TaskEvent {
        task: route.task,
        seq: NonZeroU64::new(seq).unwrap(),
        origin_machine: route.origin_machine,
        execution_machine: route.execution_machine,
        payload,
    }
}

async fn dispatch(home: &Home, id: TaskId) {
    dispatch_with(home, id, WaiterRegistry::spawn(None).await.unwrap()).await;
}

async fn dispatch_with(home: &Home, id: TaskId, waiters: WaiterRegistry) {
    let (store, handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: waiters.clone(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    dispatch_inbox(store.clone(), home.clone(), id, callback.clone(), waiters)
        .await
        .unwrap();
    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    handle.await.unwrap();
}

fn lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect()
}

#[tokio::test]
async fn ordered_callbacks_use_saved_origin_and_skip_state_only() {
    let (_dir, home, route) = fixture(
        "#!/bin/sh\nprintf '%s|%s|%s|%s\\n' \"$(pwd -P)\" \"$PATH\" \"$HOME\" \"$*\" >> \"$HOME/commands\"\n",
    );
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    for (seq, callback) in [(1, true), (2, false), (3, true)] {
        store
            .accept_inbound_event(&event(&route, seq, callback))
            .unwrap();
    }
    drop(store);
    dispatch(&home, route.task).await;
    dispatch(&home, route.task).await;
    let commands = lines(&PathBuf::from(&route.callback.env.home).join("commands"));
    assert_eq!(commands.len(), 2);
    assert!(commands[0].contains("\"seq\":1"));
    assert!(commands[1].contains("\"seq\":3"));
    for line in commands {
        assert!(
            line.starts_with(&format!(
                "{}|saved-path|{}|queue --thread {} --message HOMEBASED_EVENT ",
                route.callback.cwd.canonicalize().unwrap().display(),
                route.callback.env.home,
                route.thread
            )),
            "{line}"
        );
        assert!(line.contains(&route.task.to_string()));
    }
    let store = Store::open(&home.db_path()).unwrap();
    assert_eq!(
        store
            .origin_route_by_task(route.task)
            .unwrap()
            .unwrap()
            .last_settled_seq,
        3
    );
    assert_eq!(
        store.inbound_events(route.task).unwrap()[1].delivery,
        DeliveryState::NotRequired
    );
}

#[tokio::test]
async fn t3_owned_antigravity_callback_uses_t3_without_codex_queue_or_cold_compaction() {
    let (_dir, home, mut route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    // Antigravity delivery never needs a Codex binary on disk
    route.callback.codex = crate::submission::CallbackExecutable::Unavailable {
        reason: "codex is not installed".into(),
    };
    let server = FakeT3Server::start(
        Some(2),
        vec![
            FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" })),
            FakeResponse::WebSocket(vec![rpc_exit(
                serde_json::json!({ "_tag": "Success", "value": { "sequence": 11 } }),
            )]),
        ],
    );
    let userdata = configure_t3(
        &mut route,
        &server.origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    let commands = PathBuf::from(&route.callback.env.home).join("commands");
    let stale_at = (chrono::Utc::now() - chrono::TimeDelta::hours(2)).to_rfc3339();
    V2State::create(&userdata.join("statev2.sqlite"))
        .thread(T3_THREAD_ID, "Antigravity thread", false)
        .native("antigravity", &route.thread.to_string(), T3_THREAD_ID)
        .context_usage(
            &route.thread.to_string(),
            300_000,
            Some(1_048_576),
            &stale_at,
        );

    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    dispatch(&home, route.task).await;

    assert!(!commands.exists());
    assert!(matches!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::Delivered { .. }
    ));
    let ws = server
        .requests()
        .into_iter()
        .filter(|request| request.method == "WS")
        .collect::<Vec<_>>();
    // exactly one dispatch: the event itself, with no automatic cold `/compact`
    assert_eq!(ws.len(), 1);
    let rpc: serde_json::Value = serde_json::from_str(&ws[0].body).unwrap();
    assert_eq!(rpc["payload"]["threadId"], T3_THREAD_ID);
    assert!(
        rpc["payload"]["text"]
            .as_str()
            .unwrap()
            .starts_with("HOMEBASED_EVENT ")
    );
}

#[tokio::test]
async fn unavailable_t3_antigravity_wake_defers_without_codex_fallback() {
    let (_dir, home, route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let userdata = PathBuf::from(&route.callback.env.home).join(".t3/userdata");
    std::fs::create_dir_all(&userdata).unwrap();
    V2State::create(&userdata.join("statev2.sqlite"))
        .thread(T3_THREAD_ID, "Antigravity thread", false)
        .native("antigravity", &route.thread.to_string(), T3_THREAD_ID);
    let commands = PathBuf::from(&route.callback.env.home).join("commands");

    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    dispatch(&home, route.task).await;

    assert!(!commands.exists());
    assert!(matches!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::AwaitingThread { .. }
    ));
}

#[tokio::test]
async fn deleted_t3_antigravity_callback_does_not_fall_back_to_codex_queue() {
    let (_dir, home, route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let userdata = PathBuf::from(&route.callback.env.home).join(".t3/userdata");
    std::fs::create_dir_all(&userdata).unwrap();
    let state_path = userdata.join("statev2.sqlite");
    let state = V2State::create(&state_path)
        .thread(T3_THREAD_ID, "Deleted Antigravity thread", false)
        .native("antigravity", &route.thread.to_string(), T3_THREAD_ID);
    drop(state);
    rusqlite::Connection::open(&state_path)
        .unwrap()
        .execute(
            "UPDATE orchestration_v2_projection_threads SET deleted_at = '2026-11-28T00:00:00Z'
             WHERE thread_id = ?1",
            [T3_THREAD_ID],
        )
        .unwrap();
    let commands = PathBuf::from(&route.callback.env.home).join("commands");

    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    dispatch(&home, route.task).await;

    assert!(!commands.exists());
    assert!(matches!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::AwaitingThread { .. }
    ));
}

#[tokio::test]
async fn t3_owned_cursor_callback_uses_t3_without_codex_queue_or_cold_compaction() {
    let (_dir, home, mut route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    // Cursor delivery never needs a Codex binary on disk
    route.callback.codex = crate::submission::CallbackExecutable::Unavailable {
        reason: "codex is not installed".into(),
    };
    let server = FakeT3Server::start(
        Some(2),
        vec![
            FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" })),
            FakeResponse::WebSocket(vec![rpc_exit(
                serde_json::json!({ "_tag": "Success", "value": { "sequence": 12 } }),
            )]),
        ],
    );
    let userdata = configure_t3(
        &mut route,
        &server.origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    let commands = PathBuf::from(&route.callback.env.home).join("commands");
    let stale_at = (chrono::Utc::now() - chrono::TimeDelta::hours(2)).to_rfc3339();
    let native_id = format!("agent-{}", route.thread);
    V2State::create(&userdata.join("statev2.sqlite"))
        .thread(T3_THREAD_ID, "Cursor thread", false)
        .native("cursor", &native_id, T3_THREAD_ID)
        .context_usage(&native_id, 226_856, Some(300_000), &stale_at);

    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    dispatch(&home, route.task).await;

    assert!(!commands.exists());
    assert!(matches!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::Delivered { .. }
    ));
    let ws = server
        .requests()
        .into_iter()
        .filter(|request| request.method == "WS")
        .collect::<Vec<_>>();
    // exactly one dispatch: the event itself, with no automatic cold `/compact`
    assert_eq!(ws.len(), 1);
    let rpc: serde_json::Value = serde_json::from_str(&ws[0].body).unwrap();
    assert_eq!(rpc["payload"]["threadId"], T3_THREAD_ID);
    assert!(
        rpc["payload"]["text"]
            .as_str()
            .unwrap()
            .starts_with("HOMEBASED_EVENT ")
    );
}

#[tokio::test]
async fn deleted_t3_cursor_callback_does_not_fall_back_to_codex_queue() {
    let (_dir, home, route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let userdata = PathBuf::from(&route.callback.env.home).join(".t3/userdata");
    std::fs::create_dir_all(&userdata).unwrap();
    let state_path = userdata.join("statev2.sqlite");
    let native_id = format!("agent-{}", route.thread);
    let state = V2State::create(&state_path)
        .thread(T3_THREAD_ID, "Deleted Cursor thread", false)
        .native("cursor", &native_id, T3_THREAD_ID);
    drop(state);
    rusqlite::Connection::open(&state_path)
        .unwrap()
        .execute(
            "UPDATE orchestration_v2_projection_threads SET deleted_at = '2026-12-10T00:00:00Z'
             WHERE thread_id = ?1",
            [T3_THREAD_ID],
        )
        .unwrap();
    let commands = PathBuf::from(&route.callback.env.home).join("commands");

    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    dispatch(&home, route.task).await;

    assert!(!commands.exists());
    assert!(matches!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::AwaitingThread { .. }
    ));
}

#[tokio::test]
async fn unreadable_t3_state_retries_instead_of_falling_back_to_codex_queue() {
    let (_dir, home, route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let userdata = PathBuf::from(&route.callback.env.home).join(".t3/userdata");
    std::fs::create_dir_all(&userdata).unwrap();
    std::fs::write(userdata.join("statev2.sqlite"), "not a sqlite database").unwrap();
    let commands = PathBuf::from(&route.callback.env.home).join("commands");

    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    dispatch(&home, route.task).await;

    assert!(!commands.exists());
    let delivery = &Store::open(&home.db_path())
        .unwrap()
        .inbound_events(route.task)
        .unwrap()[0]
        .delivery;
    assert!(
        matches!(delivery, DeliveryState::DeliveryFailed { attempts: 3, .. }),
        "expected 3 retries ending in DeliveryFailed, got {delivery:?}"
    );
}

#[tokio::test]
async fn unreadable_t3_state_still_delivers_standalone_codex_rollout() {
    let (_dir, home, route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let userdata = PathBuf::from(&route.callback.env.home).join(".t3/userdata");
    std::fs::create_dir_all(&userdata).unwrap();
    std::fs::write(userdata.join("statev2.sqlite"), "not a sqlite database").unwrap();
    write_rollout(&route, &route.thread.to_string(), 5, false);
    let commands = PathBuf::from(&route.callback.env.home).join("commands");

    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    dispatch(&home, route.task).await;

    assert_eq!(lines(&commands).len(), 1);
    assert!(matches!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::Delivered { .. }
    ));
}

#[tokio::test]
async fn t3_owned_codex_callback_uses_t3_without_codex_queue() {
    let (_dir, home, mut route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let server = FakeT3Server::start(
        Some(2),
        vec![
            FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" })),
            FakeResponse::WebSocket(vec![rpc_exit(
                serde_json::json!({ "_tag": "Success", "value": { "sequence": 10 } }),
            )]),
        ],
    );
    let commands = configure_t3_codex(
        &mut route,
        &server.origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    assert!(
        dispatch_inbox(
            store.clone(),
            home.clone(),
            route.task,
            callback.clone(),
            WaiterRegistry::spawn(None).await.unwrap()
        )
        .await
        .unwrap()
    );

    assert!(!commands.exists());
    assert_eq!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::Delivered {
            attempts: 1,
            last_error: None
        }
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path, "/api/auth/websocket-ticket");
    assert!(requests[1].body.contains("\"type\":\"message.dispatch\""));
    assert!(requests[1].body.contains(&route.task.to_string()));
    assert!(
        !call(&callback, |reply| CallbackMsg::InspectAlert {
            thread: route.thread,
            reply
        })
        .await
        .unwrap()
    );

    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

/// What one inbox run did with a callback for a T3 V2 Claude session
struct T3ClaudeDelivery {
    /// Messages the live session socket received
    socket: Vec<String>,
    /// State after the first inbox run
    first_delivery: DeliveryState,
    /// Whether the T3 send record existed after the first inbox run
    first_pending: bool,
    delivery: DeliveryState,
    /// Whether the inbox drained instead of waiting
    completed: bool,
    /// Whether a T3 send that may have been taken is still recorded
    pending: bool,
    /// Whether the thread still has a sleep hold afterwards
    still_sleeps: bool,
}

/// Deliver one callback to a live Claude session that a T3 V2 thread owns
/// Claude transcript whose last request carried `tokens` `minutes_ago`
/// Append the boundary Claude Code writes when a compaction finishes
fn finish_compaction(route: &OriginRoute) {
    let path = PathBuf::from(&route.callback.env.home)
        .join(".claude/projects/-work")
        .join(format!("{}.jsonl", route.thread));
    let boundary = serde_json::json!({
        "type": "system",
        "subtype": "compact_boundary",
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "compactMetadata": { "preTokens": 250_002, "postTokens": 12_000 }
    });
    let mut transcript = std::fs::read_to_string(&path).unwrap();
    transcript.push('\n');
    transcript.push_str(&boundary.to_string());
    std::fs::write(path, transcript).unwrap();
}

fn write_transcript(route: &OriginRoute, minutes_ago: i64, tokens: u64) {
    write_session_transcript(route, &route.thread.to_string(), minutes_ago, tokens);
}

/// Claude transcript of `session` under the route's saved home, whose last
/// request carried `tokens + 2` context tokens `minutes_ago`
fn write_session_transcript(route: &OriginRoute, session: &str, minutes_ago: i64, tokens: u64) {
    let project = PathBuf::from(&route.callback.env.home).join(".claude/projects/-work");
    std::fs::create_dir_all(&project).unwrap();
    let line = serde_json::json!({
        "type": "assistant",
        "timestamp": (chrono::Utc::now() - chrono::TimeDelta::minutes(minutes_ago)).to_rfc3339(),
        "message": { "usage": { "input_tokens": 2, "cache_read_input_tokens": tokens } }
    });
    std::fs::write(project.join(format!("{session}.jsonl")), line.to_string()).unwrap();
}

/// The machine's threads as the idle scan reads them now, under the route's
/// saved home, with `waiting` owed homebased events
fn idle_index(
    route: &OriginRoute,
    waiting: impl IntoIterator<Item = ThreadId>,
    sleeping: &[ThreadId],
) -> LocalIndex {
    let sources = LocalSources {
        env: T3Env::new(
            PathBuf::from(&route.callback.env.home),
            route.callback.env.path.clone().into(),
        ),
        machine: MachineId::new(),
        machine_name: "test".into(),
        workers: Vec::new(),
        waiting: waiting.into_iter().collect(),
        sleeping: sleeping.iter().copied().collect(),
        titles: None,
        links: Vec::new(),
    };
    LocalIndex::load(sources, chrono::Utc::now(), crate::t3::Freshness::Latest).unwrap()
}

/// Run the idle scan twice, as two daemon ticks, and return the T3 threads
/// the fake server was asked to compact
fn compacted_by_two_scans(
    route: &OriginRoute,
    server: &FakeT3Server,
    home: &Home,
    waiting: &[ThreadId],
    sleeping: &[ThreadId],
) -> std::collections::BTreeSet<String> {
    let log = home.compaction_log_path();
    let index = || idle_index(route, waiting.iter().copied(), sleeping);
    let attempts = scan(&index(), Attempts::new(), &log);
    scan(&index(), attempts, &log);
    let payloads = dispatched_payloads(server);
    assert!(
        payloads.iter().all(|payload| payload["text"] == "/compact"),
        "{payloads:?}"
    );
    let threads: Vec<String> = payloads
        .iter()
        .map(|payload| payload["threadId"].as_str().unwrap().to_owned())
        .collect();
    let distinct: std::collections::BTreeSet<String> = threads.iter().cloned().collect();
    // each idle period gets one attempt
    assert_eq!(distinct.len(), threads.len(), "{threads:?}");
    distinct
}

/// T3 thread payload that settles the thread in T3's sidebar
fn settled_payload() -> serde_json::Value {
    serde_json::json!({ "settledOverride": "settled" })
}

/// T3 thread payload of a delegate that `parent` started
fn delegate_payload(parent: &str) -> serde_json::Value {
    serde_json::json!({ "lineage": { "parentThreadId": parent, "relationshipToParent": "subagent" } })
}

/// Fake T3 responses for `count` compactions
fn compaction_responses(count: usize) -> Vec<FakeResponse> {
    (0..count).flat_map(|_| [ticket(), dispatched()]).collect()
}

#[test]
fn idle_compaction_compacts_a_root_waiting_only_on_a_delegated_task() {
    const ROOT: &str = "thread:root:open";
    const SETTLED_ROOT: &str = "thread:root:settled";
    const CHILD: &str = "thread:delegated-task:running";
    // room for an extra compaction, so a wrong one would show up
    let server = FakeT3Server::start(Some(2), compaction_responses(3));
    let (_dir, home, mut route) = fixture("#!/bin/sh\nexit 0\n");
    let userdata = configure_t3(
        &mut route,
        &server.origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    let [root, settled_root, child] = std::array::from_fn(|_| uuid::Uuid::now_v7().to_string());
    // each root's last run ended after starting a delegated task that still
    // runs, so T3 will wake the root with its report; no homebased work waits
    V2State::create(&userdata.join("statev2.sqlite"))
        .thread(ROOT, "orchestrator", false)
        .native("claudeAgent", &root, ROOT)
        .run(ROOT, 1, "completed", "delegate the work")
        .task(ROOT, CHILD, "node:child", "running", "2026-11-10T10:00:00Z")
        .task_run("node:child", &format!("run-{ROOT}-1"))
        // settled, but T3 owes it the report, so it runs again all the same
        .thread(SETTLED_ROOT, "settled orchestrator", false)
        .payload(SETTLED_ROOT, &settled_payload())
        .native("claudeAgent", &settled_root, SETTLED_ROOT)
        .run(SETTLED_ROOT, 1, "completed", "delegate more")
        .task(
            SETTLED_ROOT,
            "thread:delegated-task:other",
            "node:other",
            "running",
            "2026-11-10T10:00:00Z",
        )
        .task_run("node:other", &format!("run-{SETTLED_ROOT}-1"))
        // the child sits in a long tool call: its turn runs, though its
        // transcript has been quiet for as long
        .thread(CHILD, "delegate", false)
        .payload(CHILD, &delegate_payload(ROOT))
        .native("claudeAgent", &child, CHILD)
        .run(CHILD, 1, "running", "do the work");
    write_session_transcript(&route, &root, 56, 190_000);
    write_session_transcript(&route, &settled_root, 57, 400_000);
    write_session_transcript(&route, &child, 56, 300_000);

    let compacted = compacted_by_two_scans(&route, &server, &home, &[], &[]);

    assert_eq!(
        compacted,
        [ROOT, SETTLED_ROOT]
            .map(str::to_owned)
            .into_iter()
            .collect()
    );
}

#[test]
fn idle_compaction_compacts_an_idle_interactive_thread_from_175k_tokens() {
    const LARGE: &str = "thread:interactive:185k";
    const SMALL: &str = "thread:interactive:165k";
    const SETTLED: &str = "thread:interactive:settled";
    const FINISHED: &str = "thread:delegated-task:finished";
    let server = FakeT3Server::start(Some(2), compaction_responses(2));
    let (_dir, home, mut route) = fixture("#!/bin/sh\nexit 0\n");
    let userdata = configure_t3(
        &mut route,
        &server.origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    let [large, small, settled, finished] =
        std::array::from_fn(|_| uuid::Uuid::now_v7().to_string());
    // a settled thread and a delegate whose task ended rarely run again, so
    // compacting them would cost more than it saves
    V2State::create(&userdata.join("statev2.sqlite"))
        .thread(LARGE, "large", false)
        .native("claudeAgent", &large, LARGE)
        .run(LARGE, 1, "completed", "what next?")
        .thread(SMALL, "small", false)
        .native("claudeAgent", &small, SMALL)
        .run(SMALL, 1, "completed", "what next?")
        .thread(SETTLED, "settled", false)
        .payload(SETTLED, &settled_payload())
        .native("claudeAgent", &settled, SETTLED)
        .thread(FINISHED, "finished delegate", false)
        .payload(FINISHED, &delegate_payload(LARGE))
        .native("claudeAgent", &finished, FINISHED)
        .task(
            LARGE,
            FINISHED,
            "node:done",
            "completed",
            "2026-11-10T10:00:00Z",
        );
    write_session_transcript(&route, &large, 56, 185_000);
    write_session_transcript(&route, &small, 56, 165_000);
    write_session_transcript(&route, &settled, 56, 300_000);
    write_session_transcript(&route, &finished, 56, 300_000);

    let compacted = compacted_by_two_scans(&route, &server, &home, &[], &[]);

    assert_eq!(compacted, [LARGE.to_owned()].into_iter().collect());
    let logged: serde_json::Value = serde_json::from_str(
        std::fs::read_to_string(home.compaction_log_path())
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(logged["session"], large);
    assert_eq!(logged["tokens"], 185_002);
    assert_eq!(logged["trigger"], "idle");
}

#[test]
fn idle_compaction_compacts_a_sleeping_thread_from_60k_tokens() {
    const SLEEPING: &str = "thread:sleeping:100k";
    const AWAKE: &str = "thread:awake:100k";
    const SMALL: &str = "thread:sleeping:50k";
    // room for an extra compaction, so a wrong one would show up
    let server = FakeT3Server::start(Some(2), compaction_responses(2));
    let (_dir, home, mut route) = fixture("#!/bin/sh\nexit 0\n");
    let userdata = configure_t3(
        &mut route,
        &server.origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    let sessions: [ThreadId; 3] = std::array::from_fn(|_| ThreadId(uuid::Uuid::now_v7()));
    let [sleeping, awake, small] = sessions.map(|session| session.to_string());
    V2State::create(&userdata.join("statev2.sqlite"))
        .thread(SLEEPING, "sleeping", false)
        .native("claudeAgent", &sleeping, SLEEPING)
        .run(SLEEPING, 1, "completed", "wait for the build")
        .thread(AWAKE, "awake", false)
        .native("claudeAgent", &awake, AWAKE)
        .run(AWAKE, 1, "completed", "what next?")
        .thread(SMALL, "small", false)
        .native("claudeAgent", &small, SMALL)
        .run(SMALL, 1, "completed", "wait for the build");
    write_session_transcript(&route, &sleeping, 56, 100_000);
    write_session_transcript(&route, &awake, 56, 100_000);
    write_session_transcript(&route, &small, 56, 50_000);

    // a sleeping thread certainly wakes hours later, so it compacts from 60K
    let compacted =
        compacted_by_two_scans(&route, &server, &home, &[], &[sessions[0], sessions[2]]);

    assert_eq!(compacted, [SLEEPING.to_owned()].into_iter().collect());
}

#[test]
fn idle_compaction_compacts_a_settled_thread_homebased_work_will_wake_once() {
    // room for a second compaction, so a repeat would show up
    let server = FakeT3Server::start(Some(2), compaction_responses(3));
    let (_dir, home, mut route) = fixture("#!/bin/sh\nexit 0\n");
    let userdata = configure_t3(
        &mut route,
        &server.origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    // a thread whose task already reported its outcome waits for nothing
    let mut finished = route.clone();
    finished.request = RequestId::new();
    finished.task = TaskId::new();
    finished.thread = crate::domain::ThreadId(uuid::Uuid::now_v7());
    // a run that parked has a terminal state but never records an outcome
    let mut parked = route.clone();
    parked.request = RequestId::new();
    parked.task = TaskId::new();
    parked.thread = crate::domain::ThreadId(uuid::Uuid::now_v7());
    // settled threads run again only when something wakes them, here only the
    // homebased task that still runs for the first
    let mut state = V2State::create(&userdata.join("statev2.sqlite"));
    for (index, waiting) in [&route, &finished, &parked].into_iter().enumerate() {
        let t3_thread = if index == 0 {
            T3_THREAD_ID.to_owned()
        } else {
            format!("thread:{index}")
        };
        state = state
            .thread(&t3_thread, "V2 thread", false)
            .payload(&t3_thread, &settled_payload())
            .native("claudeAgent", &waiting.thread.to_string(), &t3_thread);
        write_transcript(waiting, 56, 250_000);
    }
    drop(state);
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    store.insert_origin_route(&finished).unwrap();
    store.insert_origin_route(&parked).unwrap();
    rusqlite::Connection::open(home.db_path())
        .unwrap()
        .execute(
            "UPDATE origin_routes
             SET route_json = json_set(route_json, '$.last_execution_state', 'succeeded')
             WHERE task_id = ?1",
            [parked.task.to_string()],
        )
        .unwrap();
    rusqlite::Connection::open(home.db_path())
        .unwrap()
        .execute(
            "UPDATE origin_routes SET outcome = 'succeeded' WHERE task_id = ?1",
            [finished.task.to_string()],
        )
        .unwrap();

    let waiting = store.waiting_threads().unwrap();
    let compacted = compacted_by_two_scans(&route, &server, &home, &waiting, &[]);

    assert_eq!(waiting, [route.thread]);
    assert_eq!(compacted, [T3_THREAD_ID.to_owned()].into_iter().collect());
    // one line per request, joinable to the transcript by session
    let log = home.compaction_log_path();
    let logged: Vec<serde_json::Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(logged.len(), 1);
    assert_eq!(logged[0]["trigger"], "idle");
    assert_eq!(logged[0]["outcome"], "started");
    assert_eq!(logged[0]["session"], route.thread.to_string());
    assert_eq!(logged[0]["t3_thread"], T3_THREAD_ID);
    assert_eq!(logged[0]["tokens"], 250_002);
    assert_eq!(logged[0]["cache_warm"], true);
}

/// State of the T3 V2 thread that owns the live Claude session
#[derive(Default, Clone, Copy)]
struct V2Thread {
    archived: bool,
    /// Minutes since the session's last request, which carried a large context
    large_context_idle_minutes: Option<i64>,
    /// After the first attempt, the transcript shows a finished compaction and
    /// the inbox runs again
    compaction_finishes: bool,
    /// An earlier attempt left the event waiting for a compaction 13 minutes ago
    stale_hold: bool,
    /// Context tokens of the large context, 250K when unset
    context_tokens: Option<u64>,
    /// A sleep holds the task for the thread
    sleeps: bool,
    /// T3 runs a `/compact` turn in the thread now
    compaction_run: bool,
    /// The event's kind, such as the final `TASK_SUCCEEDED`; a `--notify`
    /// report when unset
    kind: Option<&'static str>,
}

async fn deliver_to_t3_v2_claude(origin: &str, thread: V2Thread) -> T3ClaudeDelivery {
    let (_dir, home, mut route) = fixture("#!/bin/sh\nexit 0\n");
    let userdata = configure_t3(
        &mut route,
        origin,
        i32::try_from(std::process::id()).unwrap(),
    );
    let mut state = V2State::create(&userdata.join("statev2.sqlite"))
        .thread(T3_THREAD_ID, "V2 thread", thread.archived)
        .native("claudeAgent", &route.thread.to_string(), T3_THREAD_ID);
    if thread.compaction_run {
        state = state.run(T3_THREAD_ID, 1, "running", "/compact");
    }
    drop(state);
    let socket = live_claude_session(&route);
    if let Some(minutes) = thread.large_context_idle_minutes {
        write_transcript(&route, minutes, thread.context_tokens.unwrap_or(250_000));
    }
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    if thread.sleeps {
        persisted
            .hold_task(route.task, route.thread, chrono::Utc::now())
            .unwrap();
    }
    let first = match thread.kind {
        Some(kind) => callback_event(&route, 1, kind),
        None => event(&route, 1, true),
    };
    persisted.accept_inbound_event(&first).unwrap();
    drop(persisted);
    let pending_path = home.task_paths(route.task).dir.join("t3-pending-1");
    if thread.stale_hold {
        std::fs::create_dir_all(pending_path.parent().unwrap()).unwrap();
        std::fs::write(&pending_path, "claude").unwrap();
        let since = chrono::Utc::now() - chrono::TimeDelta::minutes(13);
        std::fs::write(pending_path.with_extension("hold"), since.to_rfc3339()).unwrap();
    }

    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    let delivery_state = || {
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery
            .clone()
    };
    let mut completed = dispatch_inbox(
        store.clone(),
        home.clone(),
        route.task,
        callback.clone(),
        WaiterRegistry::spawn(None).await.unwrap(),
    )
    .await
    .unwrap();
    let first_delivery = delivery_state();
    let first_pending = pending_path.exists();
    if thread.compaction_finishes {
        finish_compaction(&route);
        completed = dispatch_inbox(
            store.clone(),
            home.clone(),
            route.task,
            callback.clone(),
            WaiterRegistry::spawn(None).await.unwrap(),
        )
        .await
        .unwrap();
    }
    let delivery = delivery_state();
    let pending = pending_path.exists();
    let still_sleeps = Store::open(&home.db_path())
        .unwrap()
        .thread_sleeps(route.thread)
        .unwrap();

    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
    T3ClaudeDelivery {
        socket: socket_messages(&socket),
        first_delivery,
        first_pending,
        delivery,
        completed,
        pending,
        still_sleeps,
    }
}

#[tokio::test]
async fn live_claude_session_owned_by_t3_v2_gets_the_event_through_t3() {
    let server = FakeT3Server::start(
        Some(2),
        vec![
            FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" })),
            FakeResponse::WebSocket(vec![rpc_exit(
                serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
            )]),
        ],
    );

    let result = deliver_to_t3_v2_claude(&server.origin, V2Thread::default()).await;

    assert!(result.socket.is_empty(), "{:?}", result.socket);
    assert!(matches!(
        result.delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let rpc: serde_json::Value = serde_json::from_str(&requests[1].body).unwrap();
    assert_eq!(rpc["payload"]["type"], "message.dispatch");
    assert_eq!(rpc["payload"]["threadId"], T3_THREAD_ID);
    assert!(
        rpc["payload"]["text"]
            .as_str()
            .unwrap()
            .contains("HOMEBASED_EVENT")
    );
}

#[tokio::test]
async fn claude_session_past_its_prompt_cache_waits_in_the_inbox_for_its_compaction() {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let dispatched = || {
        FakeResponse::WebSocket(vec![rpc_exit(
            serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
        )])
    };
    let server = FakeT3Server::start(
        Some(2),
        vec![ticket(), dispatched(), ticket(), dispatched()],
    );

    let result = deliver_to_t3_v2_claude(
        &server.origin,
        V2Thread {
            large_context_idle_minutes: Some(120),
            compaction_finishes: true,
            ..V2Thread::default()
        },
    )
    .await;

    // T3 keeps a queued turn only in memory, so the event waits in the inbox
    assert!(
        matches!(result.first_delivery, DeliveryState::AwaitingThread { .. }),
        "{:?}",
        result.first_delivery
    );
    // the record keeps retries on T3, away from the socket of the compacting process
    assert!(result.first_pending);
    assert!(result.socket.is_empty(), "{:?}", result.socket);
    assert!(matches!(result.delivery, DeliveryState::Delivered { .. }));
    assert!(!result.pending);
    let payloads: Vec<serde_json::Value> = server
        .requests()
        .iter()
        .filter(|request| request.method == "WS")
        .map(|request| {
            serde_json::from_str::<serde_json::Value>(&request.body).unwrap()["payload"].clone()
        })
        .collect();
    assert_eq!(payloads.len(), 2);
    assert_eq!(payloads[0]["text"], "/compact");
    assert!(
        payloads[1]["text"]
            .as_str()
            .unwrap()
            .contains("HOMEBASED_EVENT")
    );
    // the compacted session has a fresh cache and nothing running
    assert_eq!(payloads[1]["dispatchMode"]["type"], "start_immediately");
}

#[tokio::test]
async fn event_stops_waiting_for_a_compaction_that_never_finishes() {
    let server = FakeT3Server::start(
        Some(2),
        vec![
            FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" })),
            FakeResponse::WebSocket(vec![rpc_exit(
                serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
            )]),
        ],
    );

    let result = deliver_to_t3_v2_claude(
        &server.origin,
        V2Thread {
            large_context_idle_minutes: Some(120),
            stale_hold: true,
            ..V2Thread::default()
        },
    )
    .await;

    assert!(
        matches!(result.delivery, DeliveryState::Delivered { .. }),
        "{:?}",
        result.delivery
    );
    let payloads: Vec<serde_json::Value> = server
        .requests()
        .iter()
        .filter(|request| request.method == "WS")
        .map(|request| {
            serde_json::from_str::<serde_json::Value>(&request.body).unwrap()["payload"].clone()
        })
        .collect();
    // no second compaction: the event goes behind whatever T3 still runs
    assert_eq!(payloads.len(), 1);
    assert!(
        payloads[0]["text"]
            .as_str()
            .unwrap()
            .contains("HOMEBASED_EVENT")
    );
    assert_eq!(payloads[0]["dispatchMode"]["type"], "queue_after_active");
}

#[tokio::test]
async fn event_for_a_session_due_an_idle_compaction_queues_behind_it() {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let dispatched = FakeResponse::WebSocket(vec![rpc_exit(
        serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
    )]);
    let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched]);

    let result = deliver_to_t3_v2_claude(
        &server.origin,
        V2Thread {
            large_context_idle_minutes: Some(56),
            ..V2Thread::default()
        },
    )
    .await;

    assert!(result.socket.is_empty(), "{:?}", result.socket);
    assert!(matches!(
        result.delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
    let payloads: Vec<serde_json::Value> = server
        .requests()
        .iter()
        .filter(|request| request.method == "WS")
        .map(|request| {
            serde_json::from_str::<serde_json::Value>(&request.body).unwrap()["payload"].clone()
        })
        .collect();
    // T3 refuses to steer into a running compaction, so the event waits for it
    assert_eq!(payloads.len(), 1);
    assert!(
        payloads[0]["text"]
            .as_str()
            .unwrap()
            .contains("HOMEBASED_EVENT")
    );
    assert_eq!(payloads[0]["dispatchMode"]["type"], "queue_after_active");
    assert!(payloads[0].get("deliveryIntent").is_none());
}

#[tokio::test]
async fn final_event_for_a_sleeping_thread_from_60k_tokens_queues_behind_its_compaction() {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let dispatched = || {
        FakeResponse::WebSocket(vec![rpc_exit(
            serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
        )])
    };
    let sleeping_server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
    let awake_server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
    let thread = V2Thread {
        large_context_idle_minutes: Some(56),
        context_tokens: Some(100_000),
        kind: Some("TASK_SUCCEEDED"),
        ..V2Thread::default()
    };

    let sleeping = deliver_to_t3_v2_claude(
        &sleeping_server.origin,
        V2Thread {
            sleeps: true,
            ..thread
        },
    )
    .await;
    let awake = deliver_to_t3_v2_claude(&awake_server.origin, thread).await;

    for delivery in [&sleeping.delivery, &awake.delivery] {
        assert!(
            matches!(delivery, DeliveryState::Delivered { attempts: 1, .. }),
            "{delivery:?}"
        );
    }
    // the final event ends the sleep, and its line lists what the sleep held
    assert!(!sleeping.still_sleeps);
    let sleeping = dispatched_payloads(&sleeping_server);
    assert_eq!(sleeping.len(), 1);
    let text = sleeping[0]["text"].as_str().unwrap();
    assert!(text.contains("TASK_SUCCEEDED"), "{text}");
    assert!(text.contains(r#""held_events":[]"#), "{text}");
    assert_eq!(sleeping[0]["dispatchMode"]["type"], "queue_after_active");
    assert!(sleeping[0].get("deliveryIntent").is_none());
    // below 175K a thread that does not sleep needs no compaction, and the
    // final event still waits for any turn it runs
    let awake = dispatched_payloads(&awake_server);
    assert_eq!(awake.len(), 1);
    assert!(!awake[0]["text"].as_str().unwrap().contains("held_events"));
    assert_eq!(awake[0]["dispatchMode"]["type"], "queue_after_active");
    assert!(awake[0].get("deliveryIntent").is_none());
}

#[tokio::test]
async fn alerts_and_notify_reports_steer_while_a_final_event_waits() {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let dispatched = || {
        FakeResponse::WebSocket(vec![rpc_exit(
            serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
        )])
    };
    let deliver = |kind| async move {
        let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
        let result = deliver_to_t3_v2_claude(
            &server.origin,
            V2Thread {
                kind,
                ..V2Thread::default()
            },
        )
        .await;
        assert!(
            matches!(
                result.delivery,
                DeliveryState::Delivered { attempts: 1, .. }
            ),
            "{:?}",
            result.delivery
        );
        let payloads = dispatched_payloads(&server);
        assert_eq!(payloads.len(), 1);
        payloads[0].clone()
    };

    // `None` is the `--notify` report, which asks the thread to act before the worker exits
    for kind in [Some("TASK_CHECK_DUE"), None] {
        let payload = deliver(kind).await;
        assert_eq!(payload["deliveryIntent"], "auto", "{kind:?}");
        assert_eq!(payload["dispatchMode"]["type"], "start_immediately");
    }
    let last = deliver(Some("TASK_SUCCEEDED")).await;
    assert!(last["text"].as_str().unwrap().contains("TASK_SUCCEEDED"));
    assert_eq!(last["dispatchMode"]["type"], "queue_after_active");
    assert!(last.get("deliveryIntent").is_none());
}

#[tokio::test]
async fn event_for_a_thread_t3_runs_a_compaction_in_queues_behind_it() {
    let server = FakeT3Server::start(
        Some(2),
        vec![
            FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" })),
            FakeResponse::WebSocket(vec![rpc_exit(
                serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
            )]),
        ],
    );

    // a small context would start the turn, but T3 already runs a `/compact`
    // turn that the event must not steer into
    let result = deliver_to_t3_v2_claude(
        &server.origin,
        V2Thread {
            large_context_idle_minutes: Some(2),
            context_tokens: Some(20_000),
            compaction_run: true,
            ..V2Thread::default()
        },
    )
    .await;

    assert!(matches!(
        result.delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
    let payloads = dispatched_payloads(&server);
    assert_eq!(payloads.len(), 1);
    assert!(
        payloads[0]["text"]
            .as_str()
            .unwrap()
            .contains("HOMEBASED_EVENT")
    );
    assert_eq!(payloads[0]["dispatchMode"]["type"], "queue_after_active");
    assert!(payloads[0].get("deliveryIntent").is_none());
}

#[tokio::test]
async fn live_claude_session_falls_back_to_its_socket_when_t3_is_unreachable() {
    let result = deliver_to_t3_v2_claude("http://127.0.0.1:1", V2Thread::default()).await;

    assert_eq!(result.socket.len(), 1);
    assert!(result.socket[0].contains("HOMEBASED_EVENT"));
    assert!(matches!(
        result.delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
}

#[tokio::test]
async fn lost_t3_reply_retries_through_t3_instead_of_the_socket() {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let server = FakeT3Server::start(
        Some(2),
        vec![
            ticket(),
            FakeResponse::WebSocket(Vec::new()),
            ticket(),
            FakeResponse::WebSocket(vec![rpc_exit(
                serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
            )]),
        ],
    );

    let result = deliver_to_t3_v2_claude(&server.origin, V2Thread::default()).await;

    assert!(result.socket.is_empty(), "{:?}", result.socket);
    assert!(
        matches!(
            result.delivery,
            DeliveryState::Delivered { attempts: 2, .. }
        ),
        "{:?}",
        result.delivery
    );
    assert!(!result.pending);
    let dispatches = server
        .requests()
        .into_iter()
        .filter(|request| request.method == "WS")
        .map(|request| serde_json::from_str::<serde_json::Value>(&request.body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(dispatches.len(), 2);
    assert_eq!(
        dispatches[0]["payload"]["commandId"],
        dispatches[1]["payload"]["commandId"]
    );
}

#[tokio::test]
async fn archived_t3_thread_is_unarchived_and_gets_the_event_through_t3() {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let success = || {
        FakeResponse::WebSocket(vec![rpc_exit(
            serde_json::json!({ "_tag": "Success", "value": {} }),
        )])
    };
    let server = FakeT3Server::start(Some(2), vec![ticket(), success(), ticket(), success()]);

    let result = deliver_to_t3_v2_claude(
        &server.origin,
        V2Thread {
            archived: true,
            ..V2Thread::default()
        },
    )
    .await;

    assert!(result.socket.is_empty(), "{:?}", result.socket);
    assert!(matches!(result.delivery, DeliveryState::Delivered { .. }));
    let types = server
        .requests()
        .into_iter()
        .filter(|request| request.method == "WS")
        .map(|request| {
            serde_json::from_str::<serde_json::Value>(&request.body).unwrap()["payload"]["type"]
                .clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(types, ["thread.unarchive", "message.dispatch"]);
}

#[tokio::test]
async fn uncertain_t3_send_waits_for_t3_instead_of_using_the_socket() {
    // the first reply is lost, and then T3 stops answering tickets
    let server = FakeT3Server::start(
        Some(2),
        vec![
            FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" })),
            FakeResponse::WebSocket(Vec::new()),
        ],
    );

    let result = deliver_to_t3_v2_claude(&server.origin, V2Thread::default()).await;

    assert!(result.socket.is_empty(), "{:?}", result.socket);
    assert!(!result.completed);
    assert!(
        matches!(result.delivery, DeliveryState::AwaitingThread { .. }),
        "{:?}",
        result.delivery
    );
    assert!(result.pending);
}

#[tokio::test]
async fn unavailable_t3_codex_wake_falls_back_and_marks_delivery() {
    let (_dir, home, mut route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let commands = configure_t3_codex(&mut route, "http://127.0.0.1:1", -1);
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    assert!(
        dispatch_inbox(
            store.clone(),
            home.clone(),
            route.task,
            callback.clone(),
            WaiterRegistry::spawn(None).await.unwrap()
        )
        .await
        .unwrap()
    );

    assert_eq!(lines(&commands).len(), 1);
    assert!(matches!(
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
    assert!(
        call(&callback, |reply| CallbackMsg::InspectAlert {
            thread: route.thread,
            reply
        })
        .await
        .unwrap()
    );

    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[tokio::test]
async fn local_terminal_event_delivers_once_after_restart() {
    use crate::domain::{ExitReason, ReportOutcome, TaskWorkload, Workload};
    use crate::invocation::CommandLine;
    use crate::store::{NewTask, new_queued_task};

    let (_dir, home, mut route) =
        fixture("#!/bin/sh\nprintf 'callback\\n' >> \"$HOME/commands\"\n");
    let spec = &mut route.spec;
    spec.cwd = route.callback.cwd.clone();
    let machine = MachineId::new();
    let row = new_queued_task(NewTask {
        id: route.task,
        name: spec.name.clone(),
        thread: route.thread,
        workload: Workload::Task(TaskWorkload {
            command: CommandLine::try_from_argv(vec!["echo".into(), "local".into()]).unwrap(),
            envrc: crate::envrc::EnvrcPolicy::Load,
        }),
        cwd: route.callback.cwd.clone(),
        timeout: spec.timeout,
        env: route.callback.env.clone(),
        binary: PathBuf::from("/bin/echo"),
    });
    let store = Store::open(&home.db_path()).unwrap();
    store
        .insert_local_task(
            &row,
            spec,
            machine,
            crate::submission::RequestId::new(),
            route.callback.codex.clone(),
        )
        .unwrap();
    store
        .cas_status(row.id, ProcessStatus::Queued, ProcessStatus::Running)
        .unwrap();
    store
        .append_report(row.id, &ReportOutcome::Succeeded, "done", false)
        .unwrap();
    store
        .cas_exit(
            row.id,
            ProcessStatus::Running,
            &ExitReason::Exit { code: 0 },
        )
        .unwrap();
    drop(store);

    let mut store = Store::open(&home.db_path()).unwrap();
    for outbox in store.pending_outbound_events(row.id).unwrap() {
        store.accept_inbound_event(&outbox.event).unwrap();
    }
    drop(store);
    dispatch(&home, row.id).await;
    dispatch(&home, row.id).await;
    let commands = lines(&PathBuf::from(&route.callback.env.home).join("commands"));
    assert_eq!(commands.len(), 1);
    let store = Store::open(&home.db_path()).unwrap();
    assert_eq!(
        store
            .origin_route_by_task(row.id)
            .unwrap()
            .unwrap()
            .last_settled_seq,
        4
    );
    assert_eq!(
        store
            .inbound_events(row.id)
            .unwrap()
            .iter()
            .filter(|event| event.event.payload.notification_required())
            .count(),
        1
    );
}

#[tokio::test]
async fn reserved_budget_survives_restart_and_failure_stays_visible() {
    let (_dir, home, route) =
        fixture("#!/bin/sh\nprintf 'attempt\\n' >> \"$HOME/commands\"\nexit 2\n");
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    store.accept_inbound_event(&event(&route, 1, true)).unwrap();
    store
        .reserve_inbox_attempt(route.task, NonZeroU64::new(1).unwrap())
        .unwrap();
    assert_eq!(store.pending_inbox_tasks().unwrap(), vec![route.task]);
    drop(store);
    dispatch(&home, route.task).await;
    dispatch(&home, route.task).await;
    assert_eq!(
        lines(&PathBuf::from(&route.callback.env.home).join("commands")).len(),
        2
    );
    let store = Store::open(&home.db_path()).unwrap();
    let failures = store.failed_inbox_events(route.task).unwrap();
    assert!(store.pending_inbox_tasks().unwrap().is_empty());
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].seq, 1);
    assert_eq!(failures[0].attempts, 3);
    assert_eq!(
        store
            .origin_route_by_task(route.task)
            .unwrap()
            .unwrap()
            .last_settled_seq,
        1
    );
    assert!(
        std::fs::read_to_string(home.fallback_log_path())
            .unwrap()
            .contains("\"seq\":1")
    );
}

#[tokio::test]
async fn later_success_retains_the_prior_attempt_error() {
    let (_dir, home, route) = fixture(
        "#!/bin/sh\nif [ ! -f \"$HOME/once\" ]; then : > \"$HOME/once\"; echo first-failure >&2; exit 2; fi\n",
    );
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    store.accept_inbound_event(&event(&route, 1, true)).unwrap();
    drop(store);
    dispatch(&home, route.task).await;
    let store = Store::open(&home.db_path()).unwrap();
    assert!(
        matches!(&store.inbound_events(route.task).unwrap()[0].delivery,
        DeliveryState::Delivered { attempts: 2, last_error: Some(error) }
            if error.contains("first-failure"))
    );
}

#[tokio::test]
async fn duplicate_wakes_share_one_in_flight_dispatcher() {
    let (_dir, home, route) =
        fixture("#!/bin/sh\n/bin/sleep 0.2\nprintf 'one\\n' >> \"$HOME/commands\"\n");
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);
    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    callback
        .cast(CallbackMsg::DispatchInbox { id: route.task })
        .unwrap();
    callback
        .cast(CallbackMsg::DispatchInbox { id: route.task })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let settled = call(&store, |reply| StoreMsg::EarliestInbox {
                id: route.task,
                reply,
            })
            .await
            .unwrap();
            if settled.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        lines(&PathBuf::from(&route.callback.env.home).join("commands")).len(),
        1
    );
    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[tokio::test]
async fn push_only_after_failed_wake_until_delivery() {
    let (_dir, home, route) = fixture("#!/bin/sh\nexit 0\n");
    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home,
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    let thread = route.thread;
    let alerted = || async {
        call(&callback, |reply| CallbackMsg::InspectAlert {
            thread,
            reply,
        })
        .await
        .unwrap()
    };
    assert!(!alerted().await);
    assert!(
        call(&callback, |reply| CallbackMsg::ClaimWake { thread, reply })
            .await
            .unwrap()
    );
    assert!(
        !call(&callback, |reply| CallbackMsg::ClaimWake { thread, reply })
            .await
            .unwrap()
    );
    assert!(!alerted().await);

    for _ in 0..2 {
        callback
            .cast(CallbackMsg::WakeFailed {
                thread,
                event: event(&route, 1, true),
                failure: WakeFailure::CodexQueued {
                    reason: "T3 refused wake".into(),
                },
            })
            .unwrap();
        assert!(alerted().await);
    }
    callback.cast(CallbackMsg::Delivered { thread }).unwrap();
    assert!(!alerted().await);
    callback
        .cast(CallbackMsg::WakeFailed {
            thread,
            event: event(&route, 2, true),
            failure: WakeFailure::CodexQueued {
                reason: "T3 refused wake".into(),
            },
        })
        .unwrap();
    assert!(alerted().await);

    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[tokio::test]
async fn stopped_claude_session_waits_and_retry_delivers_to_live_socket() {
    let (_dir, home, route) = fixture("#!/bin/sh\nexit 0\n");
    let callback_home = PathBuf::from(&route.callback.env.home);
    let project = callback_home.join(".claude/projects/-work");
    std::fs::create_dir_all(&project).unwrap();
    let thread = route.thread;
    std::fs::write(project.join(format!("{thread}.jsonl")), "").unwrap();
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    persisted
        .accept_inbound_event(&event(&route, 2, true))
        .unwrap();
    drop(persisted);

    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    callback
        .cast(CallbackMsg::DispatchInbox { id: route.task })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let entry = call(&store, |reply| StoreMsg::EarliestInbox {
                id: route.task,
                reply,
            })
            .await
            .unwrap()
            .unwrap();
            if matches!(entry.delivery, DeliveryState::AwaitingThread { .. }) {
                assert!(matches!(
                    entry.delivery,
                    DeliveryState::AwaitingThread { attempts: 0, .. }
                ));
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if call(&callback, |reply| CallbackMsg::InspectAlert {
                thread,
                reply,
            })
            .await
            .unwrap()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let persisted = Store::open(&home.db_path()).unwrap();
    assert_eq!(
        persisted
            .origin_route_by_task(route.task)
            .unwrap()
            .unwrap()
            .last_settled_seq,
        0
    );
    assert!(!home.fallback_log_path().exists());
    drop(persisted);

    let socket = callback_home.join("inbox.sock");
    register_live_claude_session(&callback_home, &route.thread.to_string(), &socket);
    let listener = UnixListener::bind(&socket).unwrap();
    let receiver = std::thread::spawn(move || {
        let mut messages = Vec::new();
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut body = String::new();
            stream.read_to_string(&mut body).unwrap();
            messages.push(body);
        }
        messages
    });
    callback.cast(CallbackMsg::RetryInbox).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let entry = call(&store, |reply| StoreMsg::EarliestInbox {
                id: route.task,
                reply,
            })
            .await
            .unwrap();
            if entry.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let messages = receiver.join().unwrap();
    assert_eq!(messages.len(), 2);
    assert!(messages[0].contains("HOMEBASED_EVENT"));
    let persisted = Store::open(&home.db_path()).unwrap();
    let entries = persisted.inbound_events(route.task).unwrap();
    assert!(matches!(
        entries[0].delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
    assert!(matches!(
        entries[1].delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
    assert!(
        !call(&callback, |reply| CallbackMsg::InspectAlert {
            thread,
            reply
        })
        .await
        .unwrap()
    );
    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[tokio::test]
async fn throttled_wake_check_waits_without_a_push() {
    let (_dir, home, route) = fixture("#!/bin/sh\nexit 0\n");
    let callback_home = PathBuf::from(&route.callback.env.home);
    let project = callback_home.join(".claude/projects/-work");
    std::fs::create_dir_all(&project).unwrap();
    let thread = route.thread;
    std::fs::write(project.join(format!("{thread}.jsonl")), "").unwrap();
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    // another task woke this thread moments ago
    assert!(
        call(&callback, |reply| CallbackMsg::ClaimWake { thread, reply })
            .await
            .unwrap()
    );

    let drained = dispatch_inbox(
        store.clone(),
        home.clone(),
        route.task,
        callback.clone(),
        WaiterRegistry::spawn(None).await.unwrap(),
    )
    .await
    .unwrap();

    assert!(!drained);
    let entry = call(&store, |reply| StoreMsg::EarliestInbox {
        id: route.task,
        reply,
    })
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        entry.delivery,
        DeliveryState::AwaitingThread { attempts: 0, ref reason, .. }
            if reason.contains("T3 wake retried later")
    ));
    assert!(
        !call(&callback, |reply| CallbackMsg::InspectAlert {
            thread,
            reply
        })
        .await
        .unwrap()
    );
    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[tokio::test]
async fn permanent_context_error_settles_without_an_attempt() {
    let (_dir, home, mut route) = fixture("#!/bin/sh\nexit 0\n");
    route.callback.codex = PathBuf::from("/missing/saved-codex").into();
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    store.accept_inbound_event(&event(&route, 1, true)).unwrap();
    store
        .accept_inbound_event(&event(&route, 2, false))
        .unwrap();
    drop(store);
    dispatch(&home, route.task).await;
    let store = Store::open(&home.db_path()).unwrap();
    assert_eq!(
        store.failed_inbox_events(route.task).unwrap()[0].attempts,
        0
    );
    assert_eq!(
        store
            .origin_route_by_task(route.task)
            .unwrap()
            .unwrap()
            .last_settled_seq,
        2
    );
}

#[tokio::test]
async fn fallback_write_error_does_not_block_later_success() {
    let (_dir, home, route) = fixture(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\ncase \"$*\" in *'\"seq\":1'*) exit 2;; esac\n",
    );
    std::fs::create_dir(home.fallback_log_path()).unwrap();
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    store.accept_inbound_event(&event(&route, 1, true)).unwrap();
    store.accept_inbound_event(&event(&route, 2, true)).unwrap();
    drop(store);
    dispatch(&home, route.task).await;
    let store = Store::open(&home.db_path()).unwrap();
    let entries = store.inbound_events(route.task).unwrap();
    assert!(matches!(
        entries[0].delivery,
        DeliveryState::DeliveryFailed { attempts: 3, .. }
    ));
    assert!(matches!(
        entries[1].delivery,
        DeliveryState::Delivered { attempts: 1, .. }
    ));
    assert_eq!(
        store
            .origin_route_by_task(route.task)
            .unwrap()
            .unwrap()
            .last_settled_seq,
        2
    );
    assert_eq!(store.failed_inbox_events(route.task).unwrap().len(), 1);
}

#[tokio::test]
async fn callback_actor_survives_an_unavailable_store() {
    let (_dir, home, route) = fixture("#!/bin/sh\nexit 0\n");
    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home,
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    // every store call from the callback actor fails from here on
    store.stop(None);
    store_handle.await.unwrap();

    callback
        .cast(CallbackMsg::DispatchInbox { id: route.task })
        .unwrap();
    callback.cast(CallbackMsg::RetryInbox).unwrap();
    callback
        .cast(CallbackMsg::InboxFinished {
            id: route.task,
            completed: true,
        })
        .unwrap();

    let thread = route.thread;
    assert!(
        call(&callback, |reply| CallbackMsg::ClaimWake { thread, reply })
            .await
            .unwrap(),
        "the callback actor keeps running after failed store calls"
    );
    callback.stop(None);
    callback_handle.await.unwrap();
}

/// Write a live registry entry and peer key for `thread` under `callback_home`
fn register_live_claude_session(callback_home: &Path, thread: &str, socket: &Path) {
    let sessions = callback_home.join(".claude/sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let pid = std::process::id();
    std::fs::write(
        sessions.join(format!("{pid}.json")),
        serde_json::json!({
            "pid": pid,
            "sessionId": thread,
            "messagingSocketPath": socket,
            "peerProtocol": 1,
            "updatedAt": 1,
        })
        .to_string(),
    )
    .unwrap();
    let digest = Sha256::digest(socket.as_os_str().as_encoded_bytes());
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    std::fs::write(
        sessions.join(format!("{pid}.{hex}.key")),
        serde_json::json!({ "peerToken": "test-token" }).to_string(),
    )
    .unwrap();
}

#[tokio::test]
async fn new_claude_process_receives_each_waiting_event_exactly_once() {
    let (_dir, home, route) = fixture("#!/bin/sh\nexit 0\n");
    let callback_home = PathBuf::from(&route.callback.env.home);
    let project = callback_home.join(".claude/projects/-work");
    std::fs::create_dir_all(&project).unwrap();
    let thread = route.thread;
    std::fs::write(project.join(format!("{thread}.jsonl")), "").unwrap();
    // a dead turn process of the same session, as T3 Code leaves behind
    let sessions = callback_home.join(".claude/sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    std::fs::write(
        sessions.join("0.json"),
        serde_json::json!({
            "pid": 0,
            "sessionId": thread.to_string(),
            "messagingSocketPath": callback_home.join("dead.sock"),
            "peerProtocol": 1,
            "updatedAt": 2,
        })
        .to_string(),
    )
    .unwrap();
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    for seq in [1, 2] {
        persisted
            .accept_inbound_event(&event(&route, seq, true))
            .unwrap();
    }
    drop(persisted);

    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: Some(sessions.clone()),
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    callback
        .cast(CallbackMsg::DispatchInbox { id: route.task })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let entry = call(&store, |reply| StoreMsg::EarliestInbox {
                id: route.task,
                reply,
            })
            .await
            .unwrap()
            .unwrap();
            if matches!(entry.delivery, DeliveryState::AwaitingThread { .. }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let waiting = Store::open(&home.db_path())
        .unwrap()
        .waiting_inbox_events(route.task)
        .unwrap();
    assert_eq!(waiting.len(), 1, "only the head of the task waits");
    assert_eq!(waiting[0].seq, 1);
    assert_eq!(
        waiting[0].until - waiting[0].since,
        crate::events::THREAD_WAIT_LIMIT
    );

    let socket = callback_home.join("inbox.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    let receiver = std::thread::spawn(move || {
        let mut messages = Vec::new();
        // wait past a second registry change and retry for any duplicate
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    let mut body = String::new();
                    stream.read_to_string(&mut body).unwrap();
                    messages.push(body);
                }
                Err(_) => std::thread::sleep(Duration::from_millis(20)),
            }
        }
        messages
    });
    // no RetryInbox cast: the registry watcher must notice the new process
    register_live_claude_session(&callback_home, &thread.to_string(), &socket);
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let entry = call(&store, |reply| StoreMsg::EarliestInbox {
                id: route.task,
                reply,
            })
            .await
            .unwrap();
            if entry.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    // a later turn changes the registry again; settled events must not resend
    tokio::time::sleep(Duration::from_millis(1100)).await;
    register_live_claude_session(&callback_home, &thread.to_string(), &socket);
    callback.cast(CallbackMsg::RetryInbox).unwrap();

    let messages = tokio::task::spawn_blocking(move || receiver.join().unwrap())
        .await
        .unwrap();
    assert_eq!(messages.len(), 2, "{messages:?}");
    for (message, seq) in messages.iter().zip([1, 2]) {
        let frame: serde_json::Value =
            serde_json::from_str(message.lines().nth(1).unwrap()).unwrap();
        assert_eq!(frame["session_id"], thread.to_string());
        let content = frame["message"]["content"].as_str().unwrap();
        let event: serde_json::Value =
            serde_json::from_str(content.strip_prefix("HOMEBASED_EVENT ").unwrap()).unwrap();
        assert_eq!(event["seq"], seq, "events arrive in task order");
    }
    let entries = Store::open(&home.db_path())
        .unwrap()
        .inbound_events(route.task)
        .unwrap();
    for entry in entries {
        assert!(matches!(
            entry.delivery,
            DeliveryState::Delivered { attempts: 1, .. }
        ));
    }
    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[tokio::test]
async fn waiter_takes_pending_events_in_order_instead_of_normal_delivery() {
    let (_dir, home, route) = fixture("#!/bin/sh\nprintf 'delivered\\n' >> \"$HOME/commands\"\n");
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    for (seq, callback) in [(1, true), (2, false), (3, true)] {
        store
            .accept_inbound_event(&event(&route, seq, callback))
            .unwrap();
    }
    drop(store);
    let waiters = WaiterRegistry::spawn(None).await.unwrap();
    let (session, mut events) = waiters.open(route.thread).await.unwrap();
    session.watch(WaitKey::Task(route.task));
    let reader = tokio::spawn({
        let (waiters, waiter) = (waiters.clone(), session.id());
        async move {
            let mut seqs = Vec::new();
            while seqs.len() < 2 {
                let event = events.recv().await.unwrap();
                seqs.push(event.seq());
                waiters.confirm(waiter, event.key(), event.seq());
            }
            seqs
        }
    });

    dispatch_with(&home, route.task, waiters).await;

    assert_eq!(reader.await.unwrap(), [1, 3]);
    assert!(
        !PathBuf::from(&route.callback.env.home)
            .join("commands")
            .exists(),
        "normal delivery must not also run"
    );
    let settled: Vec<_> = Store::open(&home.db_path())
        .unwrap()
        .inbound_events(route.task)
        .unwrap()
        .into_iter()
        .filter_map(|row| match row.delivery {
            DeliveryState::Delivered { attempts, .. } => Some((row.event.seq.get(), attempts)),
            _ => None,
        })
        .collect();
    assert_eq!(settled, [(1, 1), (3, 1)]);
}

#[tokio::test]
async fn event_falls_back_to_normal_delivery_when_its_waiter_is_gone() {
    let (_dir, home, route) = fixture("#!/bin/sh\nprintf 'delivered\\n' >> \"$HOME/commands\"\n");
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    store.accept_inbound_event(&event(&route, 1, true)).unwrap();
    drop(store);
    let waiters = WaiterRegistry::spawn(None).await.unwrap();
    let (session, events) = waiters.open(route.thread).await.unwrap();
    session.watch(WaitKey::Task(route.task));
    drop(events);

    dispatch_with(&home, route.task, waiters).await;

    assert_eq!(
        lines(&PathBuf::from(&route.callback.env.home).join("commands")).len(),
        1
    );
}

#[tokio::test]
async fn event_goes_to_the_most_recently_registered_waiter() {
    let (_dir, home, route) = fixture("#!/bin/sh\nprintf 'delivered\\n' >> \"$HOME/commands\"\n");
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();
    store.accept_inbound_event(&event(&route, 1, true)).unwrap();
    drop(store);
    let waiters = WaiterRegistry::spawn(None).await.unwrap();
    let (older, mut older_events) = waiters.open(route.thread).await.unwrap();
    older.watch(WaitKey::Task(route.task));
    let (newer, mut newer_events) = waiters.open(route.thread).await.unwrap();
    newer.watch(WaitKey::Task(route.task));
    let reader = tokio::spawn({
        let (waiters, waiter) = (waiters.clone(), newer.id());
        async move {
            let event = newer_events.recv().await.unwrap();
            waiters.confirm(waiter, event.key(), event.seq());
            event.seq()
        }
    });

    dispatch_with(&home, route.task, waiters).await;

    assert_eq!(reader.await.unwrap(), 1);
    assert!(older_events.try_recv().is_err());
}

/// Rollout of the Codex thread `thread`, whose last request read 250,000
/// tokens `minutes_ago`, and after it the estimate Codex writes when a
/// compaction finishes
fn write_rollout(route: &OriginRoute, thread: &str, minutes_ago: i64, compacted: bool) {
    use crate::callback::stale_context::codex_rollout::{rollout, token_count};

    let now = chrono::Utc::now();
    let mut lines = vec![token_count(
        now - chrono::TimeDelta::minutes(minutes_ago),
        249_000,
        1_000,
    )];
    if compacted {
        let mut estimate = token_count(now, 0, 0);
        estimate["payload"]["info"]["last_token_usage"]["total_tokens"] = 24_740.into();
        lines.push(estimate);
    }
    let home = PathBuf::from(&route.callback.env.home);
    rollout(&home, thread, &lines);
}

/// WebSocket payloads the fake T3 server received
fn dispatched_payloads(server: &FakeT3Server) -> Vec<serde_json::Value> {
    server
        .requests()
        .iter()
        .filter(|request| request.method == "WS")
        .map(|request| {
            serde_json::from_str::<serde_json::Value>(&request.body).unwrap()["payload"].clone()
        })
        .collect()
}

/// Native Codex thread that T3 resumes an imported thread in, after the
/// thread it was imported with
const RESUMED_CODEX_THREAD: &str = "01a1b8ed-bad7-79b0-a505-6a4fa4605789";

#[tokio::test]
async fn codex_thread_past_its_prompt_cache_waits_in_the_inbox_for_its_compaction() {
    compaction_holds_the_event_until_it_lands(false).await;
}

#[tokio::test]
async fn imported_codex_thread_waits_for_the_compaction_of_the_thread_t3_resumed() {
    compaction_holds_the_event_until_it_lands(true).await;
}

/// Deliver an event to a T3 Codex thread past its prompt cache, which T3
/// compacts first
///
/// An `imported` T3 thread maps the route's thread through the copied session
/// table, and T3 runs it in [`RESUMED_CODEX_THREAD`], whose rollout is the one
/// that shows the compaction; the imported rollout stays cold
async fn compaction_holds_the_event_until_it_lands(imported: bool) {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let dispatched = || {
        FakeResponse::WebSocket(vec![rpc_exit(
            serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
        )])
    };
    let server = FakeT3Server::start(
        Some(2),
        vec![ticket(), dispatched(), ticket(), dispatched()],
    );
    let (_dir, home, mut route) =
        fixture("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HOME/commands\"\nexit 0\n");
    let pid = i32::try_from(std::process::id()).unwrap();
    let route_thread = route.thread.to_string();
    let (commands, compacted_thread) = if imported {
        let userdata = configure_t3(&mut route, &server.origin, pid);
        V2State::create(&userdata.join("statev2.sqlite"))
            .thread(T3_THREAD_ID, "Imported thread", false)
            .legacy("codex", "threadId", &route_thread, T3_THREAD_ID)
            .native("codex", RESUMED_CODEX_THREAD, T3_THREAD_ID);
        write_rollout(&route, &route_thread, 300, false);
        let commands = PathBuf::from(&route.callback.env.home).join("commands");
        (commands, RESUMED_CODEX_THREAD.to_string())
    } else {
        (
            configure_t3_codex(&mut route, &server.origin, pid),
            route_thread,
        )
    };
    write_rollout(&route, &compacted_thread, 120, false);
    let mut persisted = Store::open(&home.db_path()).unwrap();
    persisted.insert_origin_route(&route).unwrap();
    persisted
        .accept_inbound_event(&event(&route, 1, true))
        .unwrap();
    drop(persisted);

    let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (callback, callback_handle) = CallbackActor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.unwrap(),
            door: ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    let delivery = || {
        Store::open(&home.db_path())
            .unwrap()
            .inbound_events(route.task)
            .unwrap()[0]
            .delivery
            .clone()
    };
    let run_inbox = || async {
        let waiters = WaiterRegistry::spawn(None).await.unwrap();
        dispatch_inbox(
            store.clone(),
            home.clone(),
            route.task,
            callback.clone(),
            waiters,
        )
        .await
        .unwrap()
    };

    run_inbox().await;
    // T3 keeps a queued turn only in memory, so the event waits in the inbox
    assert!(
        matches!(delivery(), DeliveryState::AwaitingThread { .. }),
        "{:?}",
        delivery()
    );
    write_rollout(&route, &compacted_thread, 120, true);
    run_inbox().await;

    assert!(matches!(delivery(), DeliveryState::Delivered { .. }));
    // T3 owns the thread, so the event never went through `codex queue`
    assert!(!commands.exists());
    let payloads = dispatched_payloads(&server);
    assert_eq!(payloads.len(), 2);
    assert_eq!(payloads[0]["text"], "/compact");
    assert_eq!(payloads[0]["threadId"], T3_THREAD_ID);
    assert!(
        payloads[1]["text"]
            .as_str()
            .unwrap()
            .contains("HOMEBASED_EVENT")
    );
    // the compacted thread has a fresh cache and nothing running
    assert_eq!(payloads[1]["dispatchMode"]["type"], "start_immediately");

    callback.stop(None);
    callback_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[test]
fn idle_compaction_compacts_a_waiting_codex_thread_before_its_cache_lapses() {
    idle_compaction_compacts(false);
}

#[test]
fn idle_compaction_reads_the_thread_t3_resumed_once_the_imported_rollout_is_gone() {
    idle_compaction_compacts(true);
}

/// Scan a waiting T3 Codex thread whose prompt cache is about to lapse, which
/// T3 compacts
///
/// An `imported` T3 thread maps the route's thread through the copied session
/// table, whose rollout no longer exists, and runs in [`RESUMED_CODEX_THREAD`]
fn idle_compaction_compacts(imported: bool) {
    let ticket = || FakeResponse::http(200, &serde_json::json!({ "ticket": "fake-ticket" }));
    let dispatched = || {
        FakeResponse::WebSocket(vec![rpc_exit(
            serde_json::json!({ "_tag": "Success", "value": { "sequence": 3 } }),
        )])
    };
    let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
    let (_dir, home, mut route) = fixture("#!/bin/sh\nexit 0\n");
    let pid = i32::try_from(std::process::id()).unwrap();
    let session = if imported {
        let userdata = configure_t3(&mut route, &server.origin, pid);
        // settled, so only the task still reporting to the imported thread
        // marks it as one that runs again
        V2State::create(&userdata.join("statev2.sqlite"))
            .thread(T3_THREAD_ID, "Imported thread", false)
            .payload(T3_THREAD_ID, &settled_payload())
            .legacy("codex", "threadId", &route.thread.to_string(), T3_THREAD_ID)
            .native("codex", RESUMED_CODEX_THREAD, T3_THREAD_ID);
        RESUMED_CODEX_THREAD.to_string()
    } else {
        let userdata = configure_t3(&mut route, &server.origin, pid);
        V2State::create(&userdata.join("statev2.sqlite"))
            .thread(T3_THREAD_ID, "V2 thread", false)
            .payload(T3_THREAD_ID, &settled_payload())
            .native("codex", &route.thread.to_string(), T3_THREAD_ID);
        route.thread.to_string()
    };
    write_rollout(&route, &session, 56, false);
    let mut store = Store::open(&home.db_path()).unwrap();
    store.insert_origin_route(&route).unwrap();

    let log = home.compaction_log_path();
    scan(
        &idle_index(&route, store.waiting_threads().unwrap(), &[]),
        Attempts::new(),
        &log,
    );

    let payloads = dispatched_payloads(&server);
    assert_eq!(payloads.len(), 1, "{payloads:?}");
    assert_eq!(payloads[0]["text"], "/compact");
    assert_eq!(payloads[0]["threadId"], T3_THREAD_ID);
    let logged: serde_json::Value =
        serde_json::from_str(std::fs::read_to_string(&log).unwrap().trim()).unwrap();
    assert_eq!(logged["provider"], "codex");
    assert_eq!(logged["session"], session);
    assert_eq!(logged["tokens"], 250_000);
    assert_eq!(logged["trigger"], "idle");
}
