//! Remote tasks that wait on their origin for an offline machine, without a thread

use super::{Daemon, cli_remote_spec, dependency_fleet, inspect_cli, wait_until};
use homebased::dependency::HeldCancellation;
use homebased::domain::{ProcessStatus, TaskId, ThreadId};
use homebased::fleet::advertisement::{MACHINE_PROBE_PATH, ProbedMachine};
use homebased::fleet::http::ClusterClient;
use homebased::fleet::protocol::{ClusterProtocolVersion, ProtocolRange, SUPPORTED_PROTOCOLS};
use homebased::store::Store;
use homebased::submission::{HeldPhase, OriginRoute, RequestId, SubmissionState};
use serde_json::{Value, json};
use std::fs;
use std::time::Duration;

async fn protocol_12_fleet() -> (Daemon, Daemon) {
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    use http::StatusCode;

    let origin = Daemon::start("container-origin", true);
    let executor = Daemon::start("remote-executor", true);
    let peer = executor.address();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let forward = post(
        async |axum::extract::State(peer), uri: http::Uri, Json(body): Json<Value>| {
            let response = ClusterClient::default()
                .post_json(&peer, uri.path(), &body)
                .await
                .unwrap();
            (response.status, response.body)
        },
    );
    let app = Router::new()
        .route(
            MACHINE_PROBE_PATH,
            get(async |axum::extract::State(peer)| {
                let Ok(ProbedMachine::Compatible {
                    mut advertisement, ..
                }) = super::probe(&ClusterClient::default(), &peer, SUPPORTED_PROTOCOLS).await
                else {
                    return Err(StatusCode::SERVICE_UNAVAILABLE);
                };
                advertisement.protocol =
                    ProtocolRange::new(SUPPORTED_PROTOCOLS.min(), ClusterProtocolVersion(12))
                        .unwrap();
                advertisement.addresses.clear();
                Ok(Json(advertisement))
            }),
        )
        .route(homebased::daemon::cluster::READINESS_PATH, forward.clone())
        .route("/v1/cluster/executions", forward.clone())
        .route("/v1/cluster/executions/abandon", forward)
        .with_state(peer);
    tokio::spawn(axum::serve(listener, app).into_future());
    super::add_peer_address(&origin, &address);
    (origin, executor)
}

fn waiting_container(origin: &Daemon, executor: &Daemon) -> Value {
    let mut spec = cli_remote_spec(executor, vec!["/bin/sh", "-c", "true"]);
    spec.thread = ThreadId::DETACHED;
    let mut body = json!({
        "spec": spec,
        "env": { "path": "/bin", "home": origin.user_home },
        "callback_cwd": origin.user_home,
        "wait_for_machine": true,
        "request_id": RequestId::new()
    });
    body["spec"]["workload"] = json!({
        "type": "container", "memory": "64m", "network": "none",
        "image": format!("sha256:{}", "a".repeat(64))
    });
    body
}

async fn submit(origin: &Daemon, body: &Value) -> (http::StatusCode, Value) {
    use http_body_util::{BodyExt, Full};
    use hyper_util::rt::TokioIo;

    let socket = tokio::net::UnixStream::connect(origin.home.join("homebased.sock"))
        .await
        .unwrap();
    let (mut client, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    tokio::spawn(connection);
    let request = http::Request::post("/v1/tasks")
        .header("Host", "localhost")
        .header("Content-Type", "application/json")
        .body(Full::new(bytes::Bytes::from(
            serde_json::to_vec(body).unwrap(),
        )))
        .unwrap();
    let response = client.send_request(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incompatible_container_cannot_replace_waiting_work() {
    let (origin, executor) = protocol_12_fleet().await;
    let gate = origin.user_home.join("gate");
    let mut dependency =
        super::remote_spec(&origin, vec!["/bin/sh", "-c", &super::gate_command(&gate)]);
    dependency.thread = ThreadId::DETACHED;
    let (status, pending) = submit(
        &origin,
        &json!({
            "spec": dependency, "env": { "path": "/bin", "home": origin.user_home }
        }),
    )
    .await;
    assert_eq!(status, 200, "{pending}");
    let mut valid = waiting_container(&origin, &executor);
    valid["spec"]["workload"] = json!({"type":"task", "command":["/bin/sh", "-c", "true"]});
    valid["after"] = json!([task_id(&pending)]);
    valid["coalesce"] = json!("build");
    let (status, held) = submit(&origin, &valid).await;
    assert_eq!(status, 200, "{held}");
    assert_eq!(held["status"], "held");
    let store = Store::open(&origin.home.join(homebased::home::DB_NAME)).unwrap();
    for after in [false, true] {
        let mut replacement = waiting_container(&origin, &executor);
        replacement["coalesce"] = json!("build");
        if after {
            replacement["after"] = valid["after"].clone();
        }
        let (status, error) = submit(&origin, &replacement).await;
        assert_eq!(status, 409, "{error}");
        assert_eq!(error["error"]["code"], "cluster_protocol_incompatible");
        let request = serde_json::from_value(replacement["request_id"].clone()).unwrap();
        assert!(store.origin_route_by_request(request).unwrap().is_none());
        assert_eq!(
            origin_route(&origin, task_id(&held)).submission,
            SubmissionState::Held {
                phase: HeldPhase::Waiting
            }
        );
    }
    fs::write(gate, "").unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovered_replacement_supersedes_an_incompatible_container_without_failure() {
    let (mut origin, mut executor) = protocol_12_fleet().await;
    executor.stop();
    let mut body = waiting_container(&origin, &executor);
    body["coalesce"] = json!("build");
    let (status, held) = submit(&origin, &body).await;
    assert_eq!(status, 200, "{held}");
    assert_eq!(held["status"], "held");
    let older = task_id(&held);
    origin.stop();

    let mut store = Store::open(&origin.home.join(homebased::home::DB_NAME)).unwrap();
    let terms = store.route_terms(older).unwrap().unwrap();
    let mut replacement = store.origin_route_by_task(older).unwrap().unwrap();
    replacement.request = RequestId::new();
    replacement.task = TaskId::new();
    replacement.spec = cli_remote_spec(&executor, vec!["/bin/sh", "-c", "true"]);
    replacement.spec.thread = ThreadId::DETACHED;
    store
        .insert_origin_route_with(&replacement, &terms)
        .unwrap();

    executor.spawn();
    origin.spawn();
    assert!(wait_until(Duration::from_secs(20), || {
        let route = origin_route(&origin, older);
        route.last_settled_seq == 1
            && origin_route(&origin, replacement.task).submission == SubmissionState::Accepted
    }));
    let cause = HeldCancellation::Superseded {
        by: replacement.task,
    };
    assert_eq!(
        origin_route(&origin, older).submission,
        SubmissionState::Held {
            phase: HeldPhase::Cancelled { cause }
        }
    );
    let events = store.inbound_events(older).unwrap();
    assert_eq!(events.len(), 1);
    let homebased::events::EventPayload::Callback { event, state } = &events[0].event.payload
    else {
        panic!("expected a terminal callback");
    };
    assert_eq!(*state, Some(ProcessStatus::Cancelled));
    assert_eq!(event.event, homebased::callback::EventKind::TaskCancelled);
    assert_eq!(event.cancel_reason, Some(cause));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_container_fails_once_when_an_incompatible_executor_returns() {
    let (origin, mut executor) = protocol_12_fleet().await;
    executor.stop();
    let store = Store::open(&origin.home.join(homebased::home::DB_NAME)).unwrap();
    let (status, held) = submit(&origin, &waiting_container(&origin, &executor)).await;
    assert_eq!(status, 200, "{held}");
    assert_eq!(held["status"], "held");
    let task = task_id(&held);
    executor.spawn();
    assert!(wait_until(Duration::from_secs(20), || {
        let route = origin_route(&origin, task);
        matches!(route.submission, SubmissionState::Rejected { .. }) && route.last_settled_seq == 1
    }));
    let (found, shown) = inspect_cli(&origin, "show", task);
    assert!(found, "{shown}");
    assert_eq!(shown["status"], "failed");
    assert_eq!(shown["exit_reason"]["kind"], "spawn_failed");
    assert!(
        shown["exit_reason"]["message"]
            .as_str()
            .unwrap()
            .contains("cluster protocol 12"),
        "{shown}"
    );
    assert!(store.held_routes().unwrap().is_empty());
    let events = store.inbound_events(task).unwrap();
    assert_eq!(events.len(), 1);
    let homebased::events::EventPayload::Callback { event, state } = &events[0].event.payload
    else {
        panic!("expected a terminal callback");
    };
    assert_eq!(*state, Some(ProcessStatus::Failed));
    assert_eq!(event.event, homebased::callback::EventKind::TaskFailed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_protocol_downgrade_preserves_a_launch_that_the_executor_already_accepted() {
    use homebased::submission::{ExecutionRecord, PreAcceptanceRejection};

    let (origin, mut executor) = protocol_12_fleet().await;
    executor.stop();
    let mut store = Store::open(&origin.home.join(homebased::home::DB_NAME)).unwrap();
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let (status, held) = submit(&origin, &waiting_container(&origin, &executor)).await;
        assert_eq!(status, 200, "{held}");
        tasks.push(store.begin_held_launch(task_id(&held)).unwrap());
    }
    let accepted = &tasks[0];
    let missing = tasks[1].task;
    Store::open(&executor.home.join(homebased::home::DB_NAME))
        .unwrap()
        .accept_execution(&ExecutionRecord {
            task: accepted.task,
            origin_machine: accepted.origin_machine,
            execution_machine: accepted.execution_machine,
            spec: accepted.spec.clone(),
            state: ProcessStatus::Succeeded,
        })
        .unwrap();
    executor.spawn();
    assert!(wait_until(Duration::from_secs(20), || store
        .held_routes()
        .unwrap()
        .is_empty()));
    assert_eq!(
        origin_route(&origin, accepted.task).submission,
        SubmissionState::Accepted
    );
    assert!(store.inbound_events(accepted.task).unwrap().is_empty());
    assert_eq!(
        origin_route(&origin, missing).submission,
        SubmissionState::Rejected {
            reason: PreAcceptanceRejection::Abandoned.as_str().into()
        }
    );
    assert_eq!(store.inbound_events(missing).unwrap().len(), 1);
}

fn origin_route(origin: &Daemon, task: TaskId) -> OriginRoute {
    Store::open(&origin.home.join(homebased::home::DB_NAME))
        .unwrap()
        .origin_route_by_task(task)
        .unwrap()
        .unwrap()
}

/// Submit a thread-less command that waits for the executor under one coalesce key
fn submit_waiting(origin: &Daemon, executor: &Daemon, label: &str) -> Value {
    let command = format!("echo {label} >> \"$HOME/ran\"");
    let spec = cli_remote_spec(executor, vec!["/bin/sh", "-c", &command]);
    let mut value = serde_json::to_value(spec).unwrap();
    let object = value.as_object_mut().unwrap();
    object.remove("thread");
    object.insert("wait_for_machine".into(), json!(true));
    object.insert("coalesce".into(), json!("fleet-update"));
    let path = origin._dir.path().join(format!("wait-{label}.json"));
    fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    let output = origin
        .cmd()
        .current_dir(&origin.user_home)
        .args(["--json", "task", "submit", "--spec"])
        .arg(&path)
        .args(["--request-id", &RequestId::new().0.to_string()])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn task_id(response: &Value) -> TaskId {
    response["id"].as_str().unwrap().parse().unwrap()
}

#[test]
fn a_coalesced_task_waits_for_its_machine_and_replaces_the_older_wait() {
    let (origin, mut executor) = dependency_fleet("machine-wait");
    executor.stop();

    let first = submit_waiting(&origin, &executor, "first");
    assert_eq!(first["status"], "held");
    let first = task_id(&first);
    let second = submit_waiting(&origin, &executor, "second");
    assert_eq!(second["status"], "held");
    let second = task_id(&second);

    // the newer submit replaced the older one before either launched
    assert_eq!(
        origin_route(&origin, first).submission,
        SubmissionState::Held {
            phase: HeldPhase::Cancelled {
                cause: HeldCancellation::Superseded { by: second }
            }
        }
    );
    let (found, shown) = inspect_cli(&origin, "show", second);
    assert!(found, "{shown}");
    assert_eq!(shown["status"], "held");
    assert_eq!(shown["wait_for_machine"], true);
    assert_eq!(shown["coalesce"], "fleet-update");

    executor.spawn();
    assert!(
        wait_until(Duration::from_secs(60), || {
            // the origin settled every event of the finished task without a session
            let route = origin_route(&origin, second);
            route
                .last_execution_state
                .is_some_and(|state| state.is_terminal())
                && route.last_settled_seq == route.last_accepted_seq
        }),
        "waiting task never finished after its machine came back: {} {:?}",
        inspect_cli(&origin, "show", second).1,
        fs::read_to_string(executor.user_home.join("ran"))
    );
    assert_eq!(
        inspect_cli(&origin, "show", second).1["status"],
        "succeeded"
    );
    let ran = fs::read_to_string(executor.user_home.join("ran")).unwrap();
    assert_eq!(ran, "second\n");

    // with its machine up, the same submit starts at once instead of holding
    let third = submit_waiting(&origin, &executor, "third");
    assert_ne!(third["status"], "held", "{third}");
    assert!(
        wait_until(Duration::from_secs(30), || fs::read_to_string(
            executor.user_home.join("ran")
        )
        .is_ok_and(|ran| ran == "second\nthird\n")),
        "a task for a reachable machine did not run"
    );
    // no task had a thread, so no agent was woken for any ending
    assert!(!origin.user_home.join("callbacks").exists());
}
