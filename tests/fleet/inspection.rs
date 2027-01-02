//! Task inspection across machines: local rows, routes, and proxies

use super::{
    Daemon, add_peer, inspect_cli, post_execution, remote_spec, seed_inspection_row,
    seed_origin_route, wait_for_probe, wait_until,
};
use homebased::domain::{ProcessStatus, TaskId};
use homebased::events::EventPayload;
use homebased::fleet::http::ClusterClient;
use homebased::store::Store;
use homebased::submission::{ExecutionRecord, SubmissionState};
use serde_json::Value;
use std::fs;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread")]
async fn inspection_uses_local_row_before_unavailable_peers() {
    let local = Daemon::start("inspect-local", true);
    let mut peer = Daemon::start("inspect-offline", true);
    wait_for_probe(&peer.address()).await;
    add_peer(&local, &peer);
    peer.stop();
    let task = TaskId::new();
    seed_inspection_row(&local, task);
    let (ok, show) = inspect_cli(&local, "show", task);
    assert!(ok, "{show}");
    assert_eq!(show["status"], "queued");
    assert_eq!(show["found_on"], local.machine_id().to_string());
    let (ok, log) = inspect_cli(&local, "log", task);
    assert!(ok, "{log}");
    assert_eq!(log["log"], "saved-output\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn third_machine_proxies_executor_detail_and_log() {
    let viewer = Daemon::start("inspect-viewer", true);
    let origin = Daemon::start("inspect-origin", true);
    let executor = Daemon::start("inspect-executor", true);
    wait_for_probe(&origin.address()).await;
    wait_for_probe(&executor.address()).await;
    add_peer(&viewer, &origin);
    add_peer(&viewer, &executor);
    let task = TaskId::new();
    let spec = remote_spec(&executor, vec!["/bin/echo", "third-machine-log"]);
    seed_origin_route(&origin, &executor, task, &spec);
    let (status, body) = post_execution(
        &executor,
        &origin,
        task,
        &serde_json::to_value(spec).unwrap(),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(wait_until(Duration::from_secs(10), || executor
        .home
        .join("tasks")
        .join(task.to_string())
        .join("output.log")
        .exists()));
    let (ok, show) = inspect_cli(&viewer, "show", task);
    assert!(ok, "{show}");
    assert_eq!(show["execution_machine"], executor.machine_id().to_string());
    assert_eq!(show["origin_machine"], origin.machine_id().to_string());
    assert_eq!(show["found_on"], executor.machine_id().to_string());
    assert_eq!(show["availability"], "available");
    // neither this viewer nor the executor owns the origin's wait list
    assert!(show.get("waiting_events").is_none(), "{show}");
    let (ok, log) = inspect_cli(&viewer, "log", task);
    assert!(ok, "{log}");
    assert!(log["log"].as_str().unwrap().contains("third-machine-log"));
    let output = viewer
        .cmd()
        .args(["--json", "task", "log", &task.to_string(), "--tail", "1"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let tail: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(tail["log"], "third-machine-log");
}

#[tokio::test(flavor = "multi_thread")]
async fn route_cache_survives_offline_executor_without_invented_unknown_status() {
    use std::num::NonZeroU64;

    let origin = Daemon::start("cache-origin", true);
    let mut executor = Daemon::start("cache-executor", true);
    wait_for_probe(&executor.address()).await;
    add_peer(&origin, &executor);
    let task = TaskId::new();
    let spec = remote_spec(&executor, vec!["/bin/echo", "no-run"]);
    seed_origin_route(&origin, &executor, task, &spec);
    let event = homebased::events::TaskEvent {
        task,
        seq: NonZeroU64::new(1).unwrap(),
        origin_machine: origin.machine_id(),
        execution_machine: executor.machine_id(),
        payload: EventPayload::State {
            status: ProcessStatus::Running,
        },
    };
    Store::open(&origin.home.join(homebased::home::DB_NAME))
        .unwrap()
        .accept_inbound_event(&event)
        .unwrap();
    executor.stop();
    let (ok, unknown) = inspect_cli(&origin, "show", task);
    assert!(ok, "{unknown}");
    assert!(unknown["status"].is_null());
    assert_eq!(unknown["submission"]["type"], "acceptance_unknown");
    assert_eq!(unknown["availability"], "executor_unavailable");
    assert!(unknown["last_update"].as_str().is_some());
    Store::open(&origin.home.join(homebased::home::DB_NAME))
        .unwrap()
        .resolve_origin_route(task, SubmissionState::Accepted)
        .unwrap();
    let (ok, cached) = inspect_cli(&origin, "show", task);
    assert!(ok, "{cached}");
    assert_eq!(cached["status"], "running");
    let (ok, log) = inspect_cli(&origin, "log", task);
    assert!(!ok);
    assert_eq!(log["error"]["code"], "task_unavailable");
}

#[tokio::test(flavor = "multi_thread")]
async fn inspection_distinguishes_complete_negative_from_offline_gap() {
    let mut viewer = Daemon::start("negative-viewer", true);
    let mut peer = Daemon::start("negative-peer", true);
    wait_for_probe(&peer.address()).await;
    viewer.stop();
    let mut config = fs::OpenOptions::new()
        .append(true)
        .open(&viewer.config)
        .unwrap();
    use std::io::Write;
    writeln!(
        config,
        "[[fleet.machines]]\naddress = \"{}\"",
        peer.address()
    )
    .unwrap();
    viewer.restart();
    add_peer(&viewer, &peer);
    let task = TaskId::new();
    let (ok, absent) = inspect_cli(&viewer, "show", task);
    assert!(!ok);
    assert_eq!(absent["error"]["code"], "task_not_found");
    let peer_id = peer.machine_id();
    peer.stop();
    let (ok, incomplete) = inspect_cli(&viewer, "show", task);
    assert!(!ok);
    assert_eq!(incomplete["error"]["code"], "cluster_lookup_incomplete");
    assert_eq!(incomplete["error"]["retryable"], true);
    assert_eq!(
        incomplete["error"]["input"]["unchecked"][0],
        peer_id.to_string()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn inspection_retains_rejection_and_compact_accepted_state() {
    let viewer = Daemon::start("identity-viewer", true);
    let executor = Daemon::start("identity-executor", true);
    wait_for_probe(&executor.address()).await;
    add_peer(&viewer, &executor);
    let rejected = TaskId::new();
    Store::open(&executor.home.join(homebased::home::DB_NAME))
        .unwrap()
        .reject_execution(&homebased::submission::RejectionTombstone {
            task: rejected,
            origin_machine: viewer.machine_id(),
            execution_machine: executor.machine_id(),
            reason: "abandoned_before_acceptance".into(),
        })
        .unwrap();
    let (ok, show) = inspect_cli(&viewer, "show", rejected);
    assert!(ok, "{show}");
    assert_eq!(show["reason"], "abandoned_before_acceptance");
    let (ok, log) = inspect_cli(&viewer, "log", rejected);
    assert!(!ok);
    assert_eq!(log["error"]["code"], "task_not_started");
    let accepted = TaskId::new();
    let spec = remote_spec(&executor, vec!["/bin/echo", "done"]);
    Store::open(&executor.home.join(homebased::home::DB_NAME))
        .unwrap()
        .accept_execution(&ExecutionRecord {
            task: accepted,
            origin_machine: viewer.machine_id(),
            execution_machine: executor.machine_id(),
            spec,
            state: ProcessStatus::Succeeded,
        })
        .unwrap();
    let (ok, show) = inspect_cli(&viewer, "show", accepted);
    assert!(ok, "{show}");
    assert_eq!(show["status"], "succeeded");
    assert_eq!(show["detail_available"], false);
    let (ok, log) = inspect_cli(&viewer, "log", accepted);
    assert!(!ok);
    assert_eq!(log["error"]["code"], "task_unavailable");
}

#[tokio::test(flavor = "multi_thread")]
async fn inspection_detects_conflicting_executor_claims() {
    let viewer = Daemon::start("conflict-viewer", true);
    let first = Daemon::start("conflict-first", true);
    let second = Daemon::start("conflict-second", true);
    wait_for_probe(&first.address()).await;
    wait_for_probe(&second.address()).await;
    add_peer(&viewer, &first);
    add_peer(&viewer, &second);
    let task = TaskId::new();
    seed_inspection_row(&first, task);
    seed_inspection_row(&second, task);
    let (ok, show) = inspect_cli(&viewer, "show", task);
    assert!(!ok);
    assert_eq!(show["error"]["code"], "cluster_task_conflict");
    let (ok, log) = inspect_cli(&viewer, "log", task);
    assert!(!ok);
    assert_eq!(log["error"]["code"], "cluster_task_conflict");
}

#[tokio::test(flavor = "multi_thread")]
async fn inspection_follows_route_to_executor_outside_peer_snapshot() {
    let viewer = Daemon::start("route-viewer", true);
    let origin = Daemon::start("route-origin", true);
    let executor = Daemon::start("route-executor", true);
    wait_for_probe(&origin.address()).await;
    wait_for_probe(&executor.address()).await;
    add_peer(&origin, &executor);
    add_peer(&viewer, &origin);
    let task = TaskId::new();
    let spec = remote_spec(&executor, vec!["/bin/echo", "saved-output"]);
    seed_origin_route(&origin, &executor, task, &spec);
    seed_inspection_row(&executor, task);
    let route_path = format!(
        "/v1/cluster/origin/tasks/{task}?api_version=1&destination_machine={}",
        origin.machine_id()
    );
    let response = ClusterClient::default()
        .get(&origin.address(), &route_path)
        .await
        .unwrap();
    let route: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response.status.as_u16(), 200);
    assert!(route["origin"].get("callback").is_none());
    assert!(route["origin"].get("spec").is_none());
    let wrong = route_path.replace(
        &origin.machine_id().to_string(),
        &viewer.machine_id().to_string(),
    );
    let response = ClusterClient::default()
        .get(&origin.address(), &wrong)
        .await
        .unwrap();
    assert_eq!(response.status.as_u16(), 409);
    let mismatch_text = String::from_utf8_lossy(&response.body);
    assert!(
        !mismatch_text.contains(&origin.machine_id().to_string()),
        "machine_identity_mismatch must not echo the local machine UUID: {mismatch_text}"
    );
    let (ok, show) = inspect_cli(&viewer, "show", task);
    assert!(ok, "{show}");
    assert_eq!(show["found_on"], executor.machine_id().to_string());
    let (ok, log) = inspect_cli(&viewer, "log", task);
    assert!(ok, "{log}");
    assert_eq!(log["log"], "saved-output\n");

    // continuation pages against an origin-hinted executor reuse the verified hint
    // and still succeed even after the origin goes offline
    let mut origin = origin;
    origin.stop();
    let cont = viewer
        .cmd()
        .args([
            "--json",
            "task",
            "log",
            &task.to_string(),
            "--offset",
            "6",
            "--limit",
            "7",
        ])
        .output()
        .unwrap();
    assert!(
        cont.status.success(),
        "{}",
        String::from_utf8_lossy(&cont.stderr)
    );
    let cont_body: Value = serde_json::from_slice(&cont.stdout).unwrap();
    assert_eq!(cont_body["log"], "output\n");
    assert_eq!(cont_body["origin_machine"], origin.machine_id().to_string());
    assert_eq!(
        cont_body["execution_machine"],
        executor.machine_id().to_string()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn inspection_detects_disagreeing_origin_routes() {
    let viewer = Daemon::start("route-conflict-viewer", true);
    let first = Daemon::start("route-conflict-first", true);
    let second = Daemon::start("route-conflict-second", true);
    wait_for_probe(&first.address()).await;
    wait_for_probe(&second.address()).await;
    add_peer(&viewer, &first);
    add_peer(&viewer, &second);
    let task = TaskId::new();
    let first_spec = remote_spec(&second, vec!["/bin/echo", "first"]);
    let second_spec = remote_spec(&first, vec!["/bin/echo", "second"]);
    seed_origin_route(&first, &second, task, &first_spec);
    seed_origin_route(&second, &first, task, &second_spec);
    let (ok, show) = inspect_cli(&viewer, "show", task);
    assert!(!ok);
    assert_eq!(show["error"]["code"], "cluster_task_conflict");
}

#[tokio::test(flavor = "multi_thread")]
async fn task_log_never_reads_a_guessed_directory_without_the_socket() {
    let mut daemon = Daemon::start("socket-log", false);
    let task = TaskId::new();
    seed_inspection_row(&daemon, task);
    daemon.stop();
    let (ok, response) = inspect_cli(&daemon, "log", task);
    assert!(!ok);
    assert_eq!(response["error"]["code"], "daemon_unavailable");
}

#[tokio::test(flavor = "multi_thread")]
async fn dashboard_reads_each_fleet_machine_on_its_own() {
    let alpha = Daemon::start("view-alpha", true);
    let beta = Daemon::start("view-beta", true);
    wait_for_probe(&alpha.address()).await;
    wait_for_probe(&beta.address()).await;
    add_peer(&alpha, &beta);
    let alpha_task = TaskId::new();
    seed_inspection_row(&alpha, alpha_task);
    let beta_task = TaskId::new();
    seed_inspection_row(&beta, beta_task);
    let read = async |path: String| -> (u16, Value) {
        let response = ClusterClient::default()
            .get(&alpha.address(), &path)
            .await
            .unwrap();
        let body = serde_json::from_slice(&response.body).unwrap();
        (response.status.as_u16(), body)
    };
    let ids = |list: &Value, field: &str| -> Vec<String> {
        list.as_array()
            .unwrap()
            .iter()
            .map(|entry| entry[field].as_str().unwrap().to_owned())
            .collect()
    };
    let (alpha_id, beta_id) = (
        alpha.machine_id().to_string(),
        beta.machine_id().to_string(),
    );

    // the roster names every machine without reading any of them
    let (status, roster) = read("/v1/fleet/roster".into()).await;
    assert_eq!(status, 200, "{roster}");
    assert_eq!(
        ids(&roster["machines"], "machine"),
        [alpha_id.as_str(), beta_id.as_str()]
    );
    assert!(roster["machines"][0].get("read").is_none(), "{roster}");

    for (machine, task) in [(&beta_id, beta_task), (&alpha_id, alpha_task)] {
        let (status, view) = read(format!("/v1/fleet/tasks?machine={machine}")).await;
        assert_eq!(status, 200, "{view}");
        assert_eq!(ids(&view["machines"], "machine"), [machine.as_str()]);
        assert_eq!(view["machines"][0]["read"]["state"], "online", "{view}");
        let tasks: Vec<String> = view["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["task"]["id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(tasks, [task.to_string()], "{view}");
        assert_eq!(view["tasks"][0]["machine"], machine.as_str(), "{view}");
    }

    let (status, queues) = read(format!("/v1/fleet/queues?machine={beta_id}")).await;
    assert_eq!(status, 200, "{queues}");
    assert_eq!(ids(&queues["machines"], "machine"), [beta_id.as_str()]);
    assert_eq!(ids(&queues["queues"], "machine"), [beta_id.as_str()]);

    let stranger = homebased::machine::MachineId::new();
    let (status, missing) = read(format!("/v1/fleet/tasks?machine={stranger}")).await;
    assert_eq!(status, 404, "{missing}");
    assert_eq!(missing["error"]["code"], "machine_not_found", "{missing}");
}

#[tokio::test(flavor = "multi_thread")]
async fn large_remote_task_log_streams_and_pages_beyond_default_body_limit() {
    let viewer = Daemon::start("biglog-viewer", true);
    let origin = Daemon::start("biglog-origin", true);
    let executor = Daemon::start("biglog-executor", true);
    wait_for_probe(&origin.address()).await;
    wait_for_probe(&executor.address()).await;
    add_peer(&viewer, &origin);
    add_peer(&viewer, &executor);

    let task = TaskId::new();
    let spec = remote_spec(&executor, vec!["/bin/echo", "big-log"]);
    seed_origin_route(&origin, &executor, task, &spec);
    seed_inspection_row(&executor, task);
    let mut big = String::with_capacity(1_600_000);
    big.push_str("START-MARKER\n");
    let line = "abcdefghijklmnopqrstuvwxyz0123456789-payload-line\n";
    while big.len() < 1_500_000 {
        big.push_str(line);
    }
    big.push_str("END-MARKER\n");
    fs::write(
        executor
            .home
            .join("tasks")
            .join(task.to_string())
            .join("output.log"),
        &big,
    )
    .unwrap();

    // human mode streams the full >1.5 MiB log cleanly across bounded chunks
    let full = viewer
        .cmd()
        .args(["task", "log", &task.to_string()])
        .output()
        .unwrap();
    assert!(
        full.status.success(),
        "{}",
        String::from_utf8_lossy(&full.stderr)
    );
    let text = String::from_utf8(full.stdout).unwrap();
    assert_eq!(text.len(), big.len());
    assert!(text.starts_with("START-MARKER\n"));
    assert!(text.ends_with("END-MARKER\n"));

    // json mode returns a bounded first page with cursor metadata, and --offset pages forward
    // while keeping the resolved origin_machine from page 0 intact
    let (ok, page0) = inspect_cli(&viewer, "log", task);
    assert!(ok, "{page0}");
    assert_eq!(page0["has_more"], true, "{page0}");
    assert_eq!(page0["truncated"], true, "{page0}");
    assert_eq!(page0["offset"], 0, "{page0}");
    assert_eq!(page0["total_bytes"], big.len() as u64, "{page0}");
    assert_eq!(page0["origin_machine"], origin.machine_id().to_string());
    assert_eq!(
        page0["execution_machine"],
        executor.machine_id().to_string()
    );
    let next = page0["next_offset"].as_u64().unwrap();
    assert!(next > 0 && next < big.len() as u64, "{page0}");

    let page1_out = viewer
        .cmd()
        .args([
            "--json",
            "task",
            "log",
            &task.to_string(),
            "--offset",
            &next.to_string(),
            "--limit",
            "4096",
        ])
        .output()
        .unwrap();
    assert!(
        page1_out.status.success(),
        "{}",
        String::from_utf8_lossy(&page1_out.stderr)
    );
    let page1: Value = serde_json::from_slice(&page1_out.stdout).unwrap();
    assert_eq!(page1["offset"], next, "{page1}");
    assert_eq!(page1["log"].as_str().unwrap().len(), 4096);
    assert_eq!(page1["has_more"], true, "{page1}");
    assert_eq!(page1["origin_machine"], origin.machine_id().to_string());
    assert_eq!(
        page1["execution_machine"],
        executor.machine_id().to_string()
    );

    // explicit plain-text pages emit exact bytes with no synthetic newline appended
    let slice_a = viewer
        .cmd()
        .args([
            "task",
            "log",
            &task.to_string(),
            "--offset",
            "0",
            "--limit",
            "5",
        ])
        .output()
        .unwrap();
    let slice_b = viewer
        .cmd()
        .args([
            "task",
            "log",
            &task.to_string(),
            "--offset",
            "5",
            "--limit",
            "8",
        ])
        .output()
        .unwrap();
    assert!(slice_a.status.success());
    assert!(slice_b.status.success());
    let mut joined = slice_a.stdout;
    joined.extend_from_slice(&slice_b.stdout);
    assert_eq!(String::from_utf8(joined).unwrap(), "START-MARKER\n");
}
