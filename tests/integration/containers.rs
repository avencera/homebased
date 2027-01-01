//! Container previews and opt-in tests against Docker Engine

use super::{Harness, THREAD, process_is_live, wait_until};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

/// Real Docker CLI and the ID of a pulled busybox image
fn docker_image() -> (PathBuf, String) {
    let docker = which::which("docker").expect("these tests need the docker CLI on PATH");
    let run = |args: &[&str]| {
        let output = Command::new(&docker).args(args).output().unwrap();
        assert!(
            output.status.success(),
            "docker {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    run(&["pull", "--quiet", "busybox:1.37"]);
    let id = run(&["image", "inspect", "--format", "{{.Id}}", "busybox:1.37"]);
    (docker, id.trim().to_owned())
}

fn container_spec(image: &str, script: &str) -> Value {
    json!({
        "api_version": 1,
        "thread": THREAD,
        "name": "docker container test",
        "cwd": std::env::temp_dir(),
        "timeout": "30m",
        "workload": {
            "type": "container",
            "image": image,
            "entrypoint": ["sh", "-c", script],
            "memory": "64m"
        }
    })
}

#[test]
fn container_dry_run_passes_isolation_options_to_docker() {
    use std::os::unix::fs::PermissionsExt;

    let h = Harness::new();
    let docker = h.home.join("docker");
    fs::write(&docker, "#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&docker, fs::Permissions::from_mode(0o755)).unwrap();
    let mut spec = container_spec(&format!("sha256:{}", "a".repeat(64)), "true");
    spec["workload"]["network"] = json!("none");
    spec["workload"]["read_only"] = json!(true);
    spec["workload"]["shm_size"] = json!("16m");
    let path = h.home.join("container.json");
    fs::write(&path, serde_json::to_vec(&spec).unwrap()).unwrap();
    let output = h
        .cmd()
        .env("PATH", &h.home)
        .args(["--json", "task", "submit", "--dry-run", "--spec"])
        .arg(path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let preview: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(preview["spec"]["workload"]["shm_size"], 16 << 20);
    let argv = preview["argv"].as_array().unwrap();
    assert!(argv.windows(2).any(|pair| pair == ["--network", "none"]));
    assert!(argv.iter().any(|arg| arg == "--read-only"));
    assert!(
        argv.windows(2)
            .any(|pair| pair == ["--shm-size", "16777216"])
    );
}

fn container_status(docker: &Path, id: &str) -> Option<String> {
    let output = Command::new(docker)
        .args(["container", "inspect", "--format", "{{.State.Status}}", id])
        .output()
        .unwrap();
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn confirmed_container(show: &Value, exit_code: i64) -> String {
    let evidence = &show["container"]["exit_evidence"];
    assert_eq!(evidence["type"], "confirmed", "{show}");
    assert_eq!(evidence["exit_code"], exit_code, "{show}");
    evidence["container_id"].as_str().unwrap().to_owned()
}

#[test]
#[ignore = "requires Docker Engine; run with just test-docker"]
fn docker_container_isolates_network_and_root_but_keeps_output_writable() {
    let (_, image) = docker_image();
    let h = Harness::new();
    let output = h.home.join("output");
    fs::create_dir(&output).unwrap();
    let mut spec = container_spec(
        &image,
        r#"set -eu
test "$(ls /sys/class/net)" = lo
grep -Eq '^[^ ]+ / [^ ]+ ro(,| )' /proc/mounts
test "$(df -k /dev/shm | awk 'END {print $2}')" = 16384
printf 'done' > /out/result"#,
    );
    spec["workload"]["network"] = json!("none");
    spec["workload"]["read_only"] = json!(true);
    spec["workload"]["shm_size"] = json!("16m");
    spec["workload"]["mounts"] = json!([{ "source": output, "target": "/out" }]);
    let id = h.submit(&spec);
    confirmed_container(&h.wait_status(&id, "succeeded"), 0);
    assert_eq!(fs::read_to_string(output.join("result")).unwrap(), "done");
}

#[test]
#[ignore = "requires Docker Engine; run with just test-docker"]
fn docker_container_task_reports_its_exit_code_and_removes_its_container() {
    let (docker, image) = docker_image();
    let h = Harness::new();
    let id = h.submit(&container_spec(
        &image,
        "echo hello from the container; exit 5",
    ));
    let show = h.wait_status(&id, "failed");
    assert_eq!(show["exit_reason"], json!({ "kind": "exit", "code": 5 }));
    let container = confirmed_container(&show, 5);
    assert_eq!(container_status(&docker, &container), None);
    let log = fs::read_to_string(h.output_log(&id)).unwrap();
    assert!(log.contains("hello from the container"), "{log}");
}

#[test]
#[ignore = "requires Docker Engine; run with just test-docker"]
fn docker_cancel_stops_and_removes_the_container() {
    let (docker, image) = docker_image();
    let h = Harness::new();
    let id = h.submit(&container_spec(
        &image,
        "trap 'exit 7' TERM; sleep 60 & wait",
    ));
    assert!(wait_until(Duration::from_secs(30), || {
        h.show(&id)["container"]["started_at"].is_string()
    }));
    let out = h
        .cmd()
        .args(["--json", "task", "cancel", &id])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let show = h.wait_status(&id, "cancelled");
    let container = confirmed_container(&show, 7);
    assert_eq!(container_status(&docker, &container), None);
}

#[test]
#[ignore = "requires Docker Engine; run with just test-docker"]
fn docker_killed_daemon_and_worker_adopt_the_running_container() {
    let (docker, image) = docker_image();
    let mut h = Harness::new();
    let id = h.submit(&container_spec(
        &image,
        "echo before the restart; sleep 8; echo after the restart",
    ));
    assert!(wait_until(Duration::from_secs(30), || {
        h.show(&id)["container"]["started_at"].is_string()
    }));
    let show = h.show(&id);
    let container = show["container"]["container_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let worker = show["pid"].as_i64().unwrap() as i32;

    // a daemon restart under a service manager can take the worker with it
    h.stop_daemon();
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(worker),
        nix::sys::signal::Signal::SIGKILL,
    )
    .unwrap();
    assert!(wait_until(Duration::from_secs(5), || !process_is_live(
        worker
    )));
    assert_eq!(
        container_status(&docker, &container).as_deref(),
        Some("running"),
        "the container outlives its client and worker"
    );

    h.restart_daemon();
    let show = h.wait_status(&id, "succeeded");
    assert_eq!(confirmed_container(&show, 0), container);
    assert_eq!(container_status(&docker, &container), None);
    let log = fs::read_to_string(h.output_log(&id)).unwrap();
    assert!(log.contains("adopting container"), "{log}");
    assert!(log.contains("after the restart"), "{log}");
    let msgs = h.wait_for_event(&id, "TASK_SUCCEEDED");
    assert_eq!(msgs.len(), 1, "{msgs:?}");
}
