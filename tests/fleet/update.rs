//! `homebased update --machine` and `--fleet` send the release to other
//! machines as coalesced tasks that wait for them

use super::{Daemon, dependency_fleet, inspect_cli};
use homebased::dependency::HeldCancellation;
use homebased::domain::TaskId;
use homebased::store::Store;
use homebased::submission::{HeldPhase, SubmissionState};
use serde_json::Value;

/// Run `homebased --json update ...` on `daemon` and return its exit status and JSON
fn update(daemon: &Daemon, args: &[&str]) -> (bool, Value) {
    let output = daemon
        .cmd()
        .current_dir(&daemon.user_home)
        .args(["--json", "update"])
        .args(args)
        .output()
        .unwrap();
    let body = if output.status.success() {
        &output.stdout
    } else {
        &output.stderr
    };
    (
        output.status.success(),
        serde_json::from_slice(body).unwrap_or_else(|err| {
            panic!(
                "{err}: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )
        }),
    )
}

fn only_machine(body: &Value) -> &Value {
    let fleet = body["fleet"].as_array().unwrap();
    assert_eq!(fleet.len(), 1, "{body}");
    &fleet[0]
}

#[test]
fn update_sends_the_release_to_a_fleet_machine_as_a_coalesced_held_task() {
    let (origin, mut executor) = dependency_fleet("fleet-update");
    let current = format!("v{}", env!("CARGO_PKG_VERSION"));

    // a machine already on the tag gets nothing
    let (ok, body) = update(
        &origin,
        &["--machine", "remote-executor", "--tag", &current],
    );
    assert!(ok, "{body}");
    let entry = only_machine(&body);
    assert_eq!(entry["outcome"], "skipped", "{body}");
    assert_eq!(entry["reason"], "already_on_tag", "{body}");
    assert!(
        body.get("path").is_none(),
        "--machine must not touch this machine: {body}"
    );

    // a dry run of the whole Fleet names the machine without sending or installing
    let (ok, body) = update(&origin, &["--fleet", "--dry-run", "--tag", "v99.0.0"]);
    assert!(ok, "{body}");
    assert_eq!(only_machine(&body)["outcome"], "would_send", "{body}");
    assert_eq!(body["restarted"], false, "{body}");

    // an unknown name fails before anything changes
    let (ok, body) = update(&origin, &["--machine", "nowhere", "--tag", "v99.0.0"]);
    assert!(!ok);
    assert_eq!(body["error"]["code"], "machine_not_found", "{body}");

    executor.stop();
    let (ok, body) = update(
        &origin,
        &["--machine", "remote-executor", "--tag", "v99.0.0"],
    );
    assert!(ok, "{body}");
    let entry = only_machine(&body);
    assert_eq!(entry["outcome"], "submitted", "{body}");
    assert_eq!(entry["status"], "held", "{body}");
    let first: TaskId = entry["task"].as_str().unwrap().parse().unwrap();
    let (found, shown) = inspect_cli(&origin, "show", first);
    assert!(found, "{shown}");
    assert_eq!(shown["name"], "homebased update v99.0.0", "{shown}");
    assert_eq!(shown["wait_for_machine"], true, "{shown}");
    assert_eq!(shown["coalesce"], "homebased-update", "{shown}");

    // a newer release replaces the update still waiting for the machine
    let (ok, body) = update(
        &origin,
        &["--machine", "remote-executor", "--tag", "v99.0.1"],
    );
    assert!(ok, "{body}");
    let second: TaskId = only_machine(&body)["task"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let route = Store::open(&origin.home.join(homebased::home::DB_NAME))
        .unwrap()
        .origin_route_by_task(first)
        .unwrap()
        .unwrap();
    assert_eq!(
        route.submission,
        SubmissionState::Held {
            phase: HeldPhase::Cancelled {
                cause: HeldCancellation::Superseded { by: second }
            }
        }
    );
}
