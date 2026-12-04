//! Standing services from config.toml: started at daemon start, restarted
//! after a backoff when they end, replaced when their declaration or program
//! file changes, stopped once config.toml drops them, never stopped by
//! `service stop`, and announced through ntfy when they keep failing

use super::{Harness, process_is_live, wait_until};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// Milliseconds per reconcile tick: the first backoff is three ticks, the
/// cap and the healthy reset sixty
const TICK_MS: u64 = 100;

impl Harness {
    /// Restart the daemon with `toml` as its config.toml
    fn with_config(&mut self, toml: &str) {
        let config = self.dir.path().join("config.toml");
        fs::write(&config, toml).unwrap();
        let tick = TICK_MS.to_string();
        self.restart_daemon_with_env(&[
            ("HOMEBASED_CONFIG", config.to_str().unwrap()),
            ("HOMEBASED_TEST_STANDING_TICK_MS", tick.as_str()),
        ]);
    }

    fn json(&self, args: &[&str]) -> Value {
        let out = self.cmd().arg("--json").args(args).output().unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }

    /// The standing service `name` as `status` shows it
    fn standing(&self, name: &str) -> Option<Value> {
        self.json(&["status"])["standing"]
            .as_array()
            .unwrap()
            .iter()
            .find(|service| service["name"] == name)
            .cloned()
    }

    /// Wait until `status` shows `name` as `want` says, and return it
    fn wait_standing(&self, name: &str, want: impl Fn(&Value) -> bool) -> Value {
        let mut last = None;
        let found = wait_until(Duration::from_secs(30), || {
            last = self.standing(name);
            last.as_ref().is_some_and(&want)
        });
        assert!(found, "{name} never got there: {last:?}");
        last.unwrap()
    }

    /// Every run of the standing service `name`, oldest first
    fn runs(&self, name: &str) -> Vec<Value> {
        self.json(&["service", "list", "--ended", "--all-threads"])["services"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|service| service["standing"] == name)
            .cloned()
            .collect()
    }

    fn log(&self, id: &str) -> String {
        self.json(&["service", "log", id])["log"]
            .as_str()
            .unwrap()
            .to_owned()
    }
}

/// Write an executable shell script, replacing any file there with a new one
fn script(path: &Path, body: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let next = path.with_extension("next");
    fs::write(&next, format!("#!/bin/sh\n{body}")).unwrap();
    fs::set_permissions(&next, fs::Permissions::from_mode(0o755)).unwrap();
    // a rename, as an installer does, gives the path a new file
    fs::rename(&next, path).unwrap();
}

fn time(value: &Value) -> DateTime<Utc> {
    value.as_str().unwrap().parse().unwrap()
}

fn pid(view: &Value) -> i32 {
    i32::try_from(view["pid"].as_i64().unwrap()).unwrap()
}

/// An ntfy stand-in that keeps every notice it is sent
fn fake_ntfy() -> (String, Arc<Mutex<Vec<Value>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let notices = Arc::new(Mutex::new(Vec::new()));
    let kept = notices.clone();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            // read until the headers and the whole body are in
            while let Ok(read) = stream.read(&mut buf) {
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..read]);
                let text = String::from_utf8_lossy(&request);
                let Some((head, body)) = text.split_once("\r\n\r\n") else {
                    continue;
                };
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                if body.len() >= length {
                    if let Ok(notice) = serde_json::from_str(body) {
                        kept.lock().unwrap().push(notice);
                    }
                    break;
                }
            }
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        }
    });
    (format!("http://{addr}"), notices)
}

#[test]
fn a_standing_service_runs_until_config_toml_drops_it_and_refuses_service_stop() {
    let mut h = Harness::new();
    fs::create_dir_all(h.user_home.join("watch")).unwrap();
    script(
        &h.user_home.join("bin/watcher"),
        "echo \"greeting=$GREETING cwd=$(pwd) arg=$1\"\nexec sleep 600\n",
    );
    let config = "[services.watcher]\n\
                  command = [\"~/bin/watcher\", \"--flag\"]\n\
                  cwd = \"~/watch\"\n\
                  env = { GREETING = \"hi\" }\n";
    h.with_config(config);

    let view = h.wait_standing("watcher", |view| view["state"] == "running");
    let id = view["service"].as_str().unwrap().to_owned();
    let watcher = pid(&view);
    assert!(process_is_live(watcher));
    assert_eq!(view["restarts"], 0);
    // macOS temp dirs live under the /var -> /private/var symlink, and the
    // script's `pwd` prints the resolved path
    let expected = format!(
        "greeting=hi cwd={} arg=--flag",
        fs::canonicalize(h.user_home.join("watch"))
            .unwrap()
            .display()
    );
    assert!(
        wait_until(Duration::from_secs(5), || h.log(&id).contains(&expected)),
        "{}",
        h.log(&id)
    );

    // it is a service with no owner and no lifetime, under its config name
    let runs = h.runs("watcher");
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["id"], id);
    assert_eq!(runs[0]["owner"], Value::Null);
    assert_eq!(runs[0]["max_secs"], Value::Null);
    let items = h.json(&["ls"])["items"].as_array().unwrap().clone();
    let item = items
        .iter()
        .find(|item| item["kind"] == "standing")
        .unwrap_or_else(|| panic!("{items:?}"));
    assert_eq!(
        (&item["name"], &item["id"], &item["standing"]["pid"]),
        (
            &Value::from("watcher"),
            &Value::from(id.as_str()),
            &Value::from(watcher)
        )
    );
    assert!(
        !items.iter().any(|item| item["kind"] == "service"),
        "a standing service shows once: {items:?}"
    );

    // `service stop` would only see it started again
    let out = h
        .cmd()
        .args(["--json", "service", "stop", &id])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let error: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(error["error"]["code"], "usage", "{error}");
    let message = error["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("[services.watcher]") && message.contains("config.toml"),
        "{message}"
    );
    assert!(process_is_live(watcher));

    // a daemon restart with the same declaration keeps the run
    h.with_config(config);
    thread::sleep(Duration::from_millis(TICK_MS * 10));
    let view = h.wait_standing("watcher", |view| view["state"] == "running");
    assert_eq!(view["service"], id.as_str());
    assert_eq!(pid(&view), watcher);
    assert_eq!(h.runs("watcher").len(), 1);

    // once config.toml drops it, the daemon stops it
    h.with_config("");
    assert!(
        wait_until(Duration::from_secs(20), || h.runs("watcher")[0]["end"]
            == "reconciled"),
        "{:?}",
        h.runs("watcher")
    );
    assert!(wait_until(Duration::from_secs(5), || !process_is_live(
        watcher
    )));
    assert!(
        h.json(&["status"])["standing"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_standing_service_that_ends_restarts_after_a_growing_backoff_and_alerts_once_each_way() {
    let mut h = Harness::new();
    let (ntfy, notices) = fake_ntfy();
    let count = h.user_home.join("runs");
    // the first three runs fail at once, the fourth stays up
    script(
        &h.user_home.join("bin/flaky"),
        &format!(
            "n=$(cat {count} 2>/dev/null || echo 0)\nn=$((n + 1))\necho $n > {count}\n\
             echo \"run $n\"\n[ $n -le 3 ] && exit 3\nexec sleep 600\n",
            count = count.display()
        ),
    );
    h.with_config(&format!(
        "[notify.ntfy]\ntopic = \"standing-test\"\nserver = \"{ntfy}\"\n\
         [services.flaky]\ncommand = [\"~/bin/flaky\"]\n"
    ));

    let view = h.wait_standing("flaky", |view| {
        view["state"] == "running" && view["restarts"] == 3
    });
    let runs = h.runs("flaky");
    assert_eq!(runs.len(), 4, "{runs:?}");
    // each wait is twice the last, from three ticks
    for (index, pair) in runs.windows(2).enumerate() {
        let (ended, next) = (&pair[0], &pair[1]);
        assert_eq!(ended["end"], "not_ready", "{ended}");
        assert_eq!(ended["exit"]["code"], 3, "{ended}");
        let waited = (time(&next["created_at"]) - time(&ended["ended_at"])).num_milliseconds();
        let backoff = i64::try_from((TICK_MS * 3) << index).unwrap();
        assert!(
            waited >= backoff - 5,
            "run {} waited {waited}ms, under its {backoff}ms backoff",
            index + 2
        );
    }
    assert_eq!(runs[3]["id"], view["service"]);
    assert!(h.log(view["service"].as_str().unwrap()).contains("run 4"));

    let titles = || -> Vec<String> {
        notices
            .lock()
            .unwrap()
            .iter()
            .map(|notice| notice["title"].as_str().unwrap_or_default().to_owned())
            .collect()
    };
    assert!(
        wait_until(Duration::from_secs(5), || titles()
            .iter()
            .any(|title| title.contains("flaky keeps failing"))),
        "{:?}",
        titles()
    );

    // a run that stays up resets the count and announces the recovery
    let view = h.wait_standing("flaky", |view| view["restarts"] == 0);
    assert_eq!(view["state"], "running");
    assert!(
        wait_until(Duration::from_secs(5), || titles()
            .iter()
            .any(|title| title.contains("flaky recovered"))),
        "{:?}",
        titles()
    );
    thread::sleep(Duration::from_millis(TICK_MS * 5));
    assert_eq!(titles().len(), 2, "{:?}", titles());
    assert_eq!(h.runs("flaky").len(), 4);
}

#[test]
fn a_standing_service_restarts_when_its_declaration_or_program_file_changes() {
    let mut h = Harness::new();
    let program = h.user_home.join("bin/watcher");
    script(&program, "echo \"v1 $GREETING\"\nexec sleep 600\n");
    let declare = |greeting: &str| {
        format!(
            "[services.watcher]\ncommand = [\"watcher\"]\nenv = {{ GREETING = \"{greeting}\", PATH = \"{}:/usr/bin:/bin\" }}\n",
            program.parent().unwrap().display()
        )
    };
    h.with_config(&declare("a"));
    let first = h.wait_standing("watcher", |view| view["state"] == "running");
    let first_pid = pid(&first);

    // a changed declaration replaces the run at once, with no backoff
    h.with_config(&declare("b"));
    let second = h.wait_standing("watcher", |view| {
        view["state"] == "running" && view["service"] != first["service"]
    });
    let runs = h.runs("watcher");
    assert_eq!(runs.len(), 2, "{runs:?}");
    assert_eq!(runs[0]["end"], "reconciled");
    assert!(
        (time(&runs[1]["created_at"]) - time(&runs[0]["ended_at"])).num_milliseconds() < 2_000,
        "{runs:?}"
    );
    assert!(wait_until(Duration::from_secs(5), || !process_is_live(
        first_pid
    )));
    let second_id = second["service"].as_str().unwrap().to_owned();
    assert!(wait_until(Duration::from_secs(5), || h
        .log(&second_id)
        .contains("v1 b")));
    assert_eq!(second["restarts"], 0);

    // an update that writes a new program file replaces it too
    script(&program, "echo \"v2 $GREETING\"\nexec sleep 600\n");
    let third = h.wait_standing("watcher", |view| {
        view["state"] == "running" && view["service"] != second["service"]
    });
    assert_eq!(h.runs("watcher")[1]["end"], "reconciled");
    let third_id = third["service"].as_str().unwrap().to_owned();
    assert!(
        wait_until(Duration::from_secs(5), || h.log(&third_id).contains("v2 b")),
        "{}",
        h.log(&third_id)
    );
    assert_eq!(h.runs("watcher").len(), 3);
}

#[test]
fn a_standing_service_whose_program_is_missing_backs_off_until_the_file_appears() {
    let mut h = Harness::new();
    let program = h.user_home.join("bin/late");
    h.with_config("[services.late]\ncommand = [\"~/bin/late\"]\n");

    // each start fails before any worker runs, and the backoff grows
    let view = h.wait_standing("late", |view| {
        view["state"] == "backing_off" && view["restarts"].as_u64() >= Some(4)
    });
    assert!(
        view["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains("bin/late")),
        "{view}"
    );
    let runs = h.runs("late");
    assert!(runs.iter().all(|run| run["end"] == "not_ready"), "{runs:?}");

    // the program the failed runs could not find is tried at once, well
    // before the restart that backoff had set
    script(&program, "echo up\nexec sleep 600\n");
    let deadline = time(&view["next_restart_at"]);
    let up = h.wait_standing("late", |view| view["state"] == "running");
    let started = h
        .runs("late")
        .into_iter()
        .find(|run| run["id"] == up["service"])
        .unwrap();
    let early = (deadline - time(&started["created_at"])).num_milliseconds();
    assert!(
        early > i64::try_from(TICK_MS * 5).unwrap(),
        "started {early}ms before its backoff ran out, as if it waited the backoff out"
    );
}

#[test]
fn a_standing_service_that_exits_after_it_is_up_restarts_after_a_backoff() {
    let mut h = Harness::new();
    let count = h.user_home.join("runs");
    // the first run outlives the one-second settle and exits cleanly
    script(
        &h.user_home.join("bin/brief"),
        &format!(
            "n=$(cat {count} 2>/dev/null || echo 0)\nn=$((n + 1))\necho $n > {count}\n\
             [ $n -le 1 ] && {{ sleep 2; exit 0; }}\nexec sleep 600\n",
            count = count.display()
        ),
    );
    h.with_config("[services.brief]\ncommand = [\"~/bin/brief\"]\n");

    let view = h.wait_standing("brief", |view| {
        view["state"] == "running" && view["restarts"] == 1
    });
    let runs = h.runs("brief");
    assert_eq!(runs.len(), 2, "{runs:?}");
    assert_eq!(runs[0]["end"], "exited", "{}", runs[0]);
    assert_eq!(runs[0]["exit"]["code"], 0, "{}", runs[0]);
    assert!(runs[0]["ready_at"].is_string(), "{}", runs[0]);
    let waited = (time(&runs[1]["created_at"]) - time(&runs[0]["ended_at"])).num_milliseconds();
    let backoff = i64::try_from(TICK_MS * 3).unwrap();
    assert!(
        waited >= backoff - 5,
        "waited {waited}ms, under {backoff}ms"
    );
    assert_eq!(runs[1]["id"], view["service"]);
}
