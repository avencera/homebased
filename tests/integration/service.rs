//! Service install, stop, restart, uninstall, status, and self-update

use super::{Harness, WEB_OFF, event_json, fixture, wait_until};
use homebased::domain::{CallbackStatus, TaskId};
use serde_json::Value;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Command;
use std::thread;
use std::time::Duration;
use tempfile::TempDir;

#[test]
fn stop_refusal_and_yes() {
    let h = Harness::new();
    let spec = Harness::spec("claude", "hold");
    let spec_path = h.home.join("spec.json");
    fs::write(&spec_path, serde_json::to_vec(&spec).unwrap()).unwrap();
    h.set_control("sleep", "20");
    let out = h
        .cmd()
        .args(["--json", "task", "submit", "--spec"])
        .arg(&spec_path)
        .output()
        .unwrap();
    let id = serde_json::from_slice::<Value>(&out.stdout).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(wait_until(Duration::from_secs(5), || h.show(&id)["status"]
        == "running"));
    let pid = h.show(&id)["pid"].as_i64().unwrap() as i32;
    let out = h.cmd().args(["daemon", "stop"]).output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(5),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok());
    let out = h.cmd().args(["daemon", "stop", "--yes"]).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!h.home.join("homebased.sock").exists());
    let msgs = h.queue_messages();
    let last = event_json(msgs.last().unwrap());
    assert_eq!(last["event"], "TASK_CANCELLED", "{msgs:?}");
    assert_eq!(last["task"], id);
    let task = id.parse::<TaskId>().unwrap();
    assert_eq!(
        h.store().task_presentations(&[task]).unwrap()[&task].terminal_callback,
        Some(CallbackStatus::Sent)
    );
}

#[test]
fn stop_ignores_other_home_unit() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let other = h.dir.path().join("other-home");
    fs::create_dir_all(&other).unwrap();
    h.write_host_unit(&other);
    h.clear_supervisor_log();

    let before_pid = h.socket_pid();
    let out = h.cmd().args(["daemon", "stop", "--yes"]).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!h.home.join("homebased.sock").exists());
    assert!(
        h.supervisor_calls().is_empty(),
        "other-home stop must not call the host supervisor: {:?}",
        h.supervisor_calls()
    );
    // reap before kill(0): a zombie still owned by the Child handle looks alive
    if let Some(mut child) = h.daemon.take() {
        assert_eq!(child.id() as u64, before_pid);
        let status = child.wait().unwrap();
        assert!(
            status.success() || status.code().is_some(),
            "standalone stop should have ended the selected daemon: {status}"
        );
    }
}

#[test]
fn restart_ignores_other_home_unit() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let other = h.dir.path().join("other-home");
    fs::create_dir_all(&other).unwrap();
    h.write_host_unit(&other);
    h.clear_supervisor_log();

    let before_pid = h.socket_pid();
    let out = h
        .cmd()
        .args(["daemon", "restart"])
        .env("HARNESS_SUPERVISOR_KEEP_DAEMON", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        wait_until(Duration::from_secs(5), || h
            .home
            .join("homebased.sock")
            .exists()),
        "socket did not return after standalone restart"
    );
    let after_pid = h.socket_pid();
    assert_ne!(
        before_pid, after_pid,
        "standalone restart must spawn a new daemon"
    );
    assert!(
        h.supervisor_calls().is_empty(),
        "other-home restart must not call the host supervisor: {:?}",
        h.supervisor_calls()
    );
    if let Some(mut child) = h.daemon.take() {
        let _ = child.wait();
    }
}

#[test]
fn uninstall_refuses_other_home_unit() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let other = h.dir.path().join("other-home");
    fs::create_dir_all(&other).unwrap();
    h.write_host_unit(&other);
    h.clear_supervisor_log();

    let before_pid = h.socket_pid();
    let unit_path = h.host_unit_path();
    let unit_before = fs::read_to_string(&unit_path).unwrap();
    let out = h
        .cmd()
        .args(["--json", "daemon", "uninstall", "--yes"])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(5),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let err: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(err["error"]["code"], "host_unit_home_mismatch");
    assert_eq!(
        PathBuf::from(err["error"]["input"]["selected"].as_str().unwrap()),
        h.home
    );
    assert_eq!(
        PathBuf::from(err["error"]["input"]["configured"].as_str().unwrap()),
        other
    );
    assert!(
        h.supervisor_calls().is_empty(),
        "refused uninstall must not call the host supervisor: {:?}",
        h.supervisor_calls()
    );
    assert_eq!(fs::read_to_string(&unit_path).unwrap(), unit_before);
    assert!(h.home.join("homebased.sock").exists());
    assert_eq!(h.socket_pid(), before_pid);
    assert!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(before_pid as i32), None).is_ok(),
        "selected daemon must keep running after refused uninstall"
    );
}

#[test]
fn uninstall_refuses_unrecognized_unit() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let unit_path = h.host_unit_path();
    fs::create_dir_all(unit_path.parent().unwrap()).unwrap();
    fs::write(&unit_path, "not a host unit\n").unwrap();
    h.clear_supervisor_log();

    let before_pid = h.socket_pid();
    let out = h
        .cmd()
        .args(["--json", "daemon", "uninstall", "--yes"])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let err: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(err["error"]["code"], "unit_invalid");
    assert!(
        h.supervisor_calls().is_empty(),
        "{:?}",
        h.supervisor_calls()
    );
    assert_eq!(fs::read_to_string(&unit_path).unwrap(), "not a host unit\n");
    assert_eq!(h.socket_pid(), before_pid);
}

#[test]
fn matching_home_stop_uses_supervisor() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    h.write_host_unit(&h.home);
    h.clear_supervisor_log();

    let out = h.cmd().args(["daemon", "stop", "--yes"]).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let calls = h.supervisor_calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    if cfg!(target_os = "linux") {
        assert_eq!(calls[0], "--user stop homebased.service");
    } else if cfg!(target_os = "macos") {
        let uid = nix::unistd::getuid().as_raw();
        assert_eq!(calls[0], format!("bootout gui/{uid}/dev.praveen.homebased"));
    }
    assert!(!h.home.join("homebased.sock").exists());
    if let Some(mut child) = h.daemon.take() {
        let _ = child.wait();
    }
}

#[test]
fn matching_home_uninstall_uses_supervisor_and_removes_unit() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    h.write_host_unit(&h.home);
    h.clear_supervisor_log();
    let unit_path = h.host_unit_path();

    let out = h
        .cmd()
        .args(["daemon", "uninstall", "--yes"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let calls = h.supervisor_calls();
    if cfg!(target_os = "linux") {
        assert_eq!(
            calls,
            [
                "--user stop homebased.service",
                "--user disable --now homebased.service",
                "--user daemon-reload",
            ]
        );
    } else if cfg!(target_os = "macos") {
        let uid = nix::unistd::getuid().as_raw();
        assert_eq!(
            calls,
            [
                format!("bootout gui/{uid}/dev.praveen.homebased"),
                format!("bootout gui/{uid} {}", unit_path.display()),
            ]
        );
    }
    assert!(!unit_path.exists());
    assert!(!h.home.join("homebased.sock").exists());
}

#[test]
fn matching_home_restart_uses_supervisor() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    h.write_host_unit(&h.home);
    h.clear_supervisor_log();

    let before_pid = h.socket_pid();
    let out = h
        .cmd()
        .args(["daemon", "restart"])
        .env("HARNESS_SUPERVISOR_KEEP_DAEMON", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // restart reloads the unit from disk so an updated unit takes effect
    let calls = h.supervisor_calls();
    if cfg!(target_os = "linux") {
        assert_eq!(
            calls,
            ["--user daemon-reload", "--user restart homebased.service"]
        );
    } else if cfg!(target_os = "macos") {
        let uid = nix::unistd::getuid().as_raw();
        assert_eq!(
            calls,
            [
                format!("bootout gui/{uid}/dev.praveen.homebased"),
                format!("bootstrap gui/{uid} {}", h.host_unit_path().display()),
            ]
        );
    }
    // fake restart is a no-op, so the original daemon stays up
    assert_eq!(h.socket_pid(), before_pid);
}

// a unit from a release before `OOMPolicy=continue` kept systemd's `stop`,
// so every task OOM kill in the daemon's cgroup restarted the daemon; the
// first start of a newer binary rewrites the unit from its template, whichever
// binary ran `update`, and leaves the user's drop-ins alone
#[test]
#[cfg(target_os = "linux")]
fn startup_rewrites_a_stale_unit_and_keeps_user_drop_ins() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let unit = h.host_unit_path();
    fs::create_dir_all(unit.parent().unwrap()).unwrap();
    let exec_start = format!(
        "ExecStart=\"/opt/hb/homebased\" daemon serve --home \"{}\"",
        h.home.display()
    );
    let stale = format!(
        "[Unit]\nDescription=homebased task supervisor\nAfter=default.target\n\n\
         [Service]\n{exec_start}\nKillMode=process\nRestart=on-failure\nTimeoutStopSec=15\n\
         Environment=PATH=\"/opt/hb:/usr/bin\"\nEnvironment=HOMEBASED_WEB_LISTEN=0.0.0.0:7677\n\n\
         [Install]\nWantedBy=default.target\n"
    );
    fs::write(&unit, &stale).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&unit, fs::Permissions::from_mode(0o600)).unwrap();
    let drop_in = unit.with_extension("service.d").join("memory-cap.conf");
    fs::create_dir_all(drop_in.parent().unwrap()).unwrap();
    let drop_in_text = "[Service]\nMemoryMax=1G\nOOMPolicy=kill\n";
    fs::write(&drop_in, drop_in_text).unwrap();
    h.clear_supervisor_log();

    h.restart_daemon();

    assert!(
        wait_until(Duration::from_secs(10), || h
            .supervisor_calls()
            .contains(&"--user daemon-reload".to_string())),
        "{:?}",
        h.supervisor_calls()
    );
    assert_eq!(
        fs::read_to_string(&unit).unwrap(),
        format!(
            "[Unit]\nDescription=homebased task supervisor\nAfter=default.target\n\
             StartLimitIntervalSec=60\nStartLimitBurst=10\n\n\
             [Service]\n{exec_start}\nKillMode=process\nOOMPolicy=continue\nRestart=on-failure\n\
             RestartSec=2\nTimeoutStopSec=15\nEnvironment=PATH=\"/opt/hb:/usr/bin\"\n\
             Environment=HOMEBASED_WEB_LISTEN=0.0.0.0:7677\n\n\
             [Install]\nWantedBy=default.target\n"
        )
    );
    assert_eq!(fs::read_to_string(&drop_in).unwrap(), drop_in_text);
    assert_eq!(
        fs::metadata(&unit).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(h.supervisor_calls(), ["--user daemon-reload"]);

    // a current unit is left as is, with no reload
    h.clear_supervisor_log();
    h.restart_daemon();
    thread::sleep(Duration::from_millis(500));
    assert!(
        h.supervisor_calls().is_empty(),
        "{:?}",
        h.supervisor_calls()
    );
}

// `daemon install` runs in its own process; a startup refresh that read the
// unit before an install wrote a newer one must not rename the old copy back
// over it, so both hold the lock beside the unit and refresh re-reads under it
#[test]
#[cfg(target_os = "linux")]
fn startup_refresh_waits_for_the_unit_lock_and_keeps_a_newer_install() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let unit = h.host_unit_path();
    fs::create_dir_all(unit.parent().unwrap()).unwrap();
    let stale = format!(
        "[Service]\nExecStart=/opt/hb/homebased daemon serve --home {}\nKillMode=process\n",
        h.home.display()
    );
    fs::write(&unit, &stale).unwrap();
    let lock = homebased::home::flock_exclusive(
        &unit.with_file_name(".homebased.service.lock"),
        homebased::home::LockMode::Blocking,
    )
    .unwrap();
    h.clear_supervisor_log();

    // the daemon blocks in its startup refresh until the lock is released
    let newer = h.dir.path().join("other-state");
    let installer = {
        let unit = unit.clone();
        let stale = stale.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(1500));
            // the refresh waited rather than rewriting the unit it would read
            let seen = fs::read_to_string(&unit).unwrap();
            let newer_unit = format!(
                "[Service]\nExecStart=/usr/bin/homebased daemon serve --home {}\n\
                 KillMode=process\n",
                newer.display()
            );
            fs::write(&unit, &newer_unit).unwrap();
            drop(lock);
            (seen == stale, newer_unit)
        })
    };
    h.restart_daemon();
    let (waited, newer_unit) = installer.join().unwrap();

    assert!(
        waited,
        "startup refresh rewrote the unit while it was locked"
    );
    assert_eq!(fs::read_to_string(&unit).unwrap(), newer_unit);
    thread::sleep(Duration::from_millis(300));
    assert!(
        h.supervisor_calls().is_empty(),
        "{:?}",
        h.supervisor_calls()
    );
}

// a unit linked from a checkout stays a link to its source
#[test]
#[cfg(target_os = "linux")]
fn startup_leaves_a_symlinked_unit_alone() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let source = h.dir.path().join("dotfiles-homebased.service");
    let stale = format!(
        "[Service]\nExecStart=/opt/hb/homebased daemon serve --home {}\nKillMode=process\n",
        h.home.display()
    );
    fs::write(&source, &stale).unwrap();
    let unit = h.host_unit_path();
    fs::create_dir_all(unit.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&source, &unit).unwrap();
    h.clear_supervisor_log();

    h.restart_daemon();
    thread::sleep(Duration::from_millis(500));

    assert!(
        fs::symlink_metadata(&unit)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read_to_string(&source).unwrap(), stale);
    assert!(
        h.supervisor_calls().is_empty(),
        "{:?}",
        h.supervisor_calls()
    );
}

// another home's unit is not this daemon's to rewrite
#[test]
#[cfg(target_os = "linux")]
fn startup_leaves_another_homes_unit_alone() {
    let mut h = Harness::new();
    h.install_fake_supervisor();
    let other = h.dir.path().join("other-state");
    h.write_host_unit(&other);
    let before = fs::read_to_string(h.host_unit_path()).unwrap();
    h.clear_supervisor_log();

    h.restart_daemon();
    thread::sleep(Duration::from_millis(500));

    assert_eq!(fs::read_to_string(h.host_unit_path()).unwrap(), before);
    assert!(
        h.supervisor_calls().is_empty(),
        "{:?}",
        h.supervisor_calls()
    );
}

#[test]
fn update_dry_run_json() {
    let hb = assert_cmd::cargo::cargo_bin("homebased");
    let dir = TempDir::new().unwrap();
    let dest = dir.path().join("bin");
    let state = dir.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let out = Command::new(&hb)
        .args(["--json", "update", "--dry-run", "--tag", "v0.2.0", "--to"])
        .arg(&dest)
        .arg("--home")
        .arg(&state)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["api_version"], 1);
    assert_eq!(v["tag"], "v0.2.0");
    assert_eq!(v["dry_run"], true);
    assert_eq!(v["restarted"], false);
    assert_eq!(
        v["path"].as_str().unwrap(),
        dest.join("homebased").to_str().unwrap()
    );
    assert!(
        v["url"].as_str().unwrap().contains("homebased-v0.2.0-"),
        "{v}"
    );
    assert!(
        !dest.join("homebased").exists(),
        "dry-run must not write the binary"
    );
}

#[test]
fn update_installs_archive_and_restarts_daemon() {
    use std::os::unix::fs::PermissionsExt;

    let hb = assert_cmd::cargo::cargo_bin("homebased");
    let dir = TempDir::new().unwrap();
    let dest = dir.path().join("bin");
    let state = dir.path().join("state");
    let user_home = dir.path().join("user-home");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&user_home).unwrap();

    let payload = dir.path().join("payload");
    fs::create_dir(&payload).unwrap();
    let fake = payload.join("homebased");
    fs::write(&fake, b"updated-binary\n").unwrap();
    let mut perms = fs::metadata(&fake).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&fake, perms).unwrap();
    let archive = dir.path().join("homebased.tar.gz");
    let tar = Command::new("tar")
        .args([
            "-C",
            payload.to_str().unwrap(),
            "-czf",
            archive.to_str().unwrap(),
            "homebased",
        ])
        .status()
        .unwrap();
    assert!(tar.success());
    let body = fs::read(&archive).unwrap();
    let (base, server) = serve_http_bytes(body);

    let out = Command::new(&hb)
        .env("HOME", &user_home)
        .env("HOMEBASED_WEB_LISTEN", WEB_OFF)
        .env("HOMEBASED_UPDATE_BASE_URL", &base)
        .args(["--json", "update", "--tag", "v9.9.9", "--to"])
        .arg(&dest)
        .arg("--home")
        .arg(&state)
        .output()
        .unwrap();
    let _ = server.join();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["tag"], "v9.9.9");
    assert_eq!(v["restarted"], true);
    assert_eq!(v["dry_run"], false);
    assert_eq!(
        fs::read(dest.join("homebased")).unwrap(),
        b"updated-binary\n"
    );
    assert!(
        state.join("homebased.sock").exists(),
        "daemon did not restart"
    );

    let stop = Command::new(&hb)
        .env("HOME", &user_home)
        .env("HOMEBASED_WEB_LISTEN", WEB_OFF)
        .args(["--json", "daemon", "stop", "--home"])
        .arg(&state)
        .output()
        .unwrap();
    assert!(
        stop.status.success(),
        "{}",
        String::from_utf8_lossy(&stop.stderr)
    );
}

fn serve_http_bytes(body: Vec<u8>) -> (String, thread::JoinHandle<()>) {
    use sha2::{Digest, Sha256};

    let digest: String = Sha256::digest(&body)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        // serve both the archive and its sibling .sha256 checksum asset
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut buf = [0u8; 2048];
            let n = stream.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]);
            let path = request
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .unwrap_or("");
            let response_body = if let Some(stem) = path
                .rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".sha256"))
            {
                format!("{digest}  {stem}.tar.gz\n").into_bytes()
            } else {
                body.clone()
            };
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                response_body.len()
            );
            let _ = stream.write_all(header.as_bytes());
            let _ = stream.write_all(&response_body);
        }
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn install_dry_run_text() {
    let hb = assert_cmd::cargo::cargo_bin("homebased");
    let dir = TempDir::new().unwrap();
    // a private home, so install finds no unit of the developer's to keep a bind from
    let user_home = TempDir::new().unwrap();
    let out = Command::new(&hb)
        .env("HOME", user_home.path())
        .env_remove("HOMEBASED_WEB_LISTEN")
        .env("HOMEBASED_OPENCODE", fixture("fake-opencode"))
        .args(["daemon", "install", "--dry-run", "--home"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    #[cfg(target_os = "linux")]
    {
        assert!(text.contains("KillMode=process"), "{text}");
        assert!(!text.contains("ExecStop"), "{text}");
        assert!(text.contains("ExecStart="), "{text}");
        assert!(text.contains("Environment=PATH="), "{text}");
        assert!(
            // agent paths are quoted so a path with spaces stays one value
            text.contains(&format!(
                "Environment=HOMEBASED_OPENCODE=\"{}\"",
                fixture("fake-opencode").display()
            )),
            "{text}"
        );
    }
    #[cfg(target_os = "macos")]
    {
        assert!(text.contains("<key>AbandonProcessGroup</key>"), "{text}");
        assert!(text.contains("<key>ProgramArguments</key>"), "{text}");
        assert!(text.contains("<key>PATH</key>"), "{text}");
        assert!(
            text.contains("<key>HOMEBASED_OPENCODE</key>")
                && text.contains(&format!(
                    "<string>{}</string>",
                    fixture("fake-opencode").display()
                )),
            "{text}"
        );
    }
    assert!(!text.contains("HOMEBASED_WEB_LISTEN"), "{text}");

    // the installing shell's bind is baked in, and a bad one fails install
    // unset means the dashboard stays off; the unit does not invent a bind
    let out = Command::new(&hb)
        .env("HOME", user_home.path())
        .env("HOMEBASED_WEB_LISTEN", "0.0.0.0:7677")
        .env("HOMEBASED_OPENCODE", fixture("fake-opencode"))
        .args(["daemon", "install", "--dry-run", "--home"])
        .arg(dir.path())
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    #[cfg(target_os = "linux")]
    assert!(
        text.contains("Environment=HOMEBASED_WEB_LISTEN=0.0.0.0:7677"),
        "{text}"
    );
    #[cfg(target_os = "macos")]
    assert!(
        text.contains("<key>HOMEBASED_WEB_LISTEN</key>")
            && text.contains("<string>0.0.0.0:7677</string>"),
        "{text}"
    );

    // a reinstall from a shell without the variable keeps the installed bind
    #[cfg(target_os = "linux")]
    let unit = user_home
        .path()
        .join(".config/systemd/user/homebased.service");
    #[cfg(target_os = "macos")]
    let unit = user_home
        .path()
        .join("Library/LaunchAgents/dev.praveen.homebased.plist");
    fs::create_dir_all(unit.parent().unwrap()).unwrap();
    fs::write(&unit, text.as_bytes()).unwrap();
    let out = Command::new(&hb)
        .env("HOME", user_home.path())
        .env_remove("HOMEBASED_WEB_LISTEN")
        .env("HOMEBASED_OPENCODE", fixture("fake-opencode"))
        .args(["daemon", "install", "--dry-run", "--home"])
        .arg(dir.path())
        .output()
        .unwrap();
    let kept = String::from_utf8_lossy(&out.stdout);
    assert!(kept.contains("0.0.0.0:7677"), "{kept}");

    let out = Command::new(&hb)
        .env("HOME", user_home.path())
        .env("HOMEBASED_WEB_LISTEN", "lan")
        .env("HOMEBASED_OPENCODE", fixture("fake-opencode"))
        .args(["daemon", "install", "--dry-run", "--home"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn daemon_status_reports_socket_down() {
    let mut h = Harness::new();
    let id = h.submit(&Harness::spec("claude", "quick"));
    h.wait_status(&id, "succeeded");
    let out = h
        .cmd()
        .args(["--json", "daemon", "status"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["socket"], "up");

    h.stop_daemon();
    let out = h
        .cmd()
        .args(["--json", "daemon", "status"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["socket"], "down");
    assert_eq!(value["in_flight"], 0);

    let out = h.cmd().args(["daemon", "status"]).output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("socket: down"), "{text}");
}
