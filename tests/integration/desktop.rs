//! The default daemon must reject live tests and attachment without creating a journal

use std::io::Write;
use std::process::Stdio;

use super::{Harness, THREAD, Value};

#[test]
fn type_checks_the_byte_limit_before_decoding() {
    let h = Harness::new();
    for (input, expected) in [("é".repeat(512), 1), ("€".repeat(400), 2)] {
        let mut child = h
            .cmd()
            .args([
                "--json",
                "desktop",
                "type",
                "--frame",
                THREAD,
                "--window",
                &format!("{THREAD}:10"),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let result = child.wait_with_output().unwrap();
        assert_eq!(result.status.code(), Some(expected));
        if expected == 2 {
            assert!(String::from_utf8_lossy(&result.stderr).contains("1024 UTF-8 bytes"));
        } else {
            let response: Value = serde_json::from_slice(&result.stdout).unwrap();
            assert_eq!(response["error"], "disabled");
        }
    }
}

#[test]
fn disabled_desktops_and_operator_boundary() {
    let h = Harness::new();
    for command in ["status", "open", "self-test"] {
        let output = h
            .cmd()
            .env_remove("T3CODE_THREAD_ID")
            .args(["--json", "desktop", command])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        if command == "self-test" {
            assert_eq!(result["check"], "desktop-self-test");
            assert_eq!(result["status"], "disabled");
        } else {
            assert_eq!(result["error"], "disabled");
        }
    }
    for args in [
        vec!["open", THREAD],
        vec!["list", "--host", "fixture"],
        vec!["watch", "--host", "fixture", THREAD],
        vec!["self-test"],
    ] {
        let output = h
            .cmd()
            .env("PATH", &h.home)
            .env("CODEX_THREAD_ID", THREAD)
            .arg("desktop")
            .args(&args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        if args[0] != "open" {
            assert!(String::from_utf8_lossy(&output.stderr).contains("operator terminal"));
        }
    }
    let bridge = h
        .cmd()
        .env("HOMEBASED_TASK_ID", THREAD)
        .arg("desktop-bridge")
        .output()
        .unwrap();
    assert_eq!(bridge.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&bridge.stderr).contains("operator terminal"));
    assert!(!h.home.join("desktops.json").exists());
}
