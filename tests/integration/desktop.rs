//! The default daemon must reject live tests and attachment without creating a journal

use super::{Harness, THREAD, Value};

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
