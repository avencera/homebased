//! Dashboard listener, read-only API, and file browser

use super::{
    Harness, dashboard_addr, http_get, http_get_host, http_post_json, http_request, wait_until,
};
use serde_json::{Value, json};
use std::fs;
use std::process::{Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;

#[test]
fn dashboard_off_when_web_listen_unset() {
    let hb = assert_cmd::cargo::cargo_bin("homebased");
    let dir = TempDir::new().unwrap();
    let user_home = dir.path().join("user-home");
    let home = dir.path().join("state");
    fs::create_dir_all(&user_home).unwrap();
    fs::create_dir_all(&home).unwrap();
    let mut child = Command::new(&hb)
        .env_remove("HOMEBASED_WEB_LISTEN")
        .env("HOME", &user_home)
        .args(["daemon", "serve", "--home"])
        .arg(&home)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let sock = home.join("homebased.sock");
    let appeared = wait_until(Duration::from_secs(5), || sock.exists());
    let out = if appeared {
        Some(
            Command::new(&hb)
                .env_remove("HOMEBASED_WEB_LISTEN")
                .env("HOME", &user_home)
                .args(["--json", "daemon", "status", "--home"])
                .arg(&home)
                .output()
                .unwrap(),
        )
    } else {
        None
    };
    let _ = child.kill();
    let _ = child.wait();
    assert!(appeared, "socket did not appear");
    let out = out.expect("status ran");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["socket"], "up", "{status}");
    assert!(status["web"].is_null(), "{status}");
}

#[test]
fn web_listener_serves_read_only_api() {
    let h = Harness::with_dashboard();
    h.set_control("stdout", "line one\nline two\nline three\n");
    let id = h.submit(&Harness::spec("claude", "dashboard"));
    h.wait_status(&id, "succeeded");

    let list = h.cmd().args(["--json", "task", "list"]).output().unwrap();
    assert!(
        list.status.success(),
        "{}",
        String::from_utf8_lossy(&list.stderr)
    );
    let socket_list: Value = serde_json::from_slice(&list.stdout).unwrap();
    assert!(
        socket_list["tasks"][0]["created_at"].is_string(),
        "{socket_list}"
    );

    let addr = dashboard_addr(&h);

    let tasks = http_get(&addr, "/v1/tasks");
    assert_eq!(tasks.status, 200, "{tasks:?}");
    assert!(tasks.content_type_contains("application/json"), "{tasks:?}");
    let body: Value = serde_json::from_str(&tasks.body).unwrap();
    let first = &body["tasks"][0];
    assert_eq!(first["id"], id, "{body}");
    assert!(first["created_at"].is_string(), "{body}");
    assert_eq!(first["timeout_secs"], 2 * 3600, "{body}");
    assert_eq!(
        first["workload"],
        json!({"type": "agent", "agent": "claude", "model": "fable"}),
        "{body}"
    );

    let log = http_get(&addr, &format!("/v1/tasks/{id}/log?tail=1"));
    assert_eq!(log.status, 200, "{log:?}");
    let body: Value = serde_json::from_str(&log.body).unwrap();
    assert_eq!(body["log"], "line three", "{body}");
    assert_eq!(body["truncated"], true, "{body}");

    // mutations stay on the 0600 socket; the TCP router rejects write methods here
    let submit = http_request(&addr, "POST", "/v1/tasks", None, None);
    assert_eq!(submit.status, 405, "{submit:?}");

    let index = http_get(&addr, "/");
    assert!(
        index.status == 200 || index.status == 503,
        "unexpected index status: {index:?}"
    );
    assert!(index.content_type_contains("text/html"), "{index:?}");

    let missing = http_get(&addr, "/v1/nope");
    assert_eq!(missing.status, 404, "{missing:?}");
    let body: Value = serde_json::from_str(&missing.body).unwrap();
    assert_eq!(body["error"]["code"], "not_found", "{body}");
}

#[test]
fn fleet_task_list_pages_from_the_newest_task() {
    let h = Harness::with_dashboard();
    let ids: Vec<String> = (0..3)
        .map(|index| {
            let id = h.submit(&Harness::spec("claude", &format!("page {index}")));
            h.wait_status(&id, "succeeded");
            id
        })
        .collect();
    let addr = dashboard_addr(&h);
    let page = |query: &str| -> Value {
        let response = http_get(&addr, &format!("/v1/fleet/tasks?status=succeeded{query}"));
        assert_eq!(response.status, 200, "{response:?}");
        serde_json::from_str(&response.body).unwrap()
    };
    let listed = |body: &Value| -> Vec<String> {
        body["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["task"]["id"].as_str().unwrap().to_owned())
            .collect()
    };

    let first = page("&limit=2");
    assert_eq!(listed(&first), [ids[2].clone(), ids[1].clone()], "{first}");
    assert_eq!(first["has_more"], true, "{first}");

    let whole = page("&limit=3");
    assert_eq!(listed(&whole).len(), 3, "{whole}");
    assert_eq!(whole["has_more"], false, "{whole}");

    let unlimited = page("");
    assert_eq!(listed(&unlimited).len(), 3, "{unlimited}");
    assert_eq!(unlimited["has_more"], false, "{unlimited}");
}

#[test]
fn dashboard_cancels_a_running_task_from_the_same_origin_only() {
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let h = Harness::with_dashboard();
    h.set_control("sleep", "30");
    let id = h.submit(&Harness::spec("claude", "cancel me"));
    h.wait_status(&id, "running");

    let addr = dashboard_addr(&h);
    let path = format!("/v1/tasks/{id}/cancel");
    let request = |origin: &str| {
        let mut stream = TcpStream::connect(&addr).unwrap();
        write!(
            stream,
            "POST {path} HTTP/1.1\r\nHost: {addr}\r\nOrigin: {origin}\r\n\
             Content-Type: application/json\r\nContent-Length: 2\r\n\
             Connection: close\r\n\r\n{{}}"
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    };

    // another site's page must not stop work through the LAN port
    let foreign = request("http://other.example");
    assert!(foreign.starts_with("HTTP/1.1 403"), "{foreign}");
    assert_eq!(h.show(&id)["status"], "running");

    // an HTTPS proxy that keeps the Host header serves the page from the https origin
    let allowed = request(&format!("https://{addr}"));
    assert!(allowed.starts_with("HTTP/1.1 200"), "{allowed}");
    h.wait_status(&id, "cancelled");

    // cancelling a finished task answers its final status instead of failing
    let again = request(&format!("http://{addr}"));
    assert!(again.starts_with("HTTP/1.1 200"), "{again}");
    assert!(again.contains("\"status\":\"cancelled\""), "{again}");
}

#[test]
fn dashboard_file_browser_and_content_origin() {
    let h = Harness::with_dashboard();
    let addr = dashboard_addr(&h);
    let dir = tempfile::tempdir().unwrap();
    let nested = dir.path().join("nested");
    fs::create_dir(&nested).unwrap();
    let text = nested.join("note.txt");
    fs::write(&text, b"hello files").unwrap();
    let html = nested.join("page.html");
    fs::write(
        &html,
        b"<html><body><a href=\"note.txt\">n</a></body></html>",
    )
    .unwrap();
    let bin = nested.join("blob.bin");
    fs::write(&bin, b"\0\x01\x02\x03binary").unwrap();

    let resolve = http_post_json(
        &addr,
        "/v1/files/resolve",
        &json!({ "path": nested.to_string_lossy() }),
    );
    assert_eq!(resolve.status, 200, "{resolve:?}");
    let resolved: Value = serde_json::from_str(&resolve.body).unwrap();
    assert_eq!(resolved["kind"], "directory");
    let token = resolved["token"].as_str().unwrap();

    let listing = http_get(&addr, &format!("/v1/files/{token}"));
    assert_eq!(listing.status, 200, "{listing:?}");
    let listing_body: Value = serde_json::from_str(&listing.body).unwrap();
    assert!(listing_body["entries"].as_array().unwrap().len() >= 3);

    let origin = http_get(&addr, "/v1/files/origin");
    assert_eq!(origin.status, 200, "{origin:?}");
    let origin_body: Value = serde_json::from_str(&origin.body).unwrap();
    let content_port = origin_body["port"].as_u64().unwrap() as u16;
    assert!(origin_body["https_port"].is_null(), "{origin_body}");
    let content_host = addr.split(':').next().unwrap();
    let content_addr = format!("{content_host}:{content_port}");

    let mirrored = format!("/raw{}", text.to_string_lossy());
    let text_resp = http_get(&content_addr, &mirrored);
    assert_eq!(text_resp.status, 200, "{text_resp:?}");
    assert!(
        text_resp.content_type_contains("text/plain"),
        "{text_resp:?}"
    );
    assert!(
        text_resp.head.contains("content-disposition: inline"),
        "{text_resp:?}"
    );
    assert!(
        text_resp.head.contains("x-content-type-options: nosniff"),
        "{text_resp:?}"
    );
    assert!(
        text_resp
            .head
            .contains("content-security-policy: sandbox; default-src 'none'"),
        "{text_resp:?}"
    );
    assert!(
        text_resp
            .head
            .contains("cross-origin-resource-policy: same-origin"),
        "{text_resp:?}"
    );
    assert!(
        text_resp.head.contains("referrer-policy: no-referrer"),
        "{text_resp:?}"
    );
    assert_eq!(text_resp.body, "hello files");
    assert!(
        !text_resp.head.contains("access-control-allow-origin"),
        "{text_resp:?}"
    );

    let html_resp = http_get(&content_addr, &format!("/raw{}", html.to_string_lossy()));
    assert_eq!(html_resp.status, 200, "{html_resp:?}");
    assert!(
        html_resp.content_type_contains("text/html"),
        "{html_resp:?}"
    );
    assert!(
        html_resp.head.contains("content-disposition: inline"),
        "{html_resp:?}"
    );
    assert!(
        html_resp
            .head
            .contains("content-security-policy: sandbox; default-src 'none'"),
        "{html_resp:?}"
    );

    // signed token round-trip via /v1/files/resolve -> /by-token/{token}
    let resolved_file = http_post_json(
        &addr,
        "/v1/files/resolve",
        &json!({ "path": text.to_string_lossy() }),
    );
    assert_eq!(resolved_file.status, 200, "{resolved_file:?}");
    let file_token = serde_json::from_str::<Value>(&resolved_file.body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let by_token = http_get(&content_addr, &format!("/by-token/{file_token}"));
    assert_eq!(by_token.status, 200, "{by_token:?}");
    assert_eq!(by_token.body, "hello files");
    assert!(
        by_token
            .head
            .contains("content-security-policy: sandbox; default-src 'none'"),
        "{by_token:?}"
    );

    // forged plain-base64 tokens are rejected by both /by-token and /v1/files
    let forged = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        text.to_string_lossy().as_bytes(),
    );
    let forged_content = http_get(&content_addr, &format!("/by-token/{forged}"));
    assert_eq!(forged_content.status, 400, "{forged_content:?}");
    let forged_dir = http_get(&addr, &format!("/v1/files/{forged}"));
    assert_eq!(forged_dir.status, 400, "{forged_dir:?}");

    let bin_resp = http_get(&content_addr, &format!("/raw{}", bin.to_string_lossy()));
    assert_eq!(bin_resp.status, 200, "{bin_resp:?}");
    assert!(
        bin_resp.content_type_contains("application/octet-stream"),
        "{bin_resp:?}"
    );
    assert!(
        bin_resp.head.contains("content-disposition: attachment"),
        "{bin_resp:?}"
    );

    // content origin has no dashboard API
    let leaked = http_get(&content_addr, "/v1/tasks");
    assert_eq!(leaked.status, 404, "{leaked:?}");

    // LAN short names and mDNS reach both origins; public DNS names do not
    let lan_host = http_get_host(&addr, "/v1/status", "code.local");
    assert_eq!(lan_host.status, 200, "{lan_host:?}");
    let short_host = http_get_host(&addr, "/v1/status", "main");
    assert_eq!(short_host.status, 200, "{short_host:?}");
    let bad_host = http_get_host(&addr, "/v1/status", "evil.example");
    assert_eq!(bad_host.status, 400, "{bad_host:?}");
    let bad_content = http_get_host(&content_addr, &mirrored, "evil.example");
    assert_eq!(bad_content.status, 400, "{bad_content:?}");

    assert!(
        !origin.head.contains("access-control-allow-origin"),
        "{origin:?}"
    );
}

/// A port that was free a moment ago, for a config that must name one
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn restart_with_dashboard_config(h: &mut Harness, toml: &str) {
    let config = h.dir.path().join("config.toml");
    fs::write(&config, toml).unwrap();
    h.restart_daemon_with_env(&[("HOMEBASED_CONFIG", config.to_str().unwrap())]);
}

#[test]
fn configured_content_port_is_bound_and_reported_with_its_https_port() {
    let mut h = Harness::with_dashboard();
    let port = free_port();
    let https_port = free_port();
    restart_with_dashboard_config(
        &mut h,
        &format!("[dashboard]\ncontent_port = {port}\ncontent_https_port = {https_port}\n"),
    );
    let addr = dashboard_addr(&h);

    let origin = http_get(&addr, "/v1/files/origin");
    assert_eq!(origin.status, 200, "{origin:?}");
    let body: Value = serde_json::from_str(&origin.body).unwrap();
    assert_eq!(body["port"], port, "{body}");
    assert_eq!(body["https_port"], https_port, "{body}");

    let file = h.dir.path().join("note.txt");
    fs::write(&file, b"fixed port").unwrap();
    let host = addr.split(':').next().unwrap();
    let served = http_get(
        &format!("{host}:{port}"),
        &format!("/raw{}", file.to_string_lossy()),
    );
    assert_eq!(served.status, 200, "{served:?}");
    assert_eq!(served.body, "fixed port");
}

#[test]
fn busy_content_port_leaves_the_origin_off_instead_of_moving() {
    let mut h = Harness::with_dashboard();
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    restart_with_dashboard_config(&mut h, &format!("[dashboard]\ncontent_port = {port}\n"));
    let addr = dashboard_addr(&h);

    // the dashboard itself still serves
    let status = http_get(&addr, "/v1/status");
    assert_eq!(status.status, 200, "{status:?}");
    let origin = http_get(&addr, "/v1/files/origin");
    assert_eq!(origin.status, 500, "{origin:?}");
    drop(held);
}
