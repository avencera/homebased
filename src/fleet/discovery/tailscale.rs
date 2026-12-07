//! Optional Tailscale peer discovery
//!
//! Queries `tailscaled`'s Unix localapi socket when accessible and falls back
//! to `tailscale status --json` (with a cached CLI path), reporting each online
//! peer's Tailscale IPv4 address on the configured Homebased port. Tailscale
//! does not know whether a peer runs Homebased, so most candidates fail their
//! probe; that is expected and costs one bounded request per peer and round

use std::collections::BTreeMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::path::Path;

#[cfg(unix)]
use bytes::Bytes;
use chrono::Utc;
#[cfg(unix)]
use http_body_util::{BodyExt, Empty, Limited};
#[cfg(unix)]
use hyper::Request;
#[cfg(unix)]
use hyper::client::conn::http1;
#[cfg(unix)]
use hyper_util::rt::TokioIo;
use serde::Deserialize;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::process::Command;
use tokio::task::JoinHandle;
#[cfg(unix)]
use tracing::debug;

use crate::fleet::address::MachineAddress;
use crate::fleet::directory::{Sighting, SightingProvider};
use crate::fleet::discovery::{DiscoveryEvent, DiscoverySender};

/// macOS App Store and standalone builds ship the CLI inside the app bundle
const MACOS_APP_CLI: &str = "/Applications/Tailscale.app/Contents/MacOS/Tailscale";

/// Standard Unix socket paths where `tailscaled` exposes its LocalAPI
#[cfg(target_os = "macos")]
const LOCALAPI_SOCKETS: &[&str] = &[
    "/var/run/tailscaled.socket",
    "/var/run/tailscale/tailscaled.sock",
];

/// Standard Unix socket paths where `tailscaled` exposes its LocalAPI
#[cfg(all(unix, not(target_os = "macos")))]
const LOCALAPI_SOCKETS: &[&str] = &[
    "/var/run/tailscale/tailscaled.sock",
    "/run/tailscale/tailscaled.sock",
];

/// Host header required by `tailscaled`'s LocalAPI DNS-rebinding check
#[cfg(unix)]
const LOCALAPI_HOST: &str = "local-tailscaled.sock";

/// LocalAPI endpoint returning the same `ipnstate.Status` JSON as `tailscale status --json`
#[cfg(unix)]
const LOCALAPI_STATUS_PATH: &str = "/localapi/v0/status";

/// Upper bound on a LocalAPI status JSON response (8 MiB covers thousands of peers)
#[cfg(unix)]
const MAX_STATUS_BODY: usize = 8 * 1024 * 1024;

/// Cached path to the `tailscale` CLI binary for fallback scans
static CLI_PATH_CACHE: CliPathCache = CliPathCache::new();

/// Tailscale timing
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailscaleTimings {
    /// Time between scans
    pub interval: Duration,
    /// Time limit for one Tailscale status read
    pub timeout: Duration,
}

impl Default for TailscaleTimings {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(60),
            timeout: Duration::from_secs(5),
        }
    }
}

/// Running Tailscale scanner
pub struct TailscaleProvider {
    scan: JoinHandle<()>,
}

impl TailscaleProvider {
    /// Start periodic scans that report peers on `port`
    #[must_use]
    pub fn start(port: u16, events: DiscoverySender, timings: TailscaleTimings) -> Self {
        Self {
            scan: tokio::spawn(scan_loop(port, events, timings)),
        }
    }

    /// Stop scanning
    pub fn shutdown(self) {
        self.scan.abort();
    }
}

struct CliPathCache {
    path: Mutex<Option<PathBuf>>,
}

impl CliPathCache {
    const fn new() -> Self {
        Self {
            path: Mutex::new(None),
        }
    }

    fn resolve_with(&self, resolver: impl FnOnce() -> Option<PathBuf>) -> Option<PathBuf> {
        let mut guard = self.path.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(cached) = guard.as_ref() {
            return Some(cached.clone());
        }
        let resolved = resolver();
        if let Some(path) = &resolved {
            *guard = Some(path.clone());
        }
        resolved
    }

    /// Clear the cached path if it still matches `stale`
    fn invalidate(&self, stale: &std::path::Path) {
        let mut guard = self.path.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.as_deref() == Some(stale) {
            *guard = None;
        }
    }
}

async fn scan_loop(port: u16, events: DiscoverySender, timings: TailscaleTimings) {
    // sightings outlive two missed scans so one slow call does not demote a peer
    let ttl = chrono::Duration::from_std(timings.interval * 3).unwrap_or_default();
    loop {
        let reports = match scan(port, timings.timeout).await {
            Ok(addresses) => {
                let expires_at = Utc::now() + ttl;
                addresses
                    .into_iter()
                    .map(|address| DiscoveryEvent::Seen {
                        sighting: Sighting {
                            address,
                            provider: SightingProvider::Tailscale,
                            expires_at,
                        },
                        claim: None,
                    })
                    .collect()
            }
            Err(message) => vec![DiscoveryEvent::ProviderFailed {
                provider: SightingProvider::Tailscale,
                message,
            }],
        };

        for report in reports {
            if events.send(report).await.is_err() {
                return;
            }
        }

        tokio::time::sleep(timings.interval).await;
    }
}

async fn scan(port: u16, timeout: Duration) -> Result<Vec<MachineAddress>, String> {
    #[cfg(unix)]
    let sockets: &[&Path] = &[
        Path::new(LOCALAPI_SOCKETS[0]),
        Path::new(LOCALAPI_SOCKETS[1]),
    ];
    #[cfg(not(unix))]
    let sockets: &[&std::path::Path] = &[];

    scan_with(port, timeout, sockets, &CLI_PATH_CACHE, resolve_cli_path).await
}

async fn scan_with(
    port: u16,
    timeout: Duration,
    sockets: &[&std::path::Path],
    cli_cache: &CliPathCache,
    mut resolver: impl FnMut() -> Option<PathBuf>,
) -> Result<Vec<MachineAddress>, String> {
    let started = Instant::now();
    let mut socket_error: Option<String> = None;

    #[cfg(unix)]
    for socket in sockets {
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(format!("tailscale localapi timed out after {timeout:?}"));
        }
        match fetch_localapi(socket, remaining).await {
            Ok(body) => match parse_status(&body, port) {
                Ok(addresses) => return Ok(addresses),
                Err(err) => {
                    debug!(
                        socket = %socket.display(),
                        error = %err,
                        "Tailscale localapi status parse failed; trying next source"
                    );
                    socket_error = Some(err);
                }
            },
            Err(LocalApiError::Unavailable) => continue,
            Err(LocalApiError::Timeout) => {
                return Err(format!("tailscale localapi timed out after {timeout:?}"));
            }
            Err(LocalApiError::Failed(err)) => {
                debug!(
                    socket = %socket.display(),
                    error = %err,
                    "Tailscale localapi request failed; trying next source"
                );
                socket_error = Some(err);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = sockets;

    let remaining = timeout.saturating_sub(started.elapsed());
    if remaining.is_zero() {
        return Err(
            socket_error.unwrap_or_else(|| format!("tailscale status timed out after {timeout:?}"))
        );
    }

    scan_cli(port, remaining, cli_cache, &mut resolver)
        .await
        .map_err(|cli_err| {
            if let Some(err) = socket_error
                && cli_err == "tailscale CLI not found"
            {
                return err;
            }
            cli_err
        })
}

#[cfg(unix)]
enum LocalApiError {
    /// Socket was absent, inaccessible, or refused connection; try next candidate or CLI
    Unavailable,
    /// Socket connected but the HTTP exchange or response status failed
    Failed(String),
    /// The caller's time limit expired while waiting on the socket
    Timeout,
}

/// Abort a spawned HTTP connection driver when the request finishes or times out
#[cfg(unix)]
struct AbortOnDrop(JoinHandle<()>);

#[cfg(unix)]
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(unix)]
async fn fetch_localapi(socket: &Path, timeout: Duration) -> Result<Bytes, LocalApiError> {
    tokio::time::timeout(timeout, fetch_localapi_inner(socket))
        .await
        .unwrap_or(Err(LocalApiError::Timeout))
}

#[cfg(unix)]
async fn fetch_localapi_inner(socket: &Path) -> Result<Bytes, LocalApiError> {
    let stream = UnixStream::connect(socket)
        .await
        .map_err(|_| LocalApiError::Unavailable)?;
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|err| LocalApiError::Failed(format!("tailscale localapi handshake: {err}")))?;
    let _conn_guard = AbortOnDrop(tokio::spawn(async move {
        let _ = conn.await;
    }));
    let request = Request::builder()
        .method(hyper::Method::GET)
        .uri(LOCALAPI_STATUS_PATH)
        .header(hyper::header::HOST, LOCALAPI_HOST)
        .header(hyper::header::CONNECTION, "close")
        .body(Empty::<Bytes>::new())
        .map_err(|err| LocalApiError::Failed(format!("tailscale localapi request: {err}")))?;
    let response = sender
        .send_request(request)
        .await
        .map_err(|err| LocalApiError::Failed(format!("tailscale localapi send: {err}")))?;
    let status = response.status();
    let body = Limited::new(response.into_body(), MAX_STATUS_BODY)
        .collect()
        .await
        .map_err(|err| {
            if err.is::<http_body_util::LengthLimitError>() {
                LocalApiError::Failed(format!(
                    "tailscale localapi response exceeds {MAX_STATUS_BODY} bytes"
                ))
            } else {
                LocalApiError::Failed(format!("tailscale localapi read body: {err}"))
            }
        })?
        .to_bytes();
    if !status.is_success() {
        let detail = String::from_utf8_lossy(&body);
        let detail = detail.trim();
        let message = if detail.is_empty() {
            format!("tailscale localapi returned HTTP {status}")
        } else {
            format!("tailscale localapi returned HTTP {status}: {detail}")
        };
        return Err(LocalApiError::Failed(message));
    }
    Ok(body)
}

async fn scan_cli(
    port: u16,
    timeout: Duration,
    cli_cache: &CliPathCache,
    resolver: &mut impl FnMut() -> Option<PathBuf>,
) -> Result<Vec<MachineAddress>, String> {
    let started = Instant::now();
    let mut program = cli_cache
        .resolve_with(&mut *resolver)
        .ok_or_else(|| "tailscale CLI not found".to_string())?;

    for attempt in 0..2 {
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(format!("tailscale status timed out after {timeout:?}"));
        }
        let child = Command::new(&program)
            .args(["status", "--json"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output();
        match tokio::time::timeout(remaining, child).await {
            Err(_) => return Err(format!("tailscale status timed out after {timeout:?}")),
            Ok(Err(err))
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) && attempt == 0 =>
            {
                // binary moved, disappeared, or lost execute permission; re-resolve once
                cli_cache.invalidate(&program);
                let Some(fresh) = cli_cache.resolve_with(&mut *resolver) else {
                    return Err("tailscale CLI not found".to_string());
                };
                if fresh == program {
                    return Err(format!("run {}: {err}", program.display()));
                }
                program = fresh;
            }
            Ok(Err(err)) => return Err(format!("run {}: {err}", program.display())),
            Ok(Ok(output)) => {
                if !output.status.success() {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    return Err(format!("tailscale status failed: {}", stderr.trim()));
                }
                return parse_status(&output.stdout, port);
            }
        }
    }

    Err("tailscale CLI not found".to_string())
}

fn resolve_cli_path() -> Option<PathBuf> {
    if let Ok(path) = which::which("tailscale") {
        return Some(path);
    }

    let app = PathBuf::from(MACOS_APP_CLI);
    app.is_file().then_some(app)
}

/// Fields read from Tailscale's status JSON (localapi or `tailscale status --json`).
/// Everything else is ignored: this is another program's output, not a Homebased boundary
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Status {
    #[serde(default)]
    peer: Option<BTreeMap<String, Option<Peer>>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Peer {
    #[serde(default)]
    online: bool,
    #[serde(default, rename = "TailscaleIPs")]
    tailscale_ips: Option<Vec<IpAddr>>,
}

fn parse_status(stdout: &[u8], port: u16) -> Result<Vec<MachineAddress>, String> {
    let status: Status =
        serde_json::from_slice(stdout).map_err(|err| format!("tailscale status JSON: {err}"))?;
    let mut addresses: Vec<MachineAddress> = status
        .peer
        .into_iter()
        .flat_map(BTreeMap::into_values)
        .flatten()
        .filter(|peer| peer.online)
        .filter_map(|peer| {
            peer.tailscale_ips
                .into_iter()
                .flatten()
                .find(IpAddr::is_ipv4)
        })
        .map(|ip| MachineAddress::from_socket(SocketAddr::new(ip, port)))
        .collect();

    addresses.sort();
    addresses.dedup();
    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::{CliPathCache, parse_status, scan_with};

    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    #[cfg(unix)]
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[cfg(unix)]
    use tokio::net::UnixListener;

    const SAMPLE_STATUS: &str = r#"{
        "BackendState": "Running",
        "Self": {
            "HostName": "main",
            "DNSName": "main.example.ts.net.",
            "Online": true,
            "TailscaleIPs": ["100.64.0.1", "fd7a:115c:a1e0::1"]
        },
        "Peer": {
            "nodekey:a": {
                "HostName": "code",
                "DNSName": "code.example.ts.net.",
                "Online": true,
                "TailscaleIPs": ["fd7a:115c:a1e0::2", "100.64.0.2"]
            },
            "nodekey:b": {
                "HostName": "old",
                "DNSName": "old.example.ts.net.",
                "Online": false,
                "TailscaleIPs": ["100.64.0.3"]
            },
            "nodekey:c": {
                "HostName": "v6only",
                "DNSName": "v6only.example.ts.net.",
                "Online": true,
                "TailscaleIPs": ["fd7a:115c:a1e0::4"]
            },
            "nodekey:d": {
                "HostName": "forge",
                "DNSName": "forge.example.ts.net.",
                "Online": true,
                "TailscaleIPs": ["100.64.0.5"]
            }
        }
    }"#;

    #[test]
    fn parses_online_peers_ipv4_only() {
        let addresses = parse_status(SAMPLE_STATUS.as_bytes(), 7677).unwrap();
        let rendered: Vec<String> = addresses.iter().map(ToString::to_string).collect();
        assert_eq!(
            rendered,
            vec!["http://100.64.0.2:7677", "http://100.64.0.5:7677"]
        );
    }

    #[test]
    fn missing_or_null_peer_map_is_empty() {
        assert!(parse_status(b"{}", 7677).unwrap().is_empty());
        assert!(
            parse_status(br#"{"BackendState":"Stopped","Peer":null}"#, 7677)
                .unwrap()
                .is_empty()
        );
        assert!(
            parse_status(
                br#"{"Peer":{"nodekey:a":{"Online":true,"TailscaleIPs":null}}}"#,
                7677
            )
            .unwrap()
            .is_empty()
        );
        assert!(parse_status(b"not json", 7677).is_err());
    }

    #[test]
    fn cli_path_cache_resolves_once_and_supports_invalidation() {
        let cache = CliPathCache::new();
        let calls = AtomicUsize::new(0);
        let first = PathBuf::from("/fake/bin/tailscale");
        let second = PathBuf::from("/opt/bin/tailscale");

        let resolved = cache.resolve_with(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            Some(first.clone())
        });
        assert_eq!(resolved, Some(first.clone()));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // second lookup hits the cache without invoking the resolver
        let cached = cache.resolve_with(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            Some(second.clone())
        });
        assert_eq!(cached, Some(first.clone()));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // invalidating a different path leaves the cached entry intact
        cache.invalidate(&second);
        let still_cached = cache.resolve_with(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            Some(second.clone())
        });
        assert_eq!(still_cached, Some(first.clone()));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // invalidating the cached path forces re-resolution
        cache.invalidate(&first);
        let refreshed = cache.resolve_with(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            Some(second.clone())
        });
        assert_eq!(refreshed, Some(second));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn cli_path_cache_does_not_stick_missing_binary() {
        let cache = CliPathCache::new();
        let calls = AtomicUsize::new(0);

        let missing = cache.resolve_with(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            None
        });
        assert_eq!(missing, None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let installed = PathBuf::from("/usr/bin/tailscale");
        let found = cache.resolve_with(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            Some(installed.clone())
        });
        assert_eq!(found, Some(installed));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[cfg(unix)]
    fn write_fake_cli(dir: &std::path::Path, body: &str) -> PathBuf {
        let path = dir.join("tailscale");
        let script = format!("#!/bin/sh\n{body}\n");
        fs::write(&path, script).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        // wait briefly if another parallel test thread forked while this file was open for writing
        for _ in 0..5 {
            match std::process::Command::new(&path).output() {
                Err(err) if err.raw_os_error() == Some(libc::ETXTBSY) => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                _ => break,
            }
        }
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn localapi_socket_returns_online_peers_without_spawning_cli() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.sock");
        let sock_path = dir.path().join("tailscaled.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(
                req.starts_with("GET /localapi/v0/status HTTP/1.1\r\n"),
                "unexpected request line: {req:?}"
            );
            assert!(
                req.to_ascii_lowercase()
                    .contains("host: local-tailscaled.sock\r\n"),
                "missing localapi Host header: {req:?}"
            );
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                SAMPLE_STATUS.len(),
                SAMPLE_STATUS
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let cache = CliPathCache::new();
        let cli_resolves = AtomicUsize::new(0);
        let addresses = scan_with(
            7677,
            Duration::from_secs(2),
            &[missing.as_path(), sock_path.as_path()],
            &cache,
            || {
                cli_resolves.fetch_add(1, Ordering::SeqCst);
                None
            },
        )
        .await
        .unwrap();

        server.await.unwrap();
        let rendered: Vec<String> = addresses.iter().map(ToString::to_string).collect();
        assert_eq!(
            rendered,
            vec!["http://100.64.0.2:7677", "http://100.64.0.5:7677"]
        );
        assert_eq!(cli_resolves.load(Ordering::SeqCst), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn localapi_timeout_fails_promptly_and_second_socket_recovers_from_http_error() {
        let dir = tempfile::tempdir().unwrap();
        let slow_sock = dir.path().join("slow.sock");
        let slow_listener = UnixListener::bind(&slow_sock).unwrap();

        // accept and hold open without replying
        let _slow_server = tokio::spawn(async move {
            let (_stream, _) = slow_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        let cache = CliPathCache::new();
        let err = scan_with(
            7677,
            Duration::from_millis(100),
            &[slow_sock.as_path()],
            &cache,
            || None,
        )
        .await
        .unwrap_err();
        assert!(err.contains("timed out"), "unexpected error: {err}");

        // HTTP 403 on the first socket still tries a working second socket without CLI
        let err_sock = dir.path().join("err.sock");
        let ok_sock = dir.path().join("ok.sock");
        let err_listener = UnixListener::bind(&err_sock).unwrap();
        let ok_listener = UnixListener::bind(&ok_sock).unwrap();

        let err_server = tokio::spawn(async move {
            let (mut stream, _) = err_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            stream
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });
        let ok_server = tokio::spawn(async move {
            let (mut stream, _) = ok_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                SAMPLE_STATUS.len(),
                SAMPLE_STATUS
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let cli_resolves = AtomicUsize::new(0);
        let addresses = scan_with(
            7677,
            Duration::from_secs(2),
            &[err_sock.as_path(), ok_sock.as_path()],
            &cache,
            || {
                cli_resolves.fetch_add(1, Ordering::SeqCst);
                None
            },
        )
        .await
        .unwrap();
        err_server.await.unwrap();
        ok_server.await.unwrap();
        assert_eq!(addresses.len(), 2);
        assert_eq!(cli_resolves.load(Ordering::SeqCst), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cli_path_cache_recovers_after_permission_denied() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("absent.sock");
        let first_dir = dir.path().join("first");
        let second_dir = dir.path().join("second");
        fs::create_dir_all(&first_dir).unwrap();
        fs::create_dir_all(&second_dir).unwrap();
        let body = format!("printf '%s' '{}'", SAMPLE_STATUS.replace('\n', " "));
        let first_cli = write_fake_cli(&first_dir, &body);
        let second_cli = write_fake_cli(&second_dir, &body);

        let cache = CliPathCache::new();
        let first = scan_with(
            7677,
            Duration::from_secs(2),
            &[missing.as_path()],
            &cache,
            || Some(first_cli.clone()),
        )
        .await
        .unwrap();
        assert_eq!(first.len(), 2);

        // remove execute permission from cached binary; scan invalidates and falls over to second
        fs::set_permissions(&first_cli, fs::Permissions::from_mode(0o644)).unwrap();
        let second = scan_with(
            7677,
            Duration::from_secs(2),
            &[missing.as_path()],
            &cache,
            || Some(second_cli.clone()),
        )
        .await
        .unwrap();
        assert_eq!(second, first);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn falls_back_to_cached_cli_when_socket_missing_or_errors() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("absent.sock");
        let err_sock = dir.path().join("error.sock");
        let listener = UnixListener::bind(&err_sock).unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let body = "access denied";
            let response = format!(
                "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let fake_cli = write_fake_cli(
            dir.path(),
            &format!("printf '%s' '{}'", SAMPLE_STATUS.replace('\n', " ")),
        );
        let cache = CliPathCache::new();
        let cli_resolves = AtomicUsize::new(0);

        // missing socket falls back to CLI and populates the cache
        let first = scan_with(
            7677,
            Duration::from_secs(2),
            &[missing.as_path()],
            &cache,
            || {
                cli_resolves.fetch_add(1, Ordering::SeqCst);
                Some(fake_cli.clone())
            },
        )
        .await
        .unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(cli_resolves.load(Ordering::SeqCst), 1);

        // HTTP 403 from socket falls back to the already-cached CLI without re-resolving
        let second = scan_with(
            7677,
            Duration::from_secs(2),
            &[err_sock.as_path()],
            &cache,
            || {
                cli_resolves.fetch_add(1, Ordering::SeqCst);
                Some(fake_cli.clone())
            },
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(second, first);
        assert_eq!(cli_resolves.load(Ordering::SeqCst), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn socket_http_error_surfaces_when_cli_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let err_sock = dir.path().join("broken.sock");
        let listener = UnixListener::bind(&err_sock).unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let body = "backend unavailable";
            let response = format!(
                "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let cache = CliPathCache::new();
        let err = scan_with(
            7677,
            Duration::from_secs(2),
            &[err_sock.as_path()],
            &cache,
            || None,
        )
        .await
        .unwrap_err();
        server.await.unwrap();
        assert!(err.contains("503"), "expected HTTP 503 error, got: {err}");
    }
}
