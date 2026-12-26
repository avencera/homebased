//! Unified async T3 Code client with daemon-scoped session caching and
//! persistent multiplexed WebSocket RPC
//!
//! In daemon mode ([`install_daemon_client`]), every T3 caller in the process
//! shares one [`T3Client`] keyed by `~/.t3/userdata`: it caches the verified
//! `(server_pid, origin, descriptor)`, bearer session `(session_id, token,
//! expires_at)`, and persistent multiplexed [`WsConnection`]. Sessions refresh
//! lazily on approaching expiry, HTTP/WS `401`/`403` auth rejection, WebSocket
//! drop, or `server-runtime.json` PID/origin rotation, draining any in-flight
//! RPCs before revoking the displaced session. Dropping the
//! [`DaemonClientGuard`] on daemon shutdown closes the socket and revokes the
//! cached session once.
//!
//! Outside the daemon (short-lived CLI commands and isolated unit tests), no
//! shared client is installed so each call or retention pass uses a
//! [`SessionMode::Scoped`] client that closes its socket and revokes its
//! session before returning

use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, OnceLock, Weak, mpsc};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nix::errno::Errno;
use nix::sys::signal::kill;
use nix::unistd::Pid;
use serde::Deserialize;
use serde_json::Value;
use tokio::process::Command as TokioCommand;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::time;

use super::rpc::{CallError, Exit, UpgradeError, WsConnection};
use super::{ApiFailure, ORCHESTRATION_PROTOCOL, T3Env, non_empty_string};
use crate::callback::send_check::SendCheck;
use crate::cleanup::subprocess::{self, SubprocessError, SubprocessOptions};
use crate::http::{self, HttpMethod, HttpRequest, HttpResponse};

// the descriptor read gates live Claude deliveries, so a stalled T3 must not hold them long
pub(super) const DESCRIPTOR_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const CLI_TIMEOUT: Duration = Duration::from_secs(10);
const CLI_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
const CLI_REAP_TIMEOUT: Duration = Duration::from_secs(2);
const CLI_OUTPUT_LIMIT: usize = 64 * 1024;
const REVOKE_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(15 * 60);
const DEFAULT_SESSION_TTL_ARG: &str = "15m";
const DEFAULT_REFRESH_MARGIN: Duration = Duration::from_secs(60);

/// Launcher for the desktop app's bundled CLI, relative to the user's home
///
/// T3 Code `0.1.0` and later desktop apps write it and keep it off PATH so it
/// never shadows another `t3`; `apps/desktop/src/app/DesktopCliShim.ts`
const DESKTOP_CLI_SHIM: &str = ".t3/bin/t3";

/// Additional server-descriptor requirement validated against the exact server
/// receiving each call (for example, retention's minimum purging version)
pub(crate) type ServerCheck = fn(&ServerDescriptor) -> Result<(), String>;

/// Session lifetime policy for a [`T3Client`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionMode {
    /// Cache bearer session and persistent WebSocket across calls until expiry,
    /// auth rejection, runtime rotation, or shutdown
    Cached,
    /// Reuse session and persistent WebSocket within one call or retention
    /// pass, then close and revoke when [`T3Client::shutdown`] runs
    Scoped,
}

/// Verified T3 environment descriptor from `GET /.well-known/t3/environment`
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServerDescriptor {
    /// Orchestration protocol reported by the server (always [`ORCHESTRATION_PROTOCOL`])
    pub(crate) protocol: u32,
    /// Server version string when reported
    pub(crate) server_version: Option<String>,
}

impl ServerDescriptor {
    /// Whether the running server reports at least this stable release
    pub(crate) fn at_least(&self, minimum: (u64, u64, u64)) -> bool {
        let Some(version) = self.server_version.as_deref() else {
            return false;
        };
        let core = version.split_once('+').map_or(version, |(core, _)| core);
        let (release, pre) = match core.split_once('-') {
            Some((release, pre)) => (release, Some(pre)),
            None => (core, None),
        };
        let parts: Vec<Option<u64>> = release
            .split('.')
            .map(|part| {
                part.bytes()
                    .all(|byte| byte.is_ascii_digit())
                    .then(|| part.parse().ok())
                    .flatten()
            })
            .collect();
        let [Some(major), Some(minor), Some(patch)] = parts[..] else {
            return false;
        };
        match (major, minor, patch).cmp(&minimum) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Equal => pre.is_none(),
            std::cmp::Ordering::Less => false,
        }
    }
}

/// Live T3 server identity from `server-runtime.json`
#[derive(Debug, Clone, PartialEq, Eq)]
struct ServerTarget {
    pid: i32,
    origin: String,
}

/// Parsed `server-runtime.json`
#[derive(Debug, Deserialize)]
pub(super) struct RuntimeFile {
    version: u32,
    pub(super) pid: i32,
    pub(super) origin: String,
}

/// Exit result and bounded stdout from one `t3` command
pub(super) struct CliOutput {
    pub(super) success: bool,
    pub(super) stdout: Vec<u8>,
}

/// Why `t3 auth session issue` failed
pub(super) enum IssueError {
    Unavailable(String),
    Changed(String),
}

impl From<IssueError> for ApiFailure {
    fn from(error: IssueError) -> Self {
        match error {
            IssueError::Unavailable(detail) => Self::Unavailable(detail),
            IssueError::Changed(detail) => Self::Changed(detail),
        }
    }
}

/// Newly issued bearer session before it is stored or revoked
pub(super) struct IssuedSession {
    pub(super) cli: T3Cli,
    pub(super) session_id: String,
    pub(super) token: String,
    pub(super) expires_at: Instant,
}

/// The `t3` executable, run with the PATH and HOME that located it
#[derive(Debug, Clone)]
pub(super) struct T3Cli {
    pub(super) executable: PathBuf,
    pub(super) env: T3Env,
    pub(super) timeout: Duration,
}

/// Executable of the running T3 server, when it is the `t3` binary
///
/// The server binary is also the CLI and always matches the server version.
/// The background service starts it from `~/.t3/runtime/versions/<version>/t3`
/// without putting `t3` on PATH. The desktop app instead runs its bundled
/// server under Electron, so its server process is not a `t3` binary; see
/// [`DESKTOP_CLI_SHIM`]
pub(super) fn server_executable(pid: i32) -> Option<PathBuf> {
    let executable = crate::cleanup::executable_path(Pid::from_raw(pid))?;
    let is_t3 = executable.file_name().is_some_and(|name| name == "t3");
    (is_t3 && executable.is_file()).then_some(executable)
}

fn desktop_cli_shim(env: &T3Env) -> Option<PathBuf> {
    let shim = env.home.join(DESKTOP_CLI_SHIM);
    shim.is_file().then_some(shim)
}

impl T3Cli {
    pub(super) fn resolve(env: &T3Env, server_pid: i32) -> Result<Self, String> {
        Self::resolve_with_fallback(env, None, server_pid)
    }

    /// Resolve `t3` using the server binary, desktop shim, `primary.path`, and
    /// finally `fallback.path` (for callbacks whose saved `PATH` includes `t3`
    /// even when the daemon's own `PATH` does not)
    pub(super) fn resolve_with_fallback(
        primary: &T3Env,
        fallback: Option<&T3Env>,
        server_pid: i32,
    ) -> Result<Self, String> {
        if let Some(executable) =
            server_executable(server_pid).or_else(|| desktop_cli_shim(primary))
        {
            return Ok(Self {
                executable,
                env: primary.clone(),
                timeout: CLI_TIMEOUT,
            });
        }
        let cwd =
            std::env::current_dir().map_err(|_| "could not read current directory".to_string())?;
        if let Ok(executable) = which::which_in("t3", Some(&primary.path), &cwd) {
            return Ok(Self {
                executable,
                env: primary.clone(),
                timeout: CLI_TIMEOUT,
            });
        }
        if let Some(caller_env) = fallback
            && caller_env.path != primary.path
            && let Ok(executable) = which::which_in("t3", Some(&caller_env.path), &cwd)
        {
            return Ok(Self {
                executable,
                env: caller_env.clone(),
                timeout: CLI_TIMEOUT,
            });
        }
        Err("t3 is not installed or is not on PATH".to_string())
    }

    /// Run one command asynchronously, killing its process group at the deadline
    pub(super) async fn run_async(&self, label: &str, args: &[&str]) -> Result<CliOutput, String> {
        self.run_with_timeout(label, args, self.timeout).await
    }

    async fn run_with_timeout(
        &self,
        label: &str,
        args: &[&str],
        timeout: Duration,
    ) -> Result<CliOutput, String> {
        // `t3` prefers an inherited `T3CODE_HOME` over `HOME`, so pin it to the
        // user data this client reads; a shell inside T3 Code sets it
        let mut command = TokioCommand::new(&self.executable);
        command
            .args(args)
            .env("PATH", &self.env.path)
            .env("HOME", &self.env.home)
            .env("T3CODE_HOME", self.env.home.join(".t3"));
        let options = SubprocessOptions {
            timeout,
            output_limit: CLI_OUTPUT_LIMIT,
            drain_timeout: CLI_DRAIN_TIMEOUT,
            reap_timeout: CLI_REAP_TIMEOUT,
        };
        let output =
            subprocess::run_bounded(command, options)
                .await
                .map_err(|error| match error {
                    SubprocessError::Spawn(_) => format!("could not start {label}"),
                    SubprocessError::Wait(_) | SubprocessError::Runtime(_) => {
                        format!("could not wait for {label}")
                    }
                    SubprocessError::TimedOut { timeout, .. } => {
                        format!("{label} timed out after {}s", timeout.as_secs_f32())
                    }
                })?;
        Ok(CliOutput {
            success: output.status.success(),
            stdout: output.stdout,
        })
    }

    pub(super) async fn issue_session(
        &self,
        ttl_arg: &str,
        fallback_ttl: Duration,
    ) -> Result<IssuedSession, IssueError> {
        self.issue_session_with_timeout(ttl_arg, fallback_ttl, self.timeout)
            .await
    }

    async fn issue_session_with_timeout(
        &self,
        ttl_arg: &str,
        fallback_ttl: Duration,
        timeout: Duration,
    ) -> Result<IssuedSession, IssueError> {
        let issued_at = Instant::now();
        let output = self
            .run_with_timeout(
                "t3 auth session issue",
                &[
                    "auth",
                    "session",
                    "issue",
                    "--json",
                    "--ttl",
                    ttl_arg,
                    "--label",
                    "homebased",
                ],
                timeout,
            )
            .await
            .map_err(IssueError::Unavailable)?;

        let parsed = serde_json::from_slice::<Value>(&output.stdout);
        let session_id = parsed
            .as_ref()
            .ok()
            .and_then(|value| non_empty_string(value.get("sessionId")));

        // revoke a session that was issued even when the remaining output is unusable
        let revoke_if_issued = |session_id: Option<String>| {
            let cli = self.clone();
            async move {
                if let Some(id) = session_id {
                    cli.revoke_session(&id).await;
                }
            }
        };

        if !output.success {
            revoke_if_issued(session_id).await;
            return Err(IssueError::Unavailable(
                "t3 auth session issue failed".into(),
            ));
        }

        if output.stdout.iter().all(u8::is_ascii_whitespace) {
            revoke_if_issued(session_id).await;
            return Err(IssueError::Changed("t3 token output is empty".into()));
        }

        let value = match parsed {
            Ok(value) => value,
            Err(_) => {
                revoke_if_issued(session_id).await;
                return Err(IssueError::Changed(
                    "t3 token output is not valid JSON".into(),
                ));
            }
        };
        let Some(session_id) = session_id else {
            return Err(IssueError::Changed(
                "t3 token output has no sessionId".into(),
            ));
        };
        if value.get("method").and_then(Value::as_str) != Some("bearer-access-token") {
            self.revoke_session(&session_id).await;
            return Err(IssueError::Changed(
                "t3 token output has an unexpected method".into(),
            ));
        }
        if value.get("scopes").and_then(Value::as_array).is_none() {
            self.revoke_session(&session_id).await;
            return Err(IssueError::Changed(
                "t3 token output has no scopes array".into(),
            ));
        }
        let Some(token) = non_empty_string(value.get("token")) else {
            self.revoke_session(&session_id).await;
            return Err(IssueError::Changed("t3 token output has no token".into()));
        };

        let expires_at = parse_expires_at(value.get("expiresAt"), issued_at, fallback_ttl);
        Ok(IssuedSession {
            cli: self.clone(),
            session_id,
            token,
            expires_at,
        })
    }

    pub(super) async fn revoke_session(&self, session_id: &str) {
        let _ = self
            .run_with_timeout(
                "t3 auth session revoke",
                &["auth", "session", "revoke", session_id],
                REVOKE_TIMEOUT,
            )
            .await;
    }

    pub(super) async fn version(&self) -> Option<String> {
        let output = self.run_async("t3 --version", &["--version"]).await.ok()?;
        if !output.success {
            return None;
        }
        let version = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        (!version.is_empty()).then_some(version)
    }
}

fn parse_expires_at(value: Option<&Value>, issued_at: Instant, fallback_ttl: Duration) -> Instant {
    let Some(raw) = value.and_then(Value::as_str) else {
        return issued_at + fallback_ttl;
    };
    let Ok(parsed) = DateTime::parse_from_rfc3339(raw) else {
        return issued_at + fallback_ttl;
    };
    let remaining = parsed.with_timezone(&Utc).signed_duration_since(Utc::now());
    let Ok(ttl) = remaining.to_std() else {
        return issued_at;
    };
    issued_at + ttl.min(fallback_ttl)
}

pub(super) fn load_runtime(userdata: &Path) -> Result<RuntimeFile, String> {
    let path = userdata.join("server-runtime.json");
    let bytes = fs::read(path).map_err(|_| "T3 server runtime file is missing".to_string())?;
    let runtime: RuntimeFile = serde_json::from_slice(&bytes)
        .map_err(|_| "T3 server runtime file is invalid".to_string())?;
    // a service-managed server omits `host`, so read only the fields the client uses
    if runtime.version != 1 || runtime.pid <= 0 || !valid_origin(&runtime.origin) {
        return Err("T3 server runtime file is invalid".into());
    }
    if !process_is_alive(runtime.pid) {
        return Err("T3 server process is not running".into());
    }
    Ok(runtime)
}

fn valid_origin(origin: &str) -> bool {
    let Some(authority) = origin.strip_prefix("http://") else {
        return false;
    };
    !authority.is_empty()
        && !authority.contains('/')
        && !authority.contains('?')
        && !authority.contains('#')
        && !authority.contains('@')
        && !authority.chars().any(char::is_whitespace)
}

fn process_is_alive(pid: i32) -> bool {
    match kill(Pid::from_raw(pid), None) {
        Ok(()) | Err(Errno::EPERM) => true,
        Err(_) => false,
    }
}

/// Query `GET /.well-known/t3/environment` and require [`ORCHESTRATION_PROTOCOL`]
pub(super) async fn fetch_descriptor(
    origin: &str,
    timeout: Duration,
) -> Result<ServerDescriptor, ApiFailure> {
    fetch_descriptor_until(origin, Instant::now() + timeout).await
}

async fn fetch_descriptor_until(
    origin: &str,
    deadline: Instant,
) -> Result<ServerDescriptor, ApiFailure> {
    let url = format!("{origin}/.well-known/t3/environment");
    let response = send_direct_async(HttpMethod::Get, url, None, None, deadline)
        .await
        .map_err(ApiFailure::Unavailable)?;
    if response.status >= 500 {
        return Err(ApiFailure::Unavailable(format!(
            "environment descriptor returned HTTP {}",
            response.status
        )));
    }
    if response.status != 200 {
        return Err(ApiFailure::Changed(format!(
            "environment descriptor returned HTTP {}",
            response.status
        )));
    }

    let value: Value = serde_json::from_str(&response.body)
        .map_err(|_| ApiFailure::Changed("environment descriptor is not valid JSON".into()))?;
    let version = match value.get("orchestrationProtocolVersion") {
        None | Some(Value::Null) => None,
        Some(version) => Some(version.as_u64().ok_or_else(|| {
            ApiFailure::Changed("orchestrationProtocolVersion is not an integer".into())
        })?),
    };
    match version {
        // T3 `0.0.42` and earlier omit the field, which T3 defines as protocol 1
        None | Some(1) => Err(ApiFailure::Changed(
            "T3 Code older than 0.1.0 is not supported; update T3 Code".into(),
        )),
        Some(version) if version == u64::from(ORCHESTRATION_PROTOCOL) => Ok(ServerDescriptor {
            protocol: ORCHESTRATION_PROTOCOL,
            server_version: non_empty_string(value.get("serverVersion")),
        }),
        Some(version) => Err(ApiFailure::Changed(format!(
            "server speaks unsupported orchestration protocol {version}"
        ))),
    }
}

async fn send_direct_async(
    method: HttpMethod,
    url: String,
    bearer: Option<String>,
    json_body: Option<Value>,
    deadline: Instant,
) -> Result<HttpResponse, String> {
    let left = deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| "T3 HTTP request timed out".to_string())?;
    let worker = tokio::task::spawn_blocking(move || {
        // recompute remaining budget once the blocking worker actually starts
        let left = deadline
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or_else(|| "T3 HTTP request timed out".to_string())?;
        http::send_direct(&HttpRequest {
            method,
            url: &url,
            bearer: bearer.as_deref(),
            json_body: json_body.as_ref(),
            timeout: left,
        })
    });
    time::timeout(left, worker)
        .await
        .map_err(|_| "T3 HTTP request timed out".to_string())?
        .map_err(|error| format!("HTTP worker failed: {error}"))?
}

enum TicketError {
    AuthRejected(u16),
    Failure(ApiFailure),
}

async fn issue_ticket(
    origin: &str,
    token: &str,
    deadline: Instant,
    fresh_session: bool,
) -> Result<String, TicketError> {
    let url = format!("{origin}/api/auth/websocket-ticket");
    let response = send_direct_async(
        HttpMethod::Post,
        url,
        Some(token.to_owned()),
        None,
        deadline,
    )
    .await
    .map_err(|detail| TicketError::Failure(ApiFailure::Unavailable(detail)))?;

    if matches!(response.status, 401 | 403) && !fresh_session {
        return Err(TicketError::AuthRejected(response.status));
    }
    if matches!(response.status, 401 | 403 | 404) {
        return Err(TicketError::Failure(ApiFailure::Changed(format!(
            "WebSocket ticket returned HTTP {} with a fresh session token",
            response.status
        ))));
    }
    if response.status != 200 {
        return Err(TicketError::Failure(ApiFailure::Unavailable(format!(
            "WebSocket ticket returned HTTP {}",
            response.status
        ))));
    }

    serde_json::from_str::<Value>(&response.body)
        .ok()
        .and_then(|value| non_empty_string(value.get("ticket")))
        .ok_or_else(|| {
            TicketError::Failure(ApiFailure::Changed(
                "WebSocket ticket response has no ticket".into(),
            ))
        })
}

fn upgrade_failure(status: u16) -> ApiFailure {
    match status {
        426 => ApiFailure::Changed(
            "WebSocket upgrade returned HTTP 426; T3 no longer accepts orchestration protocol 2"
                .into(),
        ),
        401 | 403 | 404 => ApiFailure::Changed(format!(
            "WebSocket upgrade returned HTTP {status} with a fresh ticket"
        )),
        _ => ApiFailure::Unavailable(format!("WebSocket upgrade returned HTTP {status}")),
    }
}

fn remaining_deadline(deadline: Instant, context: &str) -> Result<Duration, ApiFailure> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| ApiFailure::Unavailable(format!("{context} timed out")))
}

struct CachedSession {
    target: ServerTarget,
    descriptor: ServerDescriptor,
    cli: T3Cli,
    session_id: String,
    token: String,
    expires_at: Instant,
    ws: Option<WsConnection>,
    /// True until this session has been used to obtain a WebSocket ticket once,
    /// so a brand-new session getting 401/403 is flagged as an API change
    fresh_for_ws: bool,
}

impl CachedSession {
    fn needs_refresh(&self, margin: Duration) -> bool {
        Instant::now() + margin >= self.expires_at
    }
}

enum ConnectionState {
    /// No server verified yet
    Idle,
    /// Server PID, origin, and environment descriptor verified (no bearer session issued yet)
    Verified {
        target: ServerTarget,
        descriptor: ServerDescriptor,
    },
    /// Bearer session issued for a verified server, optionally with a live WebSocket
    Authenticated(CachedSession),
    /// Shut down; no further sessions or connections may be created
    ShutDown,
}

static NEXT_RETIRED_ID: AtomicU64 = AtomicU64::new(1);

fn lock_unpoisoned<T>(mutex: &StdMutex<T>) -> StdMutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Clone)]
struct RetiredSession {
    cli: T3Cli,
    caller_env: Option<T3Env>,
    session_id: String,
    ws: Option<WsConnection>,
    /// Serializes revocation of this session across background retirement and
    /// shutdown so each session is revoked once even if one task is cancelled
    revoke_lock: Arc<AsyncMutex<()>>,
}

impl RetiredSession {
    fn from_cached(session: CachedSession, caller_env: Option<&T3Env>) -> Self {
        Self {
            cli: session.cli,
            caller_env: caller_env.cloned(),
            session_id: session.session_id,
            ws: session.ws,
            revoke_lock: Arc::new(AsyncMutex::new(())),
        }
    }

    fn from_issued(issued: IssuedSession, caller_env: Option<&T3Env>) -> Self {
        Self {
            cli: issued.cli,
            caller_env: caller_env.cloned(),
            session_id: issued.session_id,
            ws: None,
            revoke_lock: Arc::new(AsyncMutex::new(())),
        }
    }
}

async fn revoke_retired(
    primary_env: &T3Env,
    caller_env: Option<&T3Env>,
    old_cli: &T3Cli,
    session_id: &str,
) {
    // if T3 upgraded and removed the old version's binary, resolve the current CLI
    if old_cli.executable.is_file() {
        old_cli.revoke_session(session_id).await;
        return;
    }
    let current_pid = load_runtime(&primary_env.userdata())
        .map(|runtime| runtime.pid)
        .unwrap_or(0);
    if let Ok(fallback) = T3Cli::resolve_with_fallback(primary_env, caller_env, current_pid) {
        fallback.revoke_session(session_id).await;
    } else {
        old_cli.revoke_session(session_id).await;
    }
}

fn spawn_retire(
    env: T3Env,
    retired: Arc<StdMutex<HashMap<u64, RetiredSession>>>,
    shutting_down: Arc<AtomicBool>,
    id: u64,
) {
    let Ok(handle) = Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        let Some(entry) = lock_unpoisoned(&retired).get(&id).cloned() else {
            return;
        };
        if let Some(ws) = entry.ws {
            ws.drain().await;
        }
        if shutting_down.load(Ordering::Acquire) {
            return;
        }
        let _revoke_guard = entry.revoke_lock.lock().await;
        if shutting_down.load(Ordering::Acquire) || !lock_unpoisoned(&retired).contains_key(&id) {
            return;
        }
        revoke_retired(
            &env,
            entry.caller_env.as_ref(),
            &entry.cli,
            &entry.session_id,
        )
        .await;
        lock_unpoisoned(&retired).remove(&id);
    });
}

/// Caller-scoped view over a [`T3Client`] carrying the caller's saved [`T3Env`]
///
/// Allows a shared daemon client to fall back to a callback's saved `PATH`
/// when locating `t3` without mutating the daemon's environment
#[derive(Clone)]
pub(crate) struct ClientHandle {
    client: Arc<T3Client>,
    caller_env: T3Env,
}

impl ClientHandle {
    pub(crate) fn new(client: Arc<T3Client>, caller_env: T3Env) -> Self {
        Self { client, caller_env }
    }

    pub(crate) async fn check_server(&self) -> Result<ServerDescriptor, ApiFailure> {
        self.client
            .check_server_with_timeout_for_env(DESCRIPTOR_TIMEOUT, Some(&self.caller_env))
            .await
    }

    pub(crate) async fn call_rpc(
        &self,
        tag: &str,
        payload: &Value,
        timeout: Duration,
    ) -> Result<Exit, CallError> {
        self.client
            .call_rpc_full(tag, payload, timeout, None, None, Some(&self.caller_env))
            .await
    }

    pub(crate) async fn call_rpc_checked(
        &self,
        tag: &str,
        payload: &Value,
        timeout: Duration,
        before_send: Option<&SendCheck>,
    ) -> Result<Exit, CallError> {
        self.client
            .call_rpc_full(
                tag,
                payload,
                timeout,
                before_send,
                None,
                Some(&self.caller_env),
            )
            .await
    }

    pub(super) async fn post_json_authed(
        &self,
        path: &str,
        body: &Value,
        timeout: Duration,
    ) -> Result<HttpResponse, ApiFailure> {
        self.client
            .post_json_authed_for_env(path, body, timeout, Some(&self.caller_env))
            .await
    }
}

/// Unified async T3 client backing daemon-cached and one-shot CLI operations
pub(crate) struct T3Client {
    env: T3Env,
    mode: SessionMode,
    session_ttl: Duration,
    session_ttl_arg: &'static str,
    refresh_margin: Duration,
    runtime: Option<Handle>,
    shutting_down: Arc<AtomicBool>,
    has_session: AtomicBool,
    in_flight_issues: Arc<AtomicUsize>,
    retired: Arc<StdMutex<HashMap<u64, RetiredSession>>>,
    state: AsyncMutex<ConnectionState>,
}

impl T3Client {
    /// Create an independent T3 client with `mode`
    pub(crate) fn new(env: T3Env, mode: SessionMode) -> Arc<Self> {
        Self::with_options(
            env,
            mode,
            DEFAULT_SESSION_TTL,
            DEFAULT_SESSION_TTL_ARG,
            DEFAULT_REFRESH_MARGIN,
            Handle::try_current().ok(),
        )
    }

    fn with_options(
        env: T3Env,
        mode: SessionMode,
        session_ttl: Duration,
        session_ttl_arg: &'static str,
        refresh_margin: Duration,
        runtime: Option<Handle>,
    ) -> Arc<Self> {
        Arc::new(Self {
            env,
            mode,
            session_ttl,
            session_ttl_arg,
            refresh_margin,
            runtime,
            shutting_down: Arc::new(AtomicBool::new(false)),
            has_session: AtomicBool::new(false),
            in_flight_issues: Arc::new(AtomicUsize::new(0)),
            retired: Arc::new(StdMutex::new(HashMap::new())),
            state: AsyncMutex::new(ConnectionState::Idle),
        })
    }

    /// Build a one-shot client preloaded with an already-verified server and
    /// freshly issued session, wrapped in a [`ScopedClientGuard`] that revokes
    /// the session even if the enclosing future is cancelled
    pub(super) fn from_issued_session(
        env: T3Env,
        pid: i32,
        origin: String,
        descriptor: ServerDescriptor,
        issued: IssuedSession,
    ) -> ScopedClientGuard {
        let client = Arc::new(Self {
            env,
            mode: SessionMode::Scoped,
            session_ttl: DEFAULT_SESSION_TTL,
            session_ttl_arg: DEFAULT_SESSION_TTL_ARG,
            refresh_margin: DEFAULT_REFRESH_MARGIN,
            runtime: Handle::try_current().ok(),
            shutting_down: Arc::new(AtomicBool::new(false)),
            has_session: AtomicBool::new(true),
            in_flight_issues: Arc::new(AtomicUsize::new(0)),
            retired: Arc::new(StdMutex::new(HashMap::new())),
            state: AsyncMutex::new(ConnectionState::Authenticated(CachedSession {
                target: ServerTarget { pid, origin },
                descriptor,
                cli: issued.cli,
                session_id: issued.session_id,
                token: issued.token,
                expires_at: issued.expires_at,
                ws: None,
                fresh_for_ws: true,
            })),
        });
        ScopedClientGuard {
            client,
            shut_down: false,
        }
    }

    /// The daemon-installed [`T3Client`] for `userdata`, if one is active
    pub(crate) fn installed(userdata: &Path) -> Option<Arc<Self>> {
        registry()
            .get(userdata)
            .and_then(Weak::upgrade)
            .filter(|client| !client.shutting_down.load(Ordering::Acquire))
    }

    pub(crate) fn mode(&self) -> SessionMode {
        self.mode
    }

    fn has_unrevoked_sessions(&self) -> bool {
        self.has_session.load(Ordering::Acquire) || !lock_unpoisoned(&self.retired).is_empty()
    }

    /// Transfer a displaced session to the unified cleanup owner synchronously
    /// before any `.await`, optionally starting background drain and revocation
    /// off the request path
    fn record_retired(&self, entry: RetiredSession, spawn: bool) {
        if let Some(ws) = &entry.ws {
            ws.mark_draining();
        }
        let id = NEXT_RETIRED_ID.fetch_add(1, Ordering::Relaxed);
        lock_unpoisoned(&self.retired).insert(id, entry);
        if spawn && !self.shutting_down.load(Ordering::Acquire) {
            spawn_retire(
                self.env.clone(),
                Arc::clone(&self.retired),
                Arc::clone(&self.shutting_down),
                id,
            );
        }
    }

    fn retire_cached(&self, old: CachedSession, caller_env: Option<&T3Env>) {
        self.record_retired(RetiredSession::from_cached(old, caller_env), true);
    }

    fn retire_issued(&self, issued: IssuedSession, caller_env: Option<&T3Env>) {
        self.record_retired(RetiredSession::from_issued(issued, caller_env), false);
    }

    async fn check_server_with_timeout_for_env(
        &self,
        timeout: Duration,
        caller_env: Option<&T3Env>,
    ) -> Result<ServerDescriptor, ApiFailure> {
        let deadline = Instant::now() + timeout;
        let mut state = self.lock_until(deadline).await?;
        if self.shutting_down.load(Ordering::Acquire) || matches!(*state, ConnectionState::ShutDown)
        {
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }
        let target = self.load_target()?;

        match &*state {
            ConnectionState::Authenticated(session) if session.target == target => {
                return Ok(session.descriptor.clone());
            }
            ConnectionState::Verified {
                target: cached,
                descriptor,
            } if *cached == target => {
                return Ok(descriptor.clone());
            }
            ConnectionState::Authenticated(_) => {
                if let ConnectionState::Authenticated(old) =
                    std::mem::replace(&mut *state, ConnectionState::Idle)
                {
                    self.has_session.store(false, Ordering::Release);
                    self.retire_cached(old, caller_env);
                }
            }
            ConnectionState::Verified { .. } => {
                *state = ConnectionState::Idle;
            }
            ConnectionState::Idle | ConnectionState::ShutDown => {}
        }

        let result = fetch_descriptor_until(&target.origin, deadline).await;
        if let Ok(descriptor) = &result {
            *state = ConnectionState::Verified {
                target,
                descriptor: descriptor.clone(),
            };
        }
        result
    }

    /// Ensure an authenticated persistent WebSocket is open and matches
    /// `server_check` before returning
    pub(crate) async fn connect_ws_verified(
        &self,
        timeout: Duration,
        server_check: Option<ServerCheck>,
        caller_env: Option<&T3Env>,
    ) -> Result<ServerDescriptor, ApiFailure> {
        let deadline = Instant::now() + timeout;
        let (descriptor, _) = self.ensure_ws(deadline, server_check, caller_env).await?;
        Ok(descriptor)
    }

    /// Sync cached state with the current `server-runtime.json`, revoking any
    /// session whose server PID or origin changed
    pub(crate) async fn invalidate_if_runtime_changed(&self) {
        let mut state = self.state.lock().await;
        let current = self.load_target().ok();
        let mismatch = match (&*state, &current) {
            (ConnectionState::Authenticated(session), Some(target)) => session.target != *target,
            (ConnectionState::Authenticated(_), None) => true,
            (ConnectionState::Verified { target: cached, .. }, Some(target)) => cached != target,
            (ConnectionState::Verified { .. }, None) => true,
            _ => false,
        };
        if !mismatch {
            return;
        }
        if let ConnectionState::Authenticated(old) =
            std::mem::replace(&mut *state, ConnectionState::Idle)
        {
            self.has_session.store(false, Ordering::Release);
            self.retire_cached(old, None);
        }
    }

    /// Send one RPC verified against `server_check` on the exact server
    /// receiving the call
    pub(crate) async fn call_rpc_verified(
        &self,
        tag: &str,
        payload: &Value,
        timeout: Duration,
        server_check: ServerCheck,
        caller_env: Option<&T3Env>,
    ) -> Result<Exit, CallError> {
        self.call_rpc_full(tag, payload, timeout, None, Some(server_check), caller_env)
            .await
    }

    /// Send one RPC under a single shared `timeout` deadline covering state
    /// acquisition, session/WebSocket setup, eligibility check, and reply wait
    pub(crate) async fn call_rpc_full(
        &self,
        tag: &str,
        payload: &Value,
        timeout: Duration,
        before_send: Option<&SendCheck>,
        server_check: Option<ServerCheck>,
        caller_env: Option<&T3Env>,
    ) -> Result<Exit, CallError> {
        let deadline = Instant::now() + timeout;
        for attempt in 0..2 {
            let (_, ws) = self
                .ensure_ws(deadline, server_check, caller_env)
                .await
                .map_err(CallError::from)?;
            let conn_id = ws.id();

            match ws
                .call_checked(tag, payload, deadline, before_send.cloned())
                .await
            {
                Ok(exit) => return Ok(exit),
                Err(error) if !error.sent && attempt == 0 => {
                    // delivery suppression or deadline expiry must not retry
                    if matches!(error.failure, ApiFailure::Delivery(_))
                        || Instant::now() >= deadline
                    {
                        return Err(error);
                    }
                    // idle or draining socket closed before bytes were written; reconnect once
                    if let Err(lock_err) = self.invalidate_ws(conn_id, deadline).await {
                        return Err(CallError::from(lock_err));
                    }
                }
                Err(error) => {
                    if !ws.is_alive() {
                        let _ = self.invalidate_ws(conn_id, deadline).await;
                    }
                    return Err(error);
                }
            }
        }
        Err(CallError {
            failure: ApiFailure::Unavailable("T3 WebSocket closed before sending RPC".into()),
            sent: false,
        })
    }

    async fn post_json_authed_for_env(
        &self,
        path: &str,
        body: &Value,
        timeout: Duration,
        caller_env: Option<&T3Env>,
    ) -> Result<HttpResponse, ApiFailure> {
        let deadline = Instant::now() + timeout;
        for attempt in 0..2 {
            let (origin, session_id, token, fresh) =
                self.ensure_session(deadline, caller_env).await?;
            let url = format!("{origin}{path}");
            let response = send_direct_async(
                HttpMethod::Post,
                url,
                Some(token),
                Some(body.clone()),
                deadline,
            )
            .await
            .map_err(ApiFailure::Unavailable)?;
            if matches!(response.status, 401 | 403) && !fresh && attempt == 0 {
                self.invalidate_session(&session_id, deadline, caller_env)
                    .await?;
                continue;
            }
            return Ok(response);
        }
        Err(ApiFailure::Unavailable(
            "T3 authenticated HTTP request failed after session refresh".into(),
        ))
    }

    /// Close any open WebSockets and revoke every active or retired bearer session once
    pub(crate) async fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        {
            let mut state = self.state.lock().await;
            let previous = std::mem::replace(&mut *state, ConnectionState::ShutDown);
            self.has_session.store(false, Ordering::Release);
            if let ConnectionState::Authenticated(old) = previous {
                self.record_retired(RetiredSession::from_cached(old, None), false);
            }
        }
        loop {
            let batch: Vec<(u64, RetiredSession)> = {
                let retired = lock_unpoisoned(&self.retired);
                retired
                    .iter()
                    .map(|(&id, entry)| (id, entry.clone()))
                    .collect()
            };
            if batch.is_empty() {
                break;
            }
            for (id, session) in batch {
                if let Some(ws) = session.ws {
                    ws.close().await;
                }
                let _revoke_guard = session.revoke_lock.lock().await;
                if !lock_unpoisoned(&self.retired).contains_key(&id) {
                    continue;
                }
                revoke_retired(
                    &self.env,
                    session.caller_env.as_ref(),
                    &session.cli,
                    &session.session_id,
                )
                .await;
                lock_unpoisoned(&self.retired).remove(&id);
            }
        }
    }

    fn shutdown_on_fresh_runtime(self: Arc<Self>) {
        if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            runtime.block_on(self.shutdown());
        }
    }

    fn trigger_drop_shutdown(self: &Arc<Self>) {
        self.shutting_down.store(true, Ordering::Release);
        if let Ok(mut state) = self.state.try_lock()
            && !self.has_unrevoked_sessions()
            && self.in_flight_issues.load(Ordering::Acquire) == 0
        {
            *state = ConnectionState::ShutDown;
            return;
        }
        let client = Arc::clone(self);
        match Handle::try_current() {
            Ok(handle) => {
                // Tokio's Runtime::drop cancels async tasks before draining the
                // blocking pool, so running shutdown on a fresh current-thread
                // runtime inside spawn_blocking completes cleanly on daemon exit
                handle.spawn_blocking(move || client.shutdown_on_fresh_runtime());
            }
            Err(_) => {
                client.shutdown_on_fresh_runtime();
            }
        }
    }

    async fn lock_until(
        &self,
        deadline: Instant,
    ) -> Result<tokio::sync::MutexGuard<'_, ConnectionState>, ApiFailure> {
        let left = remaining_deadline(deadline, "T3 client")?;
        time::timeout(left, self.state.lock())
            .await
            .map_err(|_| ApiFailure::Unavailable("T3 client timed out waiting for session".into()))
    }

    fn load_target(&self) -> Result<ServerTarget, ApiFailure> {
        let runtime = load_runtime(&self.env.userdata()).map_err(ApiFailure::Unavailable)?;
        Ok(ServerTarget {
            pid: runtime.pid,
            origin: runtime.origin,
        })
    }

    /// Return `(origin, session_id, token, fresh_session)` for the current running server
    async fn ensure_session(
        &self,
        deadline: Instant,
        caller_env: Option<&T3Env>,
    ) -> Result<(String, String, String, bool), ApiFailure> {
        let mut state = self.lock_until(deadline).await?;
        if self.shutting_down.load(Ordering::Acquire) || matches!(*state, ConnectionState::ShutDown)
        {
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }
        let target = self.load_target()?;

        let cached_descriptor = match &*state {
            ConnectionState::Authenticated(session)
                if session.target == target && !session.needs_refresh(self.refresh_margin) =>
            {
                return Ok((
                    session.target.origin.clone(),
                    session.session_id.clone(),
                    session.token.clone(),
                    false,
                ));
            }
            ConnectionState::Authenticated(session) => {
                let same_server = session.target == target;
                let descriptor = same_server.then(|| session.descriptor.clone());
                if let ConnectionState::Authenticated(old) =
                    std::mem::replace(&mut *state, ConnectionState::Idle)
                {
                    self.has_session.store(false, Ordering::Release);
                    self.retire_cached(old, caller_env);
                }
                descriptor
            }
            ConnectionState::Verified {
                target: cached,
                descriptor,
            } if *cached == target => Some(descriptor.clone()),
            ConnectionState::Verified { .. } => {
                *state = ConnectionState::Idle;
                None
            }
            ConnectionState::Idle | ConnectionState::ShutDown => None,
        };

        let (descriptor, issued) = self
            .authenticate_target(&target, cached_descriptor, None, deadline, caller_env)
            .await?;

        if self.shutting_down.load(Ordering::Acquire) {
            self.retire_issued(issued, caller_env);
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }
        let origin = target.origin.clone();
        let session_id = issued.session_id.clone();
        let token = issued.token.clone();
        *state = ConnectionState::Authenticated(CachedSession {
            target,
            descriptor,
            cli: issued.cli,
            session_id: issued.session_id,
            token: issued.token,
            expires_at: issued.expires_at,
            ws: None,
            fresh_for_ws: true,
        });
        self.has_session.store(true, Ordering::Release);
        Ok((origin, session_id, token, true))
    }

    async fn authenticate_target(
        &self,
        target: &ServerTarget,
        cached_descriptor: Option<ServerDescriptor>,
        server_check: Option<ServerCheck>,
        deadline: Instant,
        caller_env: Option<&T3Env>,
    ) -> Result<(ServerDescriptor, IssuedSession), ApiFailure> {
        let descriptor = match cached_descriptor {
            Some(descriptor) => descriptor,
            None => {
                let desc_deadline = deadline.min(Instant::now() + DESCRIPTOR_TIMEOUT);
                fetch_descriptor_until(&target.origin, desc_deadline).await?
            }
        };
        // validate any server requirement (e.g., retention purging version) before issuing a token
        if let Some(check) = server_check {
            check(&descriptor).map_err(ApiFailure::Unavailable)?;
        }
        let cli = T3Cli::resolve_with_fallback(&self.env, caller_env, target.pid)
            .map_err(ApiFailure::Unavailable)?;
        let cli_timeout = remaining_deadline(deadline, "t3 auth session issue")?.min(cli.timeout);
        let issued = self
            .issue_session_orphan_safe(cli, cli_timeout, caller_env)
            .await?;
        Ok((descriptor, issued))
    }

    /// Run `t3 auth session issue` inside a spawned task so cancelling the
    /// caller mid-subprocess still recovers and revokes any issued session
    async fn issue_session_orphan_safe(
        &self,
        cli: T3Cli,
        cli_timeout: Duration,
        caller_env: Option<&T3Env>,
    ) -> Result<IssuedSession, ApiFailure> {
        struct IssueCounterGuard(Arc<AtomicUsize>);
        impl Drop for IssueCounterGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }

        /// Owns a freshly issued session across the `oneshot` handoff so
        /// dropping it in transit still registers and revokes the session
        struct IssuedTransfer {
            issued: Option<IssuedSession>,
            env: T3Env,
            caller_env: Option<T3Env>,
            retired: Arc<StdMutex<HashMap<u64, RetiredSession>>>,
            shutting_down: Arc<AtomicBool>,
        }

        impl IssuedTransfer {
            fn take(mut self) -> Option<IssuedSession> {
                self.issued.take()
            }
        }

        impl Drop for IssuedTransfer {
            fn drop(&mut self) {
                let Some(orphaned) = self.issued.take() else {
                    return;
                };
                let entry = RetiredSession::from_issued(orphaned, self.caller_env.as_ref());
                let id = NEXT_RETIRED_ID.fetch_add(1, Ordering::Relaxed);
                lock_unpoisoned(&self.retired).insert(id, entry);
                if !self.shutting_down.load(Ordering::Acquire) {
                    spawn_retire(
                        self.env.clone(),
                        Arc::clone(&self.retired),
                        Arc::clone(&self.shutting_down),
                        id,
                    );
                }
            }
        }

        self.in_flight_issues.fetch_add(1, Ordering::AcqRel);
        let counter_guard = IssueCounterGuard(Arc::clone(&self.in_flight_issues));
        let (tx, rx) = oneshot::channel::<Result<IssuedTransfer, IssueError>>();
        let env_for_revoke = self.env.clone();
        let caller_env_for_revoke = caller_env.cloned();
        let retired = Arc::clone(&self.retired);
        let shutting_down = Arc::clone(&self.shutting_down);
        let ttl_arg = self.session_ttl_arg;
        let ttl = self.session_ttl;

        tokio::spawn(async move {
            let _counter = counter_guard;
            let result = cli
                .issue_session_with_timeout(ttl_arg, ttl, cli_timeout)
                .await;
            match result {
                Ok(issued) => {
                    let transfer = IssuedTransfer {
                        issued: Some(issued),
                        env: env_for_revoke,
                        caller_env: caller_env_for_revoke,
                        retired,
                        shutting_down,
                    };
                    // if the caller dropped `rx` before or after send, `IssuedTransfer::drop`
                    // registers the orphaned session and spawns revocation automatically
                    let _ = tx.send(Ok(transfer));
                }
                Err(error) => {
                    let _ = tx.send(Err(error));
                }
            }
        });

        let transfer = rx
            .await
            .map_err(|_| ApiFailure::Unavailable("t3 auth session issue task dropped".into()))?
            .map_err(ApiFailure::from)?;
        transfer.take().ok_or_else(|| {
            ApiFailure::Unavailable("t3 auth session issue returned no token".into())
        })
    }

    /// Ensure an authenticated session and live persistent [`WsConnection`]
    /// whose verified server satisfies `server_check`
    async fn ensure_ws(
        &self,
        deadline: Instant,
        server_check: Option<ServerCheck>,
        caller_env: Option<&T3Env>,
    ) -> Result<(ServerDescriptor, WsConnection), ApiFailure> {
        let mut state = self.lock_until(deadline).await?;
        if self.shutting_down.load(Ordering::Acquire) || matches!(*state, ConnectionState::ShutDown)
        {
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }
        let target = self.load_target()?;

        // fast path: same server, non-expiring token, live WebSocket
        if let ConnectionState::Authenticated(session) = &*state
            && session.target == target
            && !session.needs_refresh(self.refresh_margin)
            && let Some(ws) = &session.ws
            && ws.is_alive()
        {
            if let Some(check) = server_check {
                check(&session.descriptor).map_err(ApiFailure::Unavailable)?;
            }
            return Ok((session.descriptor.clone(), ws.clone()));
        }

        // ensure we have a valid `Authenticated` session for `target`
        let needs_new_session = match &*state {
            ConnectionState::Authenticated(session) => {
                session.target != target || session.needs_refresh(self.refresh_margin)
            }
            ConnectionState::Idle | ConnectionState::Verified { .. } => true,
            ConnectionState::ShutDown => {
                return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
            }
        };

        if needs_new_session {
            if let ConnectionState::Authenticated(old) =
                std::mem::replace(&mut *state, ConnectionState::Idle)
            {
                self.has_session.store(false, Ordering::Release);
                self.retire_cached(old, caller_env);
            }

            // always refresh the descriptor when opening a new session and socket so
            // a same-port server restart cannot carry over a stale version
            let (descriptor, issued) = self
                .authenticate_target(&target, None, server_check, deadline, caller_env)
                .await?;
            if self.shutting_down.load(Ordering::Acquire) {
                self.retire_issued(issued, caller_env);
                return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
            }
            *state = ConnectionState::Authenticated(CachedSession {
                target: target.clone(),
                descriptor,
                cli: issued.cli,
                session_id: issued.session_id,
                token: issued.token,
                expires_at: issued.expires_at,
                ws: None,
                fresh_for_ws: true,
            });
            self.has_session.store(true, Ordering::Release);
        } else {
            // refresh the live descriptor whenever opening a replacement socket so
            // an ordinary reconnect after a same-port downgrade never caches an old version
            let desc_deadline = deadline.min(Instant::now() + DESCRIPTOR_TIMEOUT);
            let fresh = fetch_descriptor_until(&target.origin, desc_deadline).await?;
            if let ConnectionState::Authenticated(session) = &mut *state {
                session.descriptor = fresh.clone();
            }
            if let Some(check) = server_check {
                check(&fresh).map_err(ApiFailure::Unavailable)?;
            }
        }

        // open a fresh WebSocket, refreshing once if a cached token is rejected with 401/403
        loop {
            let (origin, token, descriptor, fresh_session) = match &mut *state {
                ConnectionState::Authenticated(session) => (
                    session.target.origin.clone(),
                    session.token.clone(),
                    session.descriptor.clone(),
                    std::mem::take(&mut session.fresh_for_ws),
                ),
                _ => {
                    return Err(ApiFailure::Unavailable(
                        "T3 session unavailable while opening WebSocket".into(),
                    ));
                }
            };

            let ticket = match issue_ticket(&origin, &token, deadline, fresh_session).await {
                Ok(ticket) => ticket,
                Err(TicketError::AuthRejected(_)) if !fresh_session => {
                    self.rotate_cached_session(
                        &mut state,
                        &target,
                        server_check,
                        deadline,
                        caller_env,
                    )
                    .await?;
                    continue;
                }
                Err(TicketError::AuthRejected(status)) => {
                    return Err(ApiFailure::Changed(format!(
                        "WebSocket ticket returned HTTP {status} with a fresh session token"
                    )));
                }
                Err(TicketError::Failure(error)) => return Err(error),
            };

            match WsConnection::connect(&origin, &ticket, deadline).await {
                Ok(ws) => {
                    if let ConnectionState::Authenticated(session) = &mut *state
                        && let Some(old_ws) = session.ws.replace(ws.clone())
                    {
                        old_ws.mark_draining();
                        tokio::spawn(async move {
                            old_ws.drain().await;
                        });
                    }
                    return Ok((descriptor, ws));
                }
                Err(UpgradeError::Http(status))
                    if matches!(status, 401 | 403) && !fresh_session =>
                {
                    self.rotate_cached_session(
                        &mut state,
                        &target,
                        server_check,
                        deadline,
                        caller_env,
                    )
                    .await?;
                    continue;
                }
                Err(UpgradeError::Http(status)) => return Err(upgrade_failure(status)),
                Err(UpgradeError::Unavailable(detail)) => {
                    return Err(ApiFailure::Unavailable(detail));
                }
            }
        }
    }

    async fn rotate_cached_session(
        &self,
        state: &mut ConnectionState,
        target: &ServerTarget,
        server_check: Option<ServerCheck>,
        deadline: Instant,
        caller_env: Option<&T3Env>,
    ) -> Result<(), ApiFailure> {
        if let ConnectionState::Authenticated(old) = std::mem::replace(state, ConnectionState::Idle)
        {
            self.has_session.store(false, Ordering::Release);
            self.retire_cached(old, caller_env);
        }
        let (descriptor, issued) = self
            .authenticate_target(target, None, server_check, deadline, caller_env)
            .await?;
        if self.shutting_down.load(Ordering::Acquire) {
            self.retire_issued(issued, caller_env);
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }
        *state = ConnectionState::Authenticated(CachedSession {
            target: target.clone(),
            descriptor,
            cli: issued.cli,
            session_id: issued.session_id,
            token: issued.token,
            expires_at: issued.expires_at,
            ws: None,
            fresh_for_ws: true,
        });
        self.has_session.store(true, Ordering::Release);
        Ok(())
    }

    async fn invalidate_ws(&self, conn_id: u64, deadline: Instant) -> Result<(), ApiFailure> {
        let old_ws = {
            let mut state = self.lock_until(deadline).await?;
            match &mut *state {
                ConnectionState::Authenticated(session)
                    if session.ws.as_ref().is_some_and(|ws| ws.id() == conn_id) =>
                {
                    session.ws.take()
                }
                _ => None,
            }
        };
        if let Some(ws) = old_ws {
            ws.mark_draining();
            tokio::spawn(async move {
                ws.drain().await;
            });
        }
        Ok(())
    }

    async fn invalidate_session(
        &self,
        failed_session_id: &str,
        deadline: Instant,
        caller_env: Option<&T3Env>,
    ) -> Result<(), ApiFailure> {
        let mut state = self.lock_until(deadline).await?;
        if let ConnectionState::Authenticated(session) = &*state
            && session.session_id == failed_session_id
        {
            let descriptor = session.descriptor.clone();
            let target = session.target.clone();
            if let ConnectionState::Authenticated(old) = std::mem::replace(
                &mut *state,
                ConnectionState::Verified { target, descriptor },
            ) {
                self.has_session.store(false, Ordering::Release);
                self.retire_cached(old, caller_env);
            }
        }
        Ok(())
    }
}

/// Process-wide daemon [`T3Client`] registry keyed by `~/.t3/userdata`
fn registry() -> StdMutexGuard<'static, HashMap<PathBuf, Weak<T3Client>>> {
    static REGISTRY: OnceLock<StdMutex<HashMap<PathBuf, Weak<T3Client>>>> = OnceLock::new();
    REGISTRY
        .get_or_init(StdMutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// RAII guard for a one-shot [`T3Client`] (such as a probe session) so
/// cancelling the enclosing future still closes the socket and revokes the
/// session cleanly
pub(super) struct ScopedClientGuard {
    client: Arc<T3Client>,
    shut_down: bool,
}

impl ScopedClientGuard {
    pub(super) fn handle(&self, env: &T3Env) -> ClientHandle {
        ClientHandle::new(Arc::clone(&self.client), env.clone())
    }

    pub(super) async fn finish(mut self) {
        self.client.shutdown().await;
        self.shut_down = true;
    }
}

impl Drop for ScopedClientGuard {
    fn drop(&mut self) {
        if self.shut_down {
            return;
        }
        self.shut_down = true;
        self.client.trigger_drop_shutdown();
    }
}

/// Keeps one daemon-scoped [`T3Client`] installed for the lifetime of the daemon
///
/// Dropping the guard deregisters the client, closes its persistent WebSocket,
/// and revokes its cached bearer session once
pub(crate) struct DaemonClientGuard {
    userdata: PathBuf,
    client: Arc<T3Client>,
    shut_down: bool,
}

impl DaemonClientGuard {
    /// Borrow the installed daemon [`T3Client`]
    pub(crate) fn client(&self) -> &Arc<T3Client> {
        &self.client
    }

    fn deregister(&self) {
        let mut reg = registry();
        let matches = reg
            .get(&self.userdata)
            .and_then(Weak::upgrade)
            .is_some_and(|existing| Arc::ptr_eq(&existing, &self.client));
        if matches {
            reg.remove(&self.userdata);
        }
        reg.retain(|_, entry| entry.strong_count() > 0);
    }
}

impl Drop for DaemonClientGuard {
    fn drop(&mut self) {
        if self.shut_down {
            return;
        }
        self.shut_down = true;
        self.deregister();
        self.client.trigger_drop_shutdown();
    }
}

/// Install a daemon-scoped [`T3Client`] for `env` so every T3 caller in this
/// process shares one cached bearer session and persistent multiplexed WebSocket
pub(crate) fn install_daemon_client(env: &T3Env) -> DaemonClientGuard {
    let userdata = env.userdata();
    let client = T3Client::new(env.clone(), SessionMode::Cached);
    let mut reg = registry();
    reg.retain(|_, entry| entry.strong_count() > 0);
    reg.insert(userdata.clone(), Arc::downgrade(&client));
    DaemonClientGuard {
        userdata,
        client,
        shut_down: false,
    }
}

/// Run an async operation with the daemon-installed [`T3Client`] if active, or
/// a fresh one-shot [`SessionMode::Scoped`] client that revokes on completion
pub(crate) async fn with_client_async<T, F, Fut>(env: &T3Env, op: F) -> T
where
    F: FnOnce(ClientHandle) -> Fut,
    Fut: Future<Output = T>,
{
    if let Some(client) = T3Client::installed(&env.userdata()) {
        return op(ClientHandle::new(client, env.clone())).await;
    }
    let guard = ScopedClientGuard {
        client: T3Client::new(env.clone(), SessionMode::Scoped),
        shut_down: false,
    };
    let result = op(guard.handle(env)).await;
    guard.finish().await;
    result
}

/// Run an async [`T3Client`] operation from a synchronous caller
///
/// Uses the daemon-installed client on the daemon runtime when present (unless
/// called synchronously on the same single-threaded Tokio runtime, where
/// blocking would deadlock, in which case a one-shot bridge client is used),
/// or a one-shot [`SessionMode::Scoped`] client on the background bridge
/// runtime that revokes its session cleanly before returning
pub(crate) fn with_client_blocking<T, F, Fut>(env: &T3Env, op: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce(ClientHandle) -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
{
    let caller_env = env.clone();
    if let Some(client) = T3Client::installed(&env.userdata()) {
        let same_current_thread = client.runtime.as_ref().is_some_and(|target| {
            Handle::try_current().is_ok_and(|current| {
                current.runtime_flavor() == RuntimeFlavor::CurrentThread
                    && current.id() == target.id()
            })
        });
        if !same_current_thread {
            let handle = client.runtime.clone();
            return run_on_target(handle, async move {
                op(ClientHandle::new(client, caller_env)).await
            });
        }
    }
    T3Bridge::run(async move {
        let guard = ScopedClientGuard {
            client: T3Client::new(caller_env.clone(), SessionMode::Scoped),
            shut_down: false,
        };
        let result = op(guard.handle(&caller_env)).await;
        guard.finish().await;
        result
    })
}

/// Run a future on an installed client's runtime handle (used by `retention::t3::Session`)
pub(crate) fn run_on_client_runtime<T, Fut>(client: &T3Client, future: Fut) -> Result<T, String>
where
    T: Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
{
    match &client.runtime {
        Some(handle) if client.mode == SessionMode::Cached => {
            run_on_target(Some(handle.clone()), future)
        }
        _ => T3Bridge::run(future),
    }
}

/// Create a pass-scoped [`T3Client`] for synchronous multi-call owners such as
/// [`crate::retention::t3::Session`] when no daemon client is installed
pub(crate) fn open_scoped_client(env: &T3Env) -> Arc<T3Client> {
    if let Some(client) = T3Client::installed(&env.userdata()) {
        let same_current_thread = client.runtime.as_ref().is_some_and(|target| {
            Handle::try_current().is_ok_and(|current| {
                current.runtime_flavor() == RuntimeFlavor::CurrentThread
                    && current.id() == target.id()
            })
        });
        if !same_current_thread {
            return client;
        }
    }
    T3Client::with_options(
        env.clone(),
        SessionMode::Scoped,
        DEFAULT_SESSION_TTL,
        DEFAULT_SESSION_TTL_ARG,
        DEFAULT_REFRESH_MARGIN,
        None,
    )
}

fn run_on_target<T, Fut>(target: Option<Handle>, future: Fut) -> Result<T, String>
where
    T: Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
{
    let Some(handle) = target else {
        return T3Bridge::run(future);
    };
    match Handle::try_current() {
        Err(_) => Ok(handle.block_on(future)),
        Ok(current) if current.runtime_flavor() == RuntimeFlavor::MultiThread => {
            Ok(tokio::task::block_in_place(|| handle.block_on(future)))
        }
        Ok(current) if current.id() == handle.id() => {
            Err("cannot block synchronously on the current single-threaded Tokio runtime".into())
        }
        Ok(_) => {
            // `handle` belongs to a different runtime on another thread
            let (tx, rx) = mpsc::sync_channel(1);
            handle.spawn(async move {
                let _ = tx.send(future.await);
            });
            rx.recv()
                .map_err(|_| "T3 client task dropped before completing".to_string())
        }
    }
}

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Shared single-thread Tokio runtime for synchronous CLI/test T3 callers
///
/// Mirrors [`crate::http`]'s bridge so sync callers work reliably outside Tokio
/// and inside `#[tokio::test]` current-thread runtimes without spinning up a
/// new runtime per call
struct T3Bridge {
    sender: tokio::sync::mpsc::UnboundedSender<BoxFuture>,
}

impl T3Bridge {
    fn get() -> Result<&'static Self, String> {
        static BRIDGE: OnceLock<Result<T3Bridge, String>> = OnceLock::new();
        BRIDGE
            .get_or_init(Self::spawn)
            .as_ref()
            .map_err(Clone::clone)
    }

    fn spawn() -> Result<Self, String> {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<BoxFuture>();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        std::thread::Builder::new()
            .name("hb-t3".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => {
                        let _ = ready_tx.send(Ok(()));
                        runtime
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(format!(
                            "could not start T3 background runtime: {error}"
                        )));
                        return;
                    }
                };
                runtime.block_on(async move {
                    while let Some(job) = receiver.recv().await {
                        tokio::spawn(job);
                    }
                });
            })
            .map_err(|error| format!("could not spawn T3 background thread: {error}"))?;

        ready_rx
            .recv()
            .map_err(|_| "T3 background thread exited before startup".to_string())??;
        Ok(Self { sender })
    }

    fn run<T, F>(future: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let bridge = Self::get()?;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        let task: BoxFuture = Box::pin(async move {
            let value = future.await;
            let _ = reply_tx.send(value);
        });
        bridge
            .sender
            .send(task)
            .map_err(|_| "T3 background runtime stopped".to_string())?;
        reply_rx
            .recv()
            .map_err(|_| "T3 background request dropped before completing".to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::ffi::OsString;
    use std::fs;
    use std::io;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    use futures_util::{SinkExt, StreamExt};
    use nix::unistd::Pid;
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

    impl super::T3Cli {
        /// Run one command synchronously on the T3 bridge runtime
        pub(in super::super) fn run_blocking(
            &self,
            label: &str,
            args: &[&str],
        ) -> Result<super::CliOutput, String> {
            let cli = self.clone();
            let label = label.to_owned();
            let owned_args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
            super::T3Bridge::run(async move {
                let refs: Vec<&str> = owned_args.iter().map(String::as_str).collect();
                cli.run_async(&label, &refs).await
            })?
        }
    }

    impl super::T3Client {
        fn with_timing(
            env: super::T3Env,
            mode: super::SessionMode,
            session_ttl: Duration,
            refresh_margin: Duration,
        ) -> Arc<Self> {
            Self::with_options(
                env,
                mode,
                session_ttl,
                super::DEFAULT_SESSION_TTL_ARG,
                refresh_margin,
                super::Handle::try_current().ok(),
            )
        }

        async fn call_rpc(
            &self,
            tag: &str,
            payload: &Value,
            timeout: Duration,
        ) -> Result<super::Exit, super::CallError> {
            self.call_rpc_full(tag, payload, timeout, None, None, None)
                .await
        }

        async fn post_json_authed(
            &self,
            path: &str,
            body: &Value,
            timeout: Duration,
        ) -> Result<super::HttpResponse, super::ApiFailure> {
            self.post_json_authed_for_env(path, body, timeout, None)
                .await
        }
    }

    impl super::DaemonClientGuard {
        async fn shutdown(mut self) {
            self.deregister();
            self.client.shutdown().await;
            self.shut_down = true;
        }
    }
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{Notify, oneshot};
    use tokio_websockets::{Message, ServerBuilder};

    use super::{ApiFailure, SessionMode, T3Client, install_daemon_client, server_executable};
    use crate::callback::send_check::{SendCheck, SendFailure};
    use crate::t3::rpc::Exit;
    use crate::t3::test_support::{
        FakeT3Server, Fixture, SESSION_ID, T3_THREAD_ID, dispatched, live_pid, ticket,
        write_runtime,
    };
    use crate::t3::{
        ProviderThread, T3Env, TurnStart, WakeOutcome, probe_async, wake_thread_checked,
    };

    struct TestFixture {
        _dir: TempDir,
        env: T3Env,
        userdata: PathBuf,
        issue_log: PathBuf,
        revoke_log: PathBuf,
    }

    impl TestFixture {
        fn new(origin: &str, pid: i32) -> Self {
            Self::with_delays(origin, pid, None, None)
        }

        fn with_revoke_delay(origin: &str, pid: i32, revoke_sleep_secs: Option<&str>) -> Self {
            Self::with_delays(origin, pid, None, revoke_sleep_secs)
        }

        fn with_delays(
            origin: &str,
            pid: i32,
            issue_sleep_secs: Option<&str>,
            revoke_sleep_secs: Option<&str>,
        ) -> Self {
            let dir = TempDir::new().unwrap();
            let userdata = dir.path().join(".t3/userdata");
            fs::create_dir_all(&userdata).unwrap();
            write_runtime(&userdata, origin, pid);

            let bin = dir.path().join("bin");
            fs::create_dir_all(&bin).unwrap();
            let issue_log = dir.path().join("issues.log");
            let revoke_log = dir.path().join("revocations.log");
            let counter_file = dir.path().join("counter");
            fs::write(&counter_file, "0").unwrap();
            let issue_sleep =
                issue_sleep_secs.map_or_else(String::new, |secs| format!("/bin/sleep {secs}\n"));
            let revoke_sleep =
                revoke_sleep_secs.map_or_else(String::new, |secs| format!("/bin/sleep {secs}\n"));

            // each `auth session issue` returns a distinct sequential sessionId and token;
            // use shell built-ins only since PATH contains only `bin`
            let script = format!(
                "#!/bin/sh\n\
                 case \"$1 $2 $3\" in\n\
                   'auth session issue')\n\
                     read -r n < '{}'\n\
                     n=$((n + 1))\n\
                     printf '%s\\n' \"$n\" > '{}'\n\
                     printf 'session-%s\\n' \"$n\" >> '{}'\n\
                     printf '{{\"sessionId\":\"session-%s\",\"token\":\"token-%s\",\"method\":\"bearer-access-token\",\"scopes\":[]}}\\n' \"$n\" \"$n\"\n\
                     {issue_sleep}\
                     ;;\n\
                   'auth session revoke')\n\
                     {revoke_sleep}\
                     printf '%s\\n' \"$4\" >> '{}'\n\
                     ;;\n\
                   *) exit 3 ;;\n\
                 esac\n",
                counter_file.display(),
                counter_file.display(),
                issue_log.display(),
                revoke_log.display(),
            );
            let script_path = bin.join("t3");
            fs::write(&script_path, script).unwrap();
            fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();

            Self {
                env: T3Env::new(dir.path().to_path_buf(), bin.into_os_string()),
                _dir: dir,
                userdata,
                issue_log,
                revoke_log,
            }
        }

        async fn wait_for_revocations(&self, expected: &[&str]) {
            let deadline = Instant::now() + Duration::from_secs(3);
            while self.revocations().len() < expected.len() && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(self.revocations(), expected);
        }

        fn issues(&self) -> Vec<String> {
            fs::read_to_string(&self.issue_log)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect()
        }

        fn revocations(&self) -> Vec<String> {
            fs::read_to_string(&self.revoke_log)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect()
        }
    }

    struct Replay {
        head: Vec<u8>,
        offset: usize,
        stream: TcpStream,
    }

    impl AsyncRead for Replay {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if self.offset < self.head.len() {
                let remaining = &self.head[self.offset..];
                let take = remaining.len().min(buf.remaining());
                buf.put_slice(&remaining[..take]);
                self.offset += take;
                return Poll::Ready(Ok(()));
            }
            Pin::new(&mut self.stream).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for Replay {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.stream).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_shutdown(cx)
        }
    }

    async fn read_http_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await?;
            head.push(byte[0]);
        }
        Ok(head)
    }

    async fn write_http(stream: &mut TcpStream, status: u16, body: &Value) {
        let body = body.to_string();
        let response = format!(
            "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
        let _ = stream.flush().await;
    }

    struct MuxTestServer {
        origin: String,
        tickets: Arc<Mutex<Vec<String>>>,
        sockets: Arc<AtomicUsize>,
        request_ids: Arc<Mutex<Vec<String>>>,
        reject_token: Arc<Mutex<Option<String>>>,
        drop_after_rpcs: Arc<Mutex<VecDeque<usize>>>,
        reverse_batch: Arc<AtomicUsize>,
        descriptor_delay: Arc<Mutex<Duration>>,
        ticket_delay: Arc<Mutex<Duration>>,
        hold_first_ws_reply: Arc<Notify>,
        hold_first_ws_enabled: Arc<AtomicUsize>,
        first_ws_received: Arc<Notify>,
        server_version: Arc<Mutex<String>>,
        stop: Option<oneshot::Sender<()>>,
    }

    impl MuxTestServer {
        async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let tickets = Arc::new(Mutex::new(Vec::new()));
            let sockets = Arc::new(AtomicUsize::new(0));
            let request_ids = Arc::new(Mutex::new(Vec::new()));
            let reject_token = Arc::new(Mutex::new(None));
            let drop_after_rpcs = Arc::new(Mutex::new(VecDeque::new()));
            let reverse_batch = Arc::new(AtomicUsize::new(0));
            let descriptor_delay = Arc::new(Mutex::new(Duration::ZERO));
            let ticket_delay = Arc::new(Mutex::new(Duration::ZERO));
            let hold_first_ws_reply = Arc::new(Notify::new());
            let hold_first_ws_enabled = Arc::new(AtomicUsize::new(0));
            let first_ws_received = Arc::new(Notify::new());
            let server_version = Arc::new(Mutex::new("0.1.14".to_string()));
            let (stop_tx, mut stop_rx) = oneshot::channel();

            let tickets_bg = Arc::clone(&tickets);
            let sockets_bg = Arc::clone(&sockets);
            let req_ids_bg = Arc::clone(&request_ids);
            let reject_bg = Arc::clone(&reject_token);
            let drop_bg = Arc::clone(&drop_after_rpcs);
            let reverse_bg = Arc::clone(&reverse_batch);
            let descriptor_delay_bg = Arc::clone(&descriptor_delay);
            let ticket_delay_bg = Arc::clone(&ticket_delay);
            let hold_reply_bg = Arc::clone(&hold_first_ws_reply);
            let hold_enabled_bg = Arc::clone(&hold_first_ws_enabled);
            let received_bg = Arc::clone(&first_ws_received);
            let version_bg = Arc::clone(&server_version);

            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut stop_rx => break,
                        accepted = listener.accept() => {
                            let Ok((mut stream, _)) = accepted else { break };
                            let tickets = Arc::clone(&tickets_bg);
                            let sockets = Arc::clone(&sockets_bg);
                            let req_ids = Arc::clone(&req_ids_bg);
                            let reject = Arc::clone(&reject_bg);
                            let drop_after = Arc::clone(&drop_bg);
                            let reverse = Arc::clone(&reverse_bg);
                            let descriptor_delay = Arc::clone(&descriptor_delay_bg);
                            let ticket_delay = Arc::clone(&ticket_delay_bg);
                            let hold_reply = Arc::clone(&hold_reply_bg);
                            let hold_enabled = Arc::clone(&hold_enabled_bg);
                            let received = Arc::clone(&received_bg);
                            let version = Arc::clone(&version_bg);
                            tokio::spawn(async move {
                                let Ok(head) = read_http_head(&mut stream).await else { return };
                                let text = String::from_utf8_lossy(&head).into_owned();
                                let path = text.split_whitespace().nth(1).unwrap_or_default().to_owned();
                                let header = |name: &str| {
                                    text.split("\r\n")
                                        .filter_map(|line| line.split_once(':'))
                                        .find(|(k, _)| k.eq_ignore_ascii_case(name))
                                        .map(|(_, v)| v.trim().to_owned())
                                };
                                if path.starts_with("/.well-known/t3/environment") {
                                    let delay = *descriptor_delay.lock().unwrap();
                                    if !delay.is_zero() {
                                        tokio::time::sleep(delay).await;
                                    }
                                    let ver = version.lock().unwrap().clone();
                                    write_http(&mut stream, 200, &json!({
                                        "orchestrationProtocolVersion": 2,
                                        "serverVersion": ver
                                    })).await;
                                    return;
                                }
                                if path.starts_with("/api/auth/websocket-ticket") {
                                    let delay = *ticket_delay.lock().unwrap();
                                    if !delay.is_zero() {
                                        tokio::time::sleep(delay).await;
                                    }
                                    let auth = header("authorization").unwrap_or_default();
                                    tickets.lock().unwrap().push(auth.clone());
                                    let rejected = reject.lock().unwrap().clone();
                                    if rejected.as_deref().is_some_and(|bad| auth == format!("Bearer {bad}")) {
                                        write_http(&mut stream, 401, &json!({ "error": "expired" })).await;
                                    } else {
                                        write_http(&mut stream, 200, &json!({ "ticket": "t-1" })).await;
                                    }
                                    return;
                                }
                                if path.starts_with("/api/projects/mutate") {
                                    let len = header("content-length")
                                        .and_then(|v| v.parse::<usize>().ok())
                                        .unwrap_or(0);
                                    let mut body = vec![0_u8; len];
                                    let _ = stream.read_exact(&mut body).await;
                                    let auth = header("authorization").unwrap_or_default();
                                    let rejected = reject.lock().unwrap().clone();
                                    if rejected.as_deref().is_some_and(|bad| auth == format!("Bearer {bad}")) {
                                        write_http(&mut stream, 401, &json!({ "error": "expired" })).await;
                                    } else {
                                        write_http(&mut stream, 200, &json!({ "ok": true, "auth": auth })).await;
                                    }
                                    return;
                                }
                                if path.starts_with("/ws?") {
                                    let sock_idx = sockets.fetch_add(1, Ordering::Relaxed);
                                    let replay = Replay { head, offset: 0, stream };
                                    let Ok((_, mut ws)) = ServerBuilder::new().accept(replay).await else { return };
                                    let drop_limit = drop_after.lock().unwrap().pop_front();
                                    let mut handled = 0_usize;
                                    let batch_size = reverse.load(Ordering::Relaxed);
                                    let mut batch: Vec<Value> = Vec::new();
                                    while let Some(Ok(msg)) = ws.next().await {
                                        if msg.is_close() {
                                            break;
                                        }
                                        let Some(text) = msg.as_text() else { continue };
                                        let req: Value = serde_json::from_str(text).unwrap();
                                        if req["_tag"] != "Request" {
                                            continue;
                                        }
                                        let id = req["id"].as_str().unwrap().to_owned();
                                        req_ids.lock().unwrap().push(id.clone());
                                        if sock_idx == 0 && hold_enabled.load(Ordering::Acquire) == 1 && handled == 0 {
                                            received.notify_one();
                                            hold_reply.notified().await;
                                        }
                                        if batch_size > 0 {
                                            batch.push(req);
                                            if batch.len() == batch_size {
                                                for req in batch.drain(..).rev() {
                                                    let reply = json!({
                                                        "_tag": "Exit",
                                                        "requestId": req["id"],
                                                        "exit": { "_tag": "Success", "value": req["payload"] }
                                                    });
                                                    if ws.send(Message::text(reply.to_string())).await.is_err() {
                                                        return;
                                                    }
                                                }
                                            }
                                            continue;
                                        }
                                        let reply = json!({
                                            "_tag": "Exit",
                                            "requestId": id,
                                            "exit": { "_tag": "Success", "value": req["payload"] }
                                        });
                                        if ws.send(Message::text(reply.to_string())).await.is_err() {
                                            return;
                                        }
                                        handled += 1;
                                        if drop_limit.is_some_and(|limit| handled >= limit) {
                                            let _ = ws.close().await;
                                            break;
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            });

            Self {
                origin,
                tickets,
                sockets,
                request_ids,
                reject_token,
                drop_after_rpcs,
                reverse_batch,
                descriptor_delay,
                ticket_delay,
                hold_first_ws_reply,
                hold_first_ws_enabled,
                first_ws_received,
                server_version,
                stop: Some(stop_tx),
            }
        }
    }

    impl Drop for MuxTestServer {
        fn drop(&mut self) {
            if let Some(stop) = self.stop.take() {
                let _ = stop.send(());
            }
        }
    }

    #[tokio::test]
    async fn caches_session_and_reuses_persistent_ws_across_multiple_rpcs() {
        let server = MuxTestServer::start().await;
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        for n in 1..=3 {
            let exit = client
                .call_rpc("test.echo", &json!({ "n": n }), Duration::from_secs(2))
                .await
                .unwrap();
            assert!(matches!(exit, Exit::Success(val) if val == json!({ "n": n })));
        }

        // 1 session issued, 1 ticket, 1 WebSocket, 0 premature revocations, sequential requestIds
        assert_eq!(fixture.issues(), ["session-1"]);
        assert!(fixture.revocations().is_empty());
        assert_eq!(
            server.tickets.lock().unwrap().as_slice(),
            ["Bearer token-1"]
        );
        assert_eq!(server.sockets.load(Ordering::Relaxed), 1);
        assert_eq!(
            server.request_ids.lock().unwrap().as_slice(),
            ["1", "2", "3"]
        );

        // shutdown closes the WS and revokes the cached session exactly once
        client.shutdown().await;
        client.shutdown().await;
        assert_eq!(fixture.revocations(), ["session-1"]);
    }

    #[tokio::test]
    async fn reissues_session_on_401_for_ticket_and_authed_http() {
        let server = MuxTestServer::start().await;
        server.drop_after_rpcs.lock().unwrap().push_back(1);
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        // RPC 1 establishes session-1, then server drops the WS
        let first = client
            .call_rpc("test.echo", &json!({ "step": 1 }), Duration::from_secs(2))
            .await
            .unwrap();
        assert!(matches!(first, Exit::Success(val) if val == json!({ "step": 1 })));
        assert_eq!(fixture.issues(), ["session-1"]);

        // give the mux a moment to observe the peer Close frame
        tokio::time::sleep(Duration::from_millis(50)).await;

        // server now rejects token-1 with 401 on ticket issuance
        *server.reject_token.lock().unwrap() = Some("token-1".into());
        let second = client
            .call_rpc("test.echo", &json!({ "step": 2 }), Duration::from_secs(2))
            .await
            .unwrap();
        assert!(matches!(second, Exit::Success(val) if val == json!({ "step": 2 })));
        assert_eq!(fixture.issues(), ["session-1", "session-2"]);
        fixture.wait_for_revocations(&["session-1"]).await;

        // server now rejects token-2 with 401 on authenticated HTTP POST
        *server.reject_token.lock().unwrap() = Some("token-2".into());
        let response = client
            .post_json_authed(
                "/api/projects/mutate",
                &json!({ "ok": true }),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(response.status, 200);
        let body: Value = serde_json::from_str(&response.body).unwrap();
        assert_eq!(body["auth"], "Bearer token-3");
        assert_eq!(fixture.issues(), ["session-1", "session-2", "session-3"]);
        fixture
            .wait_for_revocations(&["session-1", "session-2"])
            .await;

        client.shutdown().await;
        assert_eq!(
            fixture.revocations(),
            ["session-1", "session-2", "session-3"]
        );
    }

    #[tokio::test]
    async fn reissues_session_when_nearing_expiry_and_revokes_previous() {
        let server = MuxTestServer::start().await;
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::with_timing(
            fixture.env.clone(),
            SessionMode::Cached,
            Duration::from_millis(120),
            Duration::from_millis(60),
        );

        client
            .call_rpc("test.echo", &json!({ "step": 1 }), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(fixture.issues(), ["session-1"]);
        assert!(fixture.revocations().is_empty());

        tokio::time::sleep(Duration::from_millis(80)).await;

        client
            .call_rpc("test.echo", &json!({ "step": 2 }), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(fixture.issues(), ["session-1", "session-2"]);
        fixture.wait_for_revocations(&["session-1"]).await;

        client.shutdown().await;
        assert_eq!(fixture.revocations(), ["session-1", "session-2"]);
    }

    #[tokio::test]
    async fn session_refresh_drains_in_flight_rpc_without_interrupting_it() {
        let server = MuxTestServer::start().await;
        server.hold_first_ws_enabled.store(1, Ordering::Release);
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::with_timing(
            fixture.env.clone(),
            SessionMode::Cached,
            Duration::from_millis(120),
            Duration::from_millis(60),
        );

        let c1 = Arc::clone(&client);
        let first_task = tokio::spawn(async move {
            c1.call_rpc("test.slow", &json!({ "id": 1 }), Duration::from_secs(5))
                .await
        });
        server.first_ws_received.notified().await;

        // wait until session-1 crosses its refresh threshold while RPC #1 is still in flight
        tokio::time::sleep(Duration::from_millis(80)).await;

        // RPC #2 refreshes to session-2 + socket #2 while RPC #1 stays alive on socket #1
        let second = client
            .call_rpc("test.fast", &json!({ "id": 2 }), Duration::from_secs(2))
            .await
            .unwrap();
        assert!(matches!(second, Exit::Success(val) if val == json!({ "id": 2 })));
        assert_eq!(fixture.issues(), ["session-1", "session-2"]);
        // session-1 is NOT revoked while RPC #1 is still in flight
        assert!(fixture.revocations().is_empty());

        // release RPC #1's reply; it finishes cleanly on socket #1, then session-1 is revoked
        server.hold_first_ws_reply.notify_one();
        let first = first_task.await.unwrap().unwrap();
        assert!(matches!(first, Exit::Success(val) if val == json!({ "id": 1 })));

        // background drain revokes session-1 once RPC #1 completes
        let deadline = Instant::now() + Duration::from_secs(2);
        while fixture.revocations().is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fixture.revocations(), ["session-1"]);

        client.shutdown().await;
        assert_eq!(fixture.revocations(), ["session-1", "session-2"]);
    }

    #[tokio::test]
    async fn rotates_and_revokes_old_session_on_runtime_origin_change() {
        let server_a = MuxTestServer::start().await;
        let server_b = MuxTestServer::start().await;
        let fixture = TestFixture::new(&server_a.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        client
            .call_rpc(
                "test.echo",
                &json!({ "server": "a" }),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(server_a.sockets.load(Ordering::Relaxed), 1);
        assert_eq!(fixture.issues(), ["session-1"]);
        assert!(fixture.revocations().is_empty());

        // point server-runtime.json at the restarted server B
        write_runtime(&fixture.userdata, &server_b.origin, live_pid());

        client
            .call_rpc(
                "test.echo",
                &json!({ "server": "b" }),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(server_b.sockets.load(Ordering::Relaxed), 1);
        assert_eq!(fixture.issues(), ["session-1", "session-2"]);
        fixture.wait_for_revocations(&["session-1"]).await;

        client.shutdown().await;
        assert_eq!(fixture.revocations(), ["session-1", "session-2"]);
    }

    #[tokio::test]
    async fn multiplexes_concurrent_calls_and_reconnects_after_ws_drop() {
        let server = MuxTestServer::start().await;
        server.reverse_batch.store(3, Ordering::Relaxed);
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        let p1 = json!({ "k": 1 });
        let p2 = json!({ "k": 2 });
        let p3 = json!({ "k": 3 });
        let (r1, r2, r3) = tokio::join!(
            client.call_rpc("test.mux", &p1, Duration::from_secs(2)),
            client.call_rpc("test.mux", &p2, Duration::from_secs(2)),
            client.call_rpc("test.mux", &p3, Duration::from_secs(2)),
        );
        assert!(matches!(r1, Ok(Exit::Success(v)) if v == p1));
        assert!(matches!(r2, Ok(Exit::Success(v)) if v == p2));
        assert!(matches!(r3, Ok(Exit::Success(v)) if v == p3));
        assert_eq!(fixture.issues(), ["session-1"]);
        assert_eq!(server.sockets.load(Ordering::Relaxed), 1);

        // now verify reconnect after WS drop reuses the SAME cached bearer session
        let drop_server = MuxTestServer::start().await;
        drop_server.drop_after_rpcs.lock().unwrap().push_back(1);
        write_runtime(&fixture.userdata, &drop_server.origin, live_pid());

        client
            .call_rpc("test.drop", &json!({ "n": 1 }), Duration::from_secs(2))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        client
            .call_rpc("test.drop", &json!({ "n": 2 }), Duration::from_secs(2))
            .await
            .unwrap();
        // rotated once for the new server, then reconnected WS without re-issuing a token
        assert_eq!(fixture.issues(), ["session-1", "session-2"]);
        assert_eq!(drop_server.sockets.load(Ordering::Relaxed), 2);
        assert_eq!(drop_server.tickets.lock().unwrap().len(), 2);

        client.shutdown().await;
        assert_eq!(fixture.revocations(), ["session-1", "session-2"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_check_calling_handle_block_on_does_not_panic() {
        let server = MuxTestServer::start().await;
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        // matches production `event_sender/jobs.rs`: SendCheck calls Handle::block_on
        let handle = tokio::runtime::Handle::current();
        let allow_check: SendCheck = Arc::new(move || {
            let ok = handle.block_on(async { true });
            if ok {
                Ok(())
            } else {
                Err(SendFailure::Suppressed)
            }
        });
        let exit = client
            .call_rpc_full(
                "test.checked",
                &json!({ "ok": true }),
                Duration::from_secs(2),
                Some(&allow_check),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(matches!(exit, Exit::Success(val) if val == json!({ "ok": true })));

        let handle = tokio::runtime::Handle::current();
        let suppress_check: SendCheck = Arc::new(move || {
            let ok = handle.block_on(async { false });
            if ok {
                Ok(())
            } else {
                Err(SendFailure::Suppressed)
            }
        });
        let err = client
            .call_rpc_full(
                "test.suppressed",
                &json!({ "ok": false }),
                Duration::from_secs(2),
                Some(&suppress_check),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err.failure,
            ApiFailure::Delivery(SendFailure::Suppressed)
        ));
        assert!(!err.sent);
        // suppressed check wrote zero frames to the WebSocket
        assert_eq!(server.request_ids.lock().unwrap().as_slice(), ["1"]);

        client.shutdown().await;
    }

    #[tokio::test]
    async fn reconnect_and_rpc_share_one_deadline() {
        let server = MuxTestServer::start().await;
        *server.ticket_delay.lock().unwrap() = Duration::from_millis(350);
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        let started = Instant::now();
        let err = client
            .call_rpc("test.slow_ticket", &json!({}), Duration::from_millis(200))
            .await
            .unwrap_err();
        assert!(matches!(err.failure, ApiFailure::Unavailable(_)), "{err:?}");
        assert!(!err.sent);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "elapsed {:?}",
            started.elapsed()
        );
        client.shutdown().await;
    }

    #[tokio::test]
    async fn server_check_rejects_downgraded_server_after_rotation() {
        let server_new = MuxTestServer::start().await;
        let server_old = MuxTestServer::start().await;
        *server_old.server_version.lock().unwrap() = "0.1.11".into();

        let fixture = TestFixture::new(&server_new.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);
        let require_0_1_12 = |desc: &super::ServerDescriptor| {
            if desc.server_version.as_deref() == Some("0.1.14") {
                Ok(())
            } else {
                Err("server too old".into())
            }
        };

        client
            .call_rpc_verified(
                "test.delete",
                &json!({ "n": 1 }),
                Duration::from_secs(2),
                require_0_1_12,
                None,
            )
            .await
            .unwrap();
        assert_eq!(server_new.sockets.load(Ordering::Relaxed), 1);

        // server rolls back to 0.1.11 mid-pass
        write_runtime(&fixture.userdata, &server_old.origin, live_pid());
        let err = client
            .call_rpc_verified(
                "test.delete",
                &json!({ "n": 2 }),
                Duration::from_secs(2),
                require_0_1_12,
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err.failure, ApiFailure::Unavailable(ref msg) if msg == "server too old"));
        assert!(!err.sent);
        assert_eq!(server_old.sockets.load(Ordering::Relaxed), 0);

        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn daemon_client_falls_back_to_callback_saved_path() {
        let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
        let fixture = Fixture::mapped(Some(&server), live_pid());

        // daemon starts with an empty PATH and no desktop shim
        let daemon_env = T3Env::new(fixture.env.home.clone(), OsString::new());
        let guard = install_daemon_client(&daemon_env);

        // callback provides its saved PATH containing the mock `t3`
        let thread = ProviderThread::Claude(SESSION_ID.parse().unwrap());
        let callback_env = fixture.env.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            wake_thread_checked(
                &callback_env,
                thread,
                "via callback PATH",
                None,
                TurnStart::Auto,
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            outcome,
            WakeOutcome::Woken {
                t3_thread: T3_THREAD_ID.into()
            }
        );

        guard.shutdown().await;
        assert_eq!(fixture.revocations(), ["fake-session"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelling_probe_async_still_revokes_its_session() {
        let server = MuxTestServer::start().await;
        server.hold_first_ws_enabled.store(1, Ordering::Release);
        let fixture = TestFixture::new(&server.origin, live_pid());
        crate::t3::test_support::V2State::create(&fixture.userdata.join("statev2.sqlite"));

        let env = fixture.env.clone();
        let task = tokio::spawn(async move { probe_async(&env).await });
        server.first_ws_received.notified().await;
        task.abort();
        let _ = task.await;

        let deadline = Instant::now() + Duration::from_secs(2);
        while fixture.revocations().is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fixture.issues(), ["session-1"]);
        assert_eq!(fixture.revocations(), ["session-1"]);
    }

    #[tokio::test]
    async fn sync_call_on_single_thread_runtime_with_installed_client_does_not_deadlock() {
        let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
        let fixture = Fixture::mapped(Some(&server), live_pid());
        let guard = install_daemon_client(&fixture.env);

        // calling a sync API directly on a current-thread Tokio runtime must not deadlock
        let thread = ProviderThread::Claude(SESSION_ID.parse().unwrap());
        let outcome =
            wake_thread_checked(&fixture.env, thread, "no deadlock", None, TurnStart::Auto)
                .unwrap();
        assert_eq!(
            outcome,
            WakeOutcome::Woken {
                t3_thread: T3_THREAD_ID.into()
            }
        );

        guard.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn daemon_installed_client_shares_session_and_revokes_on_shutdown() {
        let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched(), dispatched()]);
        let fixture = Fixture::mapped(Some(&server), live_pid());
        let guard = install_daemon_client(&fixture.env);

        let thread = ProviderThread::Claude(SESSION_ID.parse().unwrap());
        let env1 = fixture.env.clone();
        let env2 = fixture.env.clone();
        let first = tokio::task::spawn_blocking(move || {
            wake_thread_checked(&env1, thread, "one", None, TurnStart::Auto)
        })
        .await
        .unwrap()
        .unwrap();
        let second = tokio::task::spawn_blocking(move || {
            wake_thread_checked(&env2, thread, "two", None, TurnStart::Auto)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            first,
            WakeOutcome::Woken {
                t3_thread: T3_THREAD_ID.into()
            }
        );
        assert_eq!(second, first);

        // shared daemon client: 1 ticket + 2 WS RPCs, 0 revocations while daemon is running
        let requests = server.requests();
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert_eq!(requests[0].path, "/api/auth/websocket-ticket");
        assert_eq!(requests[1].method, "WS");
        assert_eq!(requests[2].method, "WS");
        assert!(fixture.revocations().is_empty());

        guard.shutdown().await;
        assert_eq!(fixture.revocations(), ["fake-session"]);
    }

    #[test]
    fn cli_one_shot_revokes_session_on_exit_without_daemon_client() {
        let server = FakeT3Server::start(Some(2), vec![ticket(), dispatched()]);
        let fixture = Fixture::mapped(Some(&server), live_pid());
        let thread = ProviderThread::Claude(SESSION_ID.parse().unwrap());

        let outcome =
            wake_thread_checked(&fixture.env, thread, "one-shot", None, TurnStart::Auto).unwrap();
        assert_eq!(
            outcome,
            WakeOutcome::Woken {
                t3_thread: T3_THREAD_ID.into()
            }
        );
        assert_eq!(fixture.revocations(), ["fake-session"]);
    }

    #[test]
    fn native_executable_path_lookup_works_without_ps() {
        let current = crate::cleanup::executable_path(Pid::this()).unwrap();
        assert!(current.is_file(), "{}", current.display());
        assert!(current.is_absolute(), "{}", current.display());
        // current test binary is not named `t3`, so server_executable filters it out cleanly
        assert_eq!(server_executable(live_pid()), None);

        // desktop shim fallback works even with empty PATH (no `ps` or `which`)
        let dir = TempDir::new().unwrap();
        let shim = dir.path().join(".t3/bin/t3");
        fs::create_dir_all(shim.parent().unwrap()).unwrap();
        fs::write(&shim, "#!/bin/sh\nexit 0\n").unwrap();
        let env = T3Env::new(dir.path().to_path_buf(), OsString::new());
        let cli = super::T3Cli::resolve(&env, live_pid()).unwrap();
        assert_eq!(cli.executable, shim);
    }

    #[tokio::test]
    async fn fresh_session_401_is_reported_as_api_change() {
        let server = MuxTestServer::start().await;
        *server.reject_token.lock().unwrap() = Some("token-1".into());
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Scoped);

        let error = client
            .call_rpc("test.echo", &json!({}), Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(matches!(error.failure, ApiFailure::Changed(_)), "{error:?}");
        assert!(!error.sent);
        // fresh session is NOT needlessly re-issued when it fails on first use
        assert_eq!(fixture.issues(), ["session-1"]);

        client.shutdown().await;
        assert_eq!(fixture.revocations(), ["session-1"]);
    }

    #[tokio::test]
    async fn slow_session_revocation_does_not_exceed_rpc_deadline() {
        let server_a = MuxTestServer::start().await;
        let server_b = MuxTestServer::start().await;
        // revoking an old session sleeps 1s, longer than the rotating RPC's 600ms budget
        let fixture = TestFixture::with_revoke_delay(&server_a.origin, live_pid(), Some("1"));
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        client
            .call_rpc("test.echo", &json!({ "step": 1 }), Duration::from_secs(2))
            .await
            .unwrap();
        write_runtime(&fixture.userdata, &server_b.origin, live_pid());

        let started = Instant::now();
        let exit = client
            .call_rpc(
                "test.echo",
                &json!({ "step": 2 }),
                Duration::from_millis(600),
            )
            .await
            .unwrap();
        assert!(matches!(exit, Exit::Success(val) if val == json!({ "step": 2 })));
        assert!(
            started.elapsed() < Duration::from_millis(600),
            "elapsed {:?}",
            started.elapsed()
        );

        // shutdown waits for both the background-retiring session and the active session
        client.shutdown().await;
        let mut revocations = fixture.revocations();
        revocations.sort();
        assert_eq!(revocations, ["session-1", "session-2"]);
    }

    #[tokio::test]
    async fn cancelling_rotation_mid_auth_still_revokes_retired_session() {
        let server_a = MuxTestServer::start().await;
        let server_b = MuxTestServer::start().await;
        *server_b.descriptor_delay.lock().unwrap() = Duration::from_secs(2);
        let fixture = TestFixture::new(&server_a.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        client
            .call_rpc("test.echo", &json!({ "step": 1 }), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(fixture.issues(), ["session-1"]);

        // trigger rotation to server_b, then cancel the caller while server_b's descriptor stalls
        write_runtime(&fixture.userdata, &server_b.origin, live_pid());
        let c = Arc::clone(&client);
        let rotation = tokio::spawn(async move {
            let _ = c
                .call_rpc("test.echo", &json!({ "step": 2 }), Duration::from_secs(5))
                .await;
        });
        tokio::time::sleep(Duration::from_millis(80)).await;
        rotation.abort();
        let _ = rotation.await;

        fixture.wait_for_revocations(&["session-1"]).await;
        client.shutdown().await;
        assert_eq!(fixture.revocations(), ["session-1"]);
    }

    #[tokio::test]
    async fn same_port_restart_downgrade_is_rejected_by_verified_call() {
        let server = MuxTestServer::start().await;
        // drop the socket after RPC #1 so RPC #2 must open a replacement socket
        server.drop_after_rpcs.lock().unwrap().push_back(1);
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);
        let require_0_1_12 = |desc: &super::ServerDescriptor| {
            if desc.server_version.as_deref() == Some("0.1.14") {
                Ok(())
            } else {
                Err("server too old".into())
            }
        };

        client
            .call_rpc_verified(
                "test.delete",
                &json!({ "n": 1 }),
                Duration::from_secs(2),
                require_0_1_12,
                None,
            )
            .await
            .unwrap();
        assert_eq!(server.sockets.load(Ordering::Relaxed), 1);

        // give the mux a moment to observe socket close, then downgrade the same origin/PID to 0.1.11
        tokio::time::sleep(Duration::from_millis(50)).await;
        *server.server_version.lock().unwrap() = "0.1.11".into();

        let err = client
            .call_rpc_verified(
                "test.delete",
                &json!({ "n": 2 }),
                Duration::from_secs(2),
                require_0_1_12,
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err.failure, ApiFailure::Unavailable(ref msg) if msg == "server too old"));
        assert!(!err.sent);
        // zero replacement sockets opened against the downgraded same-port server
        assert_eq!(server.sockets.load(Ordering::Relaxed), 1);

        client.shutdown().await;
    }

    #[tokio::test]
    async fn ordinary_reconnect_after_same_port_downgrade_blocks_retention_delete() {
        let server = MuxTestServer::start().await;
        server.drop_after_rpcs.lock().unwrap().push_back(1);
        let fixture = TestFixture::new(&server.origin, live_pid());
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);
        let require_0_1_12 = |desc: &super::ServerDescriptor| {
            if desc.server_version.as_deref() == Some("0.1.14") {
                Ok(())
            } else {
                Err("server too old".into())
            }
        };

        // initial call runs on 0.1.14, then socket drops
        client
            .call_rpc("test.wake", &json!({ "n": 1 }), Duration::from_secs(2))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // server downgrades on the same port and PID, then an ordinary call reconnects
        *server.server_version.lock().unwrap() = "0.1.11".into();
        client
            .call_rpc("test.wake", &json!({ "n": 2 }), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(server.sockets.load(Ordering::Relaxed), 2);
        let ids_before = server.request_ids.lock().unwrap().len();

        // retention delete on that live socket must see the refreshed 0.1.11 descriptor and refuse
        let err = client
            .call_rpc_verified(
                "test.delete",
                &json!({ "n": 3 }),
                Duration::from_secs(2),
                require_0_1_12,
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err.failure, ApiFailure::Unavailable(ref msg) if msg == "server too old"));
        assert!(!err.sent);
        assert_eq!(server.request_ids.lock().unwrap().len(), ids_before);

        client.shutdown().await;
    }

    #[tokio::test]
    async fn cancelling_during_token_issue_revokes_orphaned_session() {
        let server = MuxTestServer::start().await;
        let fixture = TestFixture::with_delays(&server.origin, live_pid(), Some("0.25"), None);
        let client = T3Client::new(fixture.env.clone(), SessionMode::Cached);

        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            let _ = c
                .call_rpc("test.echo", &json!({}), Duration::from_secs(5))
                .await;
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        while fixture.issues().is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fixture.issues(), ["session-1"]);
        // abort caller after T3 created the session but before the CLI exits
        task.abort();
        let _ = task.await;

        fixture.wait_for_revocations(&["session-1"]).await;
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn guard_drop_during_first_token_issue_revokes_session() {
        let server = MuxTestServer::start().await;
        let fixture = TestFixture::with_delays(&server.origin, live_pid(), Some("0.25"), None);
        let guard = install_daemon_client(&fixture.env);
        let client = Arc::clone(guard.client());

        let task = tokio::spawn(async move {
            let _ = client
                .call_rpc("test.echo", &json!({}), Duration::from_secs(5))
                .await;
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        while fixture.issues().is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fixture.issues(), ["session-1"]);
        // drop the daemon guard while the first token issue is still in flight
        drop(guard);

        let _ = task.await;
        fixture.wait_for_revocations(&["session-1"]).await;
    }
}
