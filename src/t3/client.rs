//! Unified async T3 Code client with daemon-scoped session caching and
//! persistent multiplexed WebSocket RPC
//!
//! In daemon mode ([`install_daemon_client`]), every T3 caller in the process
//! shares one [`T3Client`] keyed by `~/.t3/userdata`: it caches the verified
//! `(server_pid, origin, descriptor)`, bearer session `(session_id, token,
//! expires_at)`, and persistent multiplexed [`WsConnection`]. Sessions refresh
//! lazily on approaching expiry, HTTP/WS `401`/`403` auth rejection, WebSocket
//! drop, or `server-runtime.json` PID/origin rotation, revoking the displaced
//! session cleanly. Dropping the [`DaemonClientGuard`] on daemon shutdown
//! closes the socket and revokes the cached session once.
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
use std::sync::atomic::{AtomicBool, Ordering};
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
use tokio::sync::Mutex as AsyncMutex;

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
        let executable = match server_executable(server_pid).or_else(|| desktop_cli_shim(env)) {
            Some(executable) => executable,
            None => {
                let cwd = std::env::current_dir()
                    .map_err(|_| "could not read current directory".to_string())?;
                which::which_in("t3", Some(&env.path), &cwd)
                    .map_err(|_| "t3 is not installed or is not on PATH".to_string())?
            }
        };
        Ok(Self {
            executable,
            env: env.clone(),
            timeout: CLI_TIMEOUT,
        })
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

    /// Run one command synchronously on the T3 bridge runtime
    #[cfg(test)]
    pub(super) fn run_blocking(&self, label: &str, args: &[&str]) -> Result<CliOutput, String> {
        let cli = self.clone();
        let label = label.to_owned();
        let owned_args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        T3Bridge::run(async move {
            let refs: Vec<&str> = owned_args.iter().map(String::as_str).collect();
            cli.run_async(&label, &refs).await
        })?
    }

    pub(super) async fn issue_session(
        &self,
        ttl_arg: &str,
        fallback_ttl: Duration,
    ) -> Result<IssuedSession, IssueError> {
        let issued_at = Instant::now();
        let output = self
            .run_async(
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
    let url = format!("{origin}/.well-known/t3/environment");
    let response = send_direct_async(HttpMethod::Get, url, None, None, timeout)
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
    timeout: Duration,
) -> Result<HttpResponse, String> {
    tokio::task::spawn_blocking(move || {
        http::send_direct(&HttpRequest {
            method,
            url: &url,
            bearer: bearer.as_deref(),
            json_body: json_body.as_ref(),
            timeout,
        })
    })
    .await
    .map_err(|error| format!("HTTP worker failed: {error}"))?
}

enum TicketError {
    AuthRejected(u16),
    Failure(ApiFailure),
}

async fn issue_ticket(
    origin: &str,
    token: &str,
    timeout: Duration,
    fresh_session: bool,
) -> Result<String, TicketError> {
    let url = format!("{origin}/api/auth/websocket-ticket");
    let response = send_direct_async(HttpMethod::Post, url, Some(token.to_owned()), None, timeout)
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

struct DisplacedSession {
    cli: T3Cli,
    session_id: String,
    ws: Option<WsConnection>,
}

impl DisplacedSession {
    fn from_cached(session: CachedSession) -> Self {
        Self {
            cli: session.cli,
            session_id: session.session_id,
            ws: session.ws,
        }
    }

    async fn close_and_revoke(self, fallback_cli: Option<&T3Cli>) {
        if let Some(ws) = self.ws {
            ws.close().await;
        }
        // if T3 upgraded and removed the old version's binary, fall back to the new server's CLI
        let cli = if self.cli.executable.is_file() {
            &self.cli
        } else {
            fallback_cli.unwrap_or(&self.cli)
        };
        cli.revoke_session(&self.session_id).await;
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
    shutting_down: AtomicBool,
    has_session: AtomicBool,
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
            shutting_down: AtomicBool::new(false),
            has_session: AtomicBool::new(false),
            state: AsyncMutex::new(ConnectionState::Idle),
        })
    }

    #[cfg(test)]
    pub(crate) fn with_timing(
        env: T3Env,
        mode: SessionMode,
        session_ttl: Duration,
        refresh_margin: Duration,
    ) -> Arc<Self> {
        Self::with_options(
            env,
            mode,
            session_ttl,
            DEFAULT_SESSION_TTL_ARG,
            refresh_margin,
            Handle::try_current().ok(),
        )
    }

    /// Build a one-shot client preloaded with an already-verified server and
    /// freshly issued session (used by [`super::probe`] so it validates token
    /// issuance and dispatch with a single session)
    pub(super) fn from_issued_session(
        env: T3Env,
        pid: i32,
        origin: String,
        descriptor: ServerDescriptor,
        issued: IssuedSession,
    ) -> Arc<Self> {
        Arc::new(Self {
            env,
            mode: SessionMode::Scoped,
            session_ttl: DEFAULT_SESSION_TTL,
            session_ttl_arg: DEFAULT_SESSION_TTL_ARG,
            refresh_margin: DEFAULT_REFRESH_MARGIN,
            runtime: Handle::try_current().ok(),
            shutting_down: AtomicBool::new(false),
            has_session: AtomicBool::new(true),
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
        })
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

    /// Verify the running T3 server and its environment descriptor without issuing a session
    pub(crate) async fn check_server(&self) -> Result<ServerDescriptor, ApiFailure> {
        self.check_server_with_timeout(DESCRIPTOR_TIMEOUT).await
    }

    /// Verify the running T3 server and its environment descriptor using `timeout`
    pub(crate) async fn check_server_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<ServerDescriptor, ApiFailure> {
        let target = self.load_target()?;
        let mut state = self.state.lock().await;
        if self.shutting_down.load(Ordering::Acquire) || matches!(*state, ConnectionState::ShutDown)
        {
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }

        let displaced = match &*state {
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
                match std::mem::replace(&mut *state, ConnectionState::Idle) {
                    ConnectionState::Authenticated(old) => Some(DisplacedSession::from_cached(old)),
                    _ => None,
                }
            }
            ConnectionState::Verified { .. } => {
                *state = ConnectionState::Idle;
                None
            }
            ConnectionState::Idle | ConnectionState::ShutDown => None,
        };
        if displaced.is_some() {
            self.has_session.store(false, Ordering::Release);
        }

        let result = fetch_descriptor(&target.origin, timeout).await;
        let fallback_cli = T3Cli::resolve(&self.env, target.pid).ok();
        if let Ok(descriptor) = &result {
            *state = ConnectionState::Verified {
                target,
                descriptor: descriptor.clone(),
            };
        }
        drop(state);

        if let Some(old) = displaced {
            old.close_and_revoke(fallback_cli.as_ref()).await;
        }
        result
    }

    /// Ensure an authenticated persistent WebSocket is open (for eager checks such as retention)
    pub(crate) async fn connect_ws(
        &self,
        timeout: Duration,
    ) -> Result<ServerDescriptor, ApiFailure> {
        let (descriptor, _) = self.ensure_ws(timeout).await?;
        Ok(descriptor)
    }

    /// Sync cached state with the current `server-runtime.json`, revoking any
    /// session whose server PID or origin changed
    pub(crate) async fn invalidate_if_runtime_changed(&self) {
        let current = self.load_target().ok();
        let displaced = {
            let mut state = self.state.lock().await;
            let mismatch = match (&*state, &current) {
                (ConnectionState::Authenticated(session), Some(target)) => {
                    session.target != *target
                }
                (ConnectionState::Authenticated(_), None) => true,
                (ConnectionState::Verified { target: cached, .. }, Some(target)) => {
                    cached != target
                }
                (ConnectionState::Verified { .. }, None) => true,
                _ => false,
            };
            if !mismatch {
                return;
            }
            match std::mem::replace(&mut *state, ConnectionState::Idle) {
                ConnectionState::Authenticated(old) => {
                    self.has_session.store(false, Ordering::Release);
                    Some(DisplacedSession::from_cached(old))
                }
                _ => None,
            }
        };
        if let Some(old) = displaced {
            let fallback_cli = current
                .as_ref()
                .and_then(|target| T3Cli::resolve(&self.env, target.pid).ok());
            old.close_and_revoke(fallback_cli.as_ref()).await;
        }
    }

    /// Send one RPC over the persistent multiplexed WebSocket
    pub(crate) async fn call_rpc(
        &self,
        tag: &str,
        payload: &Value,
        timeout: Duration,
    ) -> Result<Exit, CallError> {
        self.call_rpc_checked(tag, payload, timeout, None).await
    }

    /// Send one RPC, running `before_send` after connection setup and before
    /// writing any request bytes to the WebSocket
    pub(crate) async fn call_rpc_checked(
        &self,
        tag: &str,
        payload: &Value,
        timeout: Duration,
        before_send: Option<&SendCheck>,
    ) -> Result<Exit, CallError> {
        for attempt in 0..2 {
            let (_, ws) = self.ensure_ws(timeout).await.map_err(CallError::from)?;
            let conn_id = ws.id();

            if let Some(check) = before_send {
                check().map_err(|failure| CallError::from(ApiFailure::Delivery(failure)))?;
            }

            match ws.call(tag, payload, timeout).await {
                Ok(exit) => return Ok(exit),
                Err(error) if !error.sent && attempt == 0 => {
                    // idle socket died before any request bytes were written; reconnect once
                    self.invalidate_ws(conn_id).await;
                }
                Err(error) => {
                    if !ws.is_alive() {
                        self.invalidate_ws(conn_id).await;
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

    /// Send an authenticated `POST` JSON request, refreshing a cached session once on `401`/`403`
    pub(super) async fn post_json_authed(
        &self,
        path: &str,
        body: &Value,
        timeout: Duration,
    ) -> Result<HttpResponse, ApiFailure> {
        for attempt in 0..2 {
            let (origin, session_id, token, fresh) =
                self.ensure_session(DESCRIPTOR_TIMEOUT).await?;
            let url = format!("{origin}{path}");
            let response = send_direct_async(
                HttpMethod::Post,
                url,
                Some(token),
                Some(body.clone()),
                timeout,
            )
            .await
            .map_err(ApiFailure::Unavailable)?;
            if matches!(response.status, 401 | 403) && !fresh && attempt == 0 {
                self.invalidate_session(&session_id).await;
                continue;
            }
            return Ok(response);
        }
        Err(ApiFailure::Unavailable(
            "T3 authenticated HTTP request failed after session refresh".into(),
        ))
    }

    /// Close any open WebSocket and revoke the cached bearer session once
    pub(crate) async fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let displaced = {
            let mut state = self.state.lock().await;
            let previous = std::mem::replace(&mut *state, ConnectionState::ShutDown);
            self.has_session.store(false, Ordering::Release);
            match previous {
                ConnectionState::Authenticated(old) => Some(DisplacedSession::from_cached(old)),
                ConnectionState::Idle
                | ConnectionState::Verified { .. }
                | ConnectionState::ShutDown => None,
            }
        };
        if let Some(old) = displaced {
            old.close_and_revoke(None).await;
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
        descriptor_timeout: Duration,
    ) -> Result<(String, String, String, bool), ApiFailure> {
        let target = self.load_target()?;
        let mut state = self.state.lock().await;
        if self.shutting_down.load(Ordering::Acquire) || matches!(*state, ConnectionState::ShutDown)
        {
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }

        let mut displaced: Option<DisplacedSession> = None;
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
                    displaced = Some(DisplacedSession::from_cached(old));
                }
                self.has_session.store(false, Ordering::Release);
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

        let issued_res = self
            .authenticate_target(&target, cached_descriptor, descriptor_timeout)
            .await;

        let new_cli_for_revoke = issued_res.as_ref().ok().map(|(_, s)| s.cli.clone());
        let output = match issued_res {
            Ok((descriptor, issued)) => {
                if self.shutting_down.load(Ordering::Acquire) {
                    drop(state);
                    if let Some(old) = displaced {
                        old.close_and_revoke(Some(&issued.cli)).await;
                    }
                    issued.cli.revoke_session(&issued.session_id).await;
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
            Err(error) => Err(error),
        };
        drop(state);

        if let Some(old) = displaced {
            old.close_and_revoke(new_cli_for_revoke.as_ref()).await;
        }
        output
    }

    async fn authenticate_target(
        &self,
        target: &ServerTarget,
        cached_descriptor: Option<ServerDescriptor>,
        descriptor_timeout: Duration,
    ) -> Result<(ServerDescriptor, IssuedSession), ApiFailure> {
        let descriptor = match cached_descriptor {
            Some(descriptor) => descriptor,
            None => fetch_descriptor(&target.origin, descriptor_timeout).await?,
        };
        let cli = T3Cli::resolve(&self.env, target.pid).map_err(ApiFailure::Unavailable)?;
        let issued = cli
            .issue_session(self.session_ttl_arg, self.session_ttl)
            .await
            .map_err(ApiFailure::from)?;
        Ok((descriptor, issued))
    }

    /// Ensure an authenticated session and live persistent [`WsConnection`]
    async fn ensure_ws(
        &self,
        timeout: Duration,
    ) -> Result<(ServerDescriptor, WsConnection), ApiFailure> {
        let target = self.load_target()?;
        let mut state = self.state.lock().await;
        if self.shutting_down.load(Ordering::Acquire) || matches!(*state, ConnectionState::ShutDown)
        {
            return Err(ApiFailure::Unavailable("T3 client is shutting down".into()));
        }

        // fast path: same server, non-expiring token, live WebSocket
        if let ConnectionState::Authenticated(session) = &*state
            && session.target == target
            && !session.needs_refresh(self.refresh_margin)
            && let Some(ws) = &session.ws
            && ws.is_alive()
        {
            return Ok((session.descriptor.clone(), ws.clone()));
        }

        let mut displaced: Vec<DisplacedSession> = Vec::new();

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
            let cached_descriptor = match std::mem::replace(&mut *state, ConnectionState::Idle) {
                ConnectionState::Authenticated(old) => {
                    let descriptor = (old.target == target).then(|| old.descriptor.clone());
                    displaced.push(DisplacedSession::from_cached(old));
                    self.has_session.store(false, Ordering::Release);
                    descriptor
                }
                ConnectionState::Verified {
                    target: cached,
                    descriptor,
                } if cached == target => Some(descriptor),
                _ => None,
            };

            let descriptor_timeout = timeout.min(DESCRIPTOR_TIMEOUT);
            match self
                .authenticate_target(&target, cached_descriptor, descriptor_timeout)
                .await
            {
                Ok((descriptor, issued)) => {
                    if self.shutting_down.load(Ordering::Acquire) {
                        drop(state);
                        for old in displaced {
                            old.close_and_revoke(Some(&issued.cli)).await;
                        }
                        issued.cli.revoke_session(&issued.session_id).await;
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
                }
                Err(error) => {
                    drop(state);
                    let fallback = T3Cli::resolve(&self.env, target.pid).ok();
                    for old in displaced {
                        old.close_and_revoke(fallback.as_ref()).await;
                    }
                    return Err(error);
                }
            }
        }

        // open a fresh WebSocket, refreshing once if a cached token is rejected with 401/403
        let result = loop {
            let (origin, token, descriptor, fresh_session) = match &mut *state {
                ConnectionState::Authenticated(session) => (
                    session.target.origin.clone(),
                    session.token.clone(),
                    session.descriptor.clone(),
                    std::mem::take(&mut session.fresh_for_ws),
                ),
                _ => {
                    break Err(ApiFailure::Unavailable(
                        "T3 session unavailable while opening WebSocket".into(),
                    ));
                }
            };

            let ticket = match issue_ticket(&origin, &token, timeout, fresh_session).await {
                Ok(ticket) => ticket,
                Err(TicketError::AuthRejected(_)) if !fresh_session => {
                    match self
                        .rotate_cached_session(&mut state, &target, &mut displaced)
                        .await
                    {
                        Ok(()) => continue,
                        Err(error) => break Err(error),
                    }
                }
                Err(TicketError::AuthRejected(status)) => {
                    break Err(ApiFailure::Changed(format!(
                        "WebSocket ticket returned HTTP {status} with a fresh session token"
                    )));
                }
                Err(TicketError::Failure(error)) => break Err(error),
            };

            match WsConnection::connect(&origin, &ticket, timeout).await {
                Ok(ws) => {
                    if let ConnectionState::Authenticated(session) = &mut *state {
                        let old_ws = session.ws.replace(ws.clone());
                        if let Some(old_ws) = old_ws {
                            old_ws.close().await;
                        }
                    }
                    break Ok((descriptor, ws));
                }
                Err(UpgradeError::Http(status))
                    if matches!(status, 401 | 403) && !fresh_session =>
                {
                    match self
                        .rotate_cached_session(&mut state, &target, &mut displaced)
                        .await
                    {
                        Ok(()) => continue,
                        Err(error) => break Err(error),
                    }
                }
                Err(UpgradeError::Http(status)) => break Err(upgrade_failure(status)),
                Err(UpgradeError::Unavailable(detail)) => {
                    break Err(ApiFailure::Unavailable(detail));
                }
            }
        };

        let fallback_cli = match &*state {
            ConnectionState::Authenticated(session) => Some(session.cli.clone()),
            _ => T3Cli::resolve(&self.env, target.pid).ok(),
        };
        drop(state);

        for old in displaced {
            old.close_and_revoke(fallback_cli.as_ref()).await;
        }
        result
    }

    async fn rotate_cached_session(
        &self,
        state: &mut ConnectionState,
        target: &ServerTarget,
        displaced: &mut Vec<DisplacedSession>,
    ) -> Result<(), ApiFailure> {
        let cached_descriptor = match std::mem::replace(state, ConnectionState::Idle) {
            ConnectionState::Authenticated(old) => {
                let descriptor = (old.target == *target).then(|| old.descriptor.clone());
                displaced.push(DisplacedSession::from_cached(old));
                self.has_session.store(false, Ordering::Release);
                descriptor
            }
            _ => None,
        };
        let (descriptor, issued) = self
            .authenticate_target(target, cached_descriptor, DESCRIPTOR_TIMEOUT)
            .await?;
        if self.shutting_down.load(Ordering::Acquire) {
            issued.cli.revoke_session(&issued.session_id).await;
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

    async fn invalidate_ws(&self, conn_id: u64) {
        let old_ws = {
            let mut state = self.state.lock().await;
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
            ws.close().await;
        }
    }

    async fn invalidate_session(&self, failed_session_id: &str) {
        let displaced = {
            let mut state = self.state.lock().await;
            match &*state {
                ConnectionState::Authenticated(session)
                    if session.session_id == failed_session_id =>
                {
                    let descriptor = session.descriptor.clone();
                    let target = session.target.clone();
                    let previous = std::mem::replace(
                        &mut *state,
                        ConnectionState::Verified { target, descriptor },
                    );
                    self.has_session.store(false, Ordering::Release);
                    match previous {
                        ConnectionState::Authenticated(old) => {
                            Some(DisplacedSession::from_cached(old))
                        }
                        _ => None,
                    }
                }
                _ => None,
            }
        };
        if let Some(old) = displaced {
            old.close_and_revoke(None).await;
        }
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

    /// Explicitly shut down and revoke the cached session asynchronously
    #[cfg(test)]
    pub(crate) async fn shutdown(mut self) {
        self.deregister();
        self.shut_down = true;
        self.client.shutdown().await;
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
        self.client.shutting_down.store(true, Ordering::Release);
        if !self.client.has_session.load(Ordering::Acquire) {
            return;
        }
        let client = Arc::clone(&self.client);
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
    F: FnOnce(Arc<T3Client>) -> Fut,
    Fut: Future<Output = T>,
{
    if let Some(client) = T3Client::installed(&env.userdata()) {
        return op(client).await;
    }
    let client = T3Client::new(env.clone(), SessionMode::Scoped);
    let result = op(Arc::clone(&client)).await;
    client.shutdown().await;
    result
}

/// Run an async [`T3Client`] operation from a synchronous caller
///
/// Uses the daemon-installed client on the daemon runtime when present, or a
/// one-shot [`SessionMode::Scoped`] client on the background bridge runtime
/// (revoking its session cleanly before returning)
pub(crate) fn with_client_blocking<T, F, Fut>(env: &T3Env, op: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce(Arc<T3Client>) -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
{
    if let Some(client) = T3Client::installed(&env.userdata()) {
        let handle = client.runtime.clone();
        return run_on_target(handle, async move { op(client).await });
    }
    let env = env.clone();
    T3Bridge::run(async move {
        let client = T3Client::new(env, SessionMode::Scoped);
        let result = op(Arc::clone(&client)).await;
        client.shutdown().await;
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
        return client;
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
        Ok(_) => {
            // inside a current-thread Tokio runtime (e.g., tests); spawn on target handle
            // if it is a different runtime, otherwise fall back to T3Bridge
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
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use nix::unistd::Pid;
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio_websockets::{Message, ServerBuilder};

    use super::{ApiFailure, SessionMode, T3Client, install_daemon_client, server_executable};
    use crate::t3::rpc::Exit;
    use crate::t3::test_support::{
        FakeT3Server, Fixture, SESSION_ID, T3_THREAD_ID, dispatched, live_pid, ticket,
        write_runtime,
    };
    use crate::t3::{ProviderThread, T3Env, TurnStart, WakeOutcome, wake_thread_checked};

    struct TestFixture {
        _dir: TempDir,
        env: T3Env,
        userdata: PathBuf,
        issue_log: PathBuf,
        revoke_log: PathBuf,
    }

    impl TestFixture {
        fn new(origin: &str, pid: i32) -> Self {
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
                     ;;\n\
                   'auth session revoke')\n\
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
            let (stop_tx, mut stop_rx) = oneshot::channel();

            let tickets_bg = Arc::clone(&tickets);
            let sockets_bg = Arc::clone(&sockets);
            let req_ids_bg = Arc::clone(&request_ids);
            let reject_bg = Arc::clone(&reject_token);
            let drop_bg = Arc::clone(&drop_after_rpcs);
            let reverse_bg = Arc::clone(&reverse_batch);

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
                                    write_http(&mut stream, 200, &json!({
                                        "orchestrationProtocolVersion": 2,
                                        "serverVersion": "0.1.14"
                                    })).await;
                                    return;
                                }
                                if path.starts_with("/api/auth/websocket-ticket") {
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
                                    sockets.fetch_add(1, Ordering::Relaxed);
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
        assert_eq!(fixture.revocations(), ["session-1"]);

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
        assert_eq!(fixture.revocations(), ["session-1", "session-2"]);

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
        assert_eq!(fixture.revocations(), ["session-1"]);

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
}
