//! One authenticated T3 WebSocket that a retention pass deletes threads over
//!
//! It follows the same local contracts as [`crate::t3`]: `server-runtime.json`
//! names the server's `pid` and `origin`, `GET /.well-known/t3/environment`
//! reports orchestration protocol 2 and a `serverVersion` of `0.1.12` or
//! later, the first whose `thread.delete` purges the thread's history, the
//! server's own `t3` binary issues a bearer session with
//! `t3 auth session issue --json`, and
//! `POST /api/auth/websocket-ticket` turns it into a ticket for `/ws`. T3
//! serves Effect RPC there; see [`crate::t3`]'s `rpc` module for the frames.
//! Unlike a wake, which makes one call per session, a pass issues one session,
//! opens one socket, sends every `thread.delete` over it with its own request
//! id, and revokes the session when it is dropped
//!
//! T3 keeps a receipt of every command id it has seen and answers a repeated
//! id with that receipt, a refusal included, so each pass sends its deletes
//! under ids of its own: a delete T3 refused once is judged again next pass

use std::ffi::OsStr;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tungstenite::handshake::HandshakeError;
use tungstenite::{Message, WebSocket};
use uuid::{Builder, Uuid};

use crate::http::{self, HttpMethod, HttpRequest};
use crate::t3::T3Env;

/// The only orchestration protocol whose `thread.delete` this pass knows
const ORCHESTRATION_PROTOCOL: u64 = 2;

/// First T3 whose `thread.delete` purges the thread's history; `0.1.11`
/// speaks protocol 2 but only marks the thread deleted, which frees nothing
const PURGING_SERVER: (u64, u64, u64) = (0, 1, 12);

/// Longest one HTTP request, `t3` command, or RPC call may take
const CALL_TIMEOUT: Duration = Duration::from_secs(15);

/// Lifetime of the issued session; a pass revokes it sooner, and a crash
/// leaves it to expire
const SESSION_TTL: &str = "15m";

const CLI_OUTPUT_LIMIT: u64 = 64 * 1024;
const CLI_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
const DISPATCH_METHOD: &str = "orchestration.dispatchCommand";
const DISPATCH_ERROR: &str = "OrchestrationV2DispatchCommandError";

/// Launcher the desktop app installs for its bundled CLI, under the home
const DESKTOP_CLI_SHIM: &str = ".t3/bin/t3";

/// Why one `thread.delete` did not succeed
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DeleteError {
    /// T3 answered with its typed dispatch refusal, so it did not act
    Refused(String),
    /// The socket failed or T3 answered with something unexpected; T3 may
    /// have acted, and later calls on this session cannot be trusted
    Broken(String),
}

impl DeleteError {
    pub(super) fn detail(&self) -> &str {
        match self {
            Self::Refused(detail) | Self::Broken(detail) => detail,
        }
    }
}

/// An open socket on a running T3 server, with the session that opened it
pub(super) struct Session {
    // fields drop in order: the socket closes before the session is revoked
    socket: WebSocket<DeadlineStream>,
    next_request: u64,
    /// Scopes this pass's command ids
    pass: Uuid,
    _token: IssuedToken,
}

impl Session {
    /// Find the running server, issue a session, and open its socket
    pub(super) fn open(env: &T3Env) -> Result<Self, String> {
        let runtime = load_runtime(&env.userdata())?;
        require_server(&runtime.origin)?;
        let cli = Cli::resolve(env, runtime.pid)?;
        let token = cli.issue_token()?;
        let ticket = issue_ticket(&runtime.origin, &token.value)?;
        let socket = connect(&runtime.origin, &ticket, Instant::now() + CALL_TIMEOUT)?;
        Ok(Self {
            socket,
            next_request: 1,
            pass: Uuid::now_v7(),
            _token: token,
        })
    }

    /// Soft-delete one thread with T3's own `thread.delete`
    ///
    /// The command id derives from the pass and the thread, so the same delete
    /// sent twice in one pass is one command to T3
    pub(super) fn delete_thread(&mut self, thread: &str) -> Result<(), DeleteError> {
        let payload = json!({
            "type": "thread.delete",
            "commandId": command_id(self.pass, thread),
            "threadId": thread,
        });
        match self.call(DISPATCH_METHOD, &payload)? {
            Exit::Success => Ok(()),
            Exit::Failure(cause) => Err(dispatch_failure(&cause)),
        }
    }

    /// Close the socket; the session is revoked when `self` drops
    pub(super) fn close(mut self) {
        self.socket.get_mut().deadline = Instant::now() + Duration::from_secs(1);
        let _ = self.socket.close(None);
        let _ = self.socket.flush();
    }

    fn call(&mut self, tag: &str, payload: &Value) -> Result<Exit, DeleteError> {
        let id = self.next_request.to_string();
        self.next_request += 1;
        self.socket.get_mut().deadline = Instant::now() + CALL_TIMEOUT;
        let request = json!({
            "_tag": "Request",
            "id": id,
            "tag": tag,
            "payload": payload,
            "headers": []
        });
        self.socket
            .send(Message::text(request.to_string()))
            .map_err(|error| DeleteError::Broken(format!("send RPC {tag}: {error}")))?;
        read_exit(&mut self.socket, &id)
    }
}

/// `commandId` of the delete of `thread` in `pass`
pub(super) fn command_id(pass: Uuid, thread: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"homebased-t3-retention-delete");
    hasher.update([0]);
    hasher.update(pass.as_bytes());
    hasher.update(thread.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Builder::from_custom_bytes(bytes).into_uuid().to_string()
}

/// Decoded `Exit` of one call
enum Exit {
    Success,
    Failure(Vec<Value>),
}

fn read_exit(socket: &mut WebSocket<DeadlineStream>, id: &str) -> Result<Exit, DeleteError> {
    let broken = DeleteError::Broken;
    loop {
        let text = match socket.read() {
            Ok(Message::Text(text)) => text,
            Ok(Message::Close(_)) => {
                return Err(broken(
                    "T3 closed the WebSocket before the RPC reply".into(),
                ));
            }
            Ok(_) => continue,
            Err(tungstenite::Error::Io(error))
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
            {
                return Err(broken("T3 RPC reply timed out".into()));
            }
            Err(error) => return Err(broken(format!("read T3 RPC reply: {error}"))),
        };
        let value: Value = serde_json::from_str(text.as_str())
            .map_err(|_| broken("T3 RPC frame is not valid JSON".into()))?;
        let messages = match value {
            Value::Array(messages) => messages,
            message => vec![message],
        };
        for message in messages {
            match message.get("_tag").and_then(Value::as_str) {
                Some("Exit") if same_id(message.get("requestId"), id) => {
                    return decode_exit(message.get("exit"));
                }
                Some("Ping") => socket
                    .send(Message::text(json!({ "_tag": "Pong" }).to_string()))
                    .map_err(|error| broken(format!("answer RPC ping: {error}")))?,
                Some("Defect" | "ClientProtocolError") => {
                    return Err(broken("T3 RPC reported a protocol error".into()));
                }
                _ => {}
            }
        }
    }
}

fn same_id(value: Option<&Value>, id: &str) -> bool {
    match value {
        Some(Value::String(value)) => value == id,
        Some(Value::Number(value)) => value.to_string() == id,
        _ => false,
    }
}

fn decode_exit(exit: Option<&Value>) -> Result<Exit, DeleteError> {
    let changed = |detail: &str| DeleteError::Broken(detail.into());
    let exit = exit.ok_or_else(|| changed("T3 RPC Exit has no exit"))?;
    match exit.get("_tag").and_then(Value::as_str) {
        Some("Success") => Ok(Exit::Success),
        Some("Failure") => exit
            .get("cause")
            .and_then(Value::as_array)
            .map(|cause| Exit::Failure(cause.clone()))
            .ok_or_else(|| changed("T3 RPC failure has no cause array")),
        _ => Err(changed("T3 RPC exit has an unknown _tag")),
    }
}

/// Only T3's typed dispatch error proves it did not act
fn dispatch_failure(cause: &[Value]) -> DeleteError {
    let first = cause.first();
    let tag = first
        .filter(|cause| cause.get("_tag").and_then(Value::as_str) == Some("Fail"))
        .and_then(|cause| cause.get("error"))
        .and_then(|error| error.get("_tag"))
        .and_then(Value::as_str);
    match tag {
        Some(DISPATCH_ERROR) => {
            let message = first
                .and_then(|cause| cause.get("error"))
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("no detail");
            DeleteError::Refused(format!("T3 refused the delete: {message}"))
        }
        Some(tag) => DeleteError::Broken(format!("thread.delete failed with {tag}")),
        None => DeleteError::Broken("thread.delete failed with a defect or interrupt".into()),
    }
}

#[derive(Debug, Deserialize)]
struct RuntimeFile {
    version: u32,
    pid: i32,
    origin: String,
}

fn load_runtime(userdata: &Path) -> Result<RuntimeFile, String> {
    let bytes = std::fs::read(userdata.join("server-runtime.json"))
        .map_err(|_| "T3 server runtime file is missing".to_string())?;
    let runtime: RuntimeFile = serde_json::from_slice(&bytes)
        .map_err(|_| "T3 server runtime file is invalid".to_string())?;
    if runtime.version != 1 || runtime.pid <= 0 || authority(&runtime.origin).is_none() {
        return Err("T3 server runtime file is invalid".into());
    }
    match kill(Pid::from_raw(runtime.pid), None) {
        Ok(()) | Err(Errno::EPERM) => Ok(runtime),
        Err(_) => Err("T3 server process is not running".into()),
    }
}

/// `host:port` of an `http://` origin without a path
fn authority(origin: &str) -> Option<&str> {
    let authority = origin.strip_prefix("http://")?;
    let plain = !authority.is_empty()
        && !authority.contains(['/', '?', '#', '@'])
        && !authority.chars().any(char::is_whitespace);
    plain.then_some(authority)
}

/// Require a server whose `thread.delete` this pass knows and that purges
fn require_server(origin: &str) -> Result<(), String> {
    let response = http::send_direct(&HttpRequest {
        method: HttpMethod::Get,
        url: &format!("{origin}/.well-known/t3/environment"),
        bearer: None,
        json_body: None,
        timeout: CALL_TIMEOUT,
    })?;
    if response.status != 200 {
        return Err(format!(
            "T3 environment descriptor returned HTTP {}",
            response.status
        ));
    }
    let descriptor = serde_json::from_str::<Value>(&response.body).ok();
    let field = |name: &str| descriptor.as_ref().and_then(|value| value.get(name));
    match field("orchestrationProtocolVersion").and_then(Value::as_u64) {
        Some(ORCHESTRATION_PROTOCOL) => {}
        Some(version) => {
            return Err(format!(
                "T3 speaks orchestration protocol {version}, not {ORCHESTRATION_PROTOCOL}"
            ));
        }
        None => return Err("T3 older than 0.1.0 has no thread.delete this pass knows".into()),
    }
    let (major, minor, patch) = PURGING_SERVER;
    match field("serverVersion").and_then(Value::as_str) {
        Some(version) if purges(version) => Ok(()),
        Some(version) => Err(format!(
            "T3 {version} does not purge a deleted thread; {major}.{minor}.{patch} or later does"
        )),
        None => Err(format!(
            "T3 reports no server version; {major}.{minor}.{patch} or later purges a deleted thread"
        )),
    }
}

/// Whether the T3 release `version` is [`PURGING_SERVER`] or later
///
/// A pre-release of that very release may predate the purge, and a version
/// that does not parse proves nothing, so neither counts
fn purges(version: &str) -> bool {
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
    match (major, minor, patch).cmp(&PURGING_SERVER) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => pre.is_none(),
        std::cmp::Ordering::Less => false,
    }
}

/// The running server's `t3` executable, run with the user's HOME and PATH
struct Cli {
    executable: PathBuf,
    env: T3Env,
}

/// macOS has no `/proc`; `ps -o comm=` prints the full executable path there
fn process_path_from_ps(pid: i32) -> Option<PathBuf> {
    let output = Command::new("ps")
        .args(["-o", "comm=", "-p", &pid.to_string()])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    let path = String::from_utf8(output.stdout).ok()?;
    let path = path.trim();
    (output.status.success() && path.starts_with('/')).then(|| PathBuf::from(path))
}

impl Cli {
    fn resolve(env: &T3Env, pid: i32) -> Result<Self, String> {
        // the server binary is also the CLI, of the same version
        let server = std::fs::read_link(format!("/proc/{pid}/exe"))
            .ok()
            .or_else(|| process_path_from_ps(pid))
            .filter(|path| path.file_name() == Some(OsStr::new("t3")) && path.is_file());
        let shim = Some(env.home.join(DESKTOP_CLI_SHIM)).filter(|path| path.is_file());
        let executable = match server.or(shim) {
            Some(executable) => executable,
            None => {
                let cwd = std::env::current_dir()
                    .map_err(|_| "could not read the current directory".to_string())?;
                which::which_in("t3", Some(&env.path), cwd)
                    .map_err(|_| "t3 is not installed or is not on PATH".to_string())?
            }
        };
        Ok(Self {
            executable,
            env: env.clone(),
        })
    }

    /// Run one command, killing its process group at the deadline
    fn run(&self, label: &str, args: &[&str]) -> Result<(bool, Vec<u8>), String> {
        // `t3` prefers an inherited `T3CODE_HOME` over `HOME`
        let mut child = Command::new(&self.executable)
            .args(args)
            .env("PATH", &self.env.path)
            .env("HOME", &self.env.home)
            .env("T3CODE_HOME", self.env.home.join(".t3"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|_| format!("could not start {label}"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| format!("could not read {label} output"))?;
        let (sender, receiver) = mpsc::channel::<Vec<u8>>();
        std::thread::spawn(move || {
            let mut stdout = stdout.take(CLI_OUTPUT_LIMIT);
            let mut chunk = [0_u8; 8192];
            loop {
                match stdout.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => {
                        if sender.send(chunk[..read].to_vec()).is_err() {
                            break;
                        }
                    }
                }
            }
        });

        let deadline = Instant::now() + CALL_TIMEOUT;
        let status = loop {
            if let Some(status) = child
                .try_wait()
                .map_err(|_| format!("could not wait for {label}"))?
            {
                break status;
            }
            if Instant::now() >= deadline {
                if let Ok(pid) = i32::try_from(child.id()) {
                    let _ = kill(Pid::from_raw(-pid), Signal::SIGKILL);
                }
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("{label} timed out"));
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        // a descendant can hold the pipe open after the child exits
        let drain = Instant::now() + CLI_DRAIN_TIMEOUT;
        let mut stdout = Vec::new();
        while let Some(left) = drain.checked_duration_since(Instant::now()) {
            match receiver.recv_timeout(left) {
                Ok(chunk) => stdout.extend_from_slice(&chunk),
                Err(_) => break,
            }
        }
        Ok((status.success(), stdout))
    }

    fn issue_token(&self) -> Result<IssuedToken, String> {
        let (success, stdout) = self.run(
            "t3 auth session issue",
            &[
                "auth",
                "session",
                "issue",
                "--json",
                "--ttl",
                SESSION_TTL,
                "--label",
                "homebased-retention",
            ],
        )?;
        let value = serde_json::from_slice::<Value>(&stdout).ok();
        let field = |name: &str| {
            value
                .as_ref()
                .and_then(|value| value.get(name))
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(str::to_owned)
        };
        // a session that was issued is revoked even when the rest is unusable
        let revoker = field("sessionId").map(|session| Revoker {
            cli: Self {
                executable: self.executable.clone(),
                env: self.env.clone(),
            },
            session,
        });
        if !success {
            return Err("t3 auth session issue failed".into());
        }
        let (Some(revoker), Some(value)) = (revoker, field("token")) else {
            return Err("t3 auth session issue printed no session and token".into());
        };
        Ok(IssuedToken {
            value,
            _revoker: revoker,
        })
    }
}

/// A bearer token whose session is revoked when this drops
struct IssuedToken {
    value: String,
    _revoker: Revoker,
}

struct Revoker {
    cli: Cli,
    session: String,
}

impl Drop for Revoker {
    fn drop(&mut self) {
        let _ = self.cli.run(
            "t3 auth session revoke",
            &["auth", "session", "revoke", &self.session],
        );
    }
}

fn issue_ticket(origin: &str, token: &str) -> Result<String, String> {
    let response = http::send_direct(&HttpRequest {
        method: HttpMethod::Post,
        url: &format!("{origin}/api/auth/websocket-ticket"),
        bearer: Some(token),
        json_body: None,
        timeout: CALL_TIMEOUT,
    })?;
    if response.status != 200 {
        return Err(format!(
            "T3 WebSocket ticket returned HTTP {}",
            response.status
        ));
    }
    serde_json::from_str::<Value>(&response.body)
        .ok()
        .and_then(|value| value.get("ticket")?.as_str().map(str::to_owned))
        .filter(|ticket| !ticket.is_empty())
        .ok_or_else(|| "T3 WebSocket ticket response has no ticket".into())
}

fn connect(
    origin: &str,
    ticket: &str,
    deadline: Instant,
) -> Result<WebSocket<DeadlineStream>, String> {
    let authority = authority(origin).ok_or("T3 origin is not a plain http origin")?;
    // a name lookup could block past the deadline, and T3 writes a numeric origin
    let address = authority
        .replacen("localhost:", "127.0.0.1:", 1)
        .parse::<SocketAddr>()
        .map_err(|_| format!("T3 origin {authority} is not an IP address"))?;
    let left = deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or("T3 WebSocket connect timed out")?;
    let stream = TcpStream::connect_timeout(&address, left)
        .map_err(|error| format!("connect to T3 WebSocket: {error}"))?;
    let stream = DeadlineStream { stream, deadline };
    let url = format!(
        "ws://{authority}/ws?wsTicket={}&orchestrationProtocol={ORCHESTRATION_PROTOCOL}",
        percent_encode(ticket)
    );
    match tungstenite::client(url.as_str(), stream) {
        Ok((socket, _)) => Ok(socket),
        Err(HandshakeError::Failure(tungstenite::Error::Http(response))) => Err(format!(
            "T3 WebSocket upgrade returned HTTP {}",
            response.status().as_u16()
        )),
        Err(error) => Err(format!("T3 WebSocket upgrade failed: {error}")),
    }
}

fn percent_encode(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// TCP stream whose reads and writes wait only until one deadline, which
/// each call moves
///
/// A socket timeout bounds one wait, and one WebSocket read can make many
struct DeadlineStream {
    stream: TcpStream,
    deadline: Instant,
}

impl DeadlineStream {
    fn arm(&self) -> io::Result<()> {
        let left = self
            .deadline
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or_else(|| io::Error::from(ErrorKind::TimedOut))?;
        self.stream.set_read_timeout(Some(left))?;
        self.stream.set_write_timeout(Some(left))
    }
}

impl Read for DeadlineStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.arm()?;
        self.stream.read(buf)
    }
}

impl Write for DeadlineStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.arm()?;
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.arm()?;
        self.stream.flush()
    }
}
