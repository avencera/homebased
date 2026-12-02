//! Services: long-lived processes an agent starts and does not wait on, such
//! as dev servers, binding proxies, emulators, and device test runners
//!
//! A service runs on this machine under a `service-run` worker, which the
//! daemon starts detached from the agent's shell, in the caller's directory
//! and with the caller's whole environment. It belongs to the thread that
//! started it, identified like the thread `task run` reports to. It ends when
//! `service stop` asks, when that thread's T3 thread is archived, settled, or
//! deleted, when its `--max` lifetime elapses, or when it exits on its own.
//! Only the last, and a worker that vanished, send its owner one
//! `SERVICE_EXITED` event, so an agent learns that its server died but is not
//! woken by a stop it asked for or that cleanup made
//!
//! A standing service is the other kind: config.toml declares it, no thread
//! owns it, and the daemon keeps it running; see [`standing`]
//!
//! Services are not tasks: they have no output-inactivity check, never make
//! a thread wait, and `homebased wait` does not take their ids

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::cleanup::ProcessIdentity;
use crate::domain::{API_VERSION, ExitReason, TaskEnv, ThreadId};
use crate::error::AppError;
use crate::machine::MachineId;
use crate::submission::CallbackContext;

pub mod standing;
pub mod worker;

pub use standing::{Standing, StandingName};

/// Event a service's owner gets when the service exits without being asked to
pub const EXITED_EVENT: &str = "SERVICE_EXITED";

/// Output lines a readiness failure and `SERVICE_EXITED` carry
pub const TAIL_LINES: usize = 20;

/// A service, chosen by the daemon
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServiceId(Uuid);

impl ServiceId {
    /// Allocate a new v7 id
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// The service a known UUID names
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }
}

impl Default for ServiceId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ServiceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ServiceId {
    type Err = AppError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(raw).map(Self).map_err(|_| AppError::Usage {
            message: format!("service id must be a UUID: {raw}"),
        })
    }
}

/// When `service start` counts a service as up
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Readiness {
    /// As soon as the process is spawned
    Spawned,
    /// Once a local TCP port accepts a connection
    Port {
        /// Port on 127.0.0.1 or ::1
        port: u16,
    },
    /// Once a line of its output matches a regular expression
    Line {
        /// Regular expression, checked when the service is started
        pattern: String,
    },
}

impl Readiness {
    /// Check that a line pattern compiles, so a typo fails `start` at once
    /// instead of after the readiness timeout
    pub fn validate(&self) -> Result<(), AppError> {
        match self {
            Self::Line { pattern } => {
                regex::Regex::new(pattern)
                    .map(|_| ())
                    .map_err(|error| AppError::Usage {
                        message: format!("--ready-line is not a valid regular expression: {error}"),
                    })
            }
            Self::Spawned | Self::Port { .. } => Ok(()),
        }
    }
}

impl fmt::Display for Readiness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spawned => f.write_str("spawned"),
            Self::Port { port } => write!(f, "port {port}"),
            Self::Line { pattern } => write!(f, "line /{pattern}/"),
        }
    }
}

/// A stored service: what runs and who owns it, fixed when it starts
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ServiceRow", into = "ServiceRow")]
pub struct Service {
    /// Service id
    pub id: ServiceId,
    /// Label from `--name`, or a standing service's name
    pub name: String,
    /// Working directory
    pub cwd: PathBuf,
    /// Program and arguments
    pub command: Vec<String>,
    /// When `start` counts it as up
    pub readiness: Readiness,
    /// How long `start` waits for readiness before stopping it
    pub ready_timeout: Duration,
    /// When it was started
    pub created_at: DateTime<Utc>,
    /// Whether a thread owns it or config.toml declares it
    pub kind: ServiceKind,
}

impl Service {
    /// The owning thread's part, for a service a thread started
    #[must_use]
    pub fn owned(&self) -> Option<&Owned> {
        match &self.kind {
            ServiceKind::Owned(owned) => Some(owned),
            ServiceKind::Standing(_) => None,
        }
    }

    /// The declaration's part, for a standing service
    #[must_use]
    pub fn standing(&self) -> Option<&Standing> {
        match &self.kind {
            ServiceKind::Owned(_) => None,
            ServiceKind::Standing(standing) => Some(standing),
        }
    }

    /// Longest it may run; a standing service runs until it is replaced
    #[must_use]
    pub fn max(&self) -> Option<Duration> {
        self.owned().map(|owned| owned.max)
    }
}

/// Who a service runs for
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceKind {
    /// A thread started it with `service start`
    Owned(Owned),
    /// config.toml declares it and the daemon keeps it running
    Standing(Standing),
}

/// The owner of a service a thread started
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owned {
    /// Thread that owns the service and gets its `SERVICE_EXITED` event;
    /// [`ThreadId::DETACHED`] for a caller outside any agent session
    pub owner: ThreadId,
    /// The owner's T3 thread on this machine when it runs in one, so the
    /// daemon can tell when it is archived, settled, or deleted; `None` looks
    /// it up by the owner's session on each scan
    pub owner_t3: Option<String>,
    /// Origin-only environment of the owner, for event delivery
    pub callback: CallbackContext,
    /// Longest it may run before it is stopped
    pub max: Duration,
}

/// `service_json` as stored: an owned service has its owner fields at the
/// top level, as every row before standing services has
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceRow {
    id: ServiceId,
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner: Option<ThreadId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_t3: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    callback: Option<CallbackContext>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    standing: Option<Standing>,
    cwd: PathBuf,
    command: Vec<String>,
    readiness: Readiness,
    #[serde(with = "humantime_serde")]
    ready_timeout: Duration,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "humantime_serde"
    )]
    max: Option<Duration>,
    created_at: DateTime<Utc>,
}

impl TryFrom<ServiceRow> for Service {
    type Error = String;

    fn try_from(row: ServiceRow) -> Result<Self, Self::Error> {
        let kind = match (row.owner, row.callback, row.max, row.standing) {
            (Some(owner), Some(callback), Some(max), None) => ServiceKind::Owned(Owned {
                owner,
                owner_t3: row.owner_t3,
                callback,
                max,
            }),
            (None, None, None, Some(standing)) if row.owner_t3.is_none() => {
                ServiceKind::Standing(standing)
            }
            _ => {
                return Err(
                    "a service has either an owner, callback, and max, or a standing declaration"
                        .into(),
                );
            }
        };
        Ok(Self {
            id: row.id,
            name: row.name,
            cwd: row.cwd,
            command: row.command,
            readiness: row.readiness,
            ready_timeout: row.ready_timeout,
            created_at: row.created_at,
            kind,
        })
    }
}

impl From<Service> for ServiceRow {
    fn from(service: Service) -> Self {
        let (owner, owner_t3, callback, max, standing) = match service.kind {
            ServiceKind::Owned(owned) => (
                Some(owned.owner),
                owned.owner_t3,
                Some(owned.callback),
                Some(owned.max),
                None,
            ),
            ServiceKind::Standing(standing) => (None, None, None, None, Some(standing)),
        };
        Self {
            id: service.id,
            name: service.name,
            owner,
            owner_t3,
            callback,
            standing,
            cwd: service.cwd,
            command: service.command,
            readiness: service.readiness,
            ready_timeout: service.ready_timeout,
            max,
            created_at: service.created_at,
        }
    }
}

/// A stop asked of a service from outside its worker
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopRequest {
    /// `homebased service stop`
    Stopped,
    /// The owner's T3 thread was archived, settled, or deleted
    OwnerDone,
    /// The daemon replaces a standing service or no longer runs it
    Reconciled,
}

impl StopRequest {
    /// Storage tag
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::OwnerDone => "owner_done",
            Self::Reconciled => "reconciled",
        }
    }

    /// Parse a storage tag
    pub fn from_storage(value: &str) -> Result<Self, AppError> {
        match value {
            "stopped" => Ok(Self::Stopped),
            "owner_done" => Ok(Self::OwnerDone),
            "reconciled" => Ok(Self::Reconciled),
            other => Err(AppError::Internal {
                message: format!("unknown service stop request: {other}"),
            }),
        }
    }
}

/// Why a service ended
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceEnd {
    /// `homebased service stop`
    Stopped,
    /// The owner's T3 thread was archived, settled, or deleted
    OwnerDone,
    /// Its `--max` lifetime elapsed
    MaxElapsed,
    /// It exited, failed to spawn, or stayed unready before `--ready-timeout`
    NotReady,
    /// It exited on its own after it was ready
    Exited,
    /// Its worker vanished without recording how it ended
    Lost,
    /// The daemon stopped a standing service whose declaration or program
    /// file changed, or that config.toml no longer declares
    Reconciled,
}

impl ServiceEnd {
    /// Whether the owner gets a `SERVICE_EXITED` event for this end
    ///
    /// A stop someone asked for, cleanup, and the lifetime limit are expected,
    /// and a readiness failure is reported to `start` itself, so only an end
    /// nobody chose wakes the owner
    #[must_use]
    pub fn sends_event(self) -> bool {
        matches!(self, Self::Exited | Self::Lost)
    }

    /// Whether a stop was asked of the service, rather than it ending by
    /// itself or by its limits
    #[must_use]
    pub fn requested(self) -> bool {
        matches!(self, Self::Stopped | Self::OwnerDone | Self::Reconciled)
    }

    /// Lowercase name, as on the wire
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::OwnerDone => "owner_done",
            Self::MaxElapsed => "max_elapsed",
            Self::NotReady => "not_ready",
            Self::Exited => "exited",
            Self::Lost => "lost",
            Self::Reconciled => "reconciled",
        }
    }
}

impl From<StopRequest> for ServiceEnd {
    fn from(request: StopRequest) -> Self {
        match request {
            StopRequest::Stopped => Self::Stopped,
            StopRequest::OwnerDone => Self::OwnerDone,
            StopRequest::Reconciled => Self::Reconciled,
        }
    }
}

/// How a service ended, recorded once
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ending {
    /// Why it ended
    pub end: ServiceEnd,
    /// How its process ended, when the worker saw it
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit: Option<ExitReason>,
    /// What went wrong, for a readiness failure or a lost worker
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// When it ended
    pub at: DateTime<Utc>,
}

/// Where a service stands
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceState {
    /// Spawned or spawning, and not ready yet
    Starting,
    /// Ready and running
    Ready,
    /// Asked to stop, and not ended yet
    Stopping,
    /// Ended; see its [`Ending`]
    Ended,
}

impl ServiceState {
    /// Lowercase name, as on the wire
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Stopping => "stopping",
            Self::Ended => "ended",
        }
    }
}

/// One stored service with its live state
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRecord {
    /// What runs and who owns it
    pub service: Service,
    /// The `service-run` worker, once spawned
    pub worker_pid: Option<i32>,
    /// The service process, leader of its own process group, once spawned
    pub child: Option<ProcessIdentity>,
    /// When the process was spawned
    pub started_at: Option<DateTime<Utc>>,
    /// When it became ready
    pub ready_at: Option<DateTime<Utc>>,
    /// A stop asked from outside the worker
    pub stop_request: Option<StopRequest>,
    /// How it ended
    pub ending: Option<Ending>,
}

impl ServiceRecord {
    /// Where the service stands
    #[must_use]
    pub fn state(&self) -> ServiceState {
        match (&self.ending, self.stop_request, self.ready_at) {
            (Some(_), _, _) => ServiceState::Ended,
            (None, Some(_), _) => ServiceState::Stopping,
            (None, None, Some(_)) => ServiceState::Ready,
            (None, None, None) => ServiceState::Starting,
        }
    }

    /// Whether the service has not ended
    #[must_use]
    pub fn is_live(&self) -> bool {
        self.ending.is_none()
    }

    /// The record as the service routes show it
    #[must_use]
    pub fn view(&self, log: PathBuf) -> ServiceView {
        let service = &self.service;
        ServiceView {
            id: service.id,
            name: service.name.clone(),
            owner: service.owned().map(|owned| owned.owner),
            standing: service.standing().map(|standing| standing.name.clone()),
            state: self.state(),
            readiness: service.readiness.clone(),
            cwd: service.cwd.clone(),
            command: service.command.clone(),
            pid: self.child.map(|child| child.pid.as_raw()),
            max_secs: service.max().map(|max| max.as_secs()),
            created_at: service.created_at,
            ready_at: self.ready_at,
            ended_at: self.ending.as_ref().map(|ending| ending.at),
            end: self.ending.as_ref().map(|ending| ending.end),
            exit: self.ending.as_ref().and_then(|ending| ending.exit.clone()),
            detail: self
                .ending
                .as_ref()
                .and_then(|ending| ending.detail.clone()),
            log,
        }
    }
}

/// A service as `service start`, `list`, and `stop` print it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceView {
    /// Service id
    pub id: ServiceId,
    /// Label
    pub name: String,
    /// Owning thread; `None` for a standing service
    pub owner: Option<ThreadId>,
    /// Name of a standing service in config.toml
    #[serde(default)]
    pub standing: Option<StandingName>,
    /// Where it stands
    pub state: ServiceState,
    /// When `start` counts it as up
    pub readiness: Readiness,
    /// Working directory
    pub cwd: PathBuf,
    /// Program and arguments
    pub command: Vec<String>,
    /// Process id of the service, once spawned
    pub pid: Option<i32>,
    /// Longest lifetime in seconds; `None` for a standing service
    pub max_secs: Option<u64>,
    /// When it was started
    pub created_at: DateTime<Utc>,
    /// When it became ready
    pub ready_at: Option<DateTime<Utc>>,
    /// When it ended
    pub ended_at: Option<DateTime<Utc>>,
    /// Why it ended
    pub end: Option<ServiceEnd>,
    /// How its process ended
    pub exit: Option<ExitReason>,
    /// What went wrong, for a readiness failure or a lost worker
    pub detail: Option<String>,
    /// Combined stdout and stderr
    pub log: PathBuf,
}

impl ServiceView {
    /// One line for human output
    #[must_use]
    pub fn human_line(&self) -> String {
        let state = match self.end {
            Some(end) => format!("ended: {}{}", end.as_str(), exit_suffix(self.exit.as_ref())),
            None => self.state.as_str().to_owned(),
        };
        let pid = self
            .pid
            .map(|pid| format!(" pid {pid}"))
            .unwrap_or_default();
        let standing = match self.standing {
            Some(_) => " (standing)",
            None => "",
        };
        format!(
            "{} {}{standing} {state} ({}){pid} [{}]",
            self.id,
            self.name,
            self.readiness,
            self.cwd.display()
        )
    }
}

fn exit_suffix(exit: Option<&ExitReason>) -> String {
    match exit {
        Some(ExitReason::Exit { code }) => format!(", exit {code}"),
        Some(ExitReason::Signal { signal }) => format!(", signal {signal}"),
        Some(ExitReason::SpawnFailed { message }) => format!(", spawn failed: {message}"),
        Some(ExitReason::Cancelled) | None => String::new(),
    }
}

/// `POST /v1/services` body
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartRequest {
    /// Public API version
    pub api_version: u32,
    /// Label
    pub name: String,
    /// Owning thread, [`ThreadId::DETACHED`] for none
    pub owner: ThreadId,
    /// Absolute working directory
    pub cwd: PathBuf,
    /// Program and arguments
    pub command: Vec<String>,
    /// The caller's whole environment, which the service runs with. It goes
    /// straight to the worker process and is never stored
    pub env: BTreeMap<String, String>,
    /// When `start` counts it as up
    pub readiness: Readiness,
    /// How long to wait for readiness
    #[serde(with = "humantime_serde")]
    pub ready_timeout: Duration,
    /// Longest lifetime
    #[serde(with = "humantime_serde")]
    pub max: Duration,
    /// Caller's `PATH` and `HOME`, for event delivery
    pub callback_env: TaskEnv,
    /// Caller's working directory, for event delivery
    pub callback_cwd: PathBuf,
}

/// Answer of `GET /v1/services`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServicesResponse {
    /// Public API version
    pub api_version: u32,
    /// Services, oldest first
    pub services: Vec<ServiceView>,
}

/// The `HOMEBASED_EVENT` payload of a service's `SERVICE_EXITED`
///
/// `tail` is the last lines of its output, which no longer change once it
/// has ended
#[must_use]
pub fn exited_payload(
    machine: MachineId,
    owner: ThreadId,
    record: &ServiceRecord,
    ending: &Ending,
    tail: &[String],
) -> Value {
    let service = &record.service;
    let what = match ending.end {
        ServiceEnd::Lost => {
            "Its worker vanished without recording how it ended, so the service may be gone or half gone"
        }
        _ => "It exited on its own; nobody asked it to stop",
    };
    json!({
        "api_version": API_VERSION,
        "event": EXITED_EVENT,
        "service": service.id,
        "name": service.name,
        "thread": owner,
        "machine": machine,
        "cwd": service.cwd,
        "command": service.command,
        "end": ending.end,
        "exit": ending.exit,
        "detail": ending.detail,
        "started_at": record.started_at,
        "ready_at": record.ready_at,
        "ended_at": ending.at,
        "output_tail": tail,
        "next_action": format!(
            "Service {} ({}) is no longer running. {what}. Read its output with `homebased service log {}` and, if you still need it, start it again with `homebased service start`",
            service.id, service.name, service.id
        ),
    })
}

/// The last [`TAIL_LINES`] lines of `text`
#[must_use]
pub fn tail_lines(text: &str) -> Vec<String> {
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(TAIL_LINES);
    lines[start..]
        .iter()
        .map(|line| (*line).to_owned())
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A standing service's run that started `lasted_secs` before `end_at`,
    /// ended there with `end`, or is still live without one
    pub(crate) fn standing_run(
        end_at: DateTime<Utc>,
        lasted_secs: i64,
        end: Option<ServiceEnd>,
    ) -> ServiceRecord {
        let started = end_at - chrono::Duration::seconds(lasted_secs);
        ServiceRecord {
            service: Service {
                id: ServiceId::new(),
                name: "watcher".into(),
                cwd: "/".into(),
                command: vec!["/bin/true".into()],
                readiness: Readiness::Spawned,
                ready_timeout: Duration::from_secs(60),
                created_at: started,
                kind: ServiceKind::Standing(Standing {
                    name: StandingName::parse("watcher").unwrap(),
                    digest: "d".into(),
                    program: None,
                }),
            },
            worker_pid: Some(1),
            child: None,
            started_at: Some(started),
            ready_at: Some(started),
            stop_request: None,
            ending: end.map(|end| Ending {
                end,
                exit: None,
                detail: None,
                at: end_at,
            }),
        }
    }

    #[test]
    fn a_row_saved_before_standing_services_still_reads_as_owned() {
        let old = json!({
            "id": "01a1c0f8-575f-75f7-8f4b-a012f78dedeb",
            "name": "api",
            "owner": "4d9345d7-e506-40af-8d67-78de08bc397f",
            "owner_t3": "t3-thread",
            "callback": {
                "env": { "path": "/bin", "home": "/tmp" },
                "cwd": "/tmp",
                "codex": { "type": "available", "path": "/bin/true" },
            },
            "cwd": "/tmp",
            "command": ["pnpm", "dev"],
            "readiness": { "kind": "port", "port": 8787 },
            "ready_timeout": "2m",
            "max": "12h",
            "created_at": "2026-11-08T12:00:00Z",
        });
        let service: Service = serde_json::from_value(old.clone()).unwrap();
        let owned = service.owned().unwrap();
        assert_eq!(
            owned.owner.to_string(),
            "4d9345d7-e506-40af-8d67-78de08bc397f"
        );
        assert_eq!(owned.owner_t3.as_deref(), Some("t3-thread"));
        assert_eq!(service.max(), Some(Duration::from_secs(12 * 3600)));
        // it saves back in the same shape
        assert_eq!(serde_json::to_value(&service).unwrap(), old);

        let standing = standing_run(Utc::now(), 1, None).service;
        let saved = serde_json::to_value(&standing).unwrap();
        assert!(saved.get("owner").is_none() && saved.get("max").is_none());
        let read: Service = serde_json::from_value(saved).unwrap();
        assert_eq!(read.standing().unwrap().name.as_str(), "watcher");
        assert_eq!(read.max(), None);

        // a row with both an owner and a declaration is refused
        let mut both = old;
        both["standing"] = json!({ "name": "watcher", "digest": "d" });
        assert!(serde_json::from_value::<Service>(both).is_err());
    }

    #[test]
    fn only_an_end_nobody_chose_sends_an_event() {
        let sending: Vec<_> = [
            ServiceEnd::Stopped,
            ServiceEnd::OwnerDone,
            ServiceEnd::MaxElapsed,
            ServiceEnd::NotReady,
            ServiceEnd::Exited,
            ServiceEnd::Lost,
            ServiceEnd::Reconciled,
        ]
        .into_iter()
        .filter(|end| end.sends_event())
        .collect();
        assert_eq!(sending, vec![ServiceEnd::Exited, ServiceEnd::Lost]);
    }

    #[test]
    fn a_bad_ready_line_is_refused_before_anything_starts() {
        let bad = Readiness::Line {
            pattern: "listening (".into(),
        };
        assert!(matches!(bad.validate(), Err(AppError::Usage { .. })));
        let good = Readiness::Line {
            pattern: r"listening on \d+".into(),
        };
        assert!(good.validate().is_ok());
    }
}
