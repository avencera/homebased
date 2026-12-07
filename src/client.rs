//! Hyper HTTP/1 client over a Unix socket

use std::error::Error as StdError;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::Client as LegacyClient;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::net::UnixStream;
use tower_service::Service;

use crate::dependency::Dependency;
use crate::error::AppError;

const UNIX_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const UNIX_POOL_MAX_IDLE: usize = 4;

/// Connector that dials one daemon Unix domain socket path
#[derive(Debug, Clone)]
struct UnixConnector {
    sock: Arc<PathBuf>,
}

impl Service<Uri> for UnixConnector {
    type Response = TokioIo<UnixStream>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _uri: Uri) -> Self::Future {
        let sock = Arc::clone(&self.sock);
        Box::pin(async move { UnixStream::connect(sock.as_ref()).await.map(TokioIo::new) })
    }
}

/// Client for the daemon Unix socket
#[derive(Debug, Clone)]
pub struct Client {
    sock: Arc<PathBuf>,
    http: LegacyClient<UnixConnector, Full<Bytes>>,
}

impl Client {
    /// Connect to `home.sock_path()`
    #[must_use]
    pub fn new(sock: PathBuf) -> Self {
        let sock = Arc::new(sock);
        let http = LegacyClient::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(UNIX_POOL_IDLE_TIMEOUT)
            .pool_max_idle_per_host(UNIX_POOL_MAX_IDLE)
            .build(UnixConnector {
                sock: Arc::clone(&sock),
            });
        Self { sock, http }
    }

    /// GET
    pub async fn get(&self, path: &str) -> Result<Value, AppError> {
        self.request("GET", path, None).await
    }

    /// POST JSON
    pub async fn post(&self, path: &str, body: &Value) -> Result<Value, AppError> {
        self.request("POST", path, Some(body)).await
    }

    /// POST a typed JSON request and decode a typed response
    pub async fn post_json<T, R>(&self, path: &str, body: &T) -> Result<R, AppError>
    where
        T: Serialize,
        R: DeserializeOwned,
    {
        let value = serde_json::to_value(body)?;
        let response = self.post(path, &value).await?;
        serde_json::from_value(response).map_err(|err| AppError::Internal {
            message: format!("invalid daemon response: {err}"),
        })
    }

    /// POST JSON and read the response body as it arrives, line by line
    ///
    /// The stream has no overall timeout: a long-lived response such as
    /// `homebased wait` ends when the daemon ends it. A non-success status is an
    /// error, as for `post`
    pub async fn post_lines(&self, path: &str, body: &Value) -> Result<LineStream, AppError> {
        let res = self.send("POST", path, Some(body)).await?;
        let status = res.status();
        if status.is_success() {
            return Ok(LineStream {
                body: res.into_body(),
                buffer: Vec::new(),
            });
        }

        let bytes = read_body(res).await?;
        Err(map_error(status, &bytes))
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, AppError> {
        let res = self.send(method, path, body).await?;
        let status = res.status();
        let bytes = read_body(res).await?;
        if status.is_success() {
            if bytes.is_empty() {
                return Ok(Value::Null);
            }
            return serde_json::from_slice(&bytes).map_err(|err| AppError::Internal {
                message: format!("decode: {err}"),
            });
        }

        Err(map_error(status, &bytes))
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Response<Incoming>, AppError> {
        let payload = match body {
            Some(value) => serde_json::to_vec(value)?,
            None => Vec::new(),
        };

        let uri = format!("http://localhost{path}");
        let req = Request::builder()
            .method(method)
            .uri(&uri)
            .header("host", "localhost")
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(payload)))
            .map_err(|err| AppError::Internal {
                message: format!("build request: {err}"),
            })?;
        self.http.request(req).await.map_err(|err| {
            if err.is_connect() {
                let detail = err
                    .source()
                    .map_or_else(|| err.to_string(), ToString::to_string);
                AppError::DaemonUnavailable {
                    message: format!("connect {}: {detail}", self.sock.display()),
                }
            } else {
                AppError::DaemonUnavailable {
                    message: format!("send: {err}"),
                }
            }
        })
    }
}

async fn read_body(res: Response<Incoming>) -> Result<Bytes, AppError> {
    Ok(res
        .into_body()
        .collect()
        .await
        .map_err(|err| AppError::DaemonUnavailable {
            message: format!("read body: {err}"),
        })?
        .to_bytes())
}

/// Response body of a streaming request, read one line at a time
pub struct LineStream {
    body: Incoming,
    buffer: Vec<u8>,
}

impl LineStream {
    /// Next complete line without its newline, or `None` when the daemon ended the stream
    ///
    /// A final line without a newline was cut off mid-write and is dropped
    pub async fn next_line(&mut self) -> Result<Option<Vec<u8>>, AppError> {
        loop {
            if let Some(end) = self.buffer.iter().position(|byte| *byte == b'\n') {
                let mut line: Vec<u8> = self.buffer.drain(..=end).collect();
                line.pop();
                return Ok(Some(line));
            }
            let frame =
                self.body
                    .frame()
                    .await
                    .transpose()
                    .map_err(|err| AppError::DaemonUnavailable {
                        message: format!("read body: {err}"),
                    })?;
            let Some(frame) = frame else {
                return Ok(None);
            };
            if let Ok(data) = frame.into_data() {
                self.buffer.extend_from_slice(&data);
            }
        }
    }
}

pub(crate) fn map_error(status: StatusCode, bytes: &[u8]) -> AppError {
    if let Ok(value) = serde_json::from_slice::<Value>(bytes)
        && let Some(error) = value.get("error")
    {
        let code = error
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or("internal");
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("daemon error")
            .to_string();
        let input = error.get("input").unwrap_or(&Value::Null);
        return from_code(code, message, input, status);
    }

    AppError::Internal {
        message: format!(
            "http {} {}",
            status.as_u16(),
            String::from_utf8_lossy(bytes)
        ),
    }
}

fn decode_field<T: DeserializeOwned>(input: &Value, key: &str) -> Option<T> {
    input
        .get(key)
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
}

fn from_code(code: &str, message: String, input: &Value, status: StatusCode) -> AppError {
    if let Ok(code) = serde_json::from_value::<crate::queue::QueueCode>(Value::String(code.into()))
    {
        return crate::queue::QueueError::Remote {
            code,
            message,
            input: input.clone(),
        }
        .into();
    }

    if let Ok(code) = serde_json::from_value::<crate::pool::PoolCode>(Value::String(code.into())) {
        return crate::pool::PoolError { code, message }.into();
    }

    match code {
        "usage" => AppError::Usage { message },
        "daemon_unavailable" => AppError::DaemonUnavailable { message },
        "cluster_lookup_incomplete" => {
            let task = decode_field(input, "task");
            let unchecked = decode_field(input, "unchecked");
            match (task, unchecked) {
                (Some(task), Some(unchecked)) => {
                    AppError::ClusterLookupIncomplete { task, unchecked }
                }
                _ => AppError::Internal { message },
            }
        }
        "task_unavailable" => {
            let task = decode_field(input, "task");
            let machine = decode_field(input, "machine");
            match (task, machine) {
                (Some(task), Some(machine)) => AppError::TaskUnavailable { task, machine },
                _ => AppError::Internal { message },
            }
        }
        "unknown_dependency" => decode_field(input, "task")
            .map_or(AppError::Internal { message }, |dependency| {
                AppError::UnknownDependency { dependency }
            }),
        "dependency_failed" => {
            // a daemon from before job dependencies names only the task
            let dependency = decode_field(input, "dependency")
                .or_else(|| decode_field(input, "task").map(Dependency::Task));
            let outcome = decode_field(input, "outcome");
            match (dependency, outcome) {
                (Some(dependency), Some(outcome)) => AppError::DependencyFailed {
                    dependency,
                    outcome,
                },
                _ => AppError::Internal { message },
            }
        }
        "task_not_started" => decode_field(input, "task")
            .map_or(AppError::Internal { message }, |task| {
                AppError::TaskNotStarted { task }
            }),
        "followup_unavailable" => {
            let task = decode_field(input, "task");
            let reason = decode_field(input, "reason");
            match (task, reason) {
                (Some(task), Some(reason)) => AppError::FollowupUnavailable { task, reason },
                _ => AppError::Internal { message },
            }
        }
        "wait_unavailable" => {
            if let (Some(watch), Some(reason)) =
                (decode_field(input, "watch"), decode_field(input, "reason"))
            {
                return AppError::WatchWaitUnavailable { watch, reason };
            }
            if let (Some(job), Some(reason)) =
                (decode_field(input, "job"), decode_field(input, "reason"))
            {
                return AppError::JobWaitUnavailable { job, reason };
            }
            let task = decode_field(input, "task");
            let reason = decode_field(input, "reason");
            match (task, reason) {
                (Some(task), Some(reason)) => AppError::WaitUnavailable { task, reason },
                _ => AppError::Internal { message },
            }
        }
        "wait_target_not_found" => decode_field(input, "id")
            .map_or(AppError::Internal { message }, |id| {
                AppError::WaitTargetNotFound { id }
            }),
        "thread_ref_ambiguous" => {
            let reference = decode_field(input, "reference");
            let matches = decode_field(input, "matches");
            match (reference, matches) {
                (Some(reference), Some(matches)) => {
                    AppError::ThreadRefAmbiguous { reference, matches }
                }
                _ => AppError::Internal { message },
            }
        }
        "thread_not_found" => {
            let reference = decode_field(input, "reference");
            let detail = decode_field(input, "detail");
            match (reference, detail) {
                (Some(reference), Some(detail)) => AppError::ThreadNotFound { reference, detail },
                _ => AppError::Internal { message },
            }
        }
        "compact_unsupported_host" => {
            let reference = decode_field(input, "reference");
            let host = decode_field(input, "host");
            match (reference, host) {
                (Some(reference), Some(host)) => {
                    AppError::CompactUnsupportedHost { reference, host }
                }
                _ => AppError::Internal { message },
            }
        }
        "read_unsupported_host" => {
            let reference = decode_field(input, "reference");
            let host = decode_field(input, "host");
            match (reference, host) {
                (Some(reference), Some(host)) => AppError::ReadUnsupportedHost { reference, host },
                _ => AppError::Internal { message },
            }
        }
        "thread_lookup_incomplete" => decode_field(input, "unanswered")
            .map_or(AppError::Internal { message }, |unanswered| {
                AppError::ThreadLookupIncomplete { unanswered }
            }),
        "watch_not_found" => decode_field(input, "watch")
            .map_or(AppError::Internal { message }, |watch| {
                AppError::WatchNotFound { watch }
            }),
        "service_not_found" => decode_field(input, "service")
            .map_or(AppError::Internal { message }, |service| {
                AppError::ServiceNotFound { service }
            }),
        "wait_target_ambiguous" => decode_field(input, "id")
            .map_or(AppError::Internal { message }, |id| {
                AppError::WaitTargetAmbiguous { id }
            }),
        "worker_message_unavailable" => {
            let task = decode_field(input, "task");
            let reason = decode_field(input, "reason");
            match (task, reason) {
                (Some(task), Some(reason)) => AppError::WorkerMessageUnavailable { task, reason },
                _ => AppError::Internal { message },
            }
        }
        "resume_thread_busy" => {
            let thread = decode_field(input, "thread");
            let task = decode_field(input, "task");
            match (thread, task) {
                (Some(thread), Some(task)) => AppError::ResumeThreadBusy { thread, task },
                _ => AppError::Internal { message },
            }
        }
        "followup_wrong_machine" => {
            let task = decode_field(input, "task");
            let origin_machine = decode_field(input, "origin_machine");
            let execution_machine = decode_field(input, "execution_machine");
            match (task, origin_machine, execution_machine) {
                (Some(task), Some(origin_machine), Some(execution_machine)) => {
                    AppError::FollowupWrongMachine {
                        task,
                        origin_machine,
                        execution_machine,
                    }
                }
                _ => AppError::Internal { message },
            }
        }
        "cluster_task_conflict" => decode_field(input, "task")
            .map_or(AppError::Internal { message }, |task| {
                AppError::ClusterTaskConflict { task }
            }),
        "machine_unavailable" => {
            let machine = decode_field(input, "machine");
            match machine {
                Some(machine) => AppError::MachineUnavailable { machine, message },
                None => AppError::Internal { message },
            }
        }
        "remote_submission_unavailable" => AppError::RemoteSubmissionUnavailable { message },
        "machine_not_found" => AppError::MachineNotFound {
            machine: input
                .get("machine")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string(),
        },
        "machine_identity_mismatch" => {
            let expected = decode_field(input, "expected");
            let found = decode_field(input, "found");
            match expected {
                Some(expected) => AppError::MachineIdentityMismatch { expected, found },
                None => AppError::Internal { message },
            }
        }
        "duplicate_machine_name" => {
            let name = decode_field(input, "name");
            let machines = decode_field(input, "machines");
            match (name, machines) {
                (Some(name), Some(machines)) => AppError::DuplicateMachineName { name, machines },
                _ => AppError::Internal { message },
            }
        }
        "cluster_protocol_incompatible" => {
            let machine = decode_field(input, "machine");
            let local = decode_field(input, "local");
            let remote = decode_field(input, "remote");
            match (machine, local, remote) {
                (Some(machine), Some(local), Some(remote)) => {
                    AppError::ClusterProtocolIncompatible {
                        machine,
                        local,
                        remote,
                    }
                }
                _ => AppError::Internal { message },
            }
        }
        "submission_outcome_unknown" | "submission_rejected" | "submission_conflict" => {
            let request = decode_field(input, "request_id");
            let task = input
                .get("task_id")
                .and_then(Value::as_str)
                .and_then(|value| value.parse().ok());
            match (request, task) {
                (Some(request), Some(task)) if code == "submission_outcome_unknown" => {
                    AppError::SubmissionOutcomeUnknown {
                        request,
                        task,
                        message,
                    }
                }
                (Some(request), Some(task)) if code == "submission_rejected" => {
                    AppError::SubmissionRejected {
                        request,
                        task,
                        reason: input
                            .get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or(&message)
                            .to_string(),
                    }
                }
                (Some(request), Some(task)) => AppError::SubmissionConflict {
                    request,
                    task,
                    message,
                },
                _ => AppError::Internal { message },
            }
        }
        "task_not_found" => {
            let id = input
                .get("id")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok());
            match id {
                Some(id) => AppError::TaskNotFound { id },
                None => AppError::Internal { message },
            }
        }
        "output_pruned" => match (decode_field(input, "id"), decode_field(input, "pruned_at")) {
            (Some(id), Some(pruned_at)) => AppError::OutputPruned { id, pruned_at },
            _ => AppError::Internal { message },
        },
        "route_not_found" => decode_field(input, "task")
            .map_or(AppError::Internal { message }, |task| {
                AppError::RouteNotFound { task }
            }),
        "message_invalid" => AppError::MessageInvalid {
            message: input
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or(&message)
                .to_string(),
        },
        "message_to_self" => decode_field(input, "thread")
            .map_or(AppError::Internal { message }, |thread| {
                AppError::MessageToSelf { thread }
            }),
        "agent_thread_not_found" => AppError::AgentThreadNotFound {
            selector: input
                .get("selector")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string(),
        },
        "message_conflict" => decode_field(input, "message_id")
            .map_or(AppError::Internal { message }, |id| {
                AppError::MessageConflict { id }
            }),
        "scheduled_message_not_found" => decode_field(input, "message_id")
            .map_or(AppError::Internal { message }, |id| {
                AppError::ScheduledMessageNotFound { id }
            }),
        "scheduled_message_closed" => match (
            decode_field(input, "message_id"),
            input.get("state").and_then(Value::as_str),
        ) {
            (Some(id), Some(state)) => AppError::ScheduledMessageClosed {
                id,
                state: state.to_owned(),
            },
            _ => AppError::Internal { message },
        },
        "message_delivery_failed" => decode_field(input, "message_id").map_or(
            AppError::Internal {
                message: message.clone(),
            },
            |id| AppError::MessageDeliveryFailed {
                id,
                // the top-level message is the display form, which already names the id
                message: input
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or(&message)
                    .to_string(),
            },
        ),
        "message_outcome_unknown" => {
            let id = decode_field(input, "message_id");
            let machine = decode_field(input, "machine");
            match (id, machine) {
                (Some(id), Some(machine)) => AppError::MessageOutcomeUnknown {
                    id,
                    machine,
                    message,
                },
                _ => AppError::Internal { message },
            }
        }
        "message_receiver_unavailable" => AppError::MessageUnavailable { message },
        "t3_project_not_found" => AppError::T3ProjectNotFound {
            selector: decode_field(input, "selector").unwrap_or_default(),
            projects: decode_field(input, "projects").unwrap_or_default(),
            // a peer older than clones sends no flag
            repository: decode_field(input, "repository").unwrap_or_default(),
        },
        "t3_worktree_base_missing" => match decode_field(input, "base_ref") {
            Some(base_ref) => AppError::T3WorktreeBaseMissing {
                base_ref,
                workspace_root: decode_field(input, "workspace_root").unwrap_or_default(),
                fetched: decode_field(input, "fetched").unwrap_or_default(),
                repository: decode_field(input, "repository").flatten(),
                local: decode_field(input, "local").flatten(),
            },
            None => AppError::Internal { message },
        },
        "thread_control_refused" => AppError::ThreadControlRefused {
            reference: decode_field(input, "reference").unwrap_or_default(),
            message: decode_field(input, "message").unwrap_or(message),
        },
        "not_child_thread" => decode_field(input, "thread")
            .map_or(AppError::Internal { message }, |thread| {
                AppError::NotChildThread { thread }
            }),
        "thread_report_refused" => {
            decode_field(input, "open").map_or(AppError::Internal { message }, |open| {
                AppError::ThreadReportRefused {
                    open,
                    stopped: decode_field(input, "stopped").unwrap_or_default(),
                }
            })
        }
        "thread_report_conflict" => {
            match (decode_field(input, "link"), decode_field(input, "stage")) {
                (Some(link), Some(stage)) => AppError::ThreadReportConflict {
                    link,
                    stage,
                    // a daemon older than follow-ups sends no reason, and
                    // refused other text for an undelivered or delivered report
                    reason: decode_field(input, "reason").unwrap_or(
                        if stage == crate::child_thread::ReportStageKind::Sending {
                            crate::child_thread::ReportConflict::Undelivered
                        } else {
                            crate::child_thread::ReportConflict::SameRun
                        },
                    ),
                },
                _ => AppError::Internal { message },
            }
        }
        "t3_launch_refused" => AppError::T3LaunchRefused {
            message: decode_field(input, "message").unwrap_or(message),
        },
        "t3_project_refused" => AppError::T3ProjectRefused {
            message: decode_field(input, "message").unwrap_or(message),
        },
        "t3_unavailable" => AppError::T3Unavailable {
            message: decode_field(input, "message").unwrap_or(message),
        },
        "t3_incompatible" => AppError::T3Incompatible {
            message: decode_field(input, "message").unwrap_or(message),
        },
        "t3_launch_outcome_unknown" => match decode_field(input, "request_id") {
            Some(request) => AppError::T3LaunchOutcomeUnknown {
                request,
                machine: decode_field(input, "machine"),
                message: decode_field(input, "message").unwrap_or(message),
            },
            None => AppError::Internal { message },
        },
        "invalid_cwd" => {
            let path_at = |key: &str| input.get(key).and_then(Value::as_str).map(PathBuf::from);
            let problem = decode_field(input, "problem");
            match (path_at("value"), problem) {
                (Some(path), Some(problem)) => AppError::InvalidCwd {
                    path,
                    problem,
                    suggested_cwd: path_at("suggested_cwd"),
                },
                _ => AppError::Internal { message },
            }
        }
        "executable_missing" => AppError::ExecutableMissing {
            program: input
                .get("program")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string(),
        },
        "invalid_spec" => AppError::InvalidSpec {
            pointer: input
                .get("pointer")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            value: input.get("value").cloned().unwrap_or(Value::Null),
            message,
        },
        "agent_configuration" => {
            let agent = decode_field(input, "agent");
            match agent {
                Some(agent) => AppError::AgentConfiguration { agent, message },
                None => AppError::Internal { message },
            }
        }
        "task_terminal" => {
            let id = input
                .get("id")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok());
            let status = input
                .get("status")
                .and_then(Value::as_str)
                .and_then(|s| crate::domain::ProcessStatus::from_storage(s).ok())
                .unwrap_or(crate::domain::ProcessStatus::Failed);
            match id {
                Some(id) => AppError::TaskTerminal { id, status },
                None => AppError::Internal { message },
            }
        }
        "tasks_in_flight" => AppError::TasksInFlight {
            count: input.get("count").and_then(Value::as_u64).unwrap_or(0) as usize,
        },
        "daemon_already_running" => AppError::DaemonAlreadyRunning,
        "daemon_busy" => AppError::DaemonBusy,
        "too_many_reports" => AppError::TooManyReports {
            count: input.get("count").and_then(Value::as_u64).unwrap_or(0) as usize,
        },
        "summary_too_long" => AppError::SummaryTooLong {
            len: input.get("len").and_then(Value::as_u64).unwrap_or(0) as usize,
        },
        _ => AppError::Internal {
            message: format!("http {} {message}", status.as_u16()),
        },
    }
}

#[cfg(test)]
mod tests {
    use hyper::StatusCode;
    use serde_json::json;

    use super::{from_code, map_error};
    use crate::domain::AgentKind;
    use crate::error::AppError;

    #[test]
    fn invalid_error_fields_keep_the_internal_error_fallback() {
        for input in [json!({}), json!({"task": null}), json!({"task": 42})] {
            let error = from_code(
                "unknown_dependency",
                "invalid dependency".into(),
                &input,
                StatusCode::BAD_REQUEST,
            );

            assert!(matches!(
                error,
                AppError::Internal { message } if message == "invalid dependency"
            ));
        }
    }

    #[test]
    fn message_delivery_failure_keeps_its_reason_across_hops() {
        let original = AppError::MessageDeliveryFailed {
            id: crate::message::MessageId::new(),
            message: "Claude session is not running; no T3 thread owns it".into(),
        };
        let body = serde_json::to_vec(&original.to_json()).unwrap();

        let once = map_error(StatusCode::BAD_GATEWAY, &body);
        let twice = map_error(
            StatusCode::BAD_GATEWAY,
            &serde_json::to_vec(&once.to_json()).unwrap(),
        );

        assert_eq!(twice.to_string(), original.to_string());
        assert_eq!(twice.input(), original.input());
    }

    #[test]
    fn agent_configuration_error_keeps_its_public_code() {
        let error = from_code(
            "agent_configuration",
            "opencode child configuration: invalid JSONC".into(),
            &json!({"agent": "opencode"}),
            StatusCode::INTERNAL_SERVER_ERROR,
        );

        assert!(matches!(
            error,
            AppError::AgentConfiguration {
                agent: AgentKind::OpenCode,
                ..
            }
        ));
        assert_eq!(error.code(), "agent_configuration");
    }

    #[test]
    fn followup_and_message_errors_round_trip() {
        let errors = [
            AppError::FollowupUnavailable {
                task: crate::domain::TaskId::new(),
                reason: crate::error::FollowupBlocker::NoWorkerThread,
            },
            AppError::MessageToSelf {
                thread: crate::domain::ThreadId(uuid::Uuid::now_v7()),
            },
            AppError::TaskNotFound {
                id: crate::domain::TaskId::new(),
            },
            AppError::WaitTargetNotFound {
                id: uuid::Uuid::now_v7(),
            },
            AppError::WaitTargetAmbiguous {
                id: uuid::Uuid::now_v7(),
            },
            AppError::ThreadRefAmbiguous {
                reference: "6c8e".into(),
                matches: vec![crate::error::ThreadMatch {
                    machine: crate::machine::MachineId::new(),
                    machine_name: "code".into(),
                    reference: "thread_6c8e923e-f25a-4727-9f05-83cedd5d3fd8".into(),
                    title: Some("Review".into()),
                }],
            },
            AppError::ThreadNotFound {
                reference: "thread_gone".into(),
                detail: "; looked on code".into(),
            },
            AppError::ThreadLookupIncomplete {
                unanswered: vec!["mini (connection refused)".into()],
            },
            AppError::CompactUnsupportedHost {
                reference: "thread_x".into(),
                host: crate::thread_ref::ThreadHost::Terminal,
            },
            AppError::ReadUnsupportedHost {
                reference: "thread_x".into(),
                host: crate::thread_ref::ThreadHost::Worker,
            },
            AppError::WatchNotFound {
                watch: crate::thread_watch::WatchId::new(),
            },
            AppError::WatchWaitUnavailable {
                watch: crate::thread_watch::WatchId::new(),
                reason: crate::error::WatchWaitBlocker::NotOwner,
            },
            AppError::WorkerMessageUnavailable {
                task: crate::domain::TaskId::new(),
                reason: crate::error::WorkerMessageBlocker::NoWorkerThread,
            },
            AppError::WorkerMessageUnavailable {
                task: crate::domain::TaskId::new(),
                reason: crate::error::WorkerMessageBlocker::Terminal,
            },
            AppError::ResumeThreadBusy {
                thread: crate::domain::ThreadId(uuid::Uuid::now_v7()),
                task: crate::domain::TaskId::new(),
            },
            AppError::FollowupWrongMachine {
                task: crate::domain::TaskId::new(),
                origin_machine: crate::machine::MachineId::new(),
                execution_machine: crate::machine::MachineId::new(),
            },
            AppError::NotChildThread {
                thread: "thread_root".into(),
            },
            AppError::ThreadControlRefused {
                reference: "thread_root".into(),
                message: "T3 has no such thread".into(),
            },
            AppError::ThreadReportRefused {
                open: vec![
                    crate::child_thread::OpenWork::Task {
                        id: uuid::Uuid::now_v7(),
                    },
                    crate::child_thread::OpenWork::Child {
                        child: crate::child_thread::LinkEnd {
                            machine: crate::machine::MachineId::new(),
                            t3_thread: "grandchild".into(),
                        },
                    },
                ],
                stopped: vec![crate::child_thread::LinkEnd {
                    machine: crate::machine::MachineId::new(),
                    t3_thread: "stopped".into(),
                }],
            },
            AppError::ThreadReportConflict {
                link: crate::child_thread::LinkId::from_launch(uuid::Uuid::now_v7()),
                stage: crate::child_thread::ReportStageKind::Sent,
                reason: crate::child_thread::ReportConflict::SameRun,
            },
        ];

        for original in errors {
            let body = serde_json::to_vec(&original.to_json()).unwrap();
            let mapped = map_error(original.http_status(), &body);
            assert_eq!(mapped.code(), original.code());
            assert_eq!(mapped.input(), original.input());
            assert_eq!(mapped.to_string(), original.to_string());
        }
    }

    #[test]
    fn remote_submit_errors_keep_retry_identity_and_retryability() {
        let request = crate::submission::RequestId::new();
        let task = crate::domain::TaskId::new();
        let unknown = from_code(
            "submission_outcome_unknown",
            "response lost".into(),
            &json!({"request_id": request, "task_id": task}),
            StatusCode::SERVICE_UNAVAILABLE,
        );
        assert!(unknown.retryable());
        assert_eq!(unknown.input()["task_id"], task.to_string());
        assert_eq!(unknown.input()["request_id"], request.0.to_string());

        let machine = crate::machine::MachineId::new();
        let unavailable = from_code(
            "machine_unavailable",
            "probe failed".into(),
            &json!({"machine": machine}),
            StatusCode::SERVICE_UNAVAILABLE,
        );
        assert_eq!(unavailable.code(), "machine_unavailable");
        assert!(unavailable.retryable());
    }

    #[tokio::test]
    async fn unix_client_reuses_keep_alive_connection_and_streams_lines() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use bytes::Bytes;
        use http_body_util::Full;
        use hyper::Response;
        use hyper::service::service_fn;
        use hyper_util::rt::TokioIo;
        use tokio::net::UnixListener;

        use super::Client;

        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("homebased.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_server = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                accepts_server.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(|req| async move {
                                let body = if req.uri().path() == "/v1/stream" {
                                    "first\nsecond\n".to_owned()
                                } else {
                                    json!({ "path": req.uri().path() }).to_string()
                                };
                                Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from(body))))
                            }),
                        )
                        .await;
                });
            }
        });

        let client = Client::new(sock);
        for i in 0..3 {
            let path = format!("/v1/ping/{i}");
            let value = client.get(&path).await.unwrap();
            assert_eq!(value["path"], path);
        }

        let mut lines = client.post_lines("/v1/stream", &json!({})).await.unwrap();
        assert_eq!(
            lines.next_line().await.unwrap().as_deref(),
            Some(b"first".as_slice())
        );
        assert_eq!(
            lines.next_line().await.unwrap().as_deref(),
            Some(b"second".as_slice())
        );
        assert_eq!(lines.next_line().await.unwrap(), None);

        assert_eq!(
            accepts.load(Ordering::SeqCst),
            1,
            "all Unix socket requests should reuse one keep-alive connection"
        );
        server.abort();
    }
}
