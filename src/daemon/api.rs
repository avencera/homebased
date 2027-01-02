//! Axum routes and error mapping

pub mod views;

use std::path::PathBuf;

use axum::extract::{FromRequest, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::callback::last_event_for_row;
use crate::cancellation::{CancellationOwner, CancellationRoute};
use crate::daemon::actors::memory::MemoryMsg;
use crate::daemon::actors::{StoreMsg, SupervisorMsg, call};
use crate::daemon::api::views::{
    ContainerDetail, DependencyView, StatusBody, TaskDetail, TaskFollowupSource, TaskList,
    TaskSummary,
};
use crate::daemon::cancel_delivery::CancelResponse;
use crate::daemon::web::{Caller, ControlCaller, SocketCaller};
use crate::daemon::{AppState, web};
use crate::dependency::Dependencies;
use crate::domain::{
    API_VERSION, AgentKind, ProcessStatus, TaskEnv, TaskId, TaskIdentity, TaskStatus, ThreadId,
    Workload,
};
use crate::error::{AppError, FollowupBlocker};
use crate::files::{
    ContentOriginBody, DirectoryListing, PathToken, ResolveBody, ResolvedPath, list_directory,
    resolve_absolute_path,
};
use crate::invocation::{ManagedEnvironmentPreview, StdinPolicy, invocation_from_normalized};
use crate::machine_wait::MachineWait;
use crate::spec::{self, GpuAccess, NormalizedSpec, NormalizedWorkload};
use crate::store::{CancelResult, PeakChange, PriorityChange};
use crate::submission::{ExecutorIdentity, ReleaseTerms, RequestId};

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = self.http_status();
        (status, Json(self.to_json())).into_response()
    }
}

/// Routes that only read state. Safe to expose on the TCP listener
pub fn read_routes() -> Router<AppState> {
    Router::new()
        .merge(crate::daemon::queue_api::read_routes())
        .merge(crate::daemon::fleet_api::read_routes())
        .merge(crate::daemon::fleet_queues::read_routes())
        .merge(crate::daemon::ci_api::read_routes())
        .merge(crate::daemon::fleet_tasks::read_routes())
        .merge(crate::daemon::fleet_view::read_routes())
        .merge(crate::daemon::thread_titles::read_routes())
        .merge(crate::daemon::context_threads::read_routes())
        .merge(crate::daemon::thread_api::read_routes())
        .merge(crate::daemon::usage_api::read_routes())
        .merge(crate::daemon::pools::read_routes())
        .route("/v1/status", get(status))
        .route("/v1/tasks", get(list))
        .route("/v1/tasks/{id}", get(show))
        .route("/v1/tasks/{id}/log", get(log))
        .route("/v1/tasks/{id}/log/page", get(log_page))
        .merge(
            Router::new()
                .route("/v1/files/resolve", post(files_resolve))
                .route_layer(axum::middleware::from_fn(web::browser_write_guard)),
        )
        .route("/v1/files/origin", get(files_origin))
        .route("/v1/files/{token}", get(files_list))
}

/// Routes that change state. The socket is mode 0600, while a TCP port is
/// reachable from any page the user has open, so the dashboard mounts only the
/// controls that stop or reorder work, behind its same-origin guard
pub fn write_routes() -> Router<AppState> {
    Router::new()
        .merge(crate::daemon::queue_api::submit_routes())
        .merge(crate::daemon::queue_api::control_routes())
        .merge(crate::daemon::ci_api::control_routes())
        .merge(crate::daemon::context_threads::control_routes())
        .merge(crate::daemon::wait_api::routes())
        .merge(control_routes())
        .route("/v1/tasks", post(submit))
        .route("/v1/tasks/dry-run", post(dry_run))
        .route("/v1/tasks/{id}/priority", post(set_priority))
        .route("/v1/tasks/{id}/peak", post(lower_peak))
}

/// Task controls that only stop work. The dashboard serves them behind its
/// same-origin JSON guard; submit stays socket-only because it runs commands
pub fn control_routes() -> Router<AppState> {
    Router::new().route("/v1/tasks/{id}/cancel", post(cancel))
}

/// Full API for the Unix socket
pub fn socket_router(state: AppState) -> Router {
    let router = read_routes();
    #[cfg(target_os = "linux")]
    let router = router.merge(crate::desktop::routes());
    router
        .merge(write_routes())
        .route("/v1/tasks/{id}/followup-source", get(followup_source))
        .merge(crate::daemon::fleet_api::socket_routes())
        .merge(crate::daemon::t3_launch::socket_routes())
        .merge(crate::daemon::child_threads::socket_routes())
        .merge(crate::daemon::thread_api::socket_routes())
        .merge(crate::daemon::thread_control::socket_routes())
        .merge(crate::daemon::thread_detach::socket_routes())
        .merge(crate::daemon::service_api::socket_routes())
        .merge(crate::daemon::pools::socket_routes())
        .merge(crate::daemon::bundles::socket_routes())
        .merge(crate::daemon::retention::routes())
        .layer(axum::Extension(Caller::LocalSocket))
        .with_state(state)
}

async fn followup_source(
    _caller: SocketCaller,
    State(state): State<AppState>,
    Path(id): Path<TaskId>,
) -> Result<Json<TaskFollowupSource>, AppError> {
    if let Some(row) = call(&state.store, |reply| StoreMsg::GetTask { id, reply }).await? {
        let Workload::Agent(agent) = &row.workload else {
            return Err(followup_unavailable(id, FollowupBlocker::UnsupportedAgent));
        };
        let identity = call(&state.store, |reply| StoreMsg::ExecutorIdentity {
            id,
            reply,
        })
        .await?;
        let gpu = match identity {
            Some(ExecutorIdentity::Accepted(record)) => record.spec.gpu,
            _ => GpuAccess::Hidden,
        };
        return followup_source_for(
            id,
            FollowupAgent {
                kind: agent.agent.kind,
                model: agent.agent.model.as_ref(),
                extra_args: &agent.extra_args,
                report_trailer: agent.report_trailer,
                persist_session: agent.persist_session,
                gpu,
            },
        )
        .map(Json);
    }
    let route = call(&state.store, |reply| StoreMsg::OriginRoute { id, reply })
        .await?
        .ok_or(AppError::TaskNotFound { id })?;
    let NormalizedWorkload::Agent(agent) = &route.spec.workload else {
        return Err(followup_unavailable(id, FollowupBlocker::UnsupportedAgent));
    };
    followup_source_for(
        id,
        FollowupAgent {
            kind: agent.agent,
            model: agent.model.as_ref(),
            extra_args: &agent.extra_args,
            report_trailer: agent.report_trailer,
            persist_session: agent.persist_session,
            gpu: route.spec.gpu,
        },
    )
    .map(Json)
}

/// Agent fields shared by the persisted and the origin-route workload
struct FollowupAgent<'a> {
    kind: AgentKind,
    model: Option<&'a String>,
    extra_args: &'a [String],
    report_trailer: bool,
    persist_session: bool,
    gpu: GpuAccess,
}

fn followup_source_for(
    id: TaskId,
    agent: FollowupAgent<'_>,
) -> Result<TaskFollowupSource, AppError> {
    match agent.kind {
        AgentKind::Codex => {}
        // without a saved transcript there is nothing for `--resume` to load
        AgentKind::Claude if agent.persist_session => {}
        AgentKind::Claude => {
            return Err(followup_unavailable(id, FollowupBlocker::SessionNotSaved));
        }
        AgentKind::Grok | AgentKind::OpenCode => {
            return Err(followup_unavailable(id, FollowupBlocker::UnsupportedAgent));
        }
    }
    Ok(TaskFollowupSource {
        api_version: API_VERSION,
        agent: agent.kind,
        model: agent.model.cloned(),
        extra_args: agent.extra_args.to_vec(),
        report_trailer: agent.report_trailer,
        persist_session: agent.persist_session,
        gpu: agent.gpu,
    })
}

fn followup_unavailable(task: TaskId, reason: FollowupBlocker) -> AppError {
    AppError::FollowupUnavailable { task, reason }
}

async fn status(State(state): State<AppState>) -> Result<Json<StatusBody>, AppError> {
    let in_flight = call(&state.store, |reply| StoreMsg::InFlightCount { reply }).await?;
    Ok(Json(StatusBody {
        api_version: API_VERSION,
        version: env!("CARGO_PKG_VERSION"),
        pid: std::process::id(),
        socket: state.home.sock_path().display().to_string(),
        web: state.web.map(web::url_for),
        in_flight,
    }))
}

/// Validated socket request. Built only by `SpecBody`, which is where the
/// envelope, the normalized spec, and the captured env are each checked
#[derive(Debug)]
pub(super) struct SubmitBody {
    pub(super) spec: NormalizedSpec,
    pub(super) env: TaskEnv,
    pub(super) request: RequestId,
    pub(super) callback_cwd: Option<PathBuf>,
    /// Origin-only dependencies, kept beside the spec so no executor receives them
    pub(super) after: Option<Dependencies>,
    /// Origin-only request to hold the task while its machine is unreachable
    pub(super) machine_wait: Option<MachineWait>,
    /// Origin-only peak that holds the task until it fits under the memory bar
    pub(super) mem_peak: Option<crate::memory::MemPeak>,
    /// Level the memory gate admits it at; medium unless the submit named one
    pub(super) priority: crate::queue::Priority,
}

impl SubmitBody {
    /// Origin-only fields that decide when the task launches
    pub(super) fn terms(&self) -> ReleaseTerms {
        ReleaseTerms {
            after: self.after.clone(),
            machine_wait: self.machine_wait.clone(),
            mem_peak: self.mem_peak,
        }
    }
}

/// Top-level socket envelope. `spec` and `env` stay as `Value` so each can be
/// parsed with its own pointer prefix, but `deny_unknown_fields` here is what
/// makes an unknown top-level key an `invalid_spec` instead of silent input
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitEnvelope {
    #[serde(default)]
    spec: Option<Value>,
    #[serde(default)]
    env: Option<Value>,
    #[serde(default)]
    request_id: Option<RequestId>,
    #[serde(default)]
    callback_cwd: Option<PathBuf>,
    #[serde(default)]
    after: Option<Value>,
    #[serde(default)]
    wait_for_machine: bool,
    #[serde(default)]
    coalesce: Option<String>,
    #[serde(default)]
    mem_peak: Option<crate::memory::MemPeak>,
    #[serde(default)]
    priority: Option<crate::queue::Priority>,
}

/// Application-owned JSON body extractor that maps failures to `AppError`
struct SpecBody(SubmitBody);

impl<S> FromRequest<S> for SpecBody
where
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let value = json_body(req, state).await?;
        let envelope: SubmitEnvelope =
            serde_path_to_error::deserialize(&value).map_err(|err| invalid_at(&value, "", &err))?;
        let env_value = envelope.env.ok_or_else(|| missing_field("/env", "env"))?;
        let env = serde_path_to_error::deserialize(&env_value)
            .map_err(|err| invalid_at(&env_value, "/env", &err))?;
        let spec_value = envelope
            .spec
            .ok_or_else(|| missing_field("/spec", "spec"))?;
        // parse_normalized_value already enforces api_version and min timeout
        let spec = spec::parse_normalized_value(&spec_value).map_err(|err| prefix("/spec", err))?;
        let after = envelope.after.as_ref().map(spec::parse_after).transpose()?;
        let machine_wait = spec::parse_machine_wait(
            envelope.wait_for_machine,
            envelope.coalesce,
            spec.machine.is_some(),
        )?;
        // priority orders only this machine's memory admission, which a task
        // that runs on another machine never meets
        if envelope.priority.is_some() && spec.machine.is_some() {
            return Err(AppError::InvalidSpec {
                pointer: "/priority".into(),
                value: serde_json::json!(envelope.priority),
                message: "priority orders tasks at this machine's memory gate, so it needs a \
                          task that runs here"
                    .into(),
            });
        }
        // a caller without its own request UUID gets a fresh one, so every task has a retry identity
        let request = envelope.request_id.unwrap_or_default();
        Ok(Self(SubmitBody {
            spec,
            env,
            request,
            callback_cwd: envelope.callback_cwd,
            after,
            machine_wait,
            mem_peak: envelope.mem_peak,
            priority: envelope.priority.unwrap_or_default(),
        }))
    }
}

/// Read a request body as JSON; non-JSON content types are refused so CORS
/// `text/plain` simple POSTs cannot slip past custom extractors, and an
/// unreadable or malformed body is an `invalid_spec` at the root
pub(super) async fn json_body<S: Send + Sync>(req: Request, state: &S) -> Result<Value, AppError> {
    if !web::is_json_content_type(req.headers()) {
        return Err(AppError::Usage {
            message: "expected Content-Type: application/json".into(),
        });
    }
    let bytes = bytes::Bytes::from_request(req, state)
        .await
        .map_err(|err| AppError::InvalidSpec {
            pointer: String::new(),
            value: Value::Null,
            message: format!("invalid request body: {err}"),
        })?;
    serde_json::from_slice(&bytes).map_err(|err| AppError::InvalidSpec {
        pointer: String::new(),
        value: Value::Null,
        message: format!("invalid JSON: {err}"),
    })
}

pub(super) fn missing_field(pointer: &str, name: &str) -> AppError {
    AppError::InvalidSpec {
        pointer: pointer.into(),
        value: Value::Null,
        message: format!("missing field `{name}`"),
    }
}

/// Build an `invalid_spec` at the failing path, rooted at `prefix`
pub(super) fn invalid_at(
    root: &Value,
    prefix: &str,
    err: &serde_path_to_error::Error<serde_json::Error>,
) -> AppError {
    let pointer = spec::json_pointer(err.path());
    AppError::InvalidSpec {
        pointer: format!("{prefix}{pointer}"),
        value: root.pointer(&pointer).cloned().unwrap_or(Value::Null),
        message: err.to_string(),
    }
}

/// Re-root an `invalid_spec` pointer under `prefix`
pub(super) fn prefix(prefix: &str, err: AppError) -> AppError {
    match err {
        AppError::InvalidSpec {
            pointer,
            value,
            message,
        } => AppError::InvalidSpec {
            pointer: format!("{prefix}{pointer}"),
            value,
            message,
        },
        other => other,
    }
}

#[derive(Serialize)]
struct SubmitResponse {
    api_version: u32,
    id: TaskId,
    task_id: TaskId,
    request_id: RequestId,
    status: TaskStatus,
}

async fn submit(
    _caller: SocketCaller,
    State(state): State<AppState>,
    SpecBody(body): SpecBody,
) -> Result<(StatusCode, Json<SubmitResponse>), AppError> {
    let request_id = body.request;
    let (id, status) = crate::daemon::dependencies::submit(&state, body).await?;
    Ok((
        StatusCode::OK,
        Json(SubmitResponse {
            api_version: API_VERSION,
            id,
            task_id: id,
            request_id,
            status,
        }),
    ))
}

#[derive(Serialize)]
pub(super) struct DryRunResponse {
    pub(super) api_version: u32,
    pub(super) spec: NormalizedSpec,
    pub(super) argv: Vec<String>,
    pub(super) stdin: StdinPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) execution_cwd: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) managed_environment: Option<ManagedEnvironmentPreview>,
    /// Dependencies and their state when the spec has `after`
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) after: Option<Vec<DependencyView>>,
}

async fn dry_run(
    _caller: SocketCaller,
    State(state): State<AppState>,
    SpecBody(body): SpecBody,
) -> Result<Json<DryRunResponse>, AppError> {
    let after = match &body.after {
        Some(after) => Some(crate::daemon::dependencies::preview(&state, after).await?),
        None => None,
    };
    // a dry run refuses what the submit would, so it cannot pass a task the
    // memory gate turns away; like submit, a retry of an accepted request
    // skips the limits, which may have changed since
    crate::daemon::dependencies::refuse_remote_peak(body.mem_peak, &body.spec)?;
    let request = body.request;
    let accepted = call(&state.store, |reply| StoreMsg::OriginRouteByRequest {
        request,
        reply,
    })
    .await?
    .is_some();
    if !accepted && let Some(peak) = body.mem_peak {
        state.memory_limits.check_peak(peak)?;
    }
    let spec = body.spec;
    let mut response = if spec.machine.is_some() {
        crate::daemon::origin_submit::dry_run(&state, spec, body.env).await?
    } else {
        local_dry_run(&state, spec, body.env)?
    };
    response.after = after;
    Ok(Json(response))
}

pub(super) fn local_dry_run(
    state: &AppState,
    spec: NormalizedSpec,
    env: TaskEnv,
) -> Result<DryRunResponse, AppError> {
    spec::check_spec_host(&spec)?;
    let prompt_feed = agent_feed_placeholder(state.home.root(), &spec.workload);
    let invocation = invocation_from_normalized(
        &spec.workload,
        &env.path,
        &spec.cwd,
        prompt_feed.as_deref(),
        TaskIdentity::Preview,
    )?;
    Ok(DryRunResponse {
        api_version: API_VERSION,
        spec,
        argv: invocation.to_vec(),
        stdin: invocation.stdin,
        execution_cwd: None,
        managed_environment: invocation.managed_environment,
        after: None,
    })
}

/// Deterministic dry-run feed path for any agent. Only Grok puts it in argv;
/// Codex and Claude keep it as the stdin evidence path
fn agent_feed_placeholder(
    root: &std::path::Path,
    workload: &NormalizedWorkload,
) -> Option<PathBuf> {
    match workload {
        NormalizedWorkload::Agent(_) => {
            Some(root.join("tasks").join("<task-id>").join("prompt.feed.txt"))
        }
        NormalizedWorkload::Task(_) | NormalizedWorkload::Container(_) => None,
    }
}

/// `?status=a,b&thread=<uuid>` filter shared by the local and fleet task lists
#[derive(Debug, Default, Deserialize)]
pub(super) struct ListQuery {
    #[serde(default)]
    pub(super) status: Option<String>,
    #[serde(default)]
    pub(super) thread: Option<String>,
}

/// Parsed task-list filter. An empty status list matches every status
#[derive(Debug, Clone, Default)]
pub(super) struct TaskFilter {
    pub(super) statuses: Vec<TaskStatus>,
    pub(super) thread: Option<ThreadId>,
}

impl TaskFilter {
    /// Parse the query form. An unknown status or a malformed thread is a usage error
    pub(super) fn parse(query: ListQuery) -> Result<Self, AppError> {
        let mut statuses = Vec::new();
        for part in query.status.as_deref().unwrap_or_default().split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            statuses.push(TaskStatus::parse(part).map_err(|_| AppError::Usage {
                message: format!("invalid status {part}"),
            })?);
        }
        let thread = query
            .thread
            .map(|raw| raw.parse::<ThreadId>())
            .transpose()?;
        Ok(Self { statuses, thread })
    }

    /// Whether a task with this status and thread passes the filter
    fn matches(&self, status: TaskStatus, thread: ThreadId) -> bool {
        (self.statuses.is_empty() || self.statuses.contains(&status))
            && self.thread.is_none_or(|wanted| wanted == thread)
    }

    /// Query pairs that parse back into this filter, `&`-terminated when non-empty
    pub(super) fn query_prefix(&self) -> String {
        let mut prefix = String::new();
        if !self.statuses.is_empty() {
            let statuses: Vec<&str> = self.statuses.iter().map(TaskStatus::as_str).collect();
            prefix.push_str(&format!("status={}&", statuses.join(",")));
        }
        if let Some(thread) = self.thread {
            prefix.push_str(&format!("thread={thread}&"));
        }
        prefix
    }
}

/// Public summaries of the tasks this daemon stores, in id order
///
/// Tasks held here, or ended here before launch, have no task row; their
/// origin route is the only record, so they are listed from it
/// Fleet list order: newest `created_at` first, then the larger ID
pub(super) fn newest_first(left: &TaskSummary, right: &TaskSummary) -> std::cmp::Ordering {
    right
        .created_at
        .cmp(&left.created_at)
        .then_with(|| right.id.0.cmp(&left.id.0))
}

/// This machine's tasks that pass the filter, in ID order
///
/// With a `limit`, only the newest `limit` in [`newest_first`] order
pub(super) async fn local_task_summaries(
    state: &AppState,
    filter: TaskFilter,
    limit: Option<usize>,
) -> Result<Vec<TaskSummary>, AppError> {
    let processes: Vec<ProcessStatus> = filter
        .statuses
        .iter()
        .filter_map(|status| status.process())
        .collect();
    // an empty status list reads every row, so a held-only filter reads none
    let rows = if filter.statuses.is_empty() || !processes.is_empty() {
        call(&state.store, |reply| StoreMsg::ListTasks {
            statuses: processes,
            thread: filter.thread,
            limit,
            reply,
        })
        .await?
    } else {
        Vec::new()
    };
    let ids = rows.iter().map(|row| row.id).collect();
    let presentations = call(&state.store, |reply| StoreMsg::TaskPresentations {
        ids,
        reply,
    })
    .await?;
    let mut tasks = TaskList::from_rows(&rows, &presentations).tasks;
    let unlaunched = call(&state.store, |reply| StoreMsg::UnlaunchedTasks { reply }).await?;
    for task in unlaunched {
        let after = crate::daemon::dependencies::views(state, task.held.after.as_ref()).await?;
        if let Some(mut summary) = TaskSummary::from_unlaunched(&task, after)
            && filter.matches(summary.status, summary.thread)
        {
            summary.memory_wait = memory_wait(state, &summary).await?;
            tasks.push(summary);
        }
    }
    // unlaunched tasks have no rows, so the row limit alone can keep too many
    if let Some(limit) = limit {
        tasks.sort_by(newest_first);
        tasks.truncate(limit);
    }
    tasks.sort_by_key(|task| task.id.0);
    Ok(tasks)
}

/// Why a held task waits at the memory gate, from the last release pass
///
/// A cancelled or refused task waits for nothing, though the last pass may
/// still name it until the next one runs
pub(crate) async fn memory_wait(
    state: &AppState,
    summary: &TaskSummary,
) -> Result<Option<crate::memory::TaskMemoryWait>, AppError> {
    if summary.status != crate::domain::TaskStatus::Held {
        return Ok(None);
    }
    let task = summary.id;
    call(&state.memory, |reply| MemoryMsg::TaskWait { task, reply }).await
}

#[derive(Debug, Deserialize)]
struct LocalListQuery {
    #[serde(flatten)]
    filter: ListQuery,
    #[serde(default)]
    limit: Option<usize>,
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<LocalListQuery>,
) -> Result<Json<TaskList>, AppError> {
    // fetch one extra task when limited so callers know whether older matches were omitted
    let fetch_limit = query.limit.map(|limit| limit.saturating_add(1));
    let mut tasks =
        local_task_summaries(&state, TaskFilter::parse(query.filter)?, fetch_limit).await?;
    let has_more = query.limit.map(|limit| tasks.len() > limit);
    if let Some(limit) = query.limit
        && tasks.len() > limit
    {
        tasks.sort_by(newest_first);
        tasks.truncate(limit);
        tasks.sort_by_key(|task| task.id.0);
    }
    Ok(Json(TaskList {
        api_version: API_VERSION,
        tasks,
        has_more,
    }))
}

async fn show(
    State(state): State<AppState>,
    Path(id): Path<TaskId>,
) -> Result<Json<Value>, AppError> {
    crate::daemon::inspection::show(&state, id).await.map(Json)
}

pub(super) async fn local_detail(state: &AppState, id: TaskId) -> Result<TaskDetail, AppError> {
    let row = call(&state.store, |reply| StoreMsg::GetTask { id, reply })
        .await?
        .ok_or(AppError::TaskNotFound { id })?;
    let presentations = call(&state.store, |reply| StoreMsg::TaskPresentations {
        ids: vec![id],
        reply,
    })
    .await?;
    let reports = call(&state.store, |reply| StoreMsg::Reports { id, reply }).await?;
    let output_pruned_at =
        call(&state.store, |reply| StoreMsg::OutputPrunedAt { id, reply }).await?;
    let evidence = state.home.task_dir(id);
    let parking = call(&state.store, |reply| StoreMsg::Parking { id, reply }).await?;
    let mut last_event = last_event_for_row(&row, &reports, evidence.clone(), parking.as_ref());
    if row.state.is_terminal()
        && let Some(event) = &mut last_event
    {
        event.usage = call(&state.store, |reply| StoreMsg::TaskUsage { id, reply }).await?;
    }
    let container = if matches!(row.workload, Workload::Container(_)) {
        let record = call(&state.store, |reply| StoreMsg::TaskContainer { id, reply }).await?;
        ContainerDetail::from_row(&row, record.as_ref())
    } else {
        None
    };
    Ok(TaskDetail {
        api_version: API_VERSION,
        summary: TaskSummary::from_row(&row, presentations.get(&id)),
        reports,
        output_log: state.home.task_paths(id).output,
        evidence,
        output_pruned_at,
        last_event,
        container,
    })
}

/// How a caller reads a task's output log
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LogReadMode {
    /// Bounded prefix up to [`crate::home::MAX_TAIL_BYTES`]
    BoundedFull,
    /// Last `n` lines (capped at [`crate::home::MAX_TAIL_LINES`] and [`crate::home::MAX_TAIL_BYTES`])
    Tail(usize),
    /// Bounded byte-offset chunk (capped at [`crate::home::MAX_LOG_CHUNK_BYTES`])
    Chunk { offset: u64, limit: usize },
}

impl LogReadMode {
    /// Parse `tail`, `offset`, and `limit` query parameters into one valid read mode
    pub(super) fn from_query(
        tail: Option<usize>,
        offset: Option<u64>,
        limit: Option<usize>,
    ) -> Result<Self, AppError> {
        if tail.is_some() && (offset.is_some() || limit.is_some()) {
            return Err(AppError::Usage {
                message: "cannot combine `tail` with `offset` or `limit`".into(),
            });
        }
        if let Some(tail) = tail {
            return Ok(Self::Tail(tail));
        }
        if offset.is_some() || limit.is_some() {
            let limit = match limit {
                Some(limit) if limit < crate::home::MIN_LOG_CHUNK_BYTES => {
                    return Err(AppError::Usage {
                        message: format!(
                            "log `limit` must be at least {} bytes",
                            crate::home::MIN_LOG_CHUNK_BYTES
                        ),
                    });
                }
                Some(limit) => limit.min(crate::home::MAX_LOG_CHUNK_BYTES),
                None => crate::home::MAX_LOG_CHUNK_BYTES,
            };
            return Ok(Self::Chunk {
                offset: offset.unwrap_or(0),
                limit,
            });
        }
        Ok(Self::BoundedFull)
    }

    /// Query parameters for forwarding this read mode to a peer daemon
    pub(super) fn query_fragment(&self) -> Option<String> {
        match *self {
            // send an explicit flag so older executors reject unpaged reads before loading the file
            Self::BoundedFull => Some("bounded=true".into()),
            Self::Tail(tail) => Some(format!("tail={tail}")),
            Self::Chunk { offset, limit } => Some(format!("offset={offset}&limit={limit}")),
        }
    }
}

/// Response for `GET /v1/tasks/{id}/log` and `GET /v1/cluster/tasks/{id}/log`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct LogPage {
    pub api_version: u32,
    pub id: TaskId,
    pub log: String,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_more: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogQuery {
    #[serde(default)]
    tail: Option<usize>,
    #[serde(default)]
    offset: Option<u64>,
    #[serde(default)]
    limit: Option<usize>,
}

async fn log(
    State(state): State<AppState>,
    Path(id): Path<TaskId>,
    Query(query): Query<LogQuery>,
) -> Result<Json<Value>, AppError> {
    let mode = LogReadMode::from_query(query.tail, query.offset, query.limit)?;
    crate::daemon::inspection::log(&state, id, mode)
        .await
        .map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogPageQuery {
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    limit: Option<usize>,
}

/// Dedicated cursor-paged log route so an older daemon rejects paged CLI requests
/// with 404 before reading `output.log`
async fn log_page(
    State(state): State<AppState>,
    Path(id): Path<TaskId>,
    Query(query): Query<LogPageQuery>,
) -> Result<Json<Value>, AppError> {
    let mode = LogReadMode::from_query(None, Some(query.offset), query.limit)?;
    crate::daemon::inspection::log(&state, id, mode)
        .await
        .map(Json)
}

pub(super) async fn local_log_page(
    state: &AppState,
    id: TaskId,
    mode: LogReadMode,
) -> Result<LogPage, AppError> {
    if call(&state.store, |reply| StoreMsg::GetTask { id, reply })
        .await?
        .is_none()
    {
        return Err(AppError::TaskNotFound { id });
    }
    if let Some(pruned_at) =
        call(&state.store, |reply| StoreMsg::OutputPrunedAt { id, reply }).await?
    {
        return Err(AppError::OutputPruned { id, pruned_at });
    }
    let paths = state.home.task_paths(id);
    match mode {
        LogReadMode::BoundedFull | LogReadMode::Tail(_) => {
            let tail = match mode {
                LogReadMode::Tail(n) => Some(n),
                _ => None,
            };
            let output = tokio::task::spawn_blocking(move || paths.read_output(tail))
                .await
                .map_err(|error| AppError::Internal {
                    message: format!("read task log join: {error}"),
                })??;
            let (log, truncated) = match output {
                Some(output) => (output.text, output.truncated),
                None => {
                    // a pass may have pruned it between the check above and the read
                    if let Some(pruned_at) =
                        call(&state.store, |reply| StoreMsg::OutputPrunedAt { id, reply }).await?
                    {
                        return Err(AppError::OutputPruned { id, pruned_at });
                    }
                    (String::new(), false)
                }
            };
            Ok(LogPage {
                api_version: API_VERSION,
                id,
                log,
                truncated,
                offset: None,
                next_offset: None,
                total_bytes: None,
                has_more: None,
            })
        }
        LogReadMode::Chunk { offset, limit } => {
            let chunk = tokio::task::spawn_blocking(move || paths.read_output_chunk(offset, limit))
                .await
                .map_err(|error| AppError::Internal {
                    message: format!("read task log join: {error}"),
                })??;
            match chunk {
                Some(chunk) => Ok(LogPage {
                    api_version: API_VERSION,
                    id,
                    log: chunk.text,
                    truncated: chunk.has_more || chunk.offset > 0,
                    offset: Some(chunk.offset),
                    next_offset: Some(chunk.next_offset),
                    total_bytes: Some(chunk.total_bytes),
                    has_more: Some(chunk.has_more),
                }),
                None => {
                    if let Some(pruned_at) =
                        call(&state.store, |reply| StoreMsg::OutputPrunedAt { id, reply }).await?
                    {
                        return Err(AppError::OutputPruned { id, pruned_at });
                    }
                    Ok(LogPage {
                        api_version: API_VERSION,
                        id,
                        log: String::new(),
                        truncated: false,
                        offset: Some(offset),
                        next_offset: Some(offset),
                        total_bytes: Some(0),
                        has_more: Some(false),
                    })
                }
            }
        }
    }
}

async fn files_resolve(Json(body): Json<ResolveBody>) -> Result<Json<ResolvedPath>, AppError> {
    let resolved = tokio::task::spawn_blocking(move || resolve_absolute_path(&body.path))
        .await
        .map_err(|error| AppError::Internal {
            message: format!("resolve path join: {error}"),
        })??;
    Ok(Json(resolved))
}

async fn files_list(Path(token): Path<String>) -> Result<Json<DirectoryListing>, AppError> {
    let token = PathToken::from_encoded(token);
    let listing = tokio::task::spawn_blocking(move || list_directory(&token))
        .await
        .map_err(|error| AppError::Internal {
            message: format!("list directory join: {error}"),
        })??;
    Ok(Json(listing))
}

async fn files_origin(State(state): State<AppState>) -> Result<Json<ContentOriginBody>, AppError> {
    let port = state
        .content
        .ok_or_else(|| AppError::Internal {
            message: "content origin is not available".into(),
        })?
        .port();
    Ok(Json(ContentOriginBody {
        api_version: API_VERSION,
        port,
        https_port: state.content_https_port,
    }))
}

/// Body of `POST /v1/tasks/{id}/priority`
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PriorityBody {
    priority: crate::queue::Priority,
}

/// Change the level a held task waits for memory at
///
/// The release loop reads the level on its next pass, so nothing needs waking
async fn set_priority(
    _caller: SocketCaller,
    State(state): State<AppState>,
    Path(id): Path<TaskId>,
    req: Request,
) -> Result<Json<Value>, AppError> {
    let value = json_body(req, &state).await?;
    let body: PriorityBody =
        serde_path_to_error::deserialize(&value).map_err(|err| invalid_at(&value, "", &err))?;
    let priority = body.priority;
    let change = call(&state.store, |reply| StoreMsg::SetHeldPriority {
        task: id,
        priority,
        reply,
    })
    .await?;
    match change {
        PriorityChange::Changed => Ok(Json(json!({ "id": id, "priority": priority }))),
        PriorityChange::NoRoute => Err(AppError::RouteNotFound { task: id }),
        PriorityChange::Remote => Err(AppError::Usage {
            message: format!(
                "task {id} runs on another machine, so it never meets this machine's memory gate"
            ),
        }),
        PriorityChange::NotWaiting => Err(AppError::Usage {
            message: format!("task {id} is no longer held, so its priority cannot change"),
        }),
    }
}

/// Body of `POST /v1/tasks/{id}/peak`
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeakBody {
    mem_peak: crate::memory::MemPeak,
}

/// Lower the peak a held or running task waits for or holds
///
/// The memory actor reads claims on each pass, so the room it gives back
/// reaches waiting work without waking anything
async fn lower_peak(
    _caller: SocketCaller,
    State(state): State<AppState>,
    Path(id): Path<TaskId>,
    req: Request,
) -> Result<Json<Value>, AppError> {
    let value = json_body(req, &state).await?;
    let body: PeakBody =
        serde_path_to_error::deserialize(&value).map_err(|err| invalid_at(&value, "", &err))?;
    let peak = body.mem_peak;
    let change = call(&state.store, |reply| StoreMsg::LowerPeak {
        task: id,
        peak,
        reply,
    })
    .await?;
    match change {
        PeakChange::Lowered => Ok(Json(json!({ "id": id, "mem_peak": peak }))),
        PeakChange::NoRoute => Err(AppError::RouteNotFound { task: id }),
        PeakChange::NoPeak => Err(AppError::Usage {
            message: format!("task {id} was submitted without mem_peak, so it holds no room"),
        }),
        PeakChange::Raise { current } => Err(AppError::Usage {
            message: format!(
                "task {id} has a {current} peak, and a peak only goes down, since the room \
                 it gave back may already be promised to other work"
            ),
        }),
        PeakChange::Ended => Err(AppError::Usage {
            message: format!("task {id} has ended, so it holds no room"),
        }),
    }
}

async fn cancel(
    _caller: ControlCaller,
    State(state): State<AppState>,
    Path(id): Path<TaskId>,
) -> Result<Json<CancelResponse>, AppError> {
    let _intent_guard = state.locks.cancellation_intents.lock(id).await;
    let saved = call(&state.store, |reply| StoreMsg::GetCancellationRequest {
        task: id,
        reply,
    })
    .await?;
    if let Some(saved) = saved {
        return Ok(Json(CancelResponse::intent(&saved)));
    }
    if let Some(response) = crate::daemon::chains::cancel(&state, id).await? {
        return Ok(Json(response));
    }
    if let Some(response) = crate::daemon::dependencies::cancel(&state, id).await? {
        return Ok(Json(response));
    }

    let local = call(&state.store, |reply| StoreMsg::GetTask { id, reply }).await?;
    if local.is_none() {
        let owner = crate::daemon::inspection::cancellation_owner(&state, id).await?;
        let request = owner
            .request(state.machine.identity.machine, id, uuid::Uuid::now_v7())
            .map_err(|refusal| refusal.into_error(id))?;
        let (saved, _) = call(&state.store, |reply| StoreMsg::InsertCancellationRequest {
            request,
            reply,
        })
        .await?;
        return Ok(Json(CancelResponse::intent(&saved)));
    }
    check_local_cancellation_owner(&state, id).await?;
    let result = call(&state.supervisor, |reply| SupervisorMsg::Cancel {
        id,
        reply,
    })
    .await?;
    let response = match result {
        CancelResult::AlreadyTerminal(row) => CancelResponse::status(row.id, row.status()),
        CancelResult::CancelledQueued(_) => CancelResponse::status(id, ProcessStatus::Cancelled),
        CancelResult::SignalWorker(row) => CancelResponse::status(id, row.status()),
    };
    Ok(Json(response))
}

/// Refuse to cancel a local row through the supervisor unless this machine executes it
async fn check_local_cancellation_owner(state: &AppState, id: TaskId) -> Result<(), AppError> {
    let machine = state.machine.identity.machine;
    let route = call(&state.store, |reply| StoreMsg::OriginRoute { id, reply }).await?;
    let owner = if let Some(route) = route {
        CancellationOwner::from_route(id, machine, CancellationRoute::from(&route))
            .map_err(|refusal| refusal.into_error(id))?
    } else {
        let identity = call(&state.store, |reply| StoreMsg::ExecutorIdentity {
            id,
            reply,
        })
        .await?;
        if identity.is_none() {
            return Ok(());
        }
        crate::daemon::inspection::cancellation_owner(state, id).await?
    };

    if owner.execution_machine != machine {
        return Err(AppError::ClusterTaskConflict { task: id });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{SpecBody, SubmitBody, SubmitResponse};
    use crate::domain::{API_VERSION, ProcessStatus, TaskId};
    use crate::error::AppError;
    use crate::submission::RequestId;
    use axum::body::Body;
    use axum::extract::{FromRequest, Request};
    use axum::http::Request as HttpRequest;
    use serde_json::{Value, json};

    fn body(value: &Value) -> Request {
        HttpRequest::builder()
            .method("POST")
            .uri("/v1/tasks")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(value).unwrap()))
            .unwrap()
    }

    /// Run the socket extractor on its own: no actors, no database
    async fn extract(value: &Value) -> Result<SubmitBody, AppError> {
        SpecBody::from_request(body(value), &()).await.map(|b| b.0)
    }

    fn valid() -> Value {
        json!({
            "spec": {
                "api_version": 1,
                "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
                "name": "test task",
                "cwd": "/tmp",
                "timeout": "4h",
                "workload": { "type": "task", "command": ["true"] }
            },
            "env": { "path": "/bin", "home": "/home/u" }
        })
    }

    #[track_caller]
    fn invalid_spec(err: AppError) -> (String, Value) {
        match err {
            AppError::InvalidSpec { pointer, value, .. } => (pointer, value),
            other => panic!("expected invalid_spec, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn valid_envelope_is_accepted() {
        let body = extract(&valid()).await.unwrap();
        assert_eq!(body.env.path, "/bin");
        assert_eq!(body.spec.api_version, 1);
        assert_ne!(body.request.0, uuid::Uuid::nil());
    }

    #[tokio::test]
    async fn request_id_is_generated_or_preserved() {
        let explicit = uuid::Uuid::parse_str("01a0ab97-a7aa-7463-a5b0-8d500e40e431").unwrap();
        for machine in [None, Some("code")] {
            let mut value = valid();
            if let Some(machine) = machine {
                value["spec"]["machine"] = json!(machine);
            }
            let generated = extract(&value).await.unwrap().request;
            assert_ne!(generated.0, uuid::Uuid::nil());

            value["request_id"] = json!(explicit);
            assert_eq!(extract(&value).await.unwrap().request, RequestId(explicit));
        }
    }

    #[test]
    fn submit_response_carries_request_id() {
        let id = TaskId::new();
        let request_id = RequestId(uuid::Uuid::now_v7());
        let response = SubmitResponse {
            api_version: API_VERSION,
            id,
            task_id: id,
            request_id,
            status: ProcessStatus::Queued.into(),
        };
        let value = serde_json::to_value(response).unwrap();
        assert_eq!(value["request_id"], json!(request_id));
    }

    #[tokio::test]
    async fn unknown_top_level_key_is_rejected() {
        let mut value = valid();
        value["retries"] = json!(3);
        let err = extract(&value).await.unwrap_err();
        assert_eq!(err.code(), "invalid_spec");
        let (pointer, _) = invalid_spec(err);
        assert_eq!(pointer, "/retries");
    }

    #[tokio::test]
    async fn unknown_key_pointer_is_rfc_6901_escaped() {
        let mut value = valid();
        value["a/b~c"] = json!(true);
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/a~1b~0c");
    }

    #[tokio::test]
    async fn missing_spec_and_env_point_at_the_missing_key() {
        let mut value = valid();
        value.as_object_mut().unwrap().remove("env");
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/env");

        let mut value = valid();
        value.as_object_mut().unwrap().remove("spec");
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/spec");
    }

    #[tokio::test]
    async fn nested_failures_keep_their_prefix_and_value() {
        let mut value = valid();
        value["env"]["path"] = json!(7);
        let (pointer, found) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/env/path");
        assert_eq!(found, json!(7));

        let mut value = valid();
        value["spec"]["workload"]["command"] = json!([""]);
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/spec/workload/command/0");

        let mut value = valid();
        value["spec"]["timeout"] = json!("29m");
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/spec/timeout");
    }

    #[tokio::test]
    async fn after_rides_beside_the_spec_with_its_own_pointer() {
        let mut value = valid();
        let task = TaskId::new();
        value["after"] = json!([task]);
        let body = extract(&value).await.unwrap();
        assert_eq!(body.after.unwrap().ids(), &[task.into()]);

        value["after"] = json!([]);
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/after");
        // the normalized spec has no `after` of its own
        let mut value = valid();
        value["spec"]["after"] = json!([task]);
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/spec/after");
    }

    #[tokio::test]
    async fn unknown_env_key_is_rejected() {
        let mut value = valid();
        value["env"]["token"] = json!("secret");
        let (pointer, _) = invalid_spec(extract(&value).await.unwrap_err());
        assert_eq!(pointer, "/env/token");
    }

    #[tokio::test]
    async fn malformed_json_is_an_invalid_spec_not_an_axum_rejection() {
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/v1/tasks")
            .header("content-type", "application/json")
            .body(Body::from("{not json"))
            .unwrap();
        let err = SpecBody::from_request(req, &()).await.err().unwrap();
        assert_eq!(err.code(), "invalid_spec");
        assert_eq!(err.http_status(), http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn non_json_content_type_is_rejected_by_json_body() {
        for content_type in [None, Some("text/plain"), Some("text/plain; charset=utf-8")] {
            let mut builder = HttpRequest::builder().method("POST").uri("/v1/tasks");
            if let Some(ct) = content_type {
                builder = builder.header("content-type", ct);
            }
            let req = builder
                .body(Body::from(serde_json::to_vec(&valid()).unwrap()))
                .unwrap();
            let err = SpecBody::from_request(req, &()).await.err().unwrap();
            assert_eq!(err.code(), "usage", "{content_type:?}: {err}");
            assert_eq!(err.http_status(), http::StatusCode::BAD_REQUEST);
        }
    }

    #[tokio::test]
    async fn files_resolve_and_list_run_off_the_async_worker() {
        use std::fs;

        use axum::Json;
        use axum::extract::Path;
        use tempfile::tempdir;

        use super::{files_list, files_resolve};
        use crate::files::{EntryKind, ResolveBody};

        let dir = tempdir().unwrap();
        fs::write(dir.path().join("alpha.txt"), "hello").unwrap();
        fs::create_dir(dir.path().join("subdir")).unwrap();

        let Json(resolved) = files_resolve(Json(ResolveBody {
            path: dir.path().to_string_lossy().into_owned(),
        }))
        .await
        .unwrap();
        assert_eq!(resolved.kind, EntryKind::Directory);

        let Json(listing) = files_list(Path(resolved.token.as_str().to_owned()))
            .await
            .unwrap();
        let names: Vec<&str> = listing
            .entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect();
        assert!(names.contains(&"alpha.txt"), "{names:?}");
        assert!(names.contains(&"subdir"), "{names:?}");

        let missing = files_resolve(Json(ResolveBody {
            path: dir.path().join("missing").to_string_lossy().into_owned(),
        }))
        .await;
        assert!(missing.is_err());
    }

    #[tokio::test]
    async fn local_log_reads_tailed_output_via_spawn_blocking() {
        use std::fs;
        use std::path::PathBuf;
        use std::time::Duration;

        use ractor::Actor;
        use tempfile::tempdir;
        use tokio::sync::watch;

        use super::{LogReadMode, local_log_page};
        use crate::config::MemoryConfig;
        use crate::daemon::actors::memory::MemoryLimits;
        use crate::daemon::actors::{SupervisorActor, SupervisorArgs, SupervisorMsg, call};
        use crate::daemon::{
            AppState, DaemonLocks, message_receiver, retention, standing, temporary,
        };
        use crate::domain::{TaskEnv, TaskName, TaskWorkload, ThreadId, Workload};
        use crate::envrc::EnvrcPolicy;
        use crate::files::StreamSlots;
        use crate::fleet::FleetState;
        use crate::fleet::directory::LocalMachine;
        use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
        use crate::home::Home;
        use crate::invocation::CommandLine;
        use crate::machine::{LocalIdentity, MachineName};
        use crate::power::Presence;
        use crate::retention::RetentionConfig;
        use crate::store::{NewTask, Store, new_queued_task};

        let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();
        let id = TaskId::new();
        home.prepare_task(id).unwrap();
        let store_conn = Store::open(&home.db_path()).unwrap();
        let row = new_queued_task(NewTask {
            id,
            thread: ThreadId(uuid::Uuid::now_v7()),
            name: TaskName::parse("log-test").unwrap(),
            cwd: dir.path().to_path_buf(),
            workload: Workload::Task(TaskWorkload {
                command: CommandLine::try_from_argv(vec!["true".into()]).unwrap(),
                envrc: EnvrcPolicy::Ignore,
            }),
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: dir.path().display().to_string(),
            },
            binary: PathBuf::from("/bin/true"),
        });
        store_conn.insert_task(&row).unwrap();
        drop(store_conn);
        fs::write(home.task_paths(id).output, "line1\nline2\nline3\nline4\n").unwrap();

        let limits = MemoryLimits::new(&MemoryConfig::default());
        let (supervisor, sup_handle) = Actor::spawn(
            None,
            SupervisorActor,
            SupervisorArgs::new(home.clone(), None).with_memory(limits.clone()),
        )
        .await
        .unwrap();
        let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
            .await
            .unwrap();
        let waiters = call(&supervisor, |reply| SupervisorMsg::GetWaiters { reply })
            .await
            .unwrap();
        let memory = call(&supervisor, |reply| SupervisorMsg::GetMemory { reply })
            .await
            .unwrap();
        let (_tx, shutdown) = watch::channel(false);
        let (retention_handle, _rx) = retention::Retention::new(RetentionConfig::default());
        let state = AppState {
            home: home.clone(),
            store,
            supervisor: supervisor.clone(),
            web: None,
            content: None,
            content_https_port: None,
            stream_slots: StreamSlots::new(),
            machine: LocalMachine {
                identity: LocalIdentity::start(&home).unwrap(),
                name: MachineName::parse("test").unwrap(),
                protocol: SUPPORTED_PROTOCOLS,
            },
            fleet: FleetState::Disabled,
            presence: Presence::start(Default::default()),
            message_receiver: message_receiver::MessageReceiver::default(),
            locks: DaemonLocks::default(),
            clock: crate::clock::Clock::System,
            thread_titles: None,
            waiters,
            shutdown,
            ci: Default::default(),
            memory,
            memory_limits: limits,
            retention: retention_handle,
            pools: None,
            fleet_link: None,
            temporary: temporary::Member::new(false),
            standing: standing::StandingServices::default(),
            _t3_state: crate::t3::T3State::install(&dir.path().join("t3")),
        };

        let tail = local_log_page(&state, id, LogReadMode::Tail(2))
            .await
            .unwrap();
        assert_eq!(tail.id, id);
        assert_eq!(tail.log, "line3\nline4");
        assert!(tail.truncated);

        let chunk = local_log_page(
            &state,
            id,
            LogReadMode::Chunk {
                offset: 0,
                limit: 6,
            },
        )
        .await
        .unwrap();
        assert_eq!(chunk.log, "line1\n");
        assert_eq!(chunk.offset, Some(0));
        assert_eq!(chunk.next_offset, Some(6));
        assert_eq!(chunk.has_more, Some(true));
        assert!(chunk.truncated);

        let missing = local_log_page(&state, TaskId::new(), LogReadMode::BoundedFull).await;
        assert!(matches!(missing, Err(AppError::TaskNotFound { .. })));

        for too_small in 0..crate::home::MIN_LOG_CHUNK_BYTES {
            let err = LogReadMode::from_query(None, Some(0), Some(too_small)).unwrap_err();
            assert_eq!(err.code(), "usage", "{too_small}: {err}");
        }
        assert_eq!(
            LogReadMode::from_query(None, Some(0), Some(crate::home::MIN_LOG_CHUNK_BYTES)).unwrap(),
            LogReadMode::Chunk {
                offset: 0,
                limit: crate::home::MIN_LOG_CHUNK_BYTES,
            }
        );

        supervisor.stop(None);
        sup_handle.await.unwrap();
    }
}
