//! Origin-owned remote submission and unknown-acceptance resolution

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use http::StatusCode;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tracing::{debug, warn};

use super::AppState;
use super::actors::{StoreMsg, SupervisorMsg, call};
use super::api::{DryRunResponse, SubmitBody};
use super::cluster::{
    AbandonExecution, IdentityBody, PreviewBody, PreviewExecution, READINESS_PATH, ReadinessBody,
    ReadinessQuery, SubmitExecution, require_protocol,
};
use crate::domain::{API_VERSION, AgentKind, ProcessStatus, TaskEnv, TaskId, TaskStatus, ThreadId};
use crate::error::AppError;
use crate::fleet::directory::NameTarget;
use crate::fleet::http::{ClusterClient, ClusterResponse};
use crate::fleet::probe::VerifiedDestination;
use crate::fleet::protocol::{
    CONTAINER_ISOLATION_PROTOCOL, ClusterProtocolVersion, SUPPORTED_PROTOCOLS,
};
use crate::invocation::resolve_agent_binary;
use crate::machine::{MachineId, MachineName};
use crate::queue::Priority;
use crate::spec::{self, NormalizedSpec, NormalizedWorkload};
use crate::submission::{
    CallbackContext, CallbackExecutable, ExecutorIdentity, GateHold, HeldPhase, OriginRoute,
    ReleaseTerms, SubmissionState,
};

fn task_protocol(spec: &NormalizedSpec) -> ClusterProtocolVersion {
    match &spec.workload {
        NormalizedWorkload::Container(container) if container.uses_isolation() => {
            CONTAINER_ISOLATION_PROTOCOL
        }
        _ => SUPPORTED_PROTOCOLS.min(),
    }
}

fn check_task_protocol(
    machine: MachineId,
    protocol: ClusterProtocolVersion,
    spec: &NormalizedSpec,
) -> Result<(), AppError> {
    require_protocol(machine, protocol, task_protocol(spec))
}

pub(super) async fn check_held_executor(
    state: &AppState,
    machine: MachineId,
    spec: &NormalizedSpec,
) -> Result<(), AppError> {
    let needed = task_protocol(spec);
    if needed <= SUPPORTED_PROTOCOLS.min() {
        return Ok(());
    }
    let Some(fleet) = state.fleet.handle() else {
        return Ok(());
    };
    match fleet.connect(machine).await {
        Ok(destination) => require_protocol(machine, destination.protocol, needed),
        Err(error @ AppError::ClusterProtocolIncompatible { .. }) => Err(error),
        Err(_) => Ok(()),
    }
}

/// Submit a remote request once or resolve its saved outcome without resending
pub(super) async fn submit(
    state: &AppState,
    body: SubmitBody,
) -> Result<(TaskId, TaskStatus), AppError> {
    let request = body.request;
    let _request_guard = state.locks.origin_submissions.lock(request).await;
    let saved = call(&state.store, |reply| StoreMsg::OriginRouteByRequest {
        request,
        reply,
    })
    .await?;
    if let Some(route) = saved {
        check_retry(state, &route, &body).await?;
        return finish_saved(state, route).await;
    }

    let machine_name = body
        .spec
        .machine
        .as_ref()
        .ok_or_else(|| AppError::Internal {
            message: "remote dispatch has no machine".into(),
        })?;
    let machine = execution_machine(state, machine_name).await?;
    let fleet = state
        .fleet
        .handle()
        .ok_or_else(|| AppError::MachineNotFound {
            machine: machine_name.to_string(),
        })?;
    let destination = fleet.connect(machine).await?;
    check_task_protocol(machine, destination.protocol, &body.spec)?;
    let terms = body.terms();
    let callback = callback_context(body.env, body.callback_cwd, body.spec.thread)?;
    let task = TaskId::new();
    let route = OriginRoute {
        request,
        task,
        origin_machine: state.machine.identity.machine,
        execution_machine: machine,
        thread: body.spec.thread,
        callback,
        spec: body.spec,
        submission: SubmissionState::AcceptanceUnknown,
        last_execution_state: None,
        last_updated_at: chrono::Utc::now(),
        last_accepted_seq: 0,
        last_settled_seq: 0,
    };
    // a remote task has no memory peak, so its priority never matters
    let saved = insert_route(state, route, terms, Priority::default()).await?;
    if saved.task != task {
        return finish_saved(state, saved).await;
    }
    let wire = execution_wire(&saved, destination.protocol, machine)?;
    let response = ClusterClient::default()
        .post_json(&destination.address, "/v1/cluster/executions", &wire)
        .await
        .map_err(|error| unknown(&saved, error.to_string()))?;
    let identity = decode_identity(&saved, response, destination.protocol)?;
    resolve_identity(state, saved, identity.identity).await
}

/// Save a new route with its release terms, or return the route an identical request saved
pub(super) async fn insert_route(
    state: &AppState,
    route: OriginRoute,
    terms: ReleaseTerms,
    priority: Priority,
) -> Result<OriginRoute, AppError> {
    insert_route_with(state, route, terms, priority, GateHold::Terms, false).await
}

/// Save an already-admitted held route and atomically cancel any older
/// coalesced waiting routes for the same key and execution machine
pub(super) async fn insert_admitted_held_route(
    state: &AppState,
    route: OriginRoute,
    terms: ReleaseTerms,
    priority: Priority,
    gate: GateHold,
) -> Result<OriginRoute, AppError> {
    insert_route_with(state, route, terms, priority, gate, true).await
}

async fn insert_route_with(
    state: &AppState,
    route: OriginRoute,
    terms: ReleaseTerms,
    priority: Priority,
    gate: GateHold,
    supersede_older: bool,
) -> Result<OriginRoute, AppError> {
    let request = route.request;
    let inserted = call(&state.store, |reply| StoreMsg::InsertOriginRoute {
        route: Box::new(route),
        terms,
        priority,
        gate,
        supersede_older,
        reply,
    })
    .await;
    let error = match inserted {
        Ok(saved) => {
            for id in saved.superseded {
                let _ = state.supervisor.cast(SupervisorMsg::DispatchInbox { id });
            }
            return Ok(saved.route);
        }
        Err(error) => error,
    };

    let found = call(&state.store, |reply| StoreMsg::OriginRouteByRequest {
        request,
        reply,
    })
    .await?;

    match found {
        Some(found) => Err(conflict(&found, error.to_string())),
        None => Err(error),
    }
}

/// Refuse a retry whose spec or release terms differ from the saved request
async fn check_retry(
    state: &AppState,
    route: &OriginRoute,
    body: &SubmitBody,
) -> Result<(), AppError> {
    if route.spec != body.spec {
        return Err(conflict(
            route,
            "request UUID has different normalized content",
        ));
    }
    let saved = call(&state.store, |reply| StoreMsg::RouteTerms {
        id: route.task,
        reply,
    })
    .await?;
    if saved != Some(body.terms()) {
        return Err(conflict(
            route,
            "request UUID has different after, wait_for_machine, or coalesce",
        ));
    }
    Ok(())
}

/// Resolve a spec machine name to the peer that will execute it
pub(super) async fn execution_machine(
    state: &AppState,
    machine_name: &MachineName,
) -> Result<MachineId, AppError> {
    let Some(fleet) = state.fleet.handle() else {
        if machine_name == &state.machine.name {
            return Err(local_machine_selector(machine_name));
        }
        return Err(AppError::MachineNotFound {
            machine: machine_name.to_string(),
        });
    };
    match fleet.resolve_name(machine_name).await? {
        NameTarget::Local => Err(local_machine_selector(machine_name)),
        NameTarget::Peer(machine) => Ok(machine),
    }
}

/// Origin-only callback context for a remote task, from the submitting shell
///
/// Resolve the callback directory and optional Codex executable for a remote submission
///
/// Standalone Codex threads fail fast when the Codex executable is missing;
/// Claude, Antigravity, Cursor, and T3-owned threads proceed without it
/// because their callbacks deliver through T3 or a session socket
pub(super) fn callback_context(
    env: TaskEnv,
    callback_cwd: Option<std::path::PathBuf>,
    thread: ThreadId,
) -> Result<CallbackContext, AppError> {
    let callback_cwd = callback_cwd.ok_or_else(|| AppError::InvalidSpec {
        pointer: "/callback_cwd".into(),
        value: Value::Null,
        message: "remote submission needs the CLI callback directory".into(),
    })?;
    if !callback_cwd.is_absolute() {
        return Err(AppError::InvalidSpec {
            pointer: "/callback_cwd".into(),
            value: serde_json::to_value(&callback_cwd)?,
            message: "callback directory must be absolute".into(),
        });
    }
    spec::check_cwd(&callback_cwd)?;
    let codex = if thread.is_detached() {
        CallbackExecutable::Unavailable {
            reason: "the task was submitted without a thread".into(),
        }
    } else {
        match resolve_agent_binary(AgentKind::Codex, &env.path, &callback_cwd) {
            Ok(path) => CallbackExecutable::available(path),
            Err(error) => {
                let candidate = CallbackContext {
                    env: env.clone(),
                    cwd: callback_cwd.clone(),
                    codex: CallbackExecutable::Unavailable {
                        reason: format!("callback Codex executable is unavailable: {error}"),
                    },
                };
                // fail fast only for a standalone Codex thread that needs `codex queue`
                if matches!(
                    crate::callback::find_saved_inbox_origin(&candidate, thread),
                    Ok(crate::callback::OriginSession::Codex)
                ) {
                    return Err(error);
                }
                candidate.codex
            }
        }
    };
    Ok(CallbackContext {
        env,
        cwd: callback_cwd,
        codex,
    })
}

/// The submit sent to an executor: the saved normalized spec under the saved task UUID
///
/// The spec is the route's own normalized content. Dependencies are saved
/// beside the route, so they cannot reach the executor
fn execution_wire(
    route: &OriginRoute,
    protocol: ClusterProtocolVersion,
    machine: MachineId,
) -> Result<SubmitExecution, AppError> {
    let spec = &route.spec;
    Ok(SubmitExecution {
        api_version: API_VERSION,
        protocol_version: protocol.0,
        destination_machine: machine,
        origin_machine: route.origin_machine,
        task: route.task,
        spec: serde_json::to_value(spec)?,
        unknown: BTreeMap::new(),
    })
}

/// Launch a held remote task whose dependencies all succeeded
///
/// The route stays waiting until the executor is reachable, then becomes
/// launching before the send. A lost reply leaves it launching, and the next
/// attempt resends the same task UUID, which the executor accepts once.
/// A route that waits for its machine is offered first, and keeps waiting
/// while the executor declines it
pub(super) async fn release(
    state: &AppState,
    route: OriginRoute,
    waits_for_machine: bool,
) -> Result<(), AppError> {
    let _request_guard = state.locks.origin_submissions.lock(route.request).await;
    let Some(route) = call(&state.store, |reply| StoreMsg::OriginRoute {
        id: route.task,
        reply,
    })
    .await?
    else {
        return Ok(());
    };
    if !matches!(
        route.submission,
        SubmissionState::Held {
            phase: HeldPhase::Waiting | HeldPhase::Launching
        }
    ) {
        return Ok(());
    }
    let fleet = state
        .fleet
        .handle()
        .ok_or_else(|| unknown(&route, "fleet is disabled"))?;
    let destination = fleet.connect(route.execution_machine).await?;
    match check_task_protocol(route.execution_machine, destination.protocol, &route.spec) {
        Err(error @ AppError::ClusterProtocolIncompatible { .. }) => {
            if matches!(
                route.submission,
                SubmissionState::Held {
                    phase: HeldPhase::Launching
                }
            ) {
                let reply = abandon_unaccepted(&route, &destination).await?;
                return resolve_release(state, route, reply).await;
            }
            return super::dependencies::refuse_held_launch(state, route.task, error).await;
        }
        Err(error) => return Err(error),
        Ok(()) => {}
    }
    // a launching route asks too: if its first send never arrived, the resend
    // starts the task, and a task that did arrive only reports a little later
    if waits_for_machine {
        offer(&destination, &route).await?;
    }
    let route = call(&state.store, |reply| StoreMsg::BeginHeldLaunch {
        id: route.task,
        reply,
    })
    .await?;
    if !matches!(
        route.submission,
        SubmissionState::Held {
            phase: HeldPhase::Launching
        }
    ) {
        return super::dependencies::dispatch_held_ending(state, &route);
    }
    let wire = execution_wire(&route, destination.protocol, route.execution_machine)?;
    let response = ClusterClient::default()
        .post_json(&destination.address, "/v1/cluster/executions", &wire)
        .await
        .map_err(|error| unknown(&route, error.to_string()))?;
    let identity = decode_identity(&route, response, destination.protocol)?;
    resolve_release(state, route, identity).await
}

async fn resolve_release(
    state: &AppState,
    route: OriginRoute,
    identity: IdentityBody,
) -> Result<(), AppError> {
    let task = route.task;
    let resolved = resolve_identity(state, route, identity.identity).await;
    // a refused launch queued the held task's terminal event
    state
        .supervisor
        .cast(SupervisorMsg::DispatchInbox { id: task })?;
    match resolved {
        Ok(_) => Ok(()),
        Err(error) if is_definite_rejection(&error) => Ok(()),
        Err(error) => Err(error),
    }
}

/// Ask the executor whether it takes a task that waited for it now
///
/// A decline, or no clear answer, keeps the route waiting as an unreachable
/// machine would, and the release loop offers it again
async fn offer(destination: &VerifiedDestination, route: &OriginRoute) -> Result<(), AppError> {
    let declined = |message: String| AppError::MachineUnavailable {
        machine: route.execution_machine,
        message,
    };
    let query = ReadinessQuery {
        api_version: API_VERSION,
        protocol_version: destination.protocol.0,
        destination_machine: route.execution_machine,
        origin_machine: route.origin_machine,
    };
    let response = ClusterClient::default()
        .post_json(&destination.address, READINESS_PATH, &query)
        .await
        .map_err(|error| declined(error.to_string()))?;
    readiness_answer(&response).map_err(declined)
}

/// `Ok` when the executor takes the task, or why it does not
///
/// An executor from before readiness has no such route and takes the task, as it always did
fn readiness_answer(response: &ClusterResponse) -> Result<(), String> {
    let body: Value = serde_json::from_slice(&response.body)
        .map_err(|error| format!("invalid readiness answer: {error}"))?;
    if response.status == StatusCode::NOT_FOUND
        && body.pointer("/error/code").and_then(Value::as_str) == Some("not_found")
    {
        return Ok(());
    }
    if !response.status.is_success() {
        return Err(format!("readiness check returned HTTP {}", response.status));
    }
    let body: ReadinessBody = serde_json::from_value(body)
        .map_err(|error| format!("invalid readiness answer: {error}"))?;
    if body.ready {
        return Ok(());
    }
    let reason = body.reason.as_deref().unwrap_or("no reason given");
    Err(format!("not ready: {reason}"))
}

/// Whether recovery ended in the executor's saved refusal rather than a failure
fn is_definite_rejection(error: &AppError) -> bool {
    match error {
        AppError::SubmissionRejected { .. } | AppError::InvalidCwd { .. } => true,
        // a refused mount source is rebuilt as this pointer
        AppError::InvalidSpec { pointer, .. } => pointer == "/workload/mounts",
        _ => false,
    }
}

/// Error for an executor refusal, typed when the executor refused a host input
fn rejected(route: &OriginRoute, reason: &str) -> AppError {
    match spec::HostInputRejection::parse(reason) {
        Some(rejection) => rejection.into_error(&route.spec),
        None => AppError::SubmissionRejected {
            request: route.request,
            task: route.task,
            reason: reason.to_owned(),
        },
    }
}

fn local_machine_selector(machine: &MachineName) -> AppError {
    AppError::InvalidSpec {
        pointer: "/machine".into(),
        value: Value::String(machine.to_string()),
        message: "omit machine to submit this task locally".into(),
    }
}

pub(super) async fn finish_saved(
    state: &AppState,
    route: OriginRoute,
) -> Result<(TaskId, TaskStatus), AppError> {
    match &route.submission {
        SubmissionState::Accepted => Ok((
            route.task,
            route
                .last_execution_state
                .unwrap_or(ProcessStatus::Queued)
                .into(),
        )),
        SubmissionState::Rejected { reason } => Err(rejected(&route, reason)),
        SubmissionState::AcceptanceUnknown => reconcile(state, route).await,
        // the dependency release owns a held route, including its launch
        SubmissionState::Held { phase } => Ok((route.task, phase.status())),
    }
}

async fn reconcile(state: &AppState, route: OriginRoute) -> Result<(TaskId, TaskStatus), AppError> {
    let fleet = state
        .fleet
        .handle()
        .ok_or_else(|| unknown(&route, "fleet is disabled"))?;
    let destination = fleet
        .connect(route.execution_machine)
        .await
        .map_err(|error| unknown(&route, error.to_string()))?;
    let query = format!(
        "/v1/cluster/executions/{}?api_version={API_VERSION}&destination_machine={}",
        route.task, route.execution_machine,
    );
    let response = ClusterClient::default()
        .get(&destination.address, &query)
        .await
        .map_err(|error| unknown(&route, error.to_string()))?;
    // the identity read is the same at every version, and an executor names
    // the oldest one it accepts
    let found = decode_identity(&route, response, SUPPORTED_PROTOCOLS.min())?;
    if found.identity.is_some() {
        return resolve_identity(state, route, found.identity).await;
    }
    let destination = fleet
        .connect(route.execution_machine)
        .await
        .map_err(|error| unknown(&route, error.to_string()))?;
    let found = abandon_unaccepted(&route, &destination).await?;
    resolve_identity(state, route, found.identity).await
}

async fn abandon_unaccepted(
    route: &OriginRoute,
    destination: &VerifiedDestination,
) -> Result<IdentityBody, AppError> {
    let abandon = AbandonExecution {
        api_version: API_VERSION,
        protocol_version: destination.protocol.0,
        destination_machine: route.execution_machine,
        origin_machine: route.origin_machine,
        task: route.task,
    };
    let response = ClusterClient::default()
        .post_json(
            &destination.address,
            "/v1/cluster/executions/abandon",
            &abandon,
        )
        .await
        .map_err(|error| unknown(route, error.to_string()))?;
    decode_identity(route, response, destination.protocol)
}

/// How often unresolved remote submissions are checked again, and how old a
/// route must be before a check after startup touches it
///
/// The age gives the caller's own retry the first answer to a lost reply
const UNKNOWN_RECHECK: Duration = Duration::from_secs(60);

/// Seconds to use instead of [`UNKNOWN_RECHECK`], so integration tests see a
/// recheck without waiting a minute
const UNKNOWN_RECHECK_SECS_ENV: &str = "HOMEBASED_TEST_UNKNOWN_RECHECK_SECS";

/// Resolve routes whose acceptance is unknown, for as long as the daemon runs
///
/// A send that fails after its route was saved leaves the route unknown, and
/// it owes its thread events until the executor answers. The first pass, at
/// startup, takes every such route, since no send of a prior process can still
/// be in flight. Later passes take routes older than [`UNKNOWN_RECHECK`], so a
/// lost reply resolves without a caller retry or a daemon restart, including a
/// submission cancelled on its executor before it arrived. Neither resends the
/// task: an executor without its identity abandons it
pub(super) async fn run(state: AppState) {
    let recheck = std::env::var(UNKNOWN_RECHECK_SECS_ENV)
        .ok()
        .and_then(|seconds| seconds.trim().parse().ok())
        .filter(|seconds| *seconds > 0)
        .map_or(UNKNOWN_RECHECK, Duration::from_secs);
    let mut reported: HashSet<TaskId> = HashSet::new();
    let mut min_age = chrono::Duration::zero();
    loop {
        recheck_unknown(&state, min_age, &mut reported).await;
        min_age = chrono::Duration::from_std(recheck).unwrap_or(chrono::Duration::MAX);
        tokio::time::sleep(recheck).await;
    }
}

/// Reconcile each unknown route older than `min_age` once
///
/// `reported` keeps an executor that stays offline for days from logging a
/// warning every pass
async fn recheck_unknown(
    state: &AppState,
    min_age: chrono::Duration,
    reported: &mut HashSet<TaskId>,
) {
    let routes = match call(&state.store, |reply| StoreMsg::UnknownOriginRoutes {
        reply,
    })
    .await
    {
        Ok(routes) => routes,
        Err(error) => {
            warn!("cannot scan unresolved origin submissions: {error}");
            return;
        }
    };
    let cutoff = chrono::Utc::now() - min_age;
    reported.retain(|task| routes.iter().any(|route| route.task == *task));
    for route in routes {
        if route.last_updated_at > cutoff {
            continue;
        }
        let task = route.task;
        match recheck_route(state, route).await {
            Err(error) if !is_definite_rejection(&error) => {
                if reported.insert(task) {
                    warn!(%task, "origin submission recovery: {error}");
                } else {
                    debug!(%task, "origin submission recovery: {error}");
                }
            }
            _ => {
                reported.remove(&task);
            }
        }
    }
}

/// Reconcile one route under its request lock, unless it resolved meanwhile
///
/// The lock waits out a submit or retry of the same request that is still
/// sending, which resolves the route itself
async fn recheck_route(state: &AppState, route: OriginRoute) -> Result<(), AppError> {
    let _request_guard = state.locks.origin_submissions.lock(route.request).await;
    let current = call(&state.store, |reply| StoreMsg::OriginRouteByRequest {
        request: route.request,
        reply,
    })
    .await?;
    let Some(route) = current else {
        return Ok(());
    };
    if !matches!(route.submission, SubmissionState::AcceptanceUnknown) {
        return Ok(());
    }
    reconcile(state, route).await.map(|_| ())
}

async fn resolve_identity(
    state: &AppState,
    route: OriginRoute,
    identity: Option<ExecutorIdentity>,
) -> Result<(TaskId, TaskStatus), AppError> {
    let (outcome, status) = match identity {
        Some(ExecutorIdentity::Accepted(record)) => {
            if record.task != route.task
                || record.origin_machine != route.origin_machine
                || record.execution_machine != route.execution_machine
                || record.spec != route.spec
            {
                return Err(conflict(&route, "executor accepted a different identity"));
            }
            (SubmissionState::Accepted, record.state)
        }
        Some(ExecutorIdentity::Rejected(record)) => {
            if record.task != route.task
                || record.origin_machine != route.origin_machine
                || record.execution_machine != route.execution_machine
            {
                return Err(conflict(&route, "executor rejected a different owner"));
            }
            (
                SubmissionState::Rejected {
                    reason: record.reason,
                },
                ProcessStatus::Queued,
            )
        }
        None => return Err(unknown(&route, "executor returned no definitive identity")),
    };
    let saved = call(&state.store, |reply| StoreMsg::ResolveOriginRoute {
        id: route.task,
        outcome,
        reply,
    })
    .await
    .map_err(|error| unknown(&route, format!("cannot save executor result: {error}")))?;
    match saved.submission {
        SubmissionState::Accepted => Ok((
            route.task,
            saved.last_execution_state.unwrap_or(status).into(),
        )),
        SubmissionState::Rejected { reason } => Err(rejected(&route, &reason)),
        SubmissionState::AcceptanceUnknown | SubmissionState::Held { .. } => {
            Err(unknown(&route, "origin route is unresolved"))
        }
    }
}

fn decode_response<T: DeserializeOwned>(
    route: &OriginRoute,
    response: ClusterResponse,
) -> Result<T, AppError> {
    if !response.status.is_success() {
        return Err(unknown(
            route,
            format!("executor returned HTTP {}", response.status),
        ));
    }
    let value: Value = serde_json::from_slice(&response.body)
        .map_err(|error| unknown(route, format!("invalid executor response: {error}")))?;
    if value.get("api_version").and_then(Value::as_u64) != Some(u64::from(API_VERSION)) {
        return Err(unknown(
            route,
            "executor returned an unsupported API version",
        ));
    }
    serde_json::from_value(value)
        .map_err(|error| unknown(route, format!("invalid executor response: {error}")))
}

fn decode_identity(
    route: &OriginRoute,
    response: ClusterResponse,
    protocol: ClusterProtocolVersion,
) -> Result<IdentityBody, AppError> {
    let body: IdentityBody = decode_response(route, response)?;
    if body.api_version != API_VERSION {
        return Err(unknown(
            route,
            "executor returned an unsupported API version",
        ));
    }
    if body.protocol_version != protocol.0 {
        return Err(unknown(route, "executor returned another protocol version"));
    }
    Ok(body)
}

fn unknown(route: &OriginRoute, message: impl Into<String>) -> AppError {
    AppError::SubmissionOutcomeUnknown {
        request: route.request,
        task: route.task,
        message: message.into(),
    }
}

pub(super) fn conflict(route: &OriginRoute, message: impl Into<String>) -> AppError {
    AppError::SubmissionConflict {
        request: route.request,
        task: route.task,
        message: message.into(),
    }
}

/// Ask the execution owner to validate and expand a remote invocation without identity storage
pub(super) async fn dry_run(
    state: &AppState,
    spec: NormalizedSpec,
    env: TaskEnv,
) -> Result<DryRunResponse, AppError> {
    let name = spec.machine.as_ref().ok_or_else(|| AppError::Internal {
        message: "remote dry-run has no machine".into(),
    })?;
    let Some(fleet) = state.fleet.handle() else {
        if name == &state.machine.name {
            return local_dry_run(state, spec, env);
        }
        return Err(AppError::MachineNotFound {
            machine: name.to_string(),
        });
    };
    let machine = match fleet.resolve_name(name).await? {
        NameTarget::Local => return local_dry_run(state, spec, env),
        NameTarget::Peer(machine) => machine,
    };
    let destination = fleet.connect(machine).await?;
    check_task_protocol(machine, destination.protocol, &spec)?;
    let body = PreviewExecution {
        api_version: API_VERSION,
        protocol_version: destination.protocol.0,
        destination_machine: machine,
        spec: serde_json::to_value(&spec)?,
    };
    let response = ClusterClient::default()
        .post_json(
            &destination.address,
            "/v1/cluster/executions/preview",
            &body,
        )
        .await
        .map_err(|error| AppError::MachineUnavailable {
            machine,
            message: error.to_string(),
        })?;
    if !response.status.is_success() {
        return Err(crate::client::map_error(response.status, &response.body));
    }
    let value: Value = serde_json::from_slice(&response.body).map_err(|error| {
        AppError::RemoteSubmissionUnavailable {
            message: format!("invalid executor preview response: {error}"),
        }
    })?;
    let preview = decode_preview(value, destination.protocol)?;
    Ok(DryRunResponse {
        api_version: API_VERSION,
        spec,
        argv: preview.argv,
        stdin: preview.stdin,
        execution_cwd: Some(preview.cwd),
        managed_environment: None,
        after: None,
    })
}

fn decode_preview(value: Value, protocol: ClusterProtocolVersion) -> Result<PreviewBody, AppError> {
    if value.get("api_version").and_then(Value::as_u64) != Some(u64::from(API_VERSION)) {
        return Err(AppError::RemoteSubmissionUnavailable {
            message: "executor preview returned an unsupported API version".into(),
        });
    }
    let preview: PreviewBody =
        serde_json::from_value(value).map_err(|error| AppError::RemoteSubmissionUnavailable {
            message: format!("invalid executor preview response: {error}"),
        })?;
    if preview.api_version != API_VERSION {
        return Err(AppError::RemoteSubmissionUnavailable {
            message: "executor preview returned an unsupported API version".into(),
        });
    }
    if preview.protocol_version != protocol.0 {
        return Err(AppError::RemoteSubmissionUnavailable {
            message: "executor preview returned another protocol version".into(),
        });
    }
    Ok(preview)
}

fn local_dry_run(
    state: &AppState,
    mut spec: NormalizedSpec,
    env: TaskEnv,
) -> Result<DryRunResponse, AppError> {
    spec.machine = None;
    super::api::local_dry_run(state, spec, env)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{decode_identity, decode_preview, readiness_answer};
    use crate::daemon::cluster::PreviewBody;
    use crate::domain::{API_VERSION, TaskEnv, TaskId};
    use crate::error::AppError;
    use crate::fleet::http::ClusterResponse;
    use crate::fleet::protocol::CLUSTER_PROTOCOL_VERSION;
    use crate::machine::MachineId;
    use crate::spec::NormalizedSpec;
    use crate::submission::{
        CallbackContext, CallbackExecutable, OriginRoute, RequestId, SubmissionState,
    };
    use axum::http::StatusCode;
    use bytes::Bytes;

    fn direct_route() -> OriginRoute {
        let spec: NormalizedSpec = serde_json::from_value(serde_json::json!({
            "api_version": 1,
            "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
            "name": "remote task",
            "cwd": "/tmp",
            "timeout": "4h",
            "workload": { "type": "task", "command": ["echo", "hello"] }
        }))
        .unwrap();
        OriginRoute {
            request: RequestId::new(),
            task: TaskId::new(),
            origin_machine: MachineId::new(),
            execution_machine: MachineId::new(),
            thread: spec.thread,
            callback: CallbackContext {
                env: TaskEnv {
                    path: "/bin".into(),
                    home: "/tmp".into(),
                },
                cwd: Path::new("/tmp").to_path_buf(),
                codex: CallbackExecutable::available(Path::new("/bin/echo").to_path_buf()),
            },
            spec,
            submission: SubmissionState::AcceptanceUnknown,
            last_execution_state: None,
            last_updated_at: chrono::Utc::now(),
            last_accepted_seq: 0,
            last_settled_seq: 0,
        }
    }

    #[tokio::test]
    async fn release_skips_a_route_resolved_while_waiting_for_its_request_lock() {
        use crate::machine_wait::MachineWait;
        use crate::store::Store;
        use crate::submission::{HeldPhase, ReleaseTerms};
        use futures_util::FutureExt;

        let _supervisor_guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempfile::tempdir().unwrap();
        let (state, _shutdown, supervisor) =
            crate::daemon::test_support::test_state(dir.path()).await;
        let mut store = Store::open(&state.home.db_path()).unwrap();
        let mut route = direct_route();
        route.submission = SubmissionState::Held {
            phase: HeldPhase::Waiting,
        };
        super::release(&state, route.clone(), true).await.unwrap();
        let terms = ReleaseTerms {
            machine_wait: Some(MachineWait { coalesce: None }),
            ..ReleaseTerms::default()
        };
        store.insert_origin_route_with(&route, &terms).unwrap();
        let task = route.task;
        let guard = state.locks.origin_submissions.lock(route.request).await;
        let mut release = std::pin::pin!(super::release(&state, route, true));
        assert!(release.as_mut().now_or_never().is_none());
        store.begin_held_launch(task).unwrap();
        store
            .resolve_origin_route(task, SubmissionState::Accepted)
            .unwrap();
        drop(guard);

        release.await.unwrap();
        assert_eq!(
            store
                .origin_route_by_task(task)
                .unwrap()
                .unwrap()
                .submission,
            SubmissionState::Accepted
        );
        assert!(store.inbound_events(task).unwrap().is_empty());
        state.supervisor.stop(None);
        supervisor.await.unwrap();
    }

    fn identity_response(protocol_version: u32) -> ClusterResponse {
        ClusterResponse {
            status: StatusCode::OK,
            body: Bytes::from(
                serde_json::to_vec(&serde_json::json!({
                    "api_version": API_VERSION,
                    "protocol_version": protocol_version,
                    "identity": null
                }))
                .unwrap(),
            ),
        }
    }

    #[test]
    fn remote_container_isolation_requires_protocol_thirteen() {
        use crate::fleet::protocol::{CONTAINER_ISOLATION_PROTOCOL, ClusterProtocolVersion};

        let route = direct_route();
        let machine = route.execution_machine;
        let old = ClusterProtocolVersion(12);
        let mut value = serde_json::to_value(&route.spec).unwrap();
        value["workload"] = serde_json::json!({
            "type": "container", "image": format!("sha256:{}", "a".repeat(64)),
            "memory": "1g", "read_only": false
        });
        let plain = serde_json::from_value(value.clone()).unwrap();
        super::check_task_protocol(machine, old, &plain).unwrap();
        value["workload"]["network"] = serde_json::json!("none");
        let isolated = serde_json::from_value(value).unwrap();
        assert!(matches!(
            super::check_task_protocol(machine, old, &isolated),
            Err(AppError::ClusterProtocolIncompatible { local, remote, .. })
                if local.min() == CONTAINER_ISOLATION_PROTOCOL && remote.max() == old
        ));
        super::check_task_protocol(machine, CONTAINER_ISOLATION_PROTOCOL, &isolated).unwrap();
    }

    #[test]
    fn identity_decoder_accepts_the_selected_protocol_version() {
        let route = direct_route();
        let selected = CLUSTER_PROTOCOL_VERSION;

        let identity = decode_identity(&route, identity_response(selected.0), selected).unwrap();

        assert_eq!(identity.protocol_version, selected.0);
        assert!(matches!(
            decode_identity(&route, identity_response(selected.0 - 1), selected),
            Err(AppError::SubmissionOutcomeUnknown { .. })
        ));
    }

    #[test]
    fn preview_decoder_accepts_the_selected_protocol_version() {
        let selected = CLUSTER_PROTOCOL_VERSION;
        let preview = PreviewBody {
            api_version: API_VERSION,
            protocol_version: selected.0,
            cwd: Path::new("/tmp").to_path_buf(),
            argv: vec!["echo".into(), "hello".into()],
            stdin: crate::invocation::StdinPolicy::Null,
        };
        let value = serde_json::to_value(preview).unwrap();

        assert_eq!(
            decode_preview(value, selected).unwrap().protocol_version,
            selected.0
        );
        let mismatched = serde_json::json!({
            "api_version": API_VERSION,
            "protocol_version": 1,
            "cwd": "/tmp",
            "argv": ["echo", "hello"],
            "stdin": "null"
        });
        assert!(matches!(
            decode_preview(mismatched, selected),
            Err(AppError::RemoteSubmissionUnavailable { .. })
        ));
    }

    fn response(status: StatusCode, body: serde_json::Value) -> ClusterResponse {
        ClusterResponse {
            status,
            body: Bytes::from(serde_json::to_vec(&body).unwrap()),
        }
    }

    #[test]
    fn a_waiting_task_is_sent_only_when_the_executor_takes_it() {
        let answer = |ready: bool, reason: Option<&str>| {
            response(
                StatusCode::OK,
                serde_json::json!({
                    "api_version": API_VERSION,
                    "protocol_version": CLUSTER_PROTOCOL_VERSION.0,
                    "ready": ready,
                    "reason": reason,
                }),
            )
        };
        assert_eq!(readiness_answer(&answer(true, None)), Ok(()));
        assert_eq!(
            readiness_answer(&answer(false, Some("no one is using it"))),
            Err("not ready: no one is using it".into())
        );

        // an executor from before readiness has no route for it and takes the task
        let missing_route = serde_json::json!({
            "api_version": API_VERSION,
            "error": { "code": "not_found", "message": "no such route", "retryable": false, "input": {} }
        });
        assert_eq!(
            readiness_answer(&response(StatusCode::NOT_FOUND, missing_route)),
            Ok(())
        );
        let other_failure = serde_json::json!({
            "api_version": API_VERSION,
            "error": { "code": "machine_identity_mismatch", "message": "wrong machine", "retryable": false, "input": {} }
        });
        assert!(readiness_answer(&response(StatusCode::CONFLICT, other_failure)).is_err());
    }

    #[test]
    fn remote_submission_requires_codex_only_for_standalone_codex_threads() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let userdata = home.join(".t3/userdata");
        std::fs::create_dir_all(&userdata).unwrap();
        let antigravity_thread = crate::domain::ThreadId(uuid::Uuid::now_v7());
        let cursor_thread = crate::domain::ThreadId(uuid::Uuid::now_v7());
        crate::t3::test_support::V2State::create(&userdata.join("statev2.sqlite"))
            .thread("t3-ag-remote", "Antigravity thread", false)
            .native(
                "antigravity",
                &antigravity_thread.to_string(),
                "t3-ag-remote",
            )
            .thread("t3-cursor-remote", "Cursor thread", false)
            .native(
                "cursor",
                &format!("agent-{cursor_thread}"),
                "t3-cursor-remote",
            );
        let env = TaskEnv {
            path: home.to_string_lossy().into_owned(),
            home: home.to_string_lossy().into_owned(),
        };

        // Antigravity and Cursor threads deliver through T3 and do not need a Codex binary
        for thread in [antigravity_thread, cursor_thread] {
            let context =
                super::callback_context(env.clone(), Some(home.to_path_buf()), thread).unwrap();
            assert_eq!(context.codex.path(), None);
            assert!(context.codex.unavailable_reason().is_some());
        }

        // standalone Codex threads still fail fast when Codex cannot be resolved
        let standalone_codex = crate::domain::ThreadId(uuid::Uuid::now_v7());
        assert!(super::callback_context(env, Some(home.to_path_buf()), standalone_codex).is_err());
    }
}
