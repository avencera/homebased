//! Version 1 queue routes, with Fleet forwarding and origin-owned job submissions
//!
//! Reads return `{api_version,machine,resources}` or `{api_version,machine,jobs}`
//! Job detail returns `{api_version,job,active_run,runs,last_stop_cause,events}`
//! Writes return the store's accepted job or retained operation result plus `api_version`

use std::path::PathBuf;

use axum::extract::{FromRequest, Path, Query, Request, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use super::AppState;
use super::actors::memory::MemoryMsg;
use super::actors::{StoreMsg, SupervisorMsg, call};
use super::api::views::DependencyView;
use super::web::{ClusterCaller, ControlCaller, PoolMemberCaller, SocketCaller};
use crate::dependency::Dependencies;
use crate::domain::{API_VERSION, TaskEnv};
use crate::error::AppError;
use crate::fleet::directory::NameTarget;
use crate::fleet::http::ClusterClient;
use crate::fleet::protocol::{
    ADMISSION_PROTOCOL, CLUSTER_PROTOCOL_VERSION, ClusterProtocolVersion, ProtocolRange,
    SUPPORTED_PROTOCOLS,
};
use crate::machine::MachineId;
use crate::queue::ci::MachineChoice;
use crate::queue::delivery::{HeldJobEnding, JobRefusal, JobRoute, JobSubmission, RoutedJobEvent};
use crate::queue::gpu_idle::GpuIdleControl;
use crate::queue::spec::{JobSpec, MachineSelector, schema_json};
use crate::queue::{
    AttentionId, JobId, OperationId, Placement, PreemptRefusal, QueueError, ResourceLabel,
    ResourceName, ResourceSelector,
};
use crate::store::queue::JobAccepted;
use crate::store::queue::interface::{QueueRequest, submit_protocol};
use crate::submission::CallbackContext;

/// Application JSON extractor: malformed or oversized bodies use the normal error envelope
pub(super) struct QueueJson<T>(pub(super) T);

impl<S, T> FromRequest<S> for QueueJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = AppError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let value = super::api::json_body(request, state).await?;
        serde_path_to_error::deserialize(&value)
            .map(Self)
            .map_err(|error| super::api::invalid_at(&value, "", &error))
    }
}

/// Resource and queue reads shared by socket and web
pub fn read_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/resources", get(resources))
        .route("/v1/resource/jobs", get(jobs))
        .route("/v1/resource/jobs/{job}", get(show))
        .route("/v1/resource/schema", get(schema))
}

/// Writes that create work or resources, served only on the Unix socket
///
/// A job runs arbitrary commands, so submitting one over the TCP listener
/// would let any host that reaches it execute code, as task submit would
pub fn submit_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/resources", post(register))
        .route("/v1/resource/jobs", post(submit))
}

/// Writes that only reorder, stop, or release accepted work, or relabel a
/// resource; the web router adds browser write protection
pub fn control_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/resource/jobs/{job}/move", post(move_job))
        .route("/v1/resource/jobs/{job}/cancel", post(cancel))
        .route("/v1/resource/jobs/{job}/preempt", post(preempt))
        .route("/v1/resource/jobs/{job}/gpu-idle", post(gpu_idle))
        .route("/v1/resource/release", post(release))
        .route("/v1/resource/label", post(label))
}

/// Identity-checked transport for queue commands and job events
pub fn cluster_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/cluster/queue", post(cluster_request))
        .route("/v1/cluster/job-events", post(cluster_event))
        .layer(axum::middleware::from_fn(super::web::cluster_write_guard))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct MachineQuery {
    machine: Option<MachineSelector>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterBody {
    name: ResourceName,
    device: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitBody {
    job_id: JobId,
    spec: JobSpec,
    env: TaskEnv,
    callback_cwd: PathBuf,
    /// Tasks on this origin that must succeed before the job is sent
    #[serde(default)]
    after: Option<Dependencies>,
    /// Slot the job takes when it enters its queue
    #[serde(default)]
    placement: Option<crate::queue::EntryPlacement>,
}

/// A job the origin holds for its `after` tasks, or ended before it queued
///
/// The authority has not seen it, so the origin answers for it
#[derive(Debug, Serialize)]
pub(super) struct HeldJobView {
    job_id: JobId,
    name: String,
    /// Machine whose queue it joins
    machine: MachineId,
    /// `held` until it is sent, then `cancelled` or `failed` if it ended first
    state: &'static str,
    after: Vec<DependencyView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ending: Option<HeldJobEnding>,
    /// The ending for people
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

/// The origin's view of a job that has not reached its queue, or `None`
/// once it was sent
pub(super) async fn held_view(
    state: &AppState,
    route: &JobRoute,
) -> Result<Option<HeldJobView>, AppError> {
    let (state_name, ending) = match &route.submission {
        JobSubmission::Held => ("held", None),
        JobSubmission::Ended { ending } => match ending {
            HeldJobEnding::Refused { .. } => ("failed", Some(ending.clone())),
            HeldJobEnding::Dependency { .. } | HeldJobEnding::Requested => {
                ("cancelled", Some(ending.clone()))
            }
        },
        _ => return Ok(None),
    };
    Ok(Some(HeldJobView {
        job_id: route.job,
        name: route.spec.name.to_string(),
        machine: route.authority,
        state: state_name,
        after: super::dependencies::views(state, route.after.as_ref()).await?,
        reason: ending.as_ref().map(HeldJobEnding::describe),
        ending,
    }))
}

fn held_response(view: HeldJobView) -> Value {
    json!({ "api_version": API_VERSION, "job_id": view.job_id, "held": view })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveBody {
    operation_id: OperationId,
    placement: Placement,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationBody {
    operation_id: OperationId,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GpuIdleBody {
    operation_id: OperationId,
    control: GpuIdleControl,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReleaseBody {
    operation_id: OperationId,
    attention: AttentionId,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LabelBody {
    resource: ResourceSelector,
    /// Null clears the label
    label: Option<ResourceLabel>,
}

/// Destination-bound request carried over the existing Fleet HTTP transport
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ClusterQueue {
    pub(super) api_version: u32,
    pub(super) protocol_version: u32,
    pub(super) destination_machine: MachineId,
    pub(super) request: QueueRequest,
}

/// Destination-bound job event; its owners are checked against the saved route
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ClusterJobEvent {
    pub(super) api_version: u32,
    pub(super) protocol_version: u32,
    pub(super) destination_machine: MachineId,
    pub(super) event: RoutedJobEvent,
}

async fn schema() -> Result<Json<Value>, AppError> {
    let mut schema = schema_json()?;
    schema["api_version"] = json!(API_VERSION);
    Ok(Json(schema))
}

async fn resources(
    State(state): State<AppState>,
    Query(query): Query<MachineQuery>,
) -> Result<Json<Value>, AppError> {
    let machine = resolve_machine(&state, query.machine.as_ref()).await?;
    forward(&state, machine, QueueRequest::Resources)
        .await
        .map(Json)
}

async fn jobs(
    State(state): State<AppState>,
    Query(query): Query<MachineQuery>,
) -> Result<Json<Value>, AppError> {
    let machine = resolve_machine(&state, query.machine.as_ref()).await?;
    forward(&state, machine, QueueRequest::Jobs).await.map(Json)
}

async fn show(
    State(state): State<AppState>,
    Path(job): Path<JobId>,
    Query(query): Query<MachineQuery>,
) -> Result<Json<Value>, AppError> {
    if let Some(view) = local_held_view(&state, job, query.machine.as_ref()).await? {
        return Ok(Json(held_response(view)));
    }
    let machine = job_authority(&state, job, query.machine.as_ref()).await?;
    let error = match forward(&state, machine, QueueRequest::Show { job }).await {
        Ok(value) => return Ok(Json(value)),
        Err(error) => error,
    };
    // a temporary machine is deleted soon after its jobs end, and a Fleet
    // machine may be offline, so the origin answers from the final event it
    // saved once the queue cannot
    if !matches!(
        error,
        AppError::MachineNotFound { .. } | AppError::MachineUnavailable { .. }
    ) {
        return Err(error);
    }
    match ended_view(&state, job, machine).await? {
        Some(view) => Ok(Json(
            json!({ "api_version": API_VERSION, "job_id": job, "ended": view }),
        )),
        None => Err(error),
    }
}

/// The origin's record of a job it sent to `machine`, once the job's final
/// event is in its inbox
#[derive(Debug, Serialize)]
struct EndedJobView {
    job_id: JobId,
    name: String,
    /// Machine whose queue ran it
    machine: MachineId,
    /// `succeeded`, `failed`, or `cancelled`
    state: &'static str,
    /// The final event, as the origin stored it
    event: crate::queue::JobEvent,
}

async fn ended_view(
    state: &AppState,
    job: JobId,
    machine: MachineId,
) -> Result<Option<EndedJobView>, AppError> {
    let Some(route) = call(&state.store, |reply| StoreMsg::JobRoute { job, reply }).await? else {
        return Ok(None);
    };
    if route.authority != machine {
        return Ok(None);
    }
    let Some(event) = call(&state.store, |reply| StoreMsg::JobFinalEvent { job, reply }).await?
    else {
        return Ok(None);
    };
    let Some(final_state) = event.event.final_state() else {
        return Ok(None);
    };
    Ok(Some(EndedJobView {
        job_id: job,
        name: route.spec.name.to_string(),
        machine,
        state: final_state,
        event,
    }))
}

/// This origin's view of `job` while it holds it, or `None` when it holds
/// no such job or `selector` names a machine that is neither this one nor
/// the job's queue
///
/// The queue has never seen a held job, so naming this machine or that queue
/// still means the job held here
async fn local_held_view(
    state: &AppState,
    job: JobId,
    selector: Option<&MachineSelector>,
) -> Result<Option<HeldJobView>, AppError> {
    let Some(route) = call(&state.store, |reply| StoreMsg::JobRoute { job, reply }).await? else {
        return Ok(None);
    };
    if let Some(selector) = selector {
        let named = resolve_machine(state, Some(selector)).await?;
        if named != state.machine.identity.machine && named != route.authority {
            return Ok(None);
        }
    }
    held_view(state, &route).await
}

async fn register(
    _caller: SocketCaller,
    State(state): State<AppState>,
    QueueJson(body): QueueJson<RegisterBody>,
) -> Result<Json<Value>, AppError> {
    execute(
        &state,
        QueueRequest::Register {
            name: body.name,
            device: body.device,
        },
        TaskEnv::capture(),
    )
    .await
    .map(Json)
}

async fn submit(
    _caller: SocketCaller,
    State(state): State<AppState>,
    QueueJson(body): QueueJson<SubmitBody>,
) -> Result<Json<Value>, AppError> {
    let _guard = state.locks.job_submissions.lock(body.job_id).await;
    let saved = call(&state.store, |reply| StoreMsg::JobRoute {
        job: body.job_id,
        reply,
    })
    .await?;
    let route = match saved {
        Some(route) => {
            if route.origin != state.machine.identity.machine
                || route.digest != body.spec.digest()?
                || route.after != body.after
                || route.placement != body.placement
            {
                return Err(QueueError::JobConflict { job: body.job_id }.into());
            }
            route
        }
        None => {
            let authority = resolve_machine(&state, body.spec.machine.as_ref()).await?;
            crate::spec::check_cwd(&body.callback_cwd)?;
            let codex = call(&state.supervisor, |reply| SupervisorMsg::CallbackCodex {
                path: body.env.path.clone(),
                cwd: body.callback_cwd.clone(),
                reply,
            })
            .await?;
            // unknown, failed, and run tasks are refused before anything is saved
            let waits = match &body.after {
                Some(after) => super::dependencies::must_wait(&state, after).await?,
                None => false,
            };
            // a CI job waits on its origin until placement picks a machine,
            // and is refused now when no machine it may use offers its class
            let ci = body.spec.ci.is_some();
            if ci && body.placement.is_some() {
                return Err(AppError::Usage {
                    message: "a CI job runs on CI slots, which have no queue order to place it in"
                        .into(),
                });
            }
            let held = waits || ci;
            let mut pooled = false;
            if ci {
                let choice = match body.spec.machine {
                    Some(_) => MachineChoice::Pinned(authority),
                    None => MachineChoice::Any,
                };
                pooled = super::ci_api::check_offered(&state, &body.spec, choice).await?;
            } else if held {
                check_held_authority(&state, authority, &body.spec, body.placement).await?;
            }
            let route = JobRoute {
                job: body.job_id,
                origin: state.machine.identity.machine,
                authority,
                thread: body.spec.thread,
                digest: body.spec.digest()?,
                spec: body.spec,
                callback: CallbackContext {
                    env: body.env,
                    cwd: body.callback_cwd,
                    codex,
                },
                target: None,
                submission: if held {
                    JobSubmission::Held
                } else {
                    JobSubmission::Unknown
                },
                after: body.after,
                owes_final_event: held,
                submitted_at: ci.then(chrono::Utc::now),
                placement: body.placement,
                rerun: None,
                cancel_requested: false,
            };
            let route = call(&state.store, |reply| StoreMsg::InsertJobRoute {
                route: Box::new(route),
                reply,
            })
            .await?;
            if pooled {
                super::pools::end_if_closed(&state, route).await?
            } else {
                route
            }
        }
    };
    if let Some(view) = held_view(&state, &route).await? {
        return Ok(Json(held_response(view)));
    }
    send_job(&state, route).await.map(Json)
}

/// Send a saved route to its authority and record the answer
///
/// The caller holds the job's submission lock. Resending is safe: the
/// authority answers a job id it already stored with that job
pub(super) async fn send_job(state: &AppState, route: JobRoute) -> Result<Value, AppError> {
    if let JobSubmission::Rejected { error, status } = &route.submission {
        return Err(crate::client::map_error(
            axum::http::StatusCode::from_u16(*status).map_err(|error| AppError::Internal {
                message: format!("invalid saved refusal status: {error}"),
            })?,
            &serde_json::to_vec(error)?,
        ));
    }
    let request = QueueRequest::Submit {
        job: route.job,
        origin: route.origin,
        spec: Box::new(route.spec.clone()),
        submitted_at: route.submitted_at,
        placement: route.placement,
    };
    let result = if route.authority == state.machine.identity.machine {
        execute(state, request, route.callback.env.clone()).await
    } else {
        forward(state, route.authority, request).await
    };
    match result {
        Ok(value) => {
            let accepted: JobAccepted = serde_json::from_value(value.clone())?;
            if accepted.machine != route.authority || accepted.job_id != route.job {
                return Err(QueueError::JobConflict { job: route.job }.into());
            }
            if let Some(entered) = accepted.entered {
                tracing::info!(job = %route.job, "job {entered}");
            }
            call(&state.store, |reply| StoreMsg::ResolveJobRoute {
                job: route.job,
                submission: JobSubmission::Accepted,
                target: Some(accepted.target),
                reply,
            })
            .await?;
            Ok(value)
        }
        Err(error) => {
            // a machine that closed the class after placement read its offer,
            // as an idle temporary machine does before it releases itself,
            // leaves the job to another machine
            if error.code() == "class_not_offered" {
                let job = route.job;
                let held =
                    call(&state.store, |reply| StoreMsg::UnplaceCiJob { job, reply }).await?;
                if held {
                    tracing::info!(%job, machine = %route.authority, "CI job held again: its machine closed the class");
                    return Err(error);
                }
            }
            if matches!(route.submission, JobSubmission::Unknown) && definite_refusal(&error) {
                let refusal = JobRefusal {
                    code: error.code().to_owned(),
                    message: error.to_string(),
                    error: error.to_json(),
                    status: error.http_status().as_u16(),
                };
                call(&state.store, |reply| StoreMsg::RefuseJob {
                    job: route.job,
                    refusal,
                    reply,
                })
                .await?;
            }
            Err(error)
        }
    }
}

/// Whether an authority's answer settles a job it may never have taken
///
/// A queue machine too old for the spec or placement is one: the hold-time
/// check refuses it when the machine is reachable, and a send after an
/// unreachable hold must too, or the route stays unknown and retries forever
fn definite_refusal(error: &AppError) -> bool {
    matches!(
        error.code(),
        "invalid_spec"
            | "invalid_cwd"
            | "executable_missing"
            | "resource_not_found"
            | "job_conflict"
            | "class_not_offered"
            | "cluster_protocol_incompatible"
    )
}

async fn move_job(
    _caller: ControlCaller,
    State(state): State<AppState>,
    Path(job): Path<JobId>,
    Query(query): Query<MachineQuery>,
    QueueJson(body): QueueJson<MoveBody>,
) -> Result<Json<Value>, AppError> {
    let machine = job_authority(&state, job, query.machine.as_ref()).await?;
    forward(
        &state,
        machine,
        QueueRequest::Move {
            operation: body.operation_id,
            job,
            placement: body.placement,
        },
    )
    .await
    .map(Json)
}

async fn cancel(
    _caller: ControlCaller,
    State(state): State<AppState>,
    Path(job): Path<JobId>,
    Query(query): Query<MachineQuery>,
    QueueJson(body): QueueJson<OperationBody>,
) -> Result<Json<Value>, AppError> {
    let authority;
    {
        // a held job never reached its queue, so the origin ends it
        let _guard = state.locks.job_submissions.lock(job).await;
        let selector = query.machine.as_ref();
        if let Some(view) = local_held_view(&state, job, selector).await? {
            if view.state == "held" {
                call(&state.store, |reply| StoreMsg::EndHeldJob {
                    job,
                    ending: HeldJobEnding::Requested,
                    reply,
                })
                .await?;
            }
            let view = local_held_view(&state, job, selector)
                .await?
                .ok_or(QueueError::JobNotFound { job })?;
            return Ok(Json(held_response(view)));
        }
        authority = job_authority(&state, job, selector).await?;
        // under the job's lock, so a lost machine's rerun sees the request
        call(&state.store, |reply| StoreMsg::RequestJobCancel {
            job,
            authority,
            reply,
        })
        .await?;
    }
    forward(
        &state,
        authority,
        QueueRequest::Cancel {
            operation: body.operation_id,
            job,
        },
    )
    .await
    .map(Json)
}

async fn preempt(
    _caller: ControlCaller,
    State(state): State<AppState>,
    Path(job): Path<JobId>,
    Query(query): Query<MachineQuery>,
    QueueJson(body): QueueJson<OperationBody>,
) -> Result<Json<Value>, AppError> {
    {
        // a held job never reached its queue, so it has no run to stop
        let _guard = state.locks.job_submissions.lock(job).await;
        if local_held_view(&state, job, query.machine.as_ref())
            .await?
            .is_some()
        {
            return Err(QueueError::PreemptRefused {
                job,
                reason: PreemptRefusal::NotRunning,
            }
            .into());
        }
    }
    let machine = job_authority(&state, job, query.machine.as_ref()).await?;
    forward(
        &state,
        machine,
        QueueRequest::Preempt {
            operation: body.operation_id,
            job,
        },
    )
    .await
    .map(Json)
}

async fn gpu_idle(
    _caller: ControlCaller,
    State(state): State<AppState>,
    Path(job): Path<JobId>,
    Query(query): Query<MachineQuery>,
    QueueJson(body): QueueJson<GpuIdleBody>,
) -> Result<Json<Value>, AppError> {
    body.control
        .validate()
        .map_err(|message| AppError::Usage { message })?;
    {
        // a held job has no run yet and its authority has no record to silence
        let _guard = state.locks.job_submissions.lock(job).await;
        if let Some(view) = local_held_view(&state, job, query.machine.as_ref()).await? {
            return Err(AppError::Usage {
                message: format!(
                    "job {job} is {} on its origin and has not reached its queue; GPU idle alerts start once it runs",
                    view.state
                ),
            });
        }
    }
    let machine = job_authority(&state, job, query.machine.as_ref()).await?;
    forward(
        &state,
        machine,
        QueueRequest::GpuIdle {
            operation: body.operation_id,
            job,
            control: body.control,
        },
    )
    .await
    .map(Json)
}

async fn release(
    _caller: ControlCaller,
    State(state): State<AppState>,
    Query(query): Query<MachineQuery>,
    QueueJson(body): QueueJson<ReleaseBody>,
) -> Result<Json<Value>, AppError> {
    let machine = resolve_machine(&state, query.machine.as_ref()).await?;
    forward(
        &state,
        machine,
        QueueRequest::Release {
            operation: body.operation_id,
            attention: body.attention,
        },
    )
    .await
    .map(Json)
}

async fn label(
    _caller: ControlCaller,
    State(state): State<AppState>,
    Query(query): Query<MachineQuery>,
    QueueJson(body): QueueJson<LabelBody>,
) -> Result<Json<Value>, AppError> {
    let machine = resolve_machine(&state, query.machine.as_ref()).await?;
    forward(
        &state,
        machine,
        QueueRequest::Label {
            resource: body.resource,
            label: body.label,
        },
    )
    .await
    .map(Json)
}

async fn job_authority(
    state: &AppState,
    job: JobId,
    selector: Option<&MachineSelector>,
) -> Result<MachineId, AppError> {
    if selector.is_some() {
        return resolve_machine(state, selector).await;
    }
    if let Some(route) = call(&state.store, |reply| StoreMsg::JobRoute { job, reply }).await? {
        return Ok(route.authority);
    }
    Ok(state.machine.identity.machine)
}

pub(super) async fn resolve_machine(
    state: &AppState,
    selector: Option<&MachineSelector>,
) -> Result<MachineId, AppError> {
    let local = state.machine.identity.machine;
    match selector {
        None => Ok(local),
        Some(MachineSelector::Id(machine)) => Ok(*machine),
        Some(MachineSelector::Name(name)) if name == &state.machine.name => Ok(local),
        Some(MachineSelector::Name(name)) => {
            let fleet = state
                .fleet
                .handle()
                .ok_or_else(|| AppError::MachineNotFound {
                    machine: name.to_string(),
                })?;
            match fleet.resolve_name(name).await? {
                NameTarget::Local => Ok(local),
                NameTarget::Peer(machine) => Ok(machine),
            }
        }
    }
}

pub(super) async fn forward(
    state: &AppState,
    machine: MachineId,
    request: QueueRequest,
) -> Result<Value, AppError> {
    if machine == state.machine.identity.machine {
        return execute(state, request, TaskEnv::capture()).await;
    }
    let fleet = state
        .fleet
        .handle()
        .ok_or_else(|| AppError::MachineNotFound {
            machine: machine.to_string(),
        })?;
    let destination = fleet.connect(machine).await?;
    require_protocol(machine, destination.protocol, request.min_protocol())?;
    let body = ClusterQueue {
        api_version: API_VERSION,
        protocol_version: destination.protocol.0,
        destination_machine: machine,
        request,
    };
    let response = ClusterClient::default()
        .post_json(&destination.address, "/v1/cluster/queue", &body)
        .await
        .map_err(|error| AppError::MachineUnavailable {
            machine,
            message: error.to_string(),
        })?;
    if !response.status.is_success() {
        return Err(crate::client::map_error(response.status, &response.body));
    }
    let mut value: Value = serde_json::from_slice(&response.body)?;
    super::cluster::check_api_version(
        value
            .get("api_version")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0),
    )?;
    if value.get("protocol_version").and_then(Value::as_u64)
        != Some(u64::from(destination.protocol.0))
    {
        return Err(AppError::MachineUnavailable {
            machine,
            message: "queue response protocol differs".into(),
        });
    }
    if let Some(object) = value.as_object_mut() {
        object.remove("protocol_version");
    }
    Ok(value)
}

/// Refuse a request that `machine`'s negotiated protocol is too old for
///
/// An older authority would refuse it as unknown, so this names the cause
fn require_protocol(
    machine: MachineId,
    negotiated: ClusterProtocolVersion,
    needed: ClusterProtocolVersion,
) -> Result<(), AppError> {
    if negotiated >= needed {
        return Ok(());
    }
    let local = ProtocolRange::new(needed, SUPPORTED_PROTOCOLS.max()).ok_or_else(|| {
        AppError::Internal {
            message: "request needs a newer protocol than this daemon".into(),
        }
    })?;
    let remote = ProtocolRange::new(negotiated, negotiated).ok_or_else(|| AppError::Internal {
        message: "negotiated protocol is not a range".into(),
    })?;
    Err(AppError::ClusterProtocolIncompatible {
        machine,
        local,
        remote,
    })
}

/// Refuse a job held for its `after` entries now, rather than once they
/// succeeded, when this machine is its queue and cannot admit its peak, or its
/// queue machine is reachable and too old for its spec or placement
///
/// An unreachable queue machine is checked again when the job is sent, and a
/// remote queue's memory bar only then
async fn check_held_authority(
    state: &AppState,
    authority: MachineId,
    spec: &JobSpec,
    placement: Option<crate::queue::EntryPlacement>,
) -> Result<(), AppError> {
    if authority == state.machine.identity.machine {
        return spec
            .mem_peak
            .map_or(Ok(()), |peak| state.memory_limits.check_peak(peak));
    }
    let needed = if placement.is_some() {
        submit_protocol(spec).max(ADMISSION_PROTOCOL)
    } else {
        submit_protocol(spec)
    };
    if needed <= SUPPORTED_PROTOCOLS.min() {
        return Ok(());
    }
    let Some(fleet) = state.fleet.handle() else {
        return Ok(());
    };
    match fleet.connect(authority).await {
        Ok(destination) => require_protocol(authority, destination.protocol, needed),
        Err(_) => Ok(()),
    }
}

async fn execute(state: &AppState, request: QueueRequest, env: TaskEnv) -> Result<Value, AppError> {
    execute_at(state, request, env, CLUSTER_PROTOCOL_VERSION).await
}

/// Apply a request that arrived over cluster protocol `protocol`
async fn execute_at(
    state: &AppState,
    request: QueueRequest,
    env: TaskEnv,
    protocol: ClusterProtocolVersion,
) -> Result<Value, AppError> {
    if matches!(request, QueueRequest::CiStatus) {
        return super::ci_api::status(state).await;
    }
    if let QueueRequest::Submit {
        job, origin, spec, ..
    } = &request
    {
        let stored = call(&state.store, |reply| StoreMsg::QueueJob { id: *job, reply }).await?;
        match stored {
            Some(record)
                if record.digest != spec.digest()?
                    || record.origin != *origin
                    || record.machine != state.machine.identity.machine =>
            {
                return Err(QueueError::JobConflict { job: *job }.into());
            }
            Some(_) => {}
            None => {
                spec.check_on_authority(&env.path)?;
                if let Some(peak) = spec.mem_peak {
                    state.memory_limits.check_peak(peak)?;
                }
            }
        }
    }
    let listing = matches!(request, QueueRequest::Jobs | QueueRequest::Overview);
    // a preempt checks that the waiting job's memory peak fits once the run
    // stops, and the store cannot read memory
    let memory = match request {
        QueueRequest::Preempt { .. } => {
            Some(call(&state.memory, |reply| MemoryMsg::JobRoom { reply }).await?)
        }
        _ => None,
    };
    let mut value = call(&state.store, |reply| StoreMsg::QueueInterface {
        machine: state.machine.identity.machine,
        request: Box::new(request),
        env,
        protocol,
        memory,
        reply,
    })
    .await?;
    // the memory actor keeps why jobs wait for memory, so the store cannot list it
    if listing {
        let jobs = call(&state.memory, |reply| MemoryMsg::JobWaits { reply }).await?;
        if !jobs.waits.is_empty() {
            value["memory_waits"] = json!(jobs.plain_waits());
        }
        if !jobs.holds.is_empty() {
            value["memory_holds"] = json!(jobs.plain_holds());
        }
    }
    Ok(value)
}

async fn cluster_request(
    _caller: ClusterCaller,
    State(state): State<AppState>,
    QueueJson(body): QueueJson<ClusterQueue>,
) -> Result<Json<Value>, AppError> {
    state
        .machine
        .identity
        .check_destination(body.destination_machine)?;
    super::cluster::check_api_version(body.api_version)?;
    super::cluster::check_protocol(body.protocol_version, body.destination_machine)?;
    let protocol = ClusterProtocolVersion(body.protocol_version);
    let mut value = execute_at(&state, body.request, TaskEnv::capture(), protocol).await?;
    value["protocol_version"] = json!(body.protocol_version);
    Ok(Json(value))
}

async fn cluster_event(
    _caller: ClusterCaller,
    State(state): State<AppState>,
    QueueJson(body): QueueJson<ClusterJobEvent>,
) -> Result<Json<Value>, AppError> {
    accept_job_event(&state, body).await
}

/// `POST /v1/cluster/job-events` over the Fleet link: only for jobs the
/// temporary machine on the other end stores
pub(super) async fn member_job_event(
    member: PoolMemberCaller,
    State(state): State<AppState>,
    QueueJson(body): QueueJson<ClusterJobEvent>,
) -> Result<Json<Value>, AppError> {
    member.require_machine(body.event.authority)?;
    accept_job_event(&state, body).await
}

async fn accept_job_event(
    state: &AppState,
    body: ClusterJobEvent,
) -> Result<Json<Value>, AppError> {
    state
        .machine
        .identity
        .check_destination(body.destination_machine)?;
    super::cluster::check_api_version(body.api_version)?;
    super::cluster::check_protocol(body.protocol_version, body.destination_machine)?;
    if body.event.origin != body.destination_machine {
        return Err(QueueError::JobConflict {
            job: body.event.event.job,
        }
        .into());
    }
    let result = call(&state.store, |reply| StoreMsg::AcceptJobEvent {
        event: Box::new(body.event),
        reply,
    })
    .await?;
    Ok(Json(json!({
        "api_version": API_VERSION,
        "protocol_version": body.protocol_version,
        "result": result,
    })))
}
