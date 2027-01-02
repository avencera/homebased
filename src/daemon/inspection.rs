//! Fleet task inspection through the caller's local daemon

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use crate::cancellation::{CancellationOwner, CancellationRoute};
use crate::daemon::AppState;
use crate::daemon::actors::{StoreMsg, call};
use crate::daemon::api::views::TaskSummary;
use crate::daemon::api::{LogPage, LogReadMode};
use crate::daemon::cluster::{
    CallbackFailureSummary, ExecutionBody, ExecutionView, IdentitySummary, IdentitySummaryBody,
    OriginBody, OriginSummary,
};
use crate::domain::{API_VERSION, ProcessStatus, TaskId, TaskStatus, ThreadId};
use crate::error::{AppError, WorkerMessageBlocker};
use crate::events::EventPayload;
use crate::events::WaitingInboxEvent;
use crate::fleet::address::MachineAddress;
use crate::fleet::http::{ClusterClient, DEFAULT_MAX_BODY, LOG_MAX_BODY, TransportError};
use crate::fleet::probe::{VerifiedDestination, check_probed, probe};
use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
use crate::fleet::runtime::FleetHandle;
use crate::machine::MachineId;
use crate::submission::{ExecutorIdentity, HeldPhase, SubmissionState};

/// Strict read query for a peer log, with an optional line limit or byte cursor
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ClusterLogQuery {
    /// Public API version
    pub api_version: u32,
    /// Intended receiver
    pub destination_machine: MachineId,
    /// Last number of lines
    #[serde(default)]
    pub tail: Option<usize>,
    /// Starting byte offset for paged log reads
    #[serde(default)]
    pub offset: Option<u64>,
    /// Maximum byte count for a single paged log read
    #[serde(default)]
    pub limit: Option<usize>,
    /// Explicit marker for bounded-prefix reads so older peers reject before loading full logs
    #[serde(default)]
    pub bounded: bool,
}

#[derive(Default)]
struct Records {
    executions: BTreeMap<MachineId, ExecutionView>,
    routes: BTreeMap<MachineId, OriginSummary>,
    identities: BTreeMap<MachineId, IdentitySummary>,
    unchecked: BTreeSet<MachineId>,
    addresses: BTreeMap<MachineId, MachineAddress>,
}

struct PeerRecords {
    machine: MachineId,
    execution: Option<ExecutionView>,
    route: Option<OriginSummary>,
    identity: Option<IdentitySummary>,
    incomplete: bool,
    address: Option<MachineAddress>,
}

impl Records {
    fn add(&mut self, peer: PeerRecords) {
        if let Some(execution) = peer.execution {
            self.executions.insert(peer.machine, execution);
        }
        if let Some(route) = peer.route {
            self.routes.insert(peer.machine, route);
        }
        if let Some(identity) = peer.identity {
            self.identities.insert(peer.machine, identity);
        }
        if peer.incomplete {
            self.unchecked.insert(peer.machine);
        }
        if let Some(address) = peer.address {
            self.addresses.insert(peer.machine, address);
        }
    }

    fn route(&self, task: TaskId) -> Result<Option<(&MachineId, &OriginSummary)>, AppError> {
        let mut routes = self.routes.iter();
        let first = routes.next();
        if let Some((_, route)) = first
            && routes.any(|(_, other)| {
                other.task != route.task
                    || other.request_id != route.request_id
                    || other.submission != route.submission
                    || other.execution_machine != route.execution_machine
                    || other.origin_machine != route.origin_machine
            })
        {
            return Err(AppError::ClusterTaskConflict { task });
        }
        Ok(first)
    }

    fn check_conflicts(&self, task: TaskId) -> Result<(), AppError> {
        let route = self.route(task)?.map(|(_, route)| route);
        if self.executions.len() > 1 {
            return Err(AppError::ClusterTaskConflict { task });
        }
        if let Some((machine, _)) = self.executions.first_key_value()
            && route.is_some_and(|route| {
                route.execution_machine != *machine
                    || matches!(route.submission, SubmissionState::Rejected { .. })
            })
        {
            return Err(AppError::ClusterTaskConflict { task });
        }
        for (machine, identity) in &self.identities {
            let (origin, execution) = identity.owners();
            if execution != *machine
                || route.is_some_and(|route| {
                    route.origin_machine != origin
                        || route.execution_machine != execution
                        || (matches!(route.submission, SubmissionState::Rejected { .. })
                            && matches!(identity, IdentitySummary::Accepted { .. }))
                        || (matches!(route.submission, SubmissionState::Accepted)
                            && matches!(identity, IdentitySummary::Rejected { .. }))
                        || matches!(
                            (&route.submission, identity),
                            (SubmissionState::Rejected { reason: route_reason }, IdentitySummary::Rejected { reason, .. })
                                if route_reason != reason
                        )
                })
                || self
                    .executions
                    .first_key_value()
                    .is_some_and(|(owner, _)| *owner != execution)
                || (matches!(identity, IdentitySummary::Rejected { .. })
                    && self.executions.contains_key(machine))
            {
                return Err(AppError::ClusterTaskConflict { task });
            }
        }
        if self.identities.len() > 1 {
            return Err(AppError::ClusterTaskConflict { task });
        }
        Ok(())
    }
}

impl IdentitySummary {
    fn task(&self) -> TaskId {
        match self {
            Self::Accepted { task, .. } | Self::Rejected { task, .. } => *task,
        }
    }

    fn owners(&self) -> (MachineId, MachineId) {
        match self {
            Self::Accepted {
                origin_machine,
                execution_machine,
                ..
            }
            | Self::Rejected {
                origin_machine,
                execution_machine,
                ..
            } => (*origin_machine, *execution_machine),
        }
    }
}

/// Inspect a task from the local socket, regardless of execution machine
///
/// A task submitted here with `after` also shows its dependencies and their
/// state, and one submitted with `wait_for_machine` shows that and its `coalesce` key
pub(super) async fn show(state: &AppState, id: TaskId) -> Result<Value, AppError> {
    let mut value = show_task(state, id).await?;
    let terms = call(&state.store, |reply| StoreMsg::RouteTerms { id, reply }).await?;
    let Some(terms) = terms else {
        return Ok(value);
    };
    let Some(object) = value.as_object_mut() else {
        return Ok(value);
    };
    if let Some(after) = &terms.after {
        let views = crate::daemon::dependencies::views(state, Some(after)).await?;
        object.insert("after".into(), json!(views));
    }
    if let Some(wait) = &terms.machine_wait {
        object.insert("wait_for_machine".into(), json!(true));
        if let Some(key) = &wait.coalesce {
            object.insert("coalesce".into(), json!(key));
        }
    }
    Ok(value)
}

async fn show_task(state: &AppState, id: TaskId) -> Result<Value, AppError> {
    if let Some(value) = unlaunched_detail(state, id).await? {
        return Ok(value);
    }
    if call(&state.store, |reply| StoreMsg::GetTask { id, reply })
        .await?
        .is_some()
    {
        let mut value = serde_json::to_value(crate::daemon::api::local_detail(state, id).await?)?;
        let machine = state.machine.identity.machine;
        let origin = local_identity_origin(state, id).await?.unwrap_or(machine);
        annotate(&mut value, origin, machine, machine, "available");
        if let Some(failed_events) = local_failures(state, id).await? {
            value["failed_events"] = json!(failed_events);
            value["waiting_events"] = json!(local_waiting(state, id).await?);
        }
        return Ok(value);
    }
    let records = lookup(state, id).await?;
    if let Some((machine, _)) = records.executions.first_key_value() {
        let origin = origin_for(&records, *machine);
        match remote_read(
            state,
            &records,
            *machine,
            &format!("/v1/cluster/tasks/{id}/detail"),
            id,
        )
        .await
        {
            Ok(mut value) => {
                annotate(&mut value, origin, *machine, *machine, "available");
                if let Some(route) = records.routes.values().next() {
                    value["failed_events"] = json!(route.failed_events);
                    // a peer's route does not tell us which callbacks are waiting
                    if route.origin_machine == state.machine.identity.machine {
                        value["waiting_events"] = json!(local_waiting(state, id).await?);
                    }
                }
                return Ok(value);
            }
            Err(_) if records.route(id)?.is_some() => return cached_route(&records, id),
            Err(_) => {
                return Err(AppError::TaskUnavailable {
                    task: id,
                    machine: *machine,
                });
            }
        }
    }
    if let Some((machine, identity)) = records.identities.first_key_value() {
        return Ok(compact_identity(id, *machine, identity));
    }
    if records.route(id)?.is_some() {
        return cached_route(&records, id);
    }
    absent(id, &records)
}

/// Detail of a task this origin holds, or ended before it launched
///
/// No machine has a task row for it, so the origin route is the whole record:
/// the summary, the submission phase, and the origin's own terminal event
async fn unlaunched_detail(state: &AppState, id: TaskId) -> Result<Option<Value>, AppError> {
    let Some(task) = call(&state.store, |reply| StoreMsg::UnlaunchedTask { id, reply }).await?
    else {
        return Ok(None);
    };
    let after = crate::daemon::dependencies::views(state, task.held.after.as_ref()).await?;
    let Some(mut summary) = TaskSummary::from_unlaunched(&task, after) else {
        return Ok(None);
    };
    summary.memory_wait = crate::daemon::api::memory_wait(state, &summary).await?;
    let route = &task.held.route;
    let last_event = call(&state.store, |reply| StoreMsg::InboundEvents { id, reply })
        .await?
        .into_iter()
        .rev()
        .find_map(|entry| match entry.event.payload {
            EventPayload::Callback { event, .. } => Some(event),
            EventPayload::State { .. } | EventPayload::Report { .. } => None,
        });
    let mut value = serde_json::to_value(summary)?;
    if let Some(object) = value.as_object_mut() {
        object.insert("api_version".into(), json!(API_VERSION));
        object.insert("submission".into(), json!(route.submission));
        object.insert("reports".into(), json!([]));
        object.insert("last_event".into(), json!(last_event));
        object.insert("last_accepted_seq".into(), json!(route.last_accepted_seq));
        object.insert("last_settled_seq".into(), json!(route.last_settled_seq));
    }
    let availability = match &route.submission {
        SubmissionState::Held { phase } if phase.status() == TaskStatus::Held => "held",
        _ => "not_started",
    };
    let local = state.machine.identity.machine;
    annotate(
        &mut value,
        route.origin_machine,
        route.execution_machine,
        local,
        availability,
    );
    if let Some(failed_events) = local_failures(state, id).await? {
        value["failed_events"] = json!(failed_events);
        value["waiting_events"] = json!(local_waiting(state, id).await?);
    }
    Ok(Some(value))
}

const LOG_OWNER_CACHE_TTL: Duration = Duration::from_secs(60);
const LOG_OWNER_CACHE_MAX: usize = 256;

#[derive(Clone)]
struct CachedLogOwner {
    origin: MachineId,
    execution: MachineId,
    /// Origin-supplied address when the executor is not in this daemon's Fleet directory
    origin_hint: Option<MachineAddress>,
    cached_at: Instant,
}

enum LogOwnerCacheMsg {
    Get {
        key: (MachineId, TaskId),
        reply: oneshot::Sender<Option<CachedLogOwner>>,
    },
    Remember {
        key: (MachineId, TaskId),
        owner: CachedLogOwner,
    },
    Evict {
        key: (MachineId, TaskId),
    },
}

fn log_owner_cache() -> &'static mpsc::UnboundedSender<LogOwnerCacheMsg> {
    static CACHE: OnceLock<mpsc::UnboundedSender<LogOwnerCacheMsg>> = OnceLock::new();
    CACHE.get_or_init(|| {
        let (tx, mut rx) = mpsc::unbounded_channel::<LogOwnerCacheMsg>();
        let _ = std::thread::Builder::new()
            .name("log-owner-cache".into())
            .spawn(move || {
                let mut cache: HashMap<(MachineId, TaskId), CachedLogOwner> = HashMap::new();
                while let Some(msg) = rx.blocking_recv() {
                    match msg {
                        LogOwnerCacheMsg::Get { key, reply } => {
                            let found = cache.get(&key).and_then(|entry| {
                                (entry.cached_at.elapsed() < LOG_OWNER_CACHE_TTL)
                                    .then(|| entry.clone())
                            });
                            if found.is_none() {
                                cache.remove(&key);
                            }
                            let _ = reply.send(found);
                        }
                        LogOwnerCacheMsg::Remember { key, owner } => {
                            let now = Instant::now();
                            cache.retain(|_, entry| {
                                now.saturating_duration_since(entry.cached_at) < LOG_OWNER_CACHE_TTL
                            });
                            if cache.len() >= LOG_OWNER_CACHE_MAX
                                && !cache.contains_key(&key)
                                && let Some(oldest) = cache
                                    .iter()
                                    .min_by_key(|(_, entry)| entry.cached_at)
                                    .map(|(oldest_key, _)| *oldest_key)
                            {
                                cache.remove(&oldest);
                            }
                            cache.insert(key, owner);
                        }
                        LogOwnerCacheMsg::Evict { key } => {
                            cache.remove(&key);
                        }
                    }
                }
            });
        tx
    })
}

async fn cached_log_owner(local: MachineId, id: TaskId) -> Option<CachedLogOwner> {
    let (reply, rx) = oneshot::channel();
    log_owner_cache()
        .send(LogOwnerCacheMsg::Get {
            key: (local, id),
            reply,
        })
        .ok()?;
    rx.await.ok().flatten()
}

fn remember_log_owner(local: MachineId, id: TaskId, owner: CachedLogOwner) {
    let _ = log_owner_cache().send(LogOwnerCacheMsg::Remember {
        key: (local, id),
        owner,
    });
}

fn evict_log_owner(local: MachineId, id: TaskId) {
    let _ = log_owner_cache().send(LogOwnerCacheMsg::Evict { key: (local, id) });
}

/// Read a task log through the local socket and its execution owner
pub(super) async fn log(
    state: &AppState,
    id: TaskId,
    mode: LogReadMode,
) -> Result<Value, AppError> {
    let local = state.machine.identity.machine;
    if call(&state.store, |reply| StoreMsg::GetTask { id, reply })
        .await?
        .is_some()
    {
        let mut value =
            serde_json::to_value(crate::daemon::api::local_log_page(state, id, mode).await?)?;
        let origin = local_identity_origin(state, id).await?.unwrap_or(local);
        annotate(&mut value, origin, local, local, "available");
        return Ok(value);
    }
    // continuation pages (offset > 0) reuse the verified (origin, executor) cached
    // by page 0 and resolve the destination through the current Fleet directory so
    // routing updates and duplicate-identity rejections still apply without repeating
    // a Fleet-wide task lookup
    if matches!(mode, LogReadMode::Chunk { offset, .. } if offset > 0)
        && let Some(cached) = cached_log_owner(local, id).await
        && let Some(fleet) = state.fleet.handle()
    {
        let resolved = match fleet.connect(cached.execution).await {
            Ok(destination) => Some(destination),
            Err(error @ AppError::DuplicateMachineIdentity { .. }) => {
                evict_log_owner(local, id);
                return Err(error);
            }
            // if page 0 reached an executor outside this daemon's peer directory via an
            // origin-supplied hint, re-probe that hint to verify identity without a full lookup
            Err(AppError::MachineNotFound { .. }) => match cached.origin_hint.as_ref() {
                Some(hint) => probe_hint(hint, cached.execution).await,
                None => None,
            },
            Err(_) => None,
        };
        match resolved {
            Some(destination) => {
                match remote_log_read(&destination, cached.execution, id, mode).await {
                    Ok(page) => {
                        let mut value = serde_json::to_value(page)?;
                        annotate(
                            &mut value,
                            cached.origin,
                            cached.execution,
                            cached.execution,
                            "available",
                        );
                        return Ok(value);
                    }
                    Err(
                        error @ (AppError::OutputPruned { .. }
                        | AppError::Usage { .. }
                        | AppError::Permission { .. }
                        | AppError::Internal { .. }),
                    ) => return Err(error),
                    // vanished task or stale identity: evict and fall through to full lookup
                    Err(_) => evict_log_owner(local, id),
                }
            }
            // peer forgotten or hint unreachable: evict and re-run full lookup
            None => evict_log_owner(local, id),
        }
    }
    let records = lookup(state, id).await?;
    if let Some((machine, _)) = records.executions.first_key_value() {
        let fleet = state.fleet.handle().ok_or(AppError::TaskUnavailable {
            task: id,
            machine: *machine,
        })?;
        let hints = records
            .addresses
            .get(machine)
            .map_or(&[][..], std::slice::from_ref);
        let (destination, used_origin_hint) = match fleet.connect(*machine).await {
            Ok(destination) => (destination, false),
            Err(error @ AppError::DuplicateMachineIdentity { .. }) => return Err(error),
            Err(_) => {
                let destination = probe_hints(*machine, hints)
                    .await
                    .map_err(|error| preserve_remote_log_error(error, id, *machine))?;
                (destination, true)
            }
        };
        let page = remote_log_read(&destination, *machine, id, mode)
            .await
            .map_err(|error| preserve_remote_log_error(error, id, *machine))?;
        let origin = origin_for(&records, *machine);
        if matches!(mode, LogReadMode::Chunk { .. }) {
            remember_log_owner(
                local,
                id,
                CachedLogOwner {
                    origin,
                    execution: *machine,
                    origin_hint: used_origin_hint.then(|| destination.address.clone()),
                    cached_at: Instant::now(),
                },
            );
        }
        let mut value = serde_json::to_value(page)?;
        annotate(&mut value, origin, *machine, *machine, "available");
        return Ok(value);
    }
    execution_missing(id, &records)
}

async fn probe_hint(address: &MachineAddress, machine: MachineId) -> Option<VerifiedDestination> {
    let client = ClusterClient::default();
    let probed = probe(&client, address, SUPPORTED_PROTOCOLS).await.ok()?;
    check_probed(address, machine, probed).ok()
}

async fn probe_hints(
    machine: MachineId,
    hints: &[MachineAddress],
) -> Result<VerifiedDestination, AppError> {
    let client = ClusterClient::default();
    for address in hints {
        if let Ok(probed) = probe(&client, address, SUPPORTED_PROTOCOLS).await
            && let Ok(destination) = check_probed(address, machine, probed)
        {
            return Ok(destination);
        }
    }
    Err(AppError::MachineUnavailable {
        machine,
        message: "no verified executor address".into(),
    })
}

async fn remote_log_read(
    destination: &VerifiedDestination,
    machine: MachineId,
    id: TaskId,
    mode: LogReadMode,
) -> Result<LogPage, AppError> {
    let mut path = format!("/v1/cluster/tasks/{id}/log");
    if let Some(query) = mode.query_fragment() {
        path.push('?');
        path.push_str(&query);
    }
    match remote_get_destination(destination, machine, &path, id, LOG_MAX_BODY).await {
        Ok(value) => parse_remote_log_page(value, machine, mode),
        Err(RemoteReadError::UnsupportedLogPaging) => Err(AppError::Usage {
            message: format!(
                "remote machine {machine} is on an older homebased release that does not support paged log reads; update that machine or use --tail"
            ),
        }),
        Err(error) => Err(error.into_app_error()),
    }
}

/// Parse a typed log page at the Fleet boundary and enforce paging cursor invariants so a
/// malformed or stalled peer response cannot silently truncate a streamed log
fn parse_remote_log_page(
    value: Value,
    machine: MachineId,
    mode: LogReadMode,
) -> Result<LogPage, AppError> {
    let page: LogPage = serde_json::from_value(value).map_err(|error| AppError::Internal {
        message: format!("remote machine {machine} returned an invalid log page: {error}"),
    })?;
    if let LogReadMode::Chunk {
        offset: expected_offset,
        limit: effective_limit,
    } = mode
    {
        match (
            page.offset,
            page.next_offset,
            page.total_bytes,
            page.has_more,
        ) {
            (Some(got_offset), Some(next), Some(total), Some(more))
                if crate::home::log_chunk_cursor_valid(
                    expected_offset,
                    effective_limit,
                    got_offset,
                    next,
                    total,
                    more,
                    page.log.len(),
                ) => {}
            _ => {
                return Err(AppError::Internal {
                    message: format!(
                        "remote machine {machine} returned an invalid log page cursor"
                    ),
                });
            }
        }
    }
    Ok(page)
}

/// Preserve real peer or payload-limit failures instead of misreporting them as `TaskUnavailable`
fn preserve_remote_log_error(error: AppError, task: TaskId, machine: MachineId) -> AppError {
    match error {
        AppError::OutputPruned { .. }
        | AppError::Usage { .. }
        | AppError::Permission { .. }
        | AppError::MachineIdentityMismatch { .. }
        | AppError::Internal { .. } => error,
        _ => AppError::TaskUnavailable { task, machine },
    }
}

/// Error for a task whose execution record no checked machine returned
fn execution_missing<T>(id: TaskId, records: &Records) -> Result<T, AppError> {
    if let Some((machine, identity)) = records.identities.first_key_value() {
        return match identity {
            IdentitySummary::Rejected { .. } => Err(AppError::TaskNotStarted { task: id }),
            IdentitySummary::Accepted { .. } => Err(AppError::TaskUnavailable {
                task: id,
                machine: *machine,
            }),
        };
    }
    if let Some((_, route)) = records.route(id)? {
        return match route.submission {
            SubmissionState::Rejected { .. } | SubmissionState::Held { .. } => {
                Err(AppError::TaskNotStarted { task: id })
            }
            _ => Err(AppError::TaskUnavailable {
                task: id,
                machine: route.execution_machine,
            }),
        };
    }
    absent(id, records)
}

async fn local_identity_origin(
    state: &AppState,
    id: TaskId,
) -> Result<Option<MachineId>, AppError> {
    let identity = call(&state.store, |reply| StoreMsg::ExecutorIdentity {
        id,
        reply,
    })
    .await?;
    Ok(identity.map(|identity| match identity {
        ExecutorIdentity::Accepted(record) => record.origin_machine,
        ExecutorIdentity::Rejected(record) => record.origin_machine,
    }))
}

async fn local_failures(
    state: &AppState,
    id: TaskId,
) -> Result<Option<Vec<CallbackFailureSummary>>, AppError> {
    if call(&state.store, |reply| StoreMsg::OriginRoute { id, reply })
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let failures = call(&state.store, |reply| StoreMsg::FailedInboxEvents {
        id,
        reply,
    })
    .await?;
    Ok(Some(
        failures
            .into_iter()
            .map(|failure| CallbackFailureSummary {
                seq: failure.seq,
                attempts: failure.attempts,
                error: "callback_delivery_failed".into(),
            })
            .collect(),
    ))
}

/// Callbacks that wait for their origin thread; only the origin owns this state
async fn local_waiting(state: &AppState, id: TaskId) -> Result<Vec<WaitingInboxEvent>, AppError> {
    call(&state.store, |reply| StoreMsg::WaitingInboxEvents {
        id,
        reply,
    })
    .await
}

async fn lookup(state: &AppState, id: TaskId) -> Result<Records, AppError> {
    let local = state.machine.identity.machine;
    let mut records = Records::default();
    if let Some(route) = call(&state.store, |reply| StoreMsg::OriginRoute { id, reply }).await? {
        let failed_events = call(&state.store, |reply| StoreMsg::FailedInboxEvents {
            id,
            reply,
        })
        .await?
        .into_iter()
        .map(|failure| CallbackFailureSummary {
            seq: failure.seq,
            attempts: failure.attempts,
            error: "callback_delivery_failed".into(),
        })
        .collect();
        records.routes.insert(
            local,
            OriginSummary {
                task: route.task,
                request_id: route.request,
                origin_machine: route.origin_machine,
                execution_machine: route.execution_machine,
                thread: route.thread,
                submission: route.submission,
                last_execution_state: route.last_execution_state,
                last_updated_at: route.last_updated_at,
                last_accepted_seq: route.last_accepted_seq,
                last_settled_seq: route.last_settled_seq,
                failed_events,
            },
        );
    }
    if let Some(identity) = call(&state.store, |reply| StoreMsg::ExecutorIdentity {
        id,
        reply,
    })
    .await?
    {
        let summary = match identity {
            ExecutorIdentity::Accepted(record) => IdentitySummary::Accepted {
                task: record.task,
                origin_machine: record.origin_machine,
                execution_machine: record.execution_machine,
                status: record.state,
            },
            ExecutorIdentity::Rejected(record) => IdentitySummary::Rejected {
                task: record.task,
                origin_machine: record.origin_machine,
                execution_machine: record.execution_machine,
                reason: record.reason,
            },
        };
        records.identities.insert(local, summary);
    }
    let Some(fleet) = state.fleet.handle() else {
        records.check_conflicts(id)?;
        return Ok(records);
    };
    let mut seen = BTreeSet::from([local]);
    let mut jobs = JoinSet::new();
    for peer in fleet.peers().await {
        if seen.insert(peer.machine) {
            let fleet = fleet.clone();
            jobs.spawn(async move { read_peer(fleet, peer.machine, id, &[]).await });
        }
    }
    while let Some(result) = jobs.join_next().await {
        records.add(result.map_err(|err| AppError::Internal {
            message: format!("fleet inspection worker failed: {err}"),
        })?);
    }
    // a saved route can name an executor that discovery had not yet listed
    let targets: BTreeSet<_> = records
        .routes
        .values()
        .map(|route| route.execution_machine)
        .collect();
    for machine in targets {
        if seen.insert(machine) {
            let origin = records
                .routes
                .iter()
                .find(|(_, route)| route.execution_machine == machine)
                .map(|(owner, _)| *owner);
            let hints = match origin {
                Some(owner) if owner != local => origin_address_hints(fleet, owner, machine).await,
                _ => Vec::new(),
            };
            records.add(read_peer(fleet.clone(), machine, id, &hints).await);
        }
    }
    records.check_conflicts(id)?;
    Ok(records)
}

/// Resolve a task to its retained origin machine and original Codex thread
pub(super) async fn message_origin_route(
    state: &AppState,
    id: TaskId,
) -> Result<(MachineId, crate::domain::ThreadId), AppError> {
    let records = lookup(state, id).await?;
    if let Some((machine, route)) = records.route(id)? {
        return Ok((*machine, route.thread));
    }

    if !records.unchecked.is_empty() {
        return Err(AppError::ClusterLookupIncomplete {
            task: id,
            unchecked: records.unchecked.iter().copied().collect(),
        });
    }

    if !records.executions.is_empty() || !records.identities.is_empty() {
        return Err(AppError::RouteNotFound { task: id });
    }

    Err(AppError::TaskNotFound { id })
}

/// Fields of a task detail that address its worker
#[derive(Deserialize)]
struct WorkerDetail {
    status: TaskStatus,
    worker_thread: Option<ThreadId>,
}

/// Resolve a task to its execution machine and recorded worker thread
///
/// The execution machine owns `worker_thread`, so a task that runs elsewhere
/// is read from that machine's detail, never from a cached origin route
pub(super) async fn message_worker_route(
    state: &AppState,
    id: TaskId,
) -> Result<(MachineId, ThreadId), AppError> {
    let local = state.machine.identity.machine;
    if call(&state.store, |reply| StoreMsg::GetTask { id, reply })
        .await?
        .is_some()
    {
        let summary = crate::daemon::api::local_detail(state, id).await?.summary;
        return worker_route(id, local, summary.status, summary.worker_thread);
    }
    // a held task has no row anywhere until its origin launches it
    if let Some(task) = call(&state.store, |reply| StoreMsg::UnlaunchedTask { id, reply }).await?
        && let Some(summary) = TaskSummary::from_unlaunched(&task, Vec::new())
    {
        return worker_route(id, local, summary.status, None);
    }

    let records = lookup(state, id).await?;
    let Some((machine, _)) = records.executions.first_key_value() else {
        if let Some((_, route)) = records.route(id)?
            && let Some(reason) = unlaunched_worker_blocker(route)
        {
            return Err(AppError::WorkerMessageUnavailable { task: id, reason });
        }
        return execution_missing(id, &records);
    };
    let machine = *machine;
    let path = format!("/v1/cluster/tasks/{id}/detail");
    let value = remote_read(state, &records, machine, &path, id)
        .await
        .map_err(|_| AppError::TaskUnavailable { task: id, machine })?;
    let detail: WorkerDetail =
        serde_json::from_value(value).map_err(|error| AppError::Internal {
            message: format!("task detail from {machine} has no worker fields: {error}"),
        })?;
    worker_route(id, machine, detail.status, detail.worker_thread)
}

/// Why the worker of a task that its origin holds, or ended before launch, takes no message
///
/// The origin's route is the only record of such a task, so a peer reads
/// it from the route summary. A refused held launch is rejected with the
/// origin's own terminal event and no executor state; an ordinary refused
/// submit has neither, and is `None` here
fn unlaunched_worker_blocker(route: &OriginSummary) -> Option<WorkerMessageBlocker> {
    match &route.submission {
        SubmissionState::Held {
            phase: HeldPhase::Waiting | HeldPhase::Launching,
        } => Some(WorkerMessageBlocker::NoWorkerThread),
        SubmissionState::Held {
            phase: HeldPhase::Cancelled { .. },
        } => Some(WorkerMessageBlocker::Terminal),
        SubmissionState::Rejected { .. }
            if route.last_accepted_seq > 0 && route.last_execution_state.is_none() =>
        {
            Some(WorkerMessageBlocker::Terminal)
        }
        _ => None,
    }
}

fn worker_route(
    task: TaskId,
    machine: MachineId,
    status: TaskStatus,
    worker_thread: Option<ThreadId>,
) -> Result<(MachineId, ThreadId), AppError> {
    // a terminal Codex task keeps its thread for followup, but its worker is gone
    if status.process().is_some_and(ProcessStatus::is_terminal) {
        return Err(AppError::WorkerMessageUnavailable {
            task,
            reason: WorkerMessageBlocker::Terminal,
        });
    }
    let thread = worker_thread.ok_or(AppError::WorkerMessageUnavailable {
        task,
        reason: WorkerMessageBlocker::NoWorkerThread,
    })?;
    Ok((machine, thread))
}

/// Resolve cancellation ownership from the same checked fleet snapshot as inspection
pub(super) async fn cancellation_owner(
    state: &AppState,
    id: TaskId,
) -> Result<CancellationOwner, AppError> {
    let records = lookup(state, id).await?;
    let target = if let Some((route_machine, route)) = records.route(id)? {
        cancellation_target(id, *route_machine, route)?
    } else if let Some((machine, identity)) = records.identities.first_key_value() {
        let (origin_machine, execution_machine) = identity.owners();
        if *machine != execution_machine {
            return Err(AppError::ClusterTaskConflict { task: id });
        }
        if records.unchecked.contains(&origin_machine) {
            return Err(AppError::ClusterLookupIncomplete {
                task: id,
                unchecked: vec![origin_machine],
            });
        }
        return Err(AppError::ClusterTaskConflict { task: id });
    } else {
        if !records.unchecked.is_empty() {
            return Err(AppError::ClusterLookupIncomplete {
                task: id,
                unchecked: records.unchecked.iter().copied().collect(),
            });
        }
        if let Some((machine, _)) = records.executions.first_key_value() {
            return Err(AppError::ClusterLookupIncomplete {
                task: id,
                unchecked: vec![*machine],
            });
        }
        return absent(id, &records);
    };

    let (origin, execution) = (target.origin_machine, target.execution_machine);
    let unchecked: Vec<_> = records
        .unchecked
        .iter()
        .filter(|machine| **machine != origin && **machine != execution)
        .copied()
        .collect();
    if !unchecked.is_empty() {
        return Err(AppError::ClusterLookupIncomplete {
            task: id,
            unchecked,
        });
    }

    Ok(target)
}

fn cancellation_target(
    task: TaskId,
    route_machine: MachineId,
    route: &OriginSummary,
) -> Result<CancellationOwner, AppError> {
    let route = CancellationRoute {
        task: route.task,
        request_id: route.request_id,
        origin_machine: route.origin_machine,
        execution_machine: route.execution_machine,
        submission: &route.submission,
    };
    CancellationOwner::from_route(task, route_machine, route)
        .map_err(|refusal| refusal.into_error(task))
}

async fn read_peer(
    fleet: FleetHandle,
    machine: MachineId,
    id: TaskId,
    hints: &[MachineAddress],
) -> PeerRecords {
    let mut result = PeerRecords {
        machine,
        execution: None,
        route: None,
        identity: None,
        incomplete: false,
        address: None,
    };
    let Ok(destination) = connect_or_hints(&fleet, machine, hints).await else {
        result.incomplete = true;
        return result;
    };
    result.address = Some(destination.address.clone());
    let client = ClusterClient::default();
    let query = format!("?api_version={API_VERSION}&destination_machine={machine}");
    let execution_path = format!("/v1/cluster/tasks/{id}{query}");
    let origin_path = format!("/v1/cluster/origin/tasks/{id}{query}");
    let identity_path = format!("/v1/cluster/identities/{id}{query}");
    let (execution, origin, identity) = tokio::join!(
        client.get(&destination.address, &execution_path),
        client.get(&destination.address, &origin_path),
        client.get(&destination.address, &identity_path),
    );
    match execution {
        Ok(response)
            if response.status == StatusCode::OK || response.status == StatusCode::NOT_FOUND =>
        {
            match serde_json::from_slice::<ExecutionBody>(&response.body) {
                Ok(body)
                    if body.api_version == API_VERSION
                        && body.execution.as_ref().is_none_or(|view| {
                            view.task == id && view.execution_machine == machine
                        })
                        && (response.status == StatusCode::OK) == body.execution.is_some() =>
                {
                    result.execution = body.execution
                }
                _ => result.incomplete = true,
            }
        }
        _ => result.incomplete = true,
    }
    match origin {
        Ok(response) if response.status == StatusCode::OK => {
            match serde_json::from_slice::<OriginBody>(&response.body) {
                Ok(body)
                    if body.api_version == API_VERSION
                        && body.origin.as_ref().is_none_or(|route| {
                            route.task == id && route.origin_machine == machine
                        }) =>
                {
                    result.route = body.origin
                }
                _ => result.incomplete = true,
            }
        }
        _ => result.incomplete = true,
    }
    match identity {
        Ok(response) if response.status == StatusCode::OK => {
            match serde_json::from_slice::<IdentitySummaryBody>(&response.body) {
                Ok(body)
                    if body.api_version == API_VERSION
                        && body.identity.as_ref().is_none_or(|identity| {
                            identity.task() == id && identity.owners().1 == machine
                        }) =>
                {
                    result.identity = body.identity
                }
                _ => result.incomplete = true,
            }
        }
        _ => result.incomplete = true,
    }
    result
}

async fn connect_or_hints(
    fleet: &FleetHandle,
    machine: MachineId,
    hints: &[MachineAddress],
) -> Result<VerifiedDestination, AppError> {
    if let Ok(destination) = fleet.connect(machine).await {
        return Ok(destination);
    }
    probe_hints(machine, hints).await
}

async fn origin_address_hints(
    fleet: &FleetHandle,
    origin: MachineId,
    executor: MachineId,
) -> Vec<MachineAddress> {
    let Ok(destination) = fleet.connect(origin).await else {
        return Vec::new();
    };
    let Ok(response) = ClusterClient::default()
        .get(&destination.address, "/v1/fleet/machines")
        .await
    else {
        return Vec::new();
    };
    let Ok(body) = serde_json::from_slice::<crate::daemon::fleet_api::MachinesBody>(&response.body)
    else {
        return Vec::new();
    };
    if response.status != StatusCode::OK
        || body.api_version != API_VERSION
        || body.local.machine != origin
    {
        return Vec::new();
    }
    body.machines
        .into_iter()
        .find(|peer| peer.machine == executor)
        .map_or_else(Vec::new, |peer| {
            // a link address is the origin's own loopback forwarder, which
            // means nothing on this machine
            peer.addresses
                .into_iter()
                .filter(|ranked| ranked.iroh.is_none())
                .map(|ranked| ranked.address)
                .collect()
        })
}

enum RemoteReadError {
    /// Older peer rejected `offset`/`limit` query parameters on `/v1/cluster/tasks/{id}/log`
    UnsupportedLogPaging,
    App(AppError),
}

impl RemoteReadError {
    fn into_app_error(self) -> AppError {
        match self {
            Self::UnsupportedLogPaging => AppError::Usage {
                message: "remote peer does not support paged log query parameters".into(),
            },
            Self::App(error) => error,
        }
    }
}

async fn remote_read(
    state: &AppState,
    records: &Records,
    machine: MachineId,
    path: &str,
    id: TaskId,
) -> Result<Value, AppError> {
    let fleet = state
        .fleet
        .handle()
        .ok_or(AppError::TaskUnavailable { task: id, machine })?;
    let hints = records
        .addresses
        .get(&machine)
        .map_or(&[][..], std::slice::from_ref);
    let destination = connect_or_hints(fleet, machine, hints).await?;
    remote_get_destination(&destination, machine, path, id, DEFAULT_MAX_BODY)
        .await
        .map_err(RemoteReadError::into_app_error)
}

async fn remote_get_destination(
    destination: &VerifiedDestination,
    machine: MachineId,
    path: &str,
    id: TaskId,
    max_body: usize,
) -> Result<Value, RemoteReadError> {
    let separator = if path.contains('?') { '&' } else { '?' };
    let path = format!("{path}{separator}api_version={API_VERSION}&destination_machine={machine}");
    let response = ClusterClient::default()
        .with_max_body(max_body)
        .get(&destination.address, &path)
        .await
        .map_err(|err| RemoteReadError::App(map_remote_transport_error(machine, err)))?;
    if response.status != StatusCode::OK {
        if is_unsupported_log_paging_rejection(response.status, &response.body) {
            return Err(RemoteReadError::UnsupportedLogPaging);
        }
        return Err(RemoteReadError::App(map_remote_status_error(
            response.status,
            &response.body,
            id,
            machine,
        )));
    }
    let value: Value = serde_json::from_slice(&response.body)
        .map_err(|err| RemoteReadError::App(AppError::from(err)))?;
    if value.get("id") != Some(&json!(id)) || value.get("api_version") != Some(&json!(API_VERSION))
    {
        return Err(RemoteReadError::App(AppError::TaskUnavailable {
            task: id,
            machine,
        }));
    }
    Ok(value)
}

/// Detect an older peer's Axum `Query` rejection of unknown `offset`/`limit`/`bounded` fields
fn is_unsupported_log_paging_rejection(status: StatusCode, body: &[u8]) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    // structured Homebased JSON errors come from a handler that parsed the query
    if serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|value| value.get("error").cloned())
        .is_some()
    {
        return false;
    }
    let text = String::from_utf8_lossy(body);
    text.contains("unknown field `offset`")
        || text.contains("unknown field `limit`")
        || text.contains("unknown field `bounded`")
}

fn map_remote_transport_error(machine: MachineId, err: TransportError) -> AppError {
    match err {
        TransportError::BodyTooLarge { address, limit } => AppError::Internal {
            message: format!(
                "response from machine {machine} ({address}) exceeded {limit}-byte body limit"
            ),
        },
        other => AppError::MachineUnavailable {
            machine,
            message: other.to_string(),
        },
    }
}

fn map_remote_status_error(
    status: StatusCode,
    body: &[u8],
    task: TaskId,
    machine: MachineId,
) -> AppError {
    if status == StatusCode::NOT_FOUND {
        return AppError::TaskUnavailable { task, machine };
    }
    let has_structured_error = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|value| value.get("error").cloned())
        .is_some();
    if !has_structured_error {
        return AppError::TaskUnavailable { task, machine };
    }
    let error = crate::client::map_error(status, body);
    match error {
        AppError::OutputPruned { .. }
        | AppError::Usage { .. }
        | AppError::Permission { .. }
        | AppError::MachineIdentityMismatch { .. }
        | AppError::Internal { .. } => error,
        _ => AppError::TaskUnavailable { task, machine },
    }
}

fn origin_for(records: &Records, executor: MachineId) -> MachineId {
    records.routes.values().next().map_or_else(
        || {
            records
                .identities
                .get(&executor)
                .map_or(executor, |identity| identity.owners().0)
        },
        |route| route.origin_machine,
    )
}

fn annotate(
    value: &mut Value,
    origin: MachineId,
    executor: MachineId,
    found: MachineId,
    availability: &str,
) {
    if let Some(object) = value.as_object_mut() {
        object.insert("origin_machine".into(), json!(origin));
        object.insert("execution_machine".into(), json!(executor));
        object.insert("found_on".into(), json!(found));
        object.insert("availability".into(), json!(availability));
    }
}

fn cached_route(records: &Records, id: TaskId) -> Result<Value, AppError> {
    let (found, route) = records.route(id)?.ok_or(AppError::TaskNotFound { id })?;
    let status: Option<TaskStatus> = match &route.submission {
        SubmissionState::Held { phase } => Some(phase.status()),
        _ => cached_process_status(route).map(TaskStatus::from),
    };
    let mut value = json!({
        "api_version": API_VERSION,
        "id": id,
        "status": status,
        "submission": route.submission,
        "last_accepted_seq": route.last_accepted_seq,
        "last_settled_seq": route.last_settled_seq,
        "failed_events": route.failed_events,
        "last_update": route.last_updated_at,
    });
    let availability = if matches!(route.submission, SubmissionState::Rejected { .. }) {
        "rejected"
    } else if records.unchecked.contains(&route.execution_machine) {
        "executor_unavailable"
    } else {
        "detail_unavailable"
    };
    annotate(
        &mut value,
        route.origin_machine,
        route.execution_machine,
        *found,
        availability,
    );
    Ok(value)
}

/// Last process state a route can vouch for, without inventing one for an unresolved submit
fn cached_process_status(route: &OriginSummary) -> Option<ProcessStatus> {
    match route.submission {
        SubmissionState::AcceptanceUnknown
        | SubmissionState::Rejected { .. }
        | SubmissionState::Held { .. } => None,
        SubmissionState::Accepted => route.last_execution_state,
    }
}

fn compact_identity(id: TaskId, machine: MachineId, identity: &IdentitySummary) -> Value {
    let (origin, executor) = identity.owners();
    let mut value = match identity {
        IdentitySummary::Accepted { status, .. } => json!({
            "api_version": API_VERSION, "id": id, "status": status,
            "detail_available": false,
        }),
        IdentitySummary::Rejected { reason, .. } => json!({
            "api_version": API_VERSION, "id": id, "status": null,
            "submission": { "type": "rejected", "reason": reason },
            "reason": reason, "detail_available": false,
        }),
    };
    annotate(&mut value, origin, executor, machine, "detail_unavailable");
    value
}

fn absent<T>(id: TaskId, records: &Records) -> Result<T, AppError> {
    if records.unchecked.is_empty() {
        Err(AppError::TaskNotFound { id })
    } else {
        Err(AppError::ClusterLookupIncomplete {
            task: id,
            unchecked: records.unchecked.iter().copied().collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::ThreadId;
    use uuid::Uuid;

    use super::{Records, cancellation_target};
    use crate::cancellation::CancellationOwner;
    use crate::daemon::cluster::OriginSummary;
    use crate::domain::TaskId;
    use crate::error::AppError;
    use crate::machine::MachineId;
    use crate::submission::{RequestId, SubmissionState};

    fn origin_summary(
        task: TaskId,
        request_id: RequestId,
        origin_machine: MachineId,
        execution_machine: MachineId,
        submission: SubmissionState,
    ) -> OriginSummary {
        OriginSummary {
            task,
            request_id,
            origin_machine,
            execution_machine,
            thread: ThreadId(Uuid::now_v7()),
            submission,
            last_execution_state: None,
            last_updated_at: chrono::Utc::now(),
            last_accepted_seq: 0,
            last_settled_seq: 0,
            failed_events: Vec::new(),
        }
    }

    #[test]
    fn execution_cancellation_target_keeps_its_full_identity() {
        let task = TaskId::new();
        let request_id = RequestId::new();
        let origin_machine = MachineId::new();
        let execution_machine = MachineId::new();
        let route = origin_summary(
            task,
            request_id,
            origin_machine,
            execution_machine,
            SubmissionState::Accepted,
        );

        assert_eq!(
            cancellation_target(task, origin_machine, &route).unwrap(),
            CancellationOwner {
                request_id,
                task,
                origin_machine,
                execution_machine,
            }
        );
    }

    #[test]
    fn cancellation_target_rejects_wrong_task_or_origin_identity() {
        let task = TaskId::new();
        let origin_machine = MachineId::new();
        let route = origin_summary(
            task,
            RequestId::new(),
            origin_machine,
            MachineId::new(),
            SubmissionState::AcceptanceUnknown,
        );

        assert!(matches!(
            cancellation_target(TaskId::new(), origin_machine, &route),
            Err(AppError::ClusterTaskConflict { .. })
        ));
        assert!(matches!(
            cancellation_target(task, MachineId::new(), &route),
            Err(AppError::ClusterTaskConflict { .. })
        ));
    }

    #[test]
    fn rejected_execution_route_cannot_become_a_cancellation_target() {
        let task = TaskId::new();
        let origin_machine = MachineId::new();
        let route = origin_summary(
            task,
            RequestId::new(),
            origin_machine,
            MachineId::new(),
            SubmissionState::Rejected {
                reason: "abandoned_before_acceptance".into(),
            },
        );

        assert!(matches!(
            cancellation_target(task, origin_machine, &route),
            Err(AppError::TaskNotStarted { task: found }) if found == task
        ));
    }

    #[test]
    fn duplicate_routes_with_different_request_ids_conflict() {
        let task = TaskId::new();
        let origin_machine = MachineId::new();
        let authority_machine = MachineId::new();
        let submission = SubmissionState::Accepted;
        let mut records = Records::default();
        records.routes.insert(
            MachineId::new(),
            origin_summary(
                task,
                RequestId::new(),
                origin_machine,
                authority_machine,
                submission.clone(),
            ),
        );
        records.routes.insert(
            MachineId::new(),
            origin_summary(
                task,
                RequestId::new(),
                origin_machine,
                authority_machine,
                submission,
            ),
        );

        assert!(matches!(
            records.route(task),
            Err(AppError::ClusterTaskConflict { .. })
        ));
    }

    #[test]
    fn a_task_its_origin_never_launched_names_why_no_worker_reads_messages() {
        use super::unlaunched_worker_blocker;
        use crate::dependency::HeldCancellation;
        use crate::error::WorkerMessageBlocker;
        use crate::submission::HeldPhase;

        let summary = |submission, last_accepted_seq| OriginSummary {
            last_accepted_seq,
            ..origin_summary(
                TaskId::new(),
                RequestId::new(),
                MachineId::new(),
                MachineId::new(),
                submission,
            )
        };
        let held = |phase| SubmissionState::Held { phase };
        let rejected = || SubmissionState::Rejected {
            reason: "cwd_not_found".into(),
        };

        for phase in [HeldPhase::Waiting, HeldPhase::Launching] {
            assert_eq!(
                unlaunched_worker_blocker(&summary(held(phase), 0)),
                Some(WorkerMessageBlocker::NoWorkerThread)
            );
        }
        let cancelled = HeldPhase::Cancelled {
            cause: HeldCancellation::Requested,
        };
        assert_eq!(
            unlaunched_worker_blocker(&summary(held(cancelled), 1)),
            Some(WorkerMessageBlocker::Terminal)
        );
        // a refused held launch carries the origin's own terminal event
        assert_eq!(
            unlaunched_worker_blocker(&summary(rejected(), 1)),
            Some(WorkerMessageBlocker::Terminal)
        );
        // an ordinary refused submit never had a task
        assert_eq!(unlaunched_worker_blocker(&summary(rejected(), 0)), None);
        assert_eq!(
            unlaunched_worker_blocker(&summary(SubmissionState::Accepted, 3)),
            None
        );
    }

    #[test]
    fn worker_route_needs_a_live_task_with_a_recorded_thread() {
        use super::worker_route;
        use crate::domain::{ProcessStatus, TaskStatus};
        use crate::error::WorkerMessageBlocker;

        let task = TaskId::new();
        let machine = MachineId::new();
        let thread = task.claude_worker_thread();
        let blocker = |result: Result<_, AppError>| match result {
            Err(AppError::WorkerMessageUnavailable { reason, .. }) => Some(reason),
            _ => None,
        };

        assert_eq!(
            worker_route(task, machine, ProcessStatus::Running.into(), Some(thread)).unwrap(),
            (machine, thread)
        );
        // a running Codex worker has no thread until it exits
        assert_eq!(
            blocker(worker_route(
                task,
                machine,
                ProcessStatus::Running.into(),
                None
            )),
            Some(WorkerMessageBlocker::NoWorkerThread)
        );
        assert_eq!(
            blocker(worker_route(
                task,
                machine,
                ProcessStatus::Queued.into(),
                None
            )),
            Some(WorkerMessageBlocker::NoWorkerThread)
        );
        assert_eq!(
            blocker(worker_route(task, machine, TaskStatus::Held, None)),
            Some(WorkerMessageBlocker::NoWorkerThread)
        );
        for status in [
            ProcessStatus::Succeeded,
            ProcessStatus::Failed,
            ProcessStatus::Cancelled,
            ProcessStatus::Lost,
            ProcessStatus::Preempted,
        ] {
            assert_eq!(
                blocker(worker_route(task, machine, status.into(), Some(thread))),
                Some(WorkerMessageBlocker::Terminal),
                "{status}"
            );
        }
    }

    #[test]
    fn remote_log_errors_preserve_body_limit_and_usage_instead_of_task_unavailable() {
        use super::{
            map_remote_status_error, map_remote_transport_error, preserve_remote_log_error,
        };
        use crate::fleet::address::MachineAddress;
        use crate::fleet::http::TransportError;
        use axum::http::StatusCode;
        use std::net::SocketAddr;

        let task = TaskId::new();
        let machine = MachineId::new();
        let address = MachineAddress::from_socket(SocketAddr::from(([127, 0, 0, 1], 7677)));

        let oversized = preserve_remote_log_error(
            map_remote_transport_error(
                machine,
                TransportError::BodyTooLarge {
                    address: address.clone(),
                    limit: 1024,
                },
            ),
            task,
            machine,
        );
        assert!(
            matches!(oversized, AppError::Internal { ref message } if message.contains("1024-byte body limit")),
            "expected preserved body-limit error, got {oversized:?}"
        );

        let usage_body = serde_json::to_vec(
            &AppError::Usage {
                message: "bad offset".into(),
            }
            .to_json(),
        )
        .unwrap();
        let usage = preserve_remote_log_error(
            map_remote_status_error(StatusCode::BAD_REQUEST, &usage_body, task, machine),
            task,
            machine,
        );
        assert!(matches!(usage, AppError::Usage { .. }), "{usage:?}");

        let refused = preserve_remote_log_error(
            map_remote_transport_error(machine, TransportError::Refused { address }),
            task,
            machine,
        );
        assert!(
            matches!(refused, AppError::TaskUnavailable { task: t, machine: m } if t == task && m == machine),
            "{refused:?}"
        );

        // structured executor disk/internal errors are preserved rather than turned into task_unavailable
        let disk_body = serde_json::to_vec(
            &AppError::Internal {
                message: "disk I/O error reading output.log".into(),
            }
            .to_json(),
        )
        .unwrap();
        let disk_err = preserve_remote_log_error(
            map_remote_status_error(StatusCode::INTERNAL_SERVER_ERROR, &disk_body, task, machine),
            task,
            machine,
        );
        assert!(
            matches!(disk_err, AppError::Internal { ref message } if message.contains("disk I/O error")),
            "{disk_err:?}"
        );

        // old peer query rejections for offset/limit/bounded are classified distinctly
        assert!(super::is_unsupported_log_paging_rejection(
            StatusCode::BAD_REQUEST,
            b"Failed to deserialize query string: unknown field `offset`, expected `api_version` or `destination_machine` or `tail`"
        ));
        assert!(super::is_unsupported_log_paging_rejection(
            StatusCode::BAD_REQUEST,
            b"Failed to deserialize query string: unknown field `bounded`, expected `api_version` or `destination_machine` or `tail`"
        ));
        assert!(!super::is_unsupported_log_paging_rejection(
            StatusCode::BAD_REQUEST,
            &usage_body
        ));
    }

    #[test]
    fn parse_remote_log_page_enforces_typed_cursor_invariants() {
        use serde_json::json;

        use super::LogReadMode;
        use crate::domain::API_VERSION;

        let machine = MachineId::new();
        let task = TaskId::new();
        let mode = LogReadMode::Chunk {
            offset: 64,
            limit: 64,
        };

        let valid = super::parse_remote_log_page(
            json!({
                "api_version": API_VERSION,
                "id": task,
                "log": "chunk",
                "truncated": true,
                "offset": 64,
                "next_offset": 69,
                "total_bytes": 256,
                "has_more": true
            }),
            machine,
            mode,
        )
        .expect("valid paged response");
        assert_eq!(valid.offset, Some(64));
        assert_eq!(valid.next_offset, Some(69));
        assert_eq!(valid.total_bytes, Some(256));
        assert_eq!(valid.has_more, Some(true));

        let stalled = super::parse_remote_log_page(
            json!({
                "api_version": API_VERSION,
                "id": task,
                "log": "",
                "truncated": true,
                "offset": 64,
                "next_offset": 64,
                "total_bytes": 256,
                "has_more": true
            }),
            machine,
            mode,
        );
        assert!(matches!(stalled, Err(AppError::Internal { .. })));

        let skipped = super::parse_remote_log_page(
            json!({
                "api_version": API_VERSION,
                "id": task,
                "log": "",
                "truncated": true,
                "offset": 64,
                "next_offset": 128,
                "total_bytes": 256,
                "has_more": true
            }),
            machine,
            mode,
        );
        assert!(matches!(skipped, Err(AppError::Internal { .. })));

        let over_limit = super::parse_remote_log_page(
            json!({
                "api_version": API_VERSION,
                "id": task,
                "log": "a".repeat(80),
                "truncated": true,
                "offset": 64,
                "next_offset": 144,
                "total_bytes": 256,
                "has_more": true
            }),
            machine,
            mode,
        );
        assert!(matches!(over_limit, Err(AppError::Internal { .. })));

        let missing_total = super::parse_remote_log_page(
            json!({
                "api_version": API_VERSION,
                "id": task,
                "log": "chunk",
                "truncated": true,
                "offset": 64,
                "next_offset": 69,
                "has_more": true
            }),
            machine,
            mode,
        );
        assert!(matches!(missing_total, Err(AppError::Internal { .. })));

        let mismatched = super::parse_remote_log_page(
            json!({
                "api_version": API_VERSION,
                "id": task,
                "log": "chunk",
                "truncated": true,
                "offset": 0,
                "next_offset": 5,
                "total_bytes": 256,
                "has_more": true
            }),
            machine,
            mode,
        );
        assert!(matches!(mismatched, Err(AppError::Internal { .. })));

        let bad_shape = super::parse_remote_log_page(
            json!({
                "api_version": API_VERSION,
                "id": task,
                "truncated": false,
                "offset": 64,
                "next_offset": 64,
                "total_bytes": 64,
                "has_more": false
            }),
            machine,
            mode,
        );
        assert!(matches!(bad_shape, Err(AppError::Internal { .. })));
    }
}
