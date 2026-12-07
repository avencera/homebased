//! Service routes, the check for vanished service workers, and the scan that
//! stops the services of owners whose T3 thread is done
//!
//! Standing services share the routes and the worker check; their reconcile
//! loop is in [`super::standing`]
//!
//! Every route is socket-only: a start runs a command with the caller's
//! environment, and the others name the commands that run

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::{Instant, Interval, MissedTickBehavior};
use tracing::{debug, info, warn};

use super::actors::store::StoreChanges;
use super::actors::{StoreMsg, SupervisorMsg, call};
use super::thread_api::caller_t3_here;
use super::thread_api::find_on;
use super::thread_api::watch_scan::{CallerSeen, GONE_SCANS, owner_reference, owner_seen};
use super::{AppState, standing};
use crate::cleanup;
use crate::domain::{API_VERSION, ThreadId};
use crate::error::AppError;
use crate::home::{self, LockMode};
use crate::runner;
use crate::service::standing::StandingResponse;
use crate::service::{
    Ending, Owned, Service, ServiceEnd, ServiceId, ServiceKind, ServiceRecord, ServicesResponse,
    StartRequest, StopRequest, worker,
};
use crate::submission::CallbackContext;
use crate::thread_ref::ThreadState;

/// How often the daemon looks for service workers that vanished
const LIVENESS_INTERVAL: Duration = Duration::from_secs(2);

/// Longest service name kept
const NAME_MAX_CHARS: usize = 120;

/// Service routes for the Unix socket
pub fn socket_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/services", post(start).get(list))
        .route("/v1/services/standing", get(standing_list))
        .route("/v1/services/{id}", get(show))
        .route("/v1/services/{id}/log", get(log))
        .route("/v1/services/{id}/stop", post(stop))
}

async fn start(
    State(state): State<AppState>,
    Json(body): Json<StartRequest>,
) -> Result<Json<Value>, AppError> {
    validate(&body)?;
    let codex = call(&state.supervisor, |reply| SupervisorMsg::CallbackCodex {
        path: body.callback_env.path.clone(),
        cwd: body.callback_cwd.clone(),
        reply,
    })
    .await?;
    let owner_t3 = match body.owner.is_detached() {
        true => None,
        false => caller_t3_here(&state, body.owner).await,
    };
    let name: String = body.name.trim().chars().take(NAME_MAX_CHARS).collect();
    let service = Service {
        id: ServiceId::new(),
        name,
        cwd: body.cwd,
        command: body.command,
        readiness: body.readiness,
        ready_timeout: body.ready_timeout,
        created_at: Utc::now(),
        kind: ServiceKind::Owned(Owned {
            owner: body.owner,
            owner_t3,
            callback: CallbackContext {
                env: body.callback_env,
                cwd: body.callback_cwd,
                codex,
            },
            max: body.max,
        }),
    };
    let id = service.id;
    call(&state.store, |reply| StoreMsg::InsertService {
        service: Box::new(service),
        reply,
    })
    .await?;

    match worker::spawn(&state.home, id, &body.env) {
        Ok(pid) => {
            let pid = i32::try_from(pid).map_err(|_| AppError::Internal {
                message: format!("service worker pid {pid} is out of range"),
            })?;
            call(&state.store, |reply| StoreMsg::SetServiceWorker {
                id,
                pid,
                reply,
            })
            .await?;
        }
        Err(error) => {
            let ending = Ending {
                end: ServiceEnd::NotReady,
                exit: None,
                detail: Some(format!("could not start its worker: {error}")),
                at: Utc::now(),
            };
            call(&state.store, |reply| StoreMsg::EndService {
                id,
                ending,
                reply,
            })
            .await?;
            return Err(error);
        }
    }
    Ok(Json(view(&state, require(&state, id).await?)))
}

fn validate(body: &StartRequest) -> Result<(), AppError> {
    let usage = |message: &str| {
        Err(AppError::Usage {
            message: message.into(),
        })
    };
    if body.api_version != API_VERSION {
        return usage("unsupported api_version");
    }
    if body.command.first().is_none_or(String::is_empty) {
        return usage("a service needs a command after `--`");
    }
    if body.name.trim().is_empty() {
        return usage("--name must not be empty");
    }
    if !body.cwd.is_absolute() || !body.cwd.is_dir() {
        return Err(AppError::Usage {
            message: format!("--cwd {} is not a directory", body.cwd.display()),
        });
    }
    if body.ready_timeout.is_zero() || body.max.is_zero() {
        return usage("--ready-timeout and --max must be longer than zero");
    }
    body.readiness.validate()
}

/// `GET /v1/services` query
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    /// Only this owner's services
    owner: Option<ThreadId>,
    /// Ended services too
    #[serde(default)]
    ended: bool,
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ServicesResponse>, AppError> {
    let records = call(&state.store, |reply| StoreMsg::ListServices {
        owner: query.owner,
        ended: query.ended,
        reply,
    })
    .await?;
    Ok(Json(ServicesResponse {
        api_version: API_VERSION,
        services: records
            .iter()
            .map(|record| record.view(state.home.service_paths(record.service.id).output))
            .collect(),
    }))
}

async fn show(
    State(state): State<AppState>,
    Path(id): Path<ServiceId>,
) -> Result<Json<Value>, AppError> {
    Ok(Json(view(&state, require(&state, id).await?)))
}

/// `GET /v1/services/{id}/log` query
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LogQuery {
    tail: Option<usize>,
}

const DEFAULT_LOG_TAIL: usize = 200;

async fn log(
    State(state): State<AppState>,
    Path(id): Path<ServiceId>,
    Query(query): Query<LogQuery>,
) -> Result<Json<Value>, AppError> {
    require(&state, id).await?;
    let paths = state.home.service_paths(id);
    // a service can log for hours, so a request without a tail still gets a
    // bounded answer rather than the whole file in daemon memory
    let tail = query.tail.unwrap_or(DEFAULT_LOG_TAIL);
    let output = tokio::task::spawn_blocking(move || paths.read_output(Some(tail)))
        .await
        .map_err(|error| AppError::Internal {
            message: format!("read service log join: {error}"),
        })??;
    let (log, truncated) = match output {
        Some(output) => (output.text, output.truncated),
        // retention may have pruned the run between the check and the read
        None => {
            require(&state, id).await?;
            (String::new(), false)
        }
    };
    Ok(Json(json!({
        "api_version": API_VERSION,
        "id": id,
        "log": log,
        "truncated": truncated,
    })))
}

/// Ask a service to stop; stopping an ended one changes nothing
///
/// A standing service is refused: the daemon would only start it again
async fn stop(
    State(state): State<AppState>,
    Path(id): Path<ServiceId>,
) -> Result<Json<Value>, AppError> {
    let record = require(&state, id).await?;
    if let Some(standing) = record.service.standing() {
        let name = &standing.name;
        return Err(AppError::Usage {
            message: format!(
                "service {id} is the standing service {name}, which the daemon keeps running while config.toml declares it; remove [services.{name}] from config.toml and restart the daemon to stop it"
            ),
        });
    }
    if record.is_live() {
        request_stop(&state, id, StopRequest::Stopped).await?;
    }
    Ok(Json(view(&state, require(&state, id).await?)))
}

async fn standing_list(State(state): State<AppState>) -> Result<Json<StandingResponse>, AppError> {
    Ok(Json(StandingResponse {
        api_version: API_VERSION,
        services: standing::views(&state).await?,
    }))
}

async fn require(state: &AppState, id: ServiceId) -> Result<ServiceRecord, AppError> {
    call(&state.store, |reply| StoreMsg::GetService { id, reply })
        .await?
        .ok_or(AppError::ServiceNotFound { service: id })
}

fn view(state: &AppState, record: ServiceRecord) -> Value {
    let output = state.home.service_paths(record.service.id).output;
    let mut value = json!(record.view(output));
    if let Some(object) = value.as_object_mut() {
        object.insert("api_version".into(), API_VERSION.into());
    }
    value
}

/// Record a stop request and tell the worker
///
/// A worker not spawned yet reads the request when it starts. One that holds
/// no lock any more is gone, so the service ends here, as the request says
pub(super) async fn request_stop(
    state: &AppState,
    id: ServiceId,
    request: StopRequest,
) -> Result<(), AppError> {
    let record = call(&state.store, |reply| StoreMsg::RequestServiceStop {
        id,
        request,
        reply,
    })
    .await?;
    if !record.is_live() {
        return Ok(());
    }
    let Some(pid) = record.worker_pid else {
        return Ok(());
    };
    if !worker_alive(state, id) {
        end_lost(state, &record).await;
        return Ok(());
    }
    // the worker forwards the stop to the service's own process group
    if let Err(error) = kill(Pid::from_raw(pid), Signal::SIGTERM) {
        warn!(%id, pid, "SIGTERM service worker: {error}");
    }
    Ok(())
}

/// Whether the service's worker still holds its lock
pub(super) fn worker_alive(state: &AppState, id: ServiceId) -> bool {
    let lock = state.home.service_paths(id).runner_lock;
    // a worker is spawned only after its lock file exists, so with none there
    // never was one; a path that cannot be checked falls to the lock below
    if matches!(lock.try_exists(), Ok(false)) {
        return false;
    }
    match home::flock_exclusive(&lock, LockMode::NonBlocking) {
        Err(AppError::LockHeld { .. }) => true,
        Ok(_) => false,
        Err(error) => {
            // unable to tell, so the worker is left to end the service itself
            warn!(%id, "service worker lock: {error}");
            true
        }
    }
}

/// End a service whose worker vanished, and stop what is left of it
///
/// A recorded stop request still decides the end, so a service stopped while
/// its worker died sends no event. The process group is signalled only while
/// its leader keeps the identity the worker recorded, so a reused process id
/// is never hit
pub(super) async fn end_lost(state: &AppState, record: &ServiceRecord) {
    let id = record.service.id;
    let ending = Ending {
        end: ServiceEnd::Lost,
        exit: None,
        detail: Some("its service-run worker ended without recording how the service ended".into()),
        at: Utc::now(),
    };
    match call(&state.store, |reply| StoreMsg::EndService {
        id,
        ending,
        reply,
    })
    .await
    {
        Ok(true) => info!(%id, "service worker lost"),
        Ok(false) => return,
        Err(error) => {
            warn!(%id, "end lost service: {error}");
            return;
        }
    }
    let Some(child) = record.child else {
        return;
    };
    if cleanup::process_identity(child.pid).ok() == Some(child) {
        tokio::spawn(runner::cleanup_process_group(child.pid.as_raw()));
    }
}

/// End services whose worker vanished, for as long as the daemon runs
///
/// It also covers a daemon restart: services keep running under their
/// workers, and only those whose worker is gone are ended. Sleeps on store
/// changes while no live services exist instead of polling every 2 seconds
pub(super) async fn run(state: AppState) {
    run_with_observer(state, |_| {}).await;
}

async fn run_with_observer(state: AppState, mut on_pass: impl FnMut(bool)) {
    let changes = StoreChanges::subscribe(&state.store).await;
    let mut active_ticks: Option<Interval> = None;
    loop {
        if let Some(ticks) = &mut active_ticks {
            // while live services exist, cap liveness scans to the 2s cadence
            // so unrelated store writes do not trigger extra lock checks
            ticks.tick().await;
        } else {
            changes.changed_or(None).await;
        }
        let started = Instant::now();
        let has_live = match liveness_pass(&state).await {
            Ok(has_live) => {
                on_pass(has_live);
                has_live
            }
            Err(error) => {
                warn!("service liveness check: {error}");
                true
            }
        };
        if has_live {
            active_ticks.get_or_insert_with(|| {
                let mut ticks =
                    tokio::time::interval_at(started + LIVENESS_INTERVAL, LIVENESS_INTERVAL);
                ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
                ticks
            });
        } else {
            active_ticks = None;
        }
    }
}

/// Check live services' workers once, returning whether any live services existed
async fn liveness_pass(state: &AppState) -> Result<bool, AppError> {
    let records = call(&state.store, |reply| StoreMsg::ListServices {
        owner: None,
        ended: false,
        reply,
    })
    .await?;
    // a row without a worker is still being started by its route
    for record in records.iter().filter(|record| record.worker_pid.is_some()) {
        if !worker_alive(state, record.service.id) {
            end_lost(state, record).await;
        }
    }
    Ok(!records.is_empty())
}

/// What the owner scan remembers between runs: scans in a row that found a
/// service's owner gone
#[derive(Debug, Default)]
pub(crate) struct OwnerMemory {
    gone: HashMap<ServiceId, u8>,
}

/// Stop every live service whose owner's T3 thread is archived, settled, or
/// done with its delegated task, or gone for [`GONE_SCANS`] scans in a row
///
/// Runs in the same loop as the thread watch scan. An owner outside T3, such
/// as a terminal session, cannot be followed, so its services end only by
/// `service stop`, `--max`, or exiting
pub(crate) async fn scan(state: &AppState, memory: &mut OwnerMemory) {
    let records = match call(&state.store, |reply| StoreMsg::ListServices {
        owner: None,
        ended: false,
        reply,
    })
    .await
    {
        Ok(records) => records,
        Err(error) => {
            warn!("service owner scan: {error}");
            return;
        }
    };
    // a standing service has no owner to follow, so it is never in the scan
    let records: Vec<(ServiceId, Owned)> = records
        .into_iter()
        .filter(|record| record.stop_request.is_none())
        .filter_map(|record| {
            let owned = record.service.owned()?;
            (!owned.owner.is_detached()).then(|| (record.service.id, owned.clone()))
        })
        .collect();
    let live: HashSet<_> = records.iter().map(|(id, _)| *id).collect();
    memory.gone.retain(|id, _| live.contains(id));
    if records.is_empty() {
        return;
    }

    let mut references: Vec<String> = Vec::new();
    for (_, owned) in &records {
        let reference = reference(owned);
        if !references.contains(&reference) {
            references.push(reference);
        }
    }
    let local = state.machine.identity.machine;
    let found = match find_on(state, local, references.clone()).await {
        Ok(found) => found,
        Err(message) => {
            // a scan that cannot look breaks a run of scans that found an owner gone
            debug!("service owner scan cannot read threads: {message}");
            memory.gone.clear();
            return;
        }
    };
    let found: HashMap<_, _> = references.into_iter().zip(found).collect();

    for (id, owned) in records {
        let matches = found.get(&reference(&owned)).map_or(&[][..], Vec::as_slice);
        let done = match owner_seen(owned.owner_t3.as_deref(), matches) {
            CallerSeen::Untracked => false,
            CallerSeen::Gone => {
                let count = memory.gone.entry(id).or_default();
                *count = count.saturating_add(1);
                *count >= GONE_SCANS
            }
            CallerSeen::T3(thread) => {
                memory.gone.remove(&id);
                thread.state == ThreadState::Archived || thread.done()
            }
        };
        if !done {
            continue;
        }
        info!(%id, owner = %owned.owner, "Stopping service of a finished thread");
        if let Err(error) = request_stop(state, id, StopRequest::OwnerDone).await {
            warn!(%id, "stop service of a finished thread: {error}");
        }
    }
}

fn reference(owned: &Owned) -> String {
    owner_reference(owned.owner, owned.owner_t3.as_deref())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use chrono::Utc;
    use ractor::Actor;
    use tempfile::tempdir;
    use tokio::sync::watch;

    use super::run_with_observer;
    use crate::config::MemoryConfig;
    use crate::daemon::actors::memory::MemoryLimits;
    use crate::daemon::actors::{StoreMsg, SupervisorActor, SupervisorArgs, SupervisorMsg, call};
    use crate::daemon::{AppState, DaemonLocks, message_receiver, retention, standing, temporary};
    use crate::domain::{TaskEnv, ThreadId};
    use crate::files::StreamSlots;
    use crate::fleet::FleetState;
    use crate::fleet::directory::LocalMachine;
    use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
    use crate::home::Home;
    use crate::machine::{LocalIdentity, MachineName};
    use crate::power::Presence;
    use crate::retention::RetentionConfig;
    use crate::service::{Owned, Readiness, Service, ServiceEnd, ServiceId, ServiceKind};
    use crate::submission::{CallbackContext, CallbackExecutable};

    #[tokio::test]
    async fn liveness_loop_sleeps_when_idle_and_wakes_on_service_start() {
        let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();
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
            store: store.clone(),
            supervisor: supervisor.clone(),
            web: None,
            content: None,
            content_https_port: None,
            stream_slots: StreamSlots::new(),
            machine: LocalMachine {
                identity: LocalIdentity::start(&home).unwrap(),
                name: MachineName::parse("svc-test").unwrap(),
                protocol: SUPPORTED_PROTOCOLS,
            },
            fleet: FleetState::Disabled,
            presence: Presence::start(Default::default()),
            message_receiver: message_receiver::MessageReceiver::default(),
            locks: DaemonLocks::default(),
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

        let passes = Arc::new(AtomicUsize::new(0));
        let last_live = Arc::new(AtomicBool::new(false));
        let passes_ref = Arc::clone(&passes);
        let live_ref = Arc::clone(&last_live);
        let loop_task = tokio::spawn(run_with_observer(state.clone(), move |has_live| {
            live_ref.store(has_live, Ordering::SeqCst);
            passes_ref.fetch_add(1, Ordering::SeqCst);
        }));

        // startup runs one pass and then sleeps without ticking every 2 seconds
        tokio::time::timeout(Duration::from_secs(2), async {
            while passes.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(2300)).await;
        assert_eq!(
            passes.load(Ordering::SeqCst),
            1,
            "idle loop ticked on 2s cadence"
        );

        // inserting a live service wakes the loop immediately via StoreChanges
        let id = ServiceId::new();
        let service = Service {
            id,
            name: "ephemeral".into(),
            cwd: dir.path().to_path_buf(),
            command: vec!["sleep".into(), "60".into()],
            readiness: Readiness::Spawned,
            ready_timeout: Duration::from_secs(5),
            created_at: Utc::now(),
            kind: ServiceKind::Owned(Owned {
                owner: ThreadId::DETACHED,
                owner_t3: None,
                callback: CallbackContext {
                    env: TaskEnv {
                        path: "/bin".into(),
                        home: dir.path().display().to_string(),
                    },
                    cwd: dir.path().to_path_buf(),
                    codex: CallbackExecutable::Unavailable {
                        reason: "unused".into(),
                    },
                },
                max: Duration::from_secs(60),
            }),
        };
        call(&store, |reply| StoreMsg::InsertService {
            service: Box::new(service),
            reply,
        })
        .await
        .unwrap();
        call(&store, |reply| StoreMsg::SetServiceWorker {
            id,
            pid: 999_999,
            reply,
        })
        .await
        .unwrap();

        // with no held worker lock, the woken liveness loop ends the service as Lost
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let record = call(&store, |reply| StoreMsg::GetService { id, reply })
                    .await
                    .unwrap()
                    .unwrap();
                if matches!(record.ending, Some(ending) if ending.end == ServiceEnd::Lost) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap();

        // wait until the liveness loop sees zero live services and drops back to idle
        tokio::time::timeout(Duration::from_secs(3), async {
            while last_live.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap();

        // while a live service holds its lock, unrelated store writes must not
        // accelerate liveness scans past the 2s cadence
        let live_id = ServiceId::new();
        let live_paths = home.service_paths(live_id);
        std::fs::create_dir_all(&live_paths.dir).unwrap();
        let _live_lock = crate::home::flock_exclusive(
            &live_paths.runner_lock,
            crate::home::LockMode::NonBlocking,
        )
        .unwrap();
        let live_service = Service {
            id: live_id,
            name: "steady".into(),
            cwd: dir.path().to_path_buf(),
            command: vec!["sleep".into(), "60".into()],
            readiness: Readiness::Spawned,
            ready_timeout: Duration::from_secs(5),
            created_at: Utc::now(),
            kind: ServiceKind::Owned(Owned {
                owner: ThreadId::DETACHED,
                owner_t3: None,
                callback: CallbackContext {
                    env: TaskEnv {
                        path: "/bin".into(),
                        home: dir.path().display().to_string(),
                    },
                    cwd: dir.path().to_path_buf(),
                    codex: CallbackExecutable::Unavailable {
                        reason: "unused".into(),
                    },
                },
                max: Duration::from_secs(60),
            }),
        };
        call(&store, |reply| StoreMsg::InsertService {
            service: Box::new(live_service),
            reply,
        })
        .await
        .unwrap();
        call(&store, |reply| StoreMsg::SetServiceWorker {
            id: live_id,
            pid: 999_998,
            reply,
        })
        .await
        .unwrap();
        // wait until the liveness loop explicitly observes the live service
        tokio::time::timeout(Duration::from_secs(3), async {
            while !last_live.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap();
        let before_writes = passes.load(Ordering::SeqCst);
        for _ in 0..10 {
            call(&store, |reply| StoreMsg::SetServiceWorker {
                id: live_id,
                pid: 999_998,
                reply,
            })
            .await
            .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            passes.load(Ordering::SeqCst),
            before_writes,
            "unrelated store writes accelerated liveness scans"
        );

        // end the live service and verify the loop returns to idle sleep
        call(&store, |reply| StoreMsg::EndService {
            id: live_id,
            ending: crate::service::Ending {
                end: ServiceEnd::Stopped,
                exit: None,
                detail: None,
                at: Utc::now(),
            },
            reply,
        })
        .await
        .unwrap();
        // allow the next 2s tick to observe zero live services and drop the interval
        tokio::time::sleep(Duration::from_millis(2400)).await;
        let settled = passes.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(2300)).await;
        assert_eq!(passes.load(Ordering::SeqCst), settled);

        loop_task.abort();
        supervisor.stop(None);
        sup_handle.await.unwrap();
    }
}
