//! Serve: daemon lock, socket, actors, shutdown

pub mod actors;
pub mod api;
mod bundles;
mod cancel_delivery;
mod chains;
mod child_requests;
mod child_threads;
pub mod ci_api;
pub(crate) mod ci_gauge;
pub mod cluster;
pub(crate) mod compaction_log;
pub mod content;
pub mod context_threads;
mod dependencies;
pub mod event_sender;
pub mod fleet_api;
pub mod fleet_link;
pub mod fleet_queues;
pub mod fleet_tasks;
pub mod fleet_view;
mod gpu_idle;
pub(crate) mod idle_compaction;
mod inspection;
mod keyed_locks;
mod lease_guard;
mod local_submit;
pub(crate) mod message_receiver;
pub(crate) mod message_sender;
mod origin_submit;
mod peer_read;
pub mod pools;
pub mod queue_api;
pub(crate) mod retention;
mod service_api;
mod standing;
pub mod t3_launch;
mod t3_watch;
mod temporary;
pub mod thread_api;
mod thread_control;
mod thread_detach;
mod thread_titles;
pub mod usage_api;
mod wait_api;
pub mod web;

use std::collections::BTreeMap;
use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ractor::{Actor, ActorRef};
use tokio::net::{TcpListener, UnixListener};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::config::Config;
use crate::daemon::actors::{
    StoreMsg, SupervisorActor, SupervisorArgs, SupervisorMsg, WaiterRegistry, call,
};
use crate::daemon::keyed_locks::KeyedLocks;
use crate::daemon::web::WebListen;
use crate::domain::TaskId;
use crate::error::AppError;
use crate::files::StreamSlots;
use crate::fleet::FleetState;
use crate::fleet::address::MachineAddress;
use crate::fleet::directory::LocalMachine;
use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
use crate::fleet::runtime::{FleetRuntime, FleetStart, RuntimeTimings};
use crate::home::{Home, LockMode, chmod_600, flock_exclusive};
use crate::machine::LocalIdentity;
use crate::notify::Notifier;
use crate::power::Presence;
use crate::submission::RequestId;
use crate::thread_title::TitleSources;

/// Axum state: actor refs plus immutable path config
#[derive(Clone)]
pub struct AppState {
    /// State directory (immutable layout)
    pub home: Home,
    /// Store actor for durable reads and writes
    pub(crate) store: ActorRef<StoreMsg>,
    /// Supervisor: owns the task lifecycle
    pub(crate) supervisor: ActorRef<SupervisorMsg>,
    /// Address the dashboard listener bound, or `None` when it is off or the
    /// bind failed
    pub web: Option<SocketAddr>,
    /// Content-origin port on the same host as the dashboard, when bound
    pub content: Option<SocketAddr>,
    /// Port where an HTTPS proxy fronts the content origin, from
    /// `dashboard.content_https_port`
    pub content_https_port: Option<u16>,
    /// Concurrent raw-file stream permits
    pub stream_slots: StreamSlots,
    /// Stable machine UUID, this boot's UUID, name, and protocol range
    pub machine: LocalMachine,
    /// Fleet runtime handle when `fleet.enabled` is true
    pub fleet: FleetState,
    /// Whether this host takes a task that waited for it now
    pub presence: Presence,
    /// Daemon-owned serializer for direct-message queue attempts
    pub(crate) message_receiver: message_receiver::MessageReceiver,
    /// Per-key locks that serialize idempotent daemon sections
    pub(crate) locks: DaemonLocks,
    /// Agent stores that name the threads on this machine, when `HOME` is known
    pub thread_titles: Option<TitleSources>,
    /// Connected `homebased wait` streams, shared with the callback actor
    pub(crate) waiters: WaiterRegistry,
    /// Flips to `true` when the daemon starts shutting down; open streams end then
    pub(crate) shutdown: watch::Receiver<bool>,
    /// CI admission and checkout settings from config.toml
    pub ci: crate::queue::ci::CiConfig,
    /// Owner of host memory admission, shared with the queue actor
    pub(crate) memory: ActorRef<actors::memory::MemoryMsg>,
    /// Memory bar and gauge, for refusing a peak at submit
    pub(crate) memory_limits: actors::memory::MemoryLimits,
    /// Retention settings and the lock that runs one pass at a time
    pub(crate) retention: retention::Retention,
    /// How this daemon reaches cloudlease, when it coordinates pools
    pub pools: Option<crate::config::PoolsConfig>,
    /// This daemon's end of the Fleet link, when `[fleet.iroh]` is set
    pub(crate) fleet_link: Option<fleet_link::FleetLink>,
    /// This machine's lease, when it is a temporary machine
    pub(crate) temporary: temporary::Member,
    /// Standing services config.toml declared when the daemon started
    pub(crate) standing: standing::StandingServices,
}

/// Per-key locks this daemon holds while it resolves or sends one saved route
///
/// Each field is a separate key space. A section reads its saved state, decides,
/// and saves or sends while it holds the key, so a concurrent retry of the same
/// key observes the result instead of racing it
#[derive(Clone, Default)]
pub(crate) struct DaemonLocks {
    /// Job submissions, by stable job identity
    pub(crate) job_submissions: KeyedLocks<crate::queue::JobId>,
    /// Origin-side remote task submissions, by caller request
    pub(crate) origin_submissions: KeyedLocks<RequestId>,
    /// Origin-side cancellation intents, by task
    pub(crate) cancellation_intents: KeyedLocks<TaskId>,
    /// Joins of temporary machines, by pool slot
    pub(crate) pool_joins: KeyedLocks<crate::pool::SlotId>,
    /// A coordinator's bundle making, by pool, since a pool's mirror takes
    /// one fetch at a time
    pub(crate) pool_bundles: KeyedLocks<crate::pool::PoolName>,
    /// A temporary machine's bundle downloads, by commit
    pub(crate) bundle_fetches: KeyedLocks<crate::queue::ci::CommitId>,
}

/// Where slot clones get CI commits: a temporary machine has no git
/// credentials, so it gets them from its coordinator's bundles through this
/// executable
fn commit_origin(temporary: bool) -> Result<crate::queue::ci::CommitOrigin, AppError> {
    let from = if temporary {
        crate::queue::ci::CommitFrom::Coordinator
    } else {
        crate::queue::ci::CommitFrom::Remote
    };
    Ok(crate::queue::ci::CommitOrigin {
        from,
        program: std::env::current_exe()?,
    })
}

/// Hold `daemon.lock`, bind the socket and optional dashboard port, start
/// actors, start fleet discovery when enabled, serve until SIGTERM
pub async fn serve(home: Home, web_listen: WebListen, config: Config) -> Result<(), AppError> {
    home.ensure()?;
    let _daemon_lock = acquire_daemon_lock(&home)?;
    // held until serve returns, so the host stays awake exactly while this
    // daemon runs
    let _awake = config.sleep.apply();
    #[cfg(target_os = "linux")]
    keep_task_oom_kills_from_the_daemon(&home).await;
    // the lock is held, so no earlier boot of this installation is still serving
    let machine = LocalMachine {
        identity: LocalIdentity::start(&home)?,
        name: config.machine_name().0,
        protocol: SUPPORTED_PROTOCOLS,
    };
    let sock = home.sock_path();
    if sock.exists() {
        std::fs::remove_file(&sock)?;
    }
    let listener = UnixListener::bind(&sock).map_err(|err| AppError::Internal {
        message: format!("bind {}: {err}", sock.display()),
    })?;
    chmod_600(&sock)?;
    // bind before the actors start so `/v1/status` can report the real port
    let web_listener = web::bind(web_listen).await;
    let web_addr = web_listener.as_ref().and_then(bound_addr);
    let (content_listener, content_addr) = match web_addr {
        Some(addr) => match content::bind(addr, config.dashboard.content_port).await {
            Some((listener, bound)) => (Some(listener), Some(bound)),
            None => (None, None),
        },
        None => (None, None),
    };
    let notifier = Notifier::from_config(&config).map(Arc::new);
    let (retention, retention_requests) = retention::Retention::new(config.retention);
    let memory_limits = actors::memory::MemoryLimits::new(&config.memory);
    let supervisor_args = SupervisorArgs::new(
        home.clone(),
        std::env::var(crate::domain::AgentKind::Codex.binary_env()).ok(),
    )
    .with_notifications(notifier.clone(), machine.name.to_string())
    .with_queue_thresholds(config.resource.notify_blocked_after)
    .with_ci(config.ci.clone())
    .with_commits(commit_origin(config.temporary.is_some())?)
    .with_memory(memory_limits.clone());
    let (supervisor, handle) = SupervisorActor::spawn(None, SupervisorActor, supervisor_args)
        .await
        .map_err(|err| AppError::Internal {
            message: format!("spawn supervisor: {err}"),
        })?;
    let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply }).await?;
    let waiters = call(&supervisor, |reply| SupervisorMsg::GetWaiters { reply }).await?;
    let memory = call(&supervisor, |reply| SupervisorMsg::GetMemory { reply }).await?;
    let iroh = config
        .fleet_settings()
        .and_then(|settings| settings.iroh.as_ref());
    let link = match iroh {
        // only a pool coordinator lets ids with no grant enroll
        Some(iroh) => {
            Some(fleet_link::FleetLink::start(&home, iroh, config.pools.is_some()).await?)
        }
        None => None,
    };
    // the Fleet's directory starts with the link's forwarders among its
    // configured addresses, so they exist first
    let link_forwarders = match (&link, config.fleet_settings()) {
        (Some(link), Some(settings)) => link.allow_fleet(settings).await?,
        _ => BTreeMap::new(),
    };
    let fleet_runtime = start_fleet(&home, &config, &machine, web_addr, link_forwarders);
    let fleet = fleet_runtime
        .as_ref()
        .map_or(FleetState::Disabled, |runtime| {
            FleetState::Enabled(runtime.handle())
        });
    compaction_log::set_default(home.compaction_log_path());
    // listeners and open `homebased wait` streams share one shutdown
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = AppState {
        home: home.clone(),
        store,
        supervisor: supervisor.clone(),
        web: web_addr,
        content: content_addr,
        content_https_port: config.dashboard.content_https_port,
        stream_slots: StreamSlots::new(),
        machine,
        fleet,
        presence: Presence::start(config.waiting_tasks),
        message_receiver: message_receiver::MessageReceiver::default(),
        locks: DaemonLocks::default(),
        thread_titles: TitleSources::from_env(),
        waiters,
        shutdown: shutdown_rx.clone(),
        ci: config.ci.clone(),
        memory,
        memory_limits,
        retention,
        pools: config.pools.clone(),
        fleet_link: link.clone(),
        temporary: temporary::Member::new(config.temporary.is_some()),
        standing: standing::StandingServices::new(&config.services),
    };
    let sender = tokio::spawn(event_sender::run(
        state.store.clone(),
        state.supervisor.clone(),
        state.machine.identity.machine,
        state.fleet.clone(),
    ));
    let job_events = tokio::spawn(event_sender::jobs::run(state.clone()));
    let watch_events = tokio::spawn(event_sender::watches::run(state.clone()));
    let service_events = tokio::spawn(event_sender::services::run(state.clone()));
    let service_liveness = tokio::spawn(service_api::run(state.clone()));
    let standing_services = tokio::spawn(standing::run(state.clone(), notifier.clone()));
    let recovery = tokio::spawn(origin_submit::run(state.clone()));
    let dependency_release = tokio::spawn(dependencies::run(state.clone()));
    let cancellation = tokio::spawn(cancel_delivery::run(state.clone()));
    let lease_guard = tokio::spawn(lease_guard::run(
        state.store.clone(),
        state.machine.identity.machine,
        config.resource.lease_guard.clone(),
        notifier.clone(),
    ));
    let t3_watcher = tokio::spawn(t3_watch::run(notifier, state.machine.name.to_string()));
    let idle_compactor = tokio::spawn(idle_compaction::run(state.clone()));
    let gpu_idle_watcher = tokio::spawn(gpu_idle::run(
        state.store.clone(),
        home.clone(),
        state.machine.identity.machine,
        config.resource.gpu_idle.clone(),
    ));
    let hold_sweep = tokio::spawn(end_leftover_holds());
    let retention_timer = tokio::spawn(retention::run(state.clone(), retention_requests));
    let pool_reconciler = tokio::spawn(pools::run(state.clone()));
    let link_server = link
        .clone()
        .map(|link| tokio::spawn(fleet_link::serve(state.clone(), link)));
    if let (Some(link), Some(settings)) = (&link, config.fleet_settings()) {
        link.dial_fleet(&state, settings);
    }
    let temporary_member = config
        .temporary
        .clone()
        .map(|temporary| tokio::spawn(temporary::run(state.clone(), temporary)));
    // a blocking task cannot be aborted, so shutdown sets this flag instead
    let usage_backfill_stop = Arc::new(AtomicBool::new(false));
    tokio::task::spawn_blocking({
        let home = home.clone();
        let stop = usage_backfill_stop.clone();
        move || match crate::usage::backfill(&home, &stop) {
            Ok(0) => {}
            Ok(read) => info!(read, "backfilled task usage"),
            Err(err) => warn!("backfill task usage: {err}"),
        }
    });
    // the signal task flips the flag once
    tokio::spawn(async move {
        shutdown_signal().await;
        // a send error means both servers already stopped
        let _ = shutdown_tx.send(true);
    });
    let socket_serve = axum::serve(listener, api::socket_router(state.clone()))
        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx.clone()));
    let web_serve = serve_web(web_listener, state.clone(), shutdown_rx.clone());
    let content_serve = serve_content(content_listener, content_addr, state, shutdown_rx);
    let web_url = web_addr.map(web::url_for);
    info!(
        sock = %sock.display(),
        web = web_url.as_deref().unwrap_or("off"),
        content = content_addr.map(|addr| addr.to_string()).as_deref().unwrap_or("off"),
        "homebased listening"
    );
    let mut handle = handle;
    // a supervisor that ends on its own lost the store or the callback actor;
    // there is no recovery, so stop serving and exit non-zero (DEC-20)
    let supervisor_died = tokio::select! {
        result = async {
            let (socket_result, (), ()) = tokio::join!(socket_serve, web_serve, content_serve);
            socket_result
        } => {
            result.map_err(|err| AppError::Internal {
                message: format!("serve: {err}"),
            })?;
            false
        }
        _ = &mut handle => true,
    };
    if let Some(runtime) = fleet_runtime {
        runtime.shutdown().await;
    }
    sender.abort();
    job_events.abort();
    watch_events.abort();
    service_events.abort();
    service_liveness.abort();
    standing_services.abort();
    recovery.abort();
    dependency_release.abort();
    cancellation.abort();
    t3_watcher.abort();
    idle_compactor.abort();
    gpu_idle_watcher.abort();
    lease_guard.abort();
    hold_sweep.abort();
    retention_timer.abort();
    pool_reconciler.abort();
    if let Some(server) = link_server {
        server.abort();
    }
    if let Some(link) = &link {
        link.close().await;
    }
    if let Some(member) = temporary_member {
        member.abort();
    }
    usage_backfill_stop.store(true, Ordering::Relaxed);
    if !supervisor_died {
        supervisor.stop(None);
        if let Err(err) = handle.await {
            warn!("supervisor shutdown: {err}");
        }
    }
    if sock.exists()
        && let Err(err) = std::fs::remove_file(&sock)
    {
        warn!(sock = %sock.display(), "remove socket: {err}");
    }
    if supervisor_died {
        return Err(AppError::Internal {
            message: "daemon supervisor stopped; see the logged actor failure".into(),
        });
    }
    info!("serve stopped");
    Ok(())
}

/// Start fleet discovery in the background when the config enables it. A
/// fleet failure never stops the daemon: local tasks keep working and the
/// cluster routes stay absent
/// End the T3 placeholders that releases with `--hold` left, retrying until it works
///
/// A placeholder blocks the events and messages queued behind it. Each try
/// reads T3's state again, so the loop also ends once a T3 restart cancels them
async fn end_leftover_holds() {
    const RETRY: std::time::Duration = std::time::Duration::from_secs(30);
    let mut warned = false;
    loop {
        let ended = tokio::task::spawn_blocking(|| {
            crate::t3::end_leftover_holds(&crate::t3::T3Env::from_env())
        })
        .await;
        match ended {
            Ok(Ok(0)) => return,
            Ok(Ok(ended)) => {
                info!(ended, "ended leftover T3 hold placeholders");
                return;
            }
            // one warning is enough while T3 stays unreachable
            Ok(Err(err)) if warned => debug!("end leftover T3 hold placeholders: {err}"),
            Ok(Err(err)) => {
                warn!("end leftover T3 hold placeholders, retrying: {err}");
                warned = true;
            }
            Err(err) => {
                warn!("end leftover T3 hold placeholders join: {err}");
                return;
            }
        }
        tokio::time::sleep(RETRY).await;
    }
}

fn start_fleet(
    home: &Home,
    config: &Config,
    machine: &LocalMachine,
    listener: Option<SocketAddr>,
    link_forwarders: BTreeMap<iroh::EndpointId, MachineAddress>,
) -> Option<FleetRuntime> {
    let settings = config.fleet_settings()?;
    if listener.is_none() {
        warn!("fleet is enabled but the TCP listener is off; peers cannot reach this machine");
    }
    crate::fleet::runtime::log_start(machine, listener);
    let start = FleetStart {
        local: machine.clone(),
        settings: settings.clone(),
        link_forwarders,
        listener,
        peers_path: home.fleet_peers_path(),
        dashboard_url: config.dashboard.https_url.clone(),
        timings: RuntimeTimings::default(),
    };
    FleetRuntime::start(start)
        .map_err(|err| warn!("fleet disabled for this run: {err}"))
        .ok()
}

/// Address a bound listener is reachable on. A listener with no readable
/// address cannot be advertised, so the dashboard URL stays `null`
fn bound_addr(listener: &TcpListener) -> Option<SocketAddr> {
    match listener.local_addr() {
        Ok(addr) => Some(addr),
        Err(err) => {
            warn!("dashboard local address unavailable: {err}");
            None
        }
    }
}

/// Serve the dashboard until shutdown. Its failure is never the daemon's:
/// the socket API and the supervisor keep running
async fn serve_web(
    listener: Option<TcpListener>,
    state: AppState,
    shutdown: watch::Receiver<bool>,
) {
    let Some(listener) = listener else {
        return;
    };
    let Some(addr) = state.web else {
        return;
    };
    let serve = axum::serve(listener, web::router(state, addr))
        .with_graceful_shutdown(wait_for_shutdown(shutdown));
    if let Err(err) = serve.await {
        warn!("dashboard listener stopped: {err}");
    }
}

/// Serve raw file content on a separate origin. Failure is non-fatal
async fn serve_content(
    listener: Option<TcpListener>,
    addr: Option<SocketAddr>,
    state: AppState,
    shutdown: watch::Receiver<bool>,
) {
    let Some(listener) = listener else {
        return;
    };
    let Some(addr) = addr else {
        return;
    };
    let serve = axum::serve(
        listener,
        content::router(state, addr).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(wait_for_shutdown(shutdown));
    if let Err(err) = serve.await {
        warn!("content listener stopped: {err}");
    }
}

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    // a closed channel means the signal task is gone, which only happens at
    // process exit; treating it as shutdown is correct either way
    let _ = shutdown.wait_for(|requested| *requested).await;
}

/// Repair the installed unit's `OOMPolicy` when that unit serves this home
///
/// Bounded, so a hung `systemctl` delays startup by at most a few seconds
#[cfg(target_os = "linux")]
async fn keep_task_oom_kills_from_the_daemon(home: &Home) {
    if !matches!(
        crate::install::inspect_host_unit(home),
        Ok(crate::install::HostUnitState::SelectedHome)
    ) {
        return;
    }
    let check =
        tokio::task::spawn_blocking(crate::install::systemd::keep_task_oom_kills_from_the_daemon);
    if tokio::time::timeout(std::time::Duration::from_secs(10), check)
        .await
        .is_err()
    {
        warn!("OOMPolicy check still running after 10s; starting without it");
    }
}

fn acquire_daemon_lock(home: &Home) -> Result<File, AppError> {
    flock_exclusive(&home.daemon_lock_path(), LockMode::NonBlocking).map_err(|err| match err {
        AppError::LockHeld { .. } => AppError::DaemonAlreadyRunning,
        other => other,
    })
}

async fn shutdown_signal() {
    let term = signal(SignalKind::terminate());
    match term {
        Ok(mut sigterm) => {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
        }
        Err(err) => {
            warn!("SIGTERM handler unavailable: {err}");
            // a ctrl_c error leaves no way to wait for shutdown; fall through
            if let Err(err) = tokio::signal::ctrl_c().await {
                warn!("ctrl_c handler unavailable: {err}");
            }
        }
    }
}
