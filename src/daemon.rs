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
pub(crate) mod keyed_locks;
mod lease_guard;
mod local_submit;
pub(crate) mod message_receiver;
pub(crate) mod message_sender;
mod origin_submit;
mod peer_read;
pub mod pools;
pub mod queue_api;
pub(crate) mod retention;
mod scheduled_messages;
mod service_api;
mod standing;
pub mod t3_launch;
mod t3_watch;
mod temporary;
#[cfg(test)]
mod test_support;
pub mod thread_api;
mod thread_control;
mod thread_detach;
mod thread_titles;
pub mod usage_api;
mod wait_api;
pub mod web;

use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ractor::{Actor, ActorRef};
use tokio::net::{TcpListener, UnixListener};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};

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
use crate::fleet::roster::Roster;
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
    /// Wall-clock time for the daemon's own decisions; see [`crate::clock`]
    pub(crate) clock: crate::clock::Clock,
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
    /// This machine's T3 state, which every read of it in the daemon shares
    /// while this holds it; reads find it by path, so nothing reads the field
    _t3_state: std::sync::Arc<crate::t3::T3State>,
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
    /// A pool endpoint stays reserved through the store write and route registration
    pub(crate) pool_endpoints: KeyedLocks<iroh::EndpointId>,
    /// A coordinator's bundle making, by pool, since a pool's mirror takes
    /// one fetch at a time
    pub(crate) pool_bundles: KeyedLocks<crate::pool::PoolName>,
    /// A temporary machine's bundle downloads, by commit
    pub(crate) bundle_fetches: KeyedLocks<crate::queue::ci::CommitId>,
    /// A coordinator's CI placement and pool sizing, by job class, so
    /// sizing never reads a placement half done
    pub(crate) ci_placement: pools::PlacementLocks,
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

/// Target soft `RLIMIT_NOFILE` so bursts of sockets, pipes, and QUIC forwarders
/// do not exhaust low OS defaults such as macOS's 256
#[cfg(unix)]
const TARGET_NOFILE: libc::rlim_t = 65_536;

/// Fallback `RLIMIT_NOFILE` matching macOS's traditional `OPEN_MAX` ceiling
/// when `setrlimit` rejects higher soft limits despite `rlim_max == RLIM_INFINITY`
#[cfg(target_os = "macos")]
const MACOS_NOFILE_FALLBACK: libc::rlim_t = 10_240;

/// Size above which the daemon's stderr log file is rotated on daemon start
const MAX_DAEMON_LOG_BYTES: u64 = 10 * 1024 * 1024;

/// Whether a supervised background loop may return cleanly on its own
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoopPolicy {
    /// Must run for the daemon's entire lifetime; any exit or panic is fatal
    Required,
    /// May finish cleanly once it has no work left; only a panic or abort is fatal
    MayFinish,
    /// May finish cleanly only after daemon shutdown has started
    UntilShutdown,
}

/// Completion tag returned by a supervised background loop
struct LoopExit {
    name: &'static str,
    policy: LoopPolicy,
}

/// Supervises background daemon loops in one `JoinSet`, mapping task ids back to
/// loop names even when a loop panics
#[derive(Default)]
struct BackgroundLoops {
    set: JoinSet<LoopExit>,
    names: HashMap<tokio::task::Id, &'static str>,
}

impl BackgroundLoops {
    fn spawn_with_policy(
        &mut self,
        name: &'static str,
        policy: LoopPolicy,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        let handle = self.set.spawn(async move {
            future.await;
            LoopExit { name, policy }
        });
        self.names.insert(handle.id(), name);
    }

    fn spawn_required(
        &mut self,
        name: &'static str,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        self.spawn_with_policy(name, LoopPolicy::Required, future);
    }

    fn spawn_may_finish(
        &mut self,
        name: &'static str,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        self.spawn_with_policy(name, LoopPolicy::MayFinish, future);
    }

    fn spawn_until_shutdown(
        &mut self,
        name: &'static str,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        self.spawn_with_policy(name, LoopPolicy::UntilShutdown, future);
    }

    /// Wait until any supervised loop panics or exits unexpectedly, ignoring
    /// clean exits allowed by each loop's [`LoopPolicy`]
    async fn next_failure(&mut self, shutdown: &watch::Receiver<bool>) -> String {
        loop {
            let Some(joined) = self.set.join_next_with_id().await else {
                // all remaining optional loops exited cleanly; keep serving until shutdown
                std::future::pending::<()>().await;
                unreachable!()
            };
            match joined {
                Ok((id, exit)) => {
                    self.names.remove(&id);
                    match exit.policy {
                        LoopPolicy::MayFinish => {
                            debug!(loop_name = exit.name, "background loop finished cleanly");
                        }
                        LoopPolicy::UntilShutdown if *shutdown.borrow() => {
                            debug!(
                                loop_name = exit.name,
                                "background loop stopped for shutdown"
                            );
                        }
                        LoopPolicy::Required | LoopPolicy::UntilShutdown => {
                            let reason = format!(
                                "daemon background loop '{}' exited unexpectedly",
                                exit.name
                            );
                            error!(loop_name = exit.name, "{reason}");
                            return reason;
                        }
                    }
                }
                Err(err) => {
                    let name = self.names.remove(&err.id()).unwrap_or("unknown");
                    let kind = if err.is_panic() {
                        "panicked"
                    } else {
                        "was cancelled"
                    };
                    let reason = format!("daemon background loop '{name}' {kind}: {err}");
                    error!(loop_name = name, "{reason}");
                    return reason;
                }
            }
        }
    }

    fn abort_all(&mut self) {
        self.set.abort_all();
    }
}

/// How the main daemon serving loop terminated
enum ServeExit {
    Shutdown,
    SupervisorDied,
    LoopFailed(String),
}

/// Hold `daemon.lock`, bind the socket and optional dashboard port, start
/// actors, start fleet discovery when enabled, serve until SIGTERM
pub async fn serve(home: Home, web_listen: WebListen, config: Config) -> Result<(), AppError> {
    #[cfg(unix)]
    raise_nofile_limit();
    home.ensure()?;
    let _daemon_lock = acquire_daemon_lock(&home)?;
    rotate_daemon_log_if_oversized(
        &crate::install::launchd::daemon_log_path(&home),
        MAX_DAEMON_LOG_BYTES,
    );
    // held until serve returns, so the host stays awake exactly while this
    // daemon runs
    let _awake = config.sleep.apply();
    // the binary that starts here owns the unit's template, whichever binary
    // ran `update`
    crate::install::refresh_host_unit(&home);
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
    #[cfg(target_os = "linux")]
    let (memory_limits, desktops) = {
        let mut limits = memory_limits;
        let owner = crate::desktop::Owner::recover(
            &home,
            machine.identity.machine,
            config.desktop.clone(),
            &mut limits,
        )
        .await?;
        (limits, owner)
    };
    let supervisor_args = SupervisorArgs::new(
        home.clone(),
        std::env::var(crate::domain::AgentKind::Codex.binary_env()).ok(),
    )
    .with_notifications(notifier.clone(), machine.name.to_string())
    .with_queue_thresholds(config.resource.notify_blocked_after)
    .with_gpu_stall(config.resource.gpu_stall.clone())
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
    let (roster, link_forwarders) = match (&link, config.fleet_settings()) {
        (Some(link), Some(settings)) if config.temporary.is_none() => {
            link.allow_fleet(
                &home,
                machine.identity.machine,
                settings,
                pools::member_endpoints(&store).await?,
            )
            .await?
        }
        _ => (Roster::default(), BTreeMap::new()),
    };
    let fleet_runtime = start_fleet(&home, &config, &machine, web_addr, link_forwarders, &roster);
    let fleet = fleet_runtime
        .as_ref()
        .map_or(FleetState::Disabled, |runtime| {
            FleetState::Enabled(runtime.handle())
        });
    compaction_log::set_default(home.compaction_log_path());
    // listeners and open `homebased wait` streams share one shutdown
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_tx = Arc::new(shutdown_tx);
    #[cfg(target_os = "linux")]
    let (desktops, desktop_loop) = desktops
        .map(|owner| owner.start(memory.clone(), store.clone(), machine.name.clone()))
        .unzip();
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
        clock: crate::clock::Clock::System,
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
        _t3_state: crate::t3::T3State::install(&crate::t3::T3Env::from_env().userdata()),
    };
    let mut loops = BackgroundLoops::default();
    #[cfg(target_os = "linux")]
    if let Some(run) = desktop_loop {
        loops.spawn_required("desktops", run);
    }
    loops.spawn_required(
        "event_sender",
        event_sender::run(
            state.store.clone(),
            state.supervisor.clone(),
            state.machine.identity.machine,
            state.fleet.clone(),
            state.clock,
        ),
    );
    loops.spawn_required("job_events", event_sender::jobs::run(state.clone()));
    loops.spawn_required("watch_events", event_sender::watches::run(state.clone()));
    loops.spawn_required("service_events", event_sender::services::run(state.clone()));
    loops.spawn_required("service_liveness", service_api::run(state.clone()));
    loops.spawn_may_finish(
        "standing_services",
        standing::run(state.clone(), notifier.clone()),
    );
    loops.spawn_required("origin_submit", origin_submit::run(state.clone()));
    loops.spawn_required("dependencies", dependencies::run(state.clone()));
    loops.spawn_required("cancel_delivery", cancel_delivery::run(state.clone()));
    if config.resource.lease_guard.enabled && cfg!(target_os = "linux") {
        loops.spawn_required(
            "lease_guard",
            lease_guard::run(
                state.store.clone(),
                state.machine.identity.machine,
                config.resource.lease_guard.clone(),
            ),
        );
    }
    loops.spawn_required(
        "t3_watch",
        t3_watch::run(notifier, state.machine.name.to_string()),
    );
    loops.spawn_required("idle_compaction", idle_compaction::run(state.clone()));
    if config.resource.gpu_idle.source != crate::queue::gpu_idle::SourceChoice::Off
        && cfg!(target_os = "linux")
    {
        loops.spawn_required(
            "gpu_idle",
            gpu_idle::run(
                state.store.clone(),
                home.clone(),
                state.machine.identity.machine,
                config.resource.gpu_idle.clone(),
            ),
        );
    }
    loops.spawn_may_finish("end_leftover_holds", end_leftover_holds());
    loops.spawn_required(
        "retention",
        retention::run(state.clone(), retention_requests),
    );
    if state.pools.is_some() {
        loops.spawn_required("pools", pools::run(state.clone()));
    }
    loops.spawn_required("scheduled_messages", scheduled_messages::run(state.clone()));
    if let Some(link) = link.clone() {
        if let Some(fleet) = state.fleet.handle()
            && config.temporary.is_none()
        {
            let probes = fleet.roster_probes();
            let (link, state) = (link.clone(), state.clone());
            loops.spawn_until_shutdown("roster_sync", async move {
                link.sync_probes(state, probes).await
            });
        }
        link.dial_fleet(&state, &roster);
        loops.spawn_until_shutdown("fleet_link", fleet_link::serve(state.clone(), link));
    }
    if let Some(temporary) = config.temporary.clone() {
        loops.spawn_may_finish("temporary", temporary::run(state.clone(), temporary));
    }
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
    let signal_shutdown = Arc::clone(&shutdown_tx);
    tokio::spawn(async move {
        shutdown_signal().await;
        // a send error means both servers already stopped
        let _ = signal_shutdown.send(true);
    });
    let loop_shutdown = shutdown_rx.clone();
    let router = api::socket_router(state.clone());
    #[cfg(target_os = "linux")]
    let router = router
        .layer(axum::Extension(desktops))
        .into_make_service_with_connect_info::<crate::desktop::Peer>();
    let socket_serve = axum::serve(listener, router)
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
    // a supervisor or required background loop that ends on its own leaves the
    // daemon degraded, so stop serving and exit non-zero for supervisor restart
    let exit = tokio::select! {
        result = async {
            let (socket_result, (), ()) = tokio::join!(socket_serve, web_serve, content_serve);
            socket_result
        } => {
            result.map_err(|err| AppError::Internal {
                message: format!("serve: {err}"),
            })?;
            ServeExit::Shutdown
        }
        _ = &mut handle => ServeExit::SupervisorDied,
        reason = loops.next_failure(&loop_shutdown) => ServeExit::LoopFailed(reason),
    };
    if !matches!(exit, ServeExit::Shutdown) {
        let _ = shutdown_tx.send(true);
    }
    if let Some(runtime) = fleet_runtime {
        runtime.shutdown().await;
    }
    loops.abort_all();
    if let Some(link) = &link {
        link.close().await;
    }
    usage_backfill_stop.store(true, Ordering::Relaxed);
    if !matches!(exit, ServeExit::SupervisorDied) {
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
    match exit {
        ServeExit::Shutdown => {
            info!("serve stopped");
            Ok(())
        }
        ServeExit::SupervisorDied => Err(AppError::Internal {
            message: "daemon supervisor stopped; see the logged actor failure".into(),
        }),
        ServeExit::LoopFailed(message) => Err(AppError::Internal { message }),
    }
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
    roster: &Roster,
) -> Option<FleetRuntime> {
    let settings = config.fleet_settings()?;
    if listener.is_none() {
        if settings.iroh.is_some() {
            info!("fleet HTTP listener is off; peers reach this machine over the iroh link only");
        } else {
            warn!("fleet is enabled but the TCP listener is off; peers cannot reach this machine");
        }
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
    FleetRuntime::start_with_roster(start, roster)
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

fn acquire_daemon_lock(home: &Home) -> Result<File, AppError> {
    flock_exclusive(&home.daemon_lock_path(), LockMode::NonBlocking).map_err(|err| match err {
        AppError::LockHeld { .. } => AppError::DaemonAlreadyRunning,
        other => other,
    })
}

/// Raise the soft `RLIMIT_NOFILE` toward [`TARGET_NOFILE`] (capped by the hard
/// limit) so bursts of sockets, pipes, and forwarders do not hit low defaults
#[cfg(unix)]
fn raise_nofile_limit() {
    let mut current = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `current` is a valid writable `libc::rlimit` struct
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut current) } != 0 {
        let error = std::io::Error::last_os_error();
        warn!("read RLIMIT_NOFILE: {error}");
        return;
    }
    let desired = target_nofile(current.rlim_cur, current.rlim_max);
    if desired <= current.rlim_cur {
        return;
    }
    let updated = libc::rlimit {
        rlim_cur: desired,
        rlim_max: current.rlim_max,
    };
    // SAFETY: `updated` is a valid initialized `libc::rlimit` struct
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const updated) } == 0 {
        debug!(
            from = current.rlim_cur,
            to = desired,
            "raised RLIMIT_NOFILE"
        );
        return;
    }
    let error = std::io::Error::last_os_error();
    // macOS can reject values above its OPEN_MAX ceiling even when rlim_max is RLIM_INFINITY
    #[cfg(target_os = "macos")]
    {
        let fallback = MACOS_NOFILE_FALLBACK.min(desired);
        if fallback > current.rlim_cur && fallback < desired {
            let macos_updated = libc::rlimit {
                rlim_cur: fallback,
                rlim_max: current.rlim_max,
            };
            // SAFETY: `macos_updated` is a valid initialized `libc::rlimit` struct
            if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const macos_updated) } == 0 {
                debug!(
                    from = current.rlim_cur,
                    to = fallback,
                    "raised RLIMIT_NOFILE"
                );
                return;
            }
        }
    }
    warn!(
        from = current.rlim_cur,
        to = desired,
        "raise RLIMIT_NOFILE: {error}"
    );
}

#[cfg(unix)]
fn target_nofile(cur: libc::rlim_t, max: libc::rlim_t) -> libc::rlim_t {
    if cur == libc::RLIM_INFINITY {
        return cur;
    }
    let cap = if max == libc::RLIM_INFINITY {
        TARGET_NOFILE
    } else {
        max.min(TARGET_NOFILE)
    };
    cur.max(cap)
}

/// Rotate an oversized daemon stderr log in place so a supervisor-opened file
/// descriptor (`launchd` `StandardErrorPath`) keeps writing to the same inode
fn rotate_daemon_log_if_oversized(path: &Path, max_bytes: u64) {
    let meta = match std::fs::metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return,
        Err(err) => {
            warn!(path = %path.display(), "stat daemon log: {err}");
            return;
        }
    };
    if meta.len() <= max_bytes {
        return;
    }
    let staging = path.with_extension("log.1.tmp");
    let backup = path.with_extension("log.1");
    if let Err(err) = std::fs::copy(path, &staging) {
        warn!(path = %path.display(), "copy oversized daemon log: {err}");
        // remove only the staging file so any prior valid backup stays intact
        let _ = std::fs::remove_file(&staging);
        return;
    }
    if let Err(err) = std::fs::rename(&staging, &backup) {
        warn!(path = %path.display(), "replace daemon log backup: {err}");
        let _ = std::fs::remove_file(&staging);
        return;
    }
    match OpenOptions::new().write(true).open(path) {
        Ok(file) => {
            if let Err(err) = file.set_len(0) {
                warn!(path = %path.display(), "truncate daemon log: {err}");
            }
        }
        Err(err) => warn!(path = %path.display(), "open daemon log for truncate: {err}"),
    }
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tempfile::tempdir;
    use tokio::sync::watch;

    use super::{BackgroundLoops, rotate_daemon_log_if_oversized};

    #[tokio::test]
    async fn background_loops_tolerate_clean_optional_exit_and_detect_panics_or_required_exits() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        // optional loop returning cleanly does not trigger failure
        let mut loops = BackgroundLoops::default();
        loops.spawn_may_finish("standing_services", async {});
        loops.spawn_required("steady", std::future::pending());
        assert!(
            tokio::time::timeout(Duration::from_millis(60), loops.next_failure(&shutdown_rx))
                .await
                .is_err(),
            "clean exit of an optional loop must not trigger daemon shutdown"
        );

        // required loop returning cleanly triggers fatal failure with its name
        loops.spawn_required("event_sender", async {});
        let reason = tokio::time::timeout(Duration::from_secs(1), loops.next_failure(&shutdown_rx))
            .await
            .expect("required loop exit should report failure");
        assert!(reason.contains("event_sender"), "{reason}");
        assert!(reason.contains("exited unexpectedly"), "{reason}");
        loops.abort_all();

        // panicking optional loop still triggers fatal failure with its name
        let mut panic_loops = BackgroundLoops::default();
        panic_loops.spawn_may_finish("standing_services", async {
            panic!("boom");
        });
        let reason = tokio::time::timeout(
            Duration::from_secs(1),
            panic_loops.next_failure(&shutdown_rx),
        )
        .await
        .expect("panicking loop should report failure");
        assert!(reason.contains("standing_services"), "{reason}");
        assert!(reason.contains("panicked"), "{reason}");

        // UntilShutdown loop exiting before shutdown is fatal
        let mut link_loops = BackgroundLoops::default();
        link_loops.spawn_until_shutdown("fleet_link", async {});
        let reason = tokio::time::timeout(
            Duration::from_secs(1),
            link_loops.next_failure(&shutdown_rx),
        )
        .await
        .expect("UntilShutdown loop exiting before shutdown should report failure");
        assert!(reason.contains("fleet_link"), "{reason}");

        // UntilShutdown loop exiting after shutdown is tolerated
        let _ = shutdown_tx.send(true);
        let mut shutdown_loops = BackgroundLoops::default();
        shutdown_loops.spawn_until_shutdown("fleet_link", async {});
        assert!(
            tokio::time::timeout(
                Duration::from_millis(60),
                shutdown_loops.next_failure(&shutdown_rx),
            )
            .await
            .is_err(),
            "UntilShutdown exit after shutdown requested must be tolerated"
        );
    }

    #[test]
    fn rotate_daemon_log_truncates_in_place_and_keeps_backup() {
        let dir = tempdir().unwrap();
        let log = dir.path().join("daemon.log");

        // missing file is untouched and never created
        rotate_daemon_log_if_oversized(&log, 16);
        assert!(!log.exists());

        // file within limit is kept as-is
        std::fs::write(&log, b"small log").unwrap();
        rotate_daemon_log_if_oversized(&log, 16);
        assert_eq!(std::fs::read(&log).unwrap(), b"small log");
        assert!(!log.with_extension("log.1").exists());

        // oversized file is copied to daemon.log.1 and truncated in place
        #[cfg(unix)]
        let inode_before = {
            use std::os::unix::fs::MetadataExt;
            std::fs::write(&log, b"0123456789abcdef0123456789").unwrap();
            std::fs::metadata(&log).unwrap().ino()
        };
        #[cfg(not(unix))]
        std::fs::write(&log, b"0123456789abcdef0123456789").unwrap();

        rotate_daemon_log_if_oversized(&log, 16);
        assert_eq!(std::fs::read(&log).unwrap(), b"");
        assert_eq!(
            std::fs::read(log.with_extension("log.1")).unwrap(),
            b"0123456789abcdef0123456789"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(std::fs::metadata(&log).unwrap().ino(), inode_before);
        }
    }

    #[cfg(unix)]
    #[test]
    fn target_nofile_raises_toward_target_without_lowering() {
        use super::{TARGET_NOFILE, target_nofile};

        assert_eq!(target_nofile(256, 1_048_576), TARGET_NOFILE);
        assert_eq!(target_nofile(256, 4096), 4096);
        assert_eq!(target_nofile(256, libc::RLIM_INFINITY), TARGET_NOFILE);
        assert_eq!(
            target_nofile(TARGET_NOFILE + 100, 1_048_576),
            TARGET_NOFILE + 100
        );
        assert_eq!(
            target_nofile(libc::RLIM_INFINITY, libc::RLIM_INFINITY),
            libc::RLIM_INFINITY
        );
    }
}
