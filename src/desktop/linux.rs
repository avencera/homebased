//! The daemon serializes work per session independently of HTTP connection lifetimes

mod helper;
mod identity;
pub(crate) mod protocol;
mod screen;
mod storage;
mod unit;
mod viewer;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    extract::{ConnectInfo, connect_info::Connected},
    routing::post,
    serve::IncomingStream,
};
use chrono::Utc;
use nix::unistd::{Pid, Uid};
use ractor::ActorRef;
use serde::{Deserialize, Serialize};
use tokio::net::UnixListener;
use tokio::sync::{mpsc, oneshot};
use tracing::warn;
use uuid::Uuid;

use self::identity::{CallerProof, Scope, Session};
use self::protocol::*;
use self::unit::{Service, Setup};
use super::Policy;
use crate::daemon::AppState;
use crate::daemon::actors::{
    StoreMsg, call,
    memory::{DesktopClaim, MemoryLimits, MemoryMsg},
};
use crate::daemon::web::SocketCaller;
use crate::error::AppError;
use crate::home::Home;
use crate::machine::{MachineId, MachineName};

pub(crate) use helper::run as helper;

#[derive(Clone)]
pub(crate) struct Peer(Option<Pid>);

impl Connected<IncomingStream<'_, UnixListener>> for Peer {
    fn connect_info(stream: IncomingStream<'_, UnixListener>) -> Self {
        Self(
            stream
                .io()
                .peer_cred()
                .ok()
                .filter(|cred| cred.uid() == Uid::effective().as_raw())
                .and_then(|cred| cred.pid())
                .map(Pid::from_raw),
        )
    }
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/desktop", post(request))
        .route("/v1/desktop/view", post(viewer::upgrade))
}

async fn request(
    _: SocketCaller,
    ConnectInfo(peer): ConnectInfo<Peer>,
    axum::Extension(desktops): axum::Extension<Option<Handle>>,
    body: std::result::Result<Json<Request>, axum::extract::rejection::JsonRejection>,
) -> Json<Response> {
    let result = async {
        let peer = peer.0.ok_or(Failure::Caller)?;
        let owner = desktops.ok_or(Failure::Disabled)?;
        let Json(request) = body.map_err(|_| Failure::Invalid)?;
        let (reply, rx) = oneshot::channel();
        owner
            .tx
            .try_send(Message {
                peer,
                request,
                received: Instant::now(),
                reply,
            })
            .map_err(|_| Failure::Busy)?;
        rx.await.map_err(|_| Failure::Busy)?
    }
    .await;
    Json(result.unwrap_or_else(|error| Response::Error { error }))
}

struct Message {
    peer: Pid,
    request: Request,
    received: Instant,
    reply: oneshot::Sender<Result<Response>>,
}

#[derive(Clone)]
pub(crate) struct Handle {
    tx: mpsc::Sender<Message>,
    state: Arc<tokio::sync::Mutex<Owner>>,
}

#[derive(Clone, Serialize, Deserialize)]
enum Phase {
    Starting,
    Ready(Service),
    Stopping(Option<Service>),
}

#[derive(Clone, Serialize, Deserialize)]
struct Desktop {
    id: Uuid,
    unit: String,
    policy: Policy,
    phase: Phase,
    started: i64,
    expires: i64,
    warned: bool,
}

impl Desktop {
    fn new(machine: MachineId, policy: Policy, now: i64) -> Self {
        let id = Uuid::now_v7();
        Self {
            id,
            unit: unit::name(machine, id),
            phase: Phase::Starting,
            started: now,
            expires: now + i64::from(policy.idle),
            warned: false,
            policy,
        }
    }

    fn service(&self) -> Option<&Service> {
        match &self.phase {
            Phase::Ready(s) | Phase::Stopping(Some(s)) => Some(s),
            _ => None,
        }
    }

    fn renew(&mut self, now: i64, seconds: u32) {
        let hard = self.started + i64::from(self.policy.lifetime);
        self.expires = hard.min(self.expires.max(now + i64::from(seconds)));
        self.warned &= self.warning(now);
    }

    fn warning(&self, now: i64) -> bool {
        self.expires - now <= i64::from(self.policy.idle - self.policy.warn)
    }

    fn observe(&mut self, now: i64, access: Access, valid_until: i64) -> bool {
        let before = self.expires;
        if access.viewer.is_some() {
            self.renew(now, self.policy.idle);
            self.expires = self.expires.min(valid_until);
        }
        before != self.expires
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Binding {
    session: Session,
    project: PathBuf,
    boot: Uuid,
    valid_until: i64,
    desktop: Option<Desktop>,
}

#[derive(Serialize, Deserialize, Default)]
struct Registry {
    sessions: Vec<Binding>,
}

enum Recent {
    Start(Result<Access>),
    Expired,
}

pub(crate) struct Owner {
    machine: MachineId,
    boot: Uuid,
    policy: Option<Policy>,
    journal: PathBuf,
    registry: Registry,
    recent: HashMap<Session, (Instant, Recent)>,
}

impl Owner {
    pub(crate) async fn recover(
        home: &Home,
        machine: MachineId,
        policy: Option<Policy>,
        limits: &mut MemoryLimits,
    ) -> std::result::Result<Option<Self>, AppError> {
        let journal = home.root().join("desktops.json");
        if policy.is_none() && !journal.try_exists()? {
            return Ok(None);
        }
        let recover = async {
            let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?
                .trim()
                .parse()
                .map_err(|_| Failure::Unit)?;
            let registry: Registry = match fs::read(&journal) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Registry::default(),
                Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| Failure::Journal)?,
                Err(_) => return Err(Failure::Journal),
            };
            let mut owner = Self {
                machine,
                boot,
                policy,
                journal,
                registry,
                recent: HashMap::new(),
            };
            let mut keys = HashSet::new();
            let mut ids = HashSet::new();
            for binding in &mut owner.registry.sessions {
                if !keys.insert(binding.session.scope()) {
                    return Err(Failure::Journal);
                }
                let Some(desktop) = &mut binding.desktop else {
                    continue;
                };
                if !ids.insert(desktop.id) {
                    return Err(Failure::Journal);
                }
                let unit = unit::name(machine, desktop.id);
                if desktop.unit != unit {
                    return Err(Failure::Journal);
                }
                let previous = desktop.service().cloned();
                let verify = async {
                    let Phase::Ready(saved) = &desktop.phase else {
                        return Err(Failure::Stopping);
                    };
                    if binding.boot != boot
                        || owner.policy.as_ref() != Some(&desktop.policy)
                        || desktop.expires <= now()
                        || binding.valid_until <= now()
                    {
                        return Err(Failure::Expired);
                    }
                    desktop.policy.storage.mounted()?;
                    let live = Service::inspect(&unit, &desktop.policy, saved.secret).await?;
                    if live.pid != saved.pid || live.group != saved.group {
                        return Err(Failure::Helper);
                    }
                    live.send(desktop.id, Command::Recover).await?;
                    live.probe(desktop.id).await?;
                    Ok(live)
                }
                .await;
                desktop.phase = match verify {
                    Ok(live) => Phase::Ready(live),
                    Err(_) => Phase::Stopping(previous),
                };
                limits.desktops.insert(
                    desktop.id,
                    DesktopClaim {
                        peak: desktop.policy.max,
                        group: desktop.service().map(|s| s.group.clone()),
                    },
                );
            }
            if owner.policy.is_some() || !ids.is_empty() {
                for id in unit::list(machine).await? {
                    if !ids.contains(&id) {
                        unit::stop(machine, id, None).await?;
                    }
                }
            }
            owner.save()?;
            Ok(owner)
        }
        .await;
        recover.map(Some).map_err(|e| AppError::Internal {
            message: format!("recover desktop reservations: {e:?}"),
        })
    }

    fn save(&self) -> Result<()> {
        let persist = || -> std::io::Result<()> {
            let temp = self.journal.with_extension("new");
            let mut file = File::create(&temp)?;
            file.write_all(&serde_json::to_vec(&self.registry)?)?;
            file.sync_all()?;
            fs::rename(temp, &self.journal)?;
            File::open(
                self.journal
                    .parent()
                    .ok_or(std::io::ErrorKind::InvalidInput)?,
            )?
            .sync_all()
        };
        persist().map_err(|_| Failure::Journal)
    }

    pub(crate) fn start(
        self,
        memory: ActorRef<MemoryMsg>,
        store: ActorRef<StoreMsg>,
        host: MachineName,
    ) -> (Handle, impl Future<Output = ()>) {
        let (tx, rx) = mpsc::channel(32);
        let state = Arc::new(tokio::sync::Mutex::new(self));
        (
            Handle {
                tx,
                state: state.clone(),
            },
            Self::run(
                Coordinator {
                    state,
                    memory,
                    store,
                    host,
                },
                rx,
            ),
        )
    }

    async fn run(coordinator: Coordinator, mut rx: mpsc::Receiver<Message>) {
        use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
        let coordinator = &coordinator;
        let locks = &crate::daemon::keyed_locks::KeyedLocks::default();
        let mut work = FuturesUnordered::<BoxFuture<'_, ()>>::new();
        let mut tick = tokio::time::interval(Duration::from_secs(3));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = tick.tick()=>{
                    // a pending admission can hold this lock until work.next() runs
                    let Ok(mut state) = coordinator.state.try_lock() else { continue };
                    for key in state.active() {
                        if let Some(guard)=locks.try_lock(key.scope()) {
                            work.push(Box::pin(async move {
                                let _guard=guard;
                                if let Err(error)=coordinator.sweep(&key).await {
                                    warn!(?error,"desktop cleanup pending");
                                }
                            }));
                        }
                    }
                }
                Some(message)=rx.recv()=>{
                    if work.len()>=32 {
                        let _=message.reply.send(Err(Failure::Busy));
                        continue;
                    }
                    work.push(Box::pin(async move {
                        let result=coordinator.dispatch(locks,message.request,message.received,message.peer).await;
                        let _=message.reply.send(result);
                    }));
                }
                Some(())=work.next(), if !work.is_empty()=>{}
            }
        }
    }

    fn index(&self, key: &Session) -> Result<usize> {
        self.registry
            .sessions
            .iter()
            .position(|b| &b.session == key)
            .ok_or(Failure::Session)
    }

    fn active(&mut self) -> Vec<Session> {
        let time = now();
        let count = self.registry.sessions.len();
        self.registry.sessions.retain(|b| {
            b.desktop.is_some()
                || (matches!(b.session, Session::Manual(_))
                    && b.boot == self.boot
                    && b.valid_until > time
                    && self.policy.is_some())
        });
        if count != self.registry.sessions.len() && self.save().is_err() {
            warn!("desktop session cleanup could not be saved");
        }
        self.recent
            .retain(|_, (at, _)| at.elapsed() < Duration::from_secs(60));
        self.registry
            .sessions
            .iter()
            .filter(|b| b.desktop.is_some())
            .map(|b| b.session.clone())
            .collect()
    }

    async fn inventory(&self, memory: &ActorRef<MemoryMsg>) -> Result<Response> {
        let claims_mib = call(memory, |reply| MemoryMsg::DesktopClaims { reply })
            .await
            .map_err(|_| Failure::Memory)?;
        let entries = self
            .registry
            .sessions
            .iter()
            .filter_map(|binding| {
                let desktop = binding.desktop.as_ref()?;
                Some(Entry {
                    id: desktop.id,
                    unit: desktop.unit.clone(),
                    project: binding.project.clone(),
                    expires: desktop.expires,
                    state: match desktop.phase {
                        Phase::Starting => Condition::Starting,
                        Phase::Ready(_) => Condition::Ready,
                        Phase::Stopping(_) => Condition::Stopping,
                    },
                })
            })
            .collect();
        Ok(Response::Inventory {
            entries,
            claims_mib,
        })
    }

    fn create(&mut self, project: &std::path::Path) -> Result<Response> {
        let policy = self.policy.as_ref().ok_or(Failure::Disabled)?;
        if !project.is_absolute() || !project.is_dir() || self.registry.sessions.len() >= 128 {
            return Err(Failure::Invalid);
        }
        let token = Token::issue()?;
        self.registry.sessions.push(Binding {
            session: token.key(),
            project: project.canonicalize()?,
            boot: self.boot,
            valid_until: now() + i64::from(policy.lifetime),
            desktop: None,
        });
        if let Err(error) = self.save() {
            self.registry.sessions.pop();
            return Err(error);
        }
        Ok(Response::Created { token })
    }
    fn renew(&mut self, i: usize, seconds: u32) -> Result<()> {
        let binding = &mut self.registry.sessions[i];
        let d = binding.desktop.as_mut().ok_or(Failure::Stale)?;
        d.renew(now(), seconds);
        d.expires = d.expires.min(binding.valid_until);
        self.save()
    }

    fn ready(&self, i: usize, access: Access) -> Result<Response> {
        let d = self.registry.sessions[i]
            .desktop
            .as_ref()
            .ok_or(Failure::Stale)?;
        Ok(Response::Ready {
            id: d.id,
            expires: d.expires,
            warning: d.warning(now()),
            access,
            launch_blocked: d.policy.storage.space().err(),
            agent: None,
            output: None,
        })
    }

    async fn reserve(&mut self, i: usize, memory: &ActorRef<MemoryMsg>) -> Result<(Uuid, Setup)> {
        let policy = self.policy.clone().ok_or(Failure::Disabled)?;
        if self
            .registry
            .sessions
            .iter()
            .filter(|s| s.desktop.is_some())
            .count()
            >= usize::from(policy.capacity)
        {
            return Err(Failure::Capacity);
        }
        policy.storage.space()?;
        if crate::runner::batch_oom_score() != Some(i32::from(policy.score)) {
            return Err(Failure::Limits);
        }
        let secret = random()?;
        let mut desktop = Desktop::new(self.machine, policy.clone(), now());
        let id = desktop.id;
        let granted = call(memory, |reply| MemoryMsg::StartDesktop {
            id,
            peak: policy.max,
            reply,
        })
        .await;
        if !matches!(granted, Ok(true)) {
            memory
                .cast(MemoryMsg::ReleaseDesktop { id })
                .map_err(|_| Failure::Memory)?;
            return Err(Failure::Memory);
        }
        let binding = &mut self.registry.sessions[i];
        desktop.expires = desktop.expires.min(binding.valid_until);
        let setup = Setup {
            secret,
            machine: self.machine,
            project: binding.project.clone(),
            policy,
        };
        binding.desktop = Some(desktop);
        if let Err(error) = self.save() {
            self.registry.sessions[i].desktop = None;
            memory
                .cast(MemoryMsg::ReleaseDesktop { id })
                .map_err(|_| Failure::Memory)?;
            return Err(error);
        }
        Ok((id, setup))
    }
}

/// Session locks span helper calls. The registry lock protects only shared
/// admission and journal updates, so another display can still respond
struct Coordinator {
    state: Arc<tokio::sync::Mutex<Owner>>,
    memory: ActorRef<MemoryMsg>,
    store: ActorRef<StoreMsg>,
    host: MachineName,
}

enum Change {
    Open,
    End,
    Status,
    Close(Option<Uuid>),
    Keepalive(Option<Uuid>, u32),
}

impl Coordinator {
    async fn dispatch(
        &self,
        locks: &crate::daemon::keyed_locks::KeyedLocks<Scope>,
        request: Request,
        received: Instant,
        peer: Pid,
    ) -> Result<Response> {
        let (token, change) = match request {
            Request::Inventory => return self.state.lock().await.inventory(&self.memory).await,
            Request::Create { project } => return self.state.lock().await.create(&project),
            Request::Act { token, id, action } => return self.act(&token.key(), id, action).await,
            Request::Agent { command } => return self.agent(locks, command, received, peer).await,
            Request::Open { token } => (token, Change::Open),
            Request::End { token } => (token, Change::End),
            Request::Status { token } => (token, Change::Status),
            Request::Close { token, id } => (token, Change::Close(Some(id))),
            Request::Keepalive { token, id, seconds } => {
                (token, Change::Keepalive(Some(id), seconds))
            }
        };
        let key = token.key();
        let _guard = locks.lock(key.scope()).await;
        self.handle(self.state.lock().await, &key, change, received)
            .await
    }

    async fn agent(
        &self,
        locks: &crate::daemon::keyed_locks::KeyedLocks<Scope>,
        command: AgentCommand,
        received: Instant,
        peer: Pid,
    ) -> Result<Response> {
        let policy = self
            .state
            .lock()
            .await
            .policy
            .clone()
            .ok_or(Failure::Disabled)?;
        let proof = CallerProof::read(peer)?;
        let scope = proof.scope();
        let guard = locks.lock(scope.clone()).await;
        let key = proof.verify(&self.store, policy.t3).await?;
        let mut state = self.state.lock().await;
        if let Some(old) = state
            .registry
            .sessions
            .iter()
            .find(|b| b.session.scope() == scope && b.session != key)
            .map(|b| b.session.clone())
        {
            // a second installation can reuse the thread name without replacing this one
            if let (
                Session::T3 {
                    environment: old_env,
                    ..
                },
                Session::T3 {
                    environment: new_env,
                    ..
                },
            ) = (&old, &key)
                && old_env != new_env
            {
                return Err(Failure::Session);
            }
            self.handle(state, &old, Change::End, received).await?;
            if proof.verify(&self.store, policy.t3).await? != key {
                return Err(Failure::Session);
            }
            state = self.state.lock().await;
        }
        let (change, action) = match command {
            AgentCommand::Open => (Change::Open, None),
            AgentCommand::Status => (Change::Status, None),
            AgentCommand::Close => (Change::Close(None), None),
            AgentCommand::Keepalive { seconds } => (Change::Keepalive(None, seconds), None),
            AgentCommand::Act { action } => {
                let change = if matches!(action, Action::Launch { .. }) {
                    Change::Open
                } else {
                    Change::Status
                };
                (change, Some(action))
            }
        };
        let project =
            || fs::canonicalize(format!("/proc/{peer}/cwd")).map_err(|_| Failure::Invalid);
        state
            .registry
            .sessions
            .retain(|b| b.session != key || b.desktop.is_some());
        if let Ok(i) = state.index(&key) {
            if matches!(action, Some(Action::Launch { .. }))
                && state.registry.sessions[i].project != project()?
            {
                return Err(Failure::Project);
            }
        } else {
            if !matches!(change, Change::Open) {
                if matches!(state.recent.get(&key), Some((_, Recent::Expired))) {
                    return Err(Failure::Expired);
                }
                return if matches!(change, Change::Status) && action.is_none() {
                    Ok(Response::Absent)
                } else {
                    Err(Failure::Stale)
                };
            }
            if state.registry.sessions.len() >= 128 {
                return Err(Failure::Capacity);
            }
            let boot = state.boot;
            state.registry.sessions.push(Binding {
                session: key.clone(),
                project: project()?,
                boot,
                valid_until: now() + i64::from(policy.lifetime),
                desktop: None,
            });
        }
        let mut response = self.handle(state, &key, change, received).await?;
        if let Response::Ready {
            id,
            agent,
            output,
            expires,
            warning,
            ..
        } = &mut response
        {
            let owner = key.label();
            let (kind, reference) = owner.columns();
            *agent = Some(Details {
                label: format!("{kind} {reference}"),
                owner,
                watch: format!("homebased desktop watch --host {} {id}", self.host),
            });
            if let Some(action) = action {
                // startup or a helper probe may span a provider switch or cancellation
                if proof.verify(&self.store, policy.t3).await? != key {
                    return Err(Failure::Session);
                }
                drop(guard);
                match self.act(&key, *id, action).await? {
                    Response::Action { output: result } => {
                        *output = Some(result);
                        let state = self.state.lock().await;
                        let d = state.registry.sessions[state.index(&key)?]
                            .desktop
                            .as_ref()
                            .filter(|d| d.id == *id)
                            .ok_or(Failure::Stale)?;
                        *expires = d.expires;
                        *warning = d.warning(now());
                    }
                    other => return Ok(other),
                }
            }
        } else if action.is_some() {
            return Err(Failure::Stale);
        }
        Ok(response)
    }

    // only the helper queues actions, so an operator can revoke pending input
    async fn act(&self, key: &Session, id: Uuid, action: Action) -> Result<Response> {
        let state = self.state.lock().await;
        let binding = &state.registry.sessions[state.index(key)?];
        if binding.boot != state.boot {
            return Err(Failure::Session);
        }
        let d = binding
            .desktop
            .as_ref()
            .filter(|d| d.id == id)
            .ok_or(Failure::Stale)?;
        if binding.valid_until <= now() || d.expires <= now() {
            return Err(Failure::Expired);
        }
        let service = match &d.phase {
            Phase::Ready(service) => service.clone(),
            Phase::Starting => return Err(Failure::Busy),
            Phase::Stopping(_) => return Ok(Response::Stopping { id }),
        };
        let idle = d.policy.idle;
        drop(state);
        let output = service.send(id, Command::Act(action)).await?;
        let mut state = self.state.lock().await;
        let i = state.index(key)?;
        if !matches!(&state.registry.sessions[i].desktop,Some(d) if d.id==id && matches!(d.phase,Phase::Ready(_)) && d.expires>now())
        {
            return Err(Failure::Stale);
        }
        state.renew(i, idle)?;
        Ok(Response::Action { output })
    }
    async fn sweep(&self, key: &Session) -> Result<()> {
        let state = self.state.lock().await;
        let b = &state.registry.sessions[state.index(key)?];
        let Some(d) = &b.desktop else { return Ok(()) };
        let id = d.id;
        let time = now();
        let probe = match &d.phase {
            Phase::Ready(service)
                if d.expires > time && b.valid_until > time && b.boot == state.boot =>
            {
                Some(service.clone())
            }
            _ => None,
        };
        drop(state);
        if let Some(service) = probe
            && !key.ended(&self.store).await
            && let Ok(access) = service.probe(id).await
        {
            let mut state = self.state.lock().await;
            let i = state.index(key)?;
            let binding = &mut state.registry.sessions[i];
            let d = binding.desktop.as_mut().ok_or(Failure::Stale)?;
            let renewed = d.observe(time, access, binding.valid_until);
            if !d.warned && d.warning(time) {
                d.warned = true;
                warn!(%id,seconds=d.expires-time,"desktop expires soon");
            }
            if renewed {
                state.save()?;
            }
            return Ok(());
        }
        self.stop(key).await
    }

    async fn handle(
        &self,
        mut state: tokio::sync::MutexGuard<'_, Owner>,
        key: &Session,
        request: Change,
        received: Instant,
    ) -> Result<Response> {
        let policy = state.policy.as_ref().ok_or(Failure::Disabled)?;
        let i = state.index(key)?;
        let binding = &state.registry.sessions[i];
        // only verified replacements can retire a previous boot's binding
        if binding.boot != state.boot {
            if matches!(key, Session::Manual(_)) {
                return Err(Failure::Session);
            }
            if !matches!(request, Change::End) {
                return match &binding.desktop {
                    Some(Desktop {
                        id,
                        phase: Phase::Stopping(_),
                        ..
                    }) => Ok(Response::Stopping { id: *id }),
                    _ => Err(Failure::Session),
                };
            }
        }
        if matches!(request, Change::End) {
            state.registry.sessions[i].valid_until = 0;
            state.save()?;
            drop(state);
            self.stop(key).await?;
            let mut state = self.state.lock().await;
            state.registry.sessions.retain(|b| &b.session != key);
            state.save()?;
            return Ok(Response::Absent);
        }
        if binding.valid_until <= now()
            || binding.desktop.as_ref().is_some_and(|d| d.expires <= now())
        {
            drop(state);
            self.stop(key).await?;
            return Err(Failure::Expired);
        }
        if matches!(request, Change::Open) {
            if let Some((at, Recent::Start(result))) = state.recent.get(key)
                && *at >= received
            {
                return state.ready(i, (*result)?);
            }
            if binding.desktop.is_none() {
                let reservation = state.reserve(i, &self.memory).await;
                if reservation.is_err() && !matches!(key, Session::Manual(_)) {
                    state.registry.sessions.remove(i);
                }
                drop(state);
                let result = match reservation {
                    Ok((id, setup)) => self.launch(key, id, setup).await,
                    Err(error) => Err(error),
                };
                let mut state = self.state.lock().await;
                state
                    .recent
                    .insert(key.clone(), (Instant::now(), Recent::Start(result)));
                let access = result?;
                return state.ready(state.index(key)?, access);
            }
        }
        let Some(d) = &binding.desktop else {
            return if matches!(request, Change::Status) {
                Ok(Response::Absent)
            } else {
                Err(Failure::Stale)
            };
        };
        if let Change::Close(Some(id)) | Change::Keepalive(Some(id), _) = &request
            && *id != d.id
        {
            return Err(Failure::Stale);
        }
        if matches!(request, Change::Close(_)) {
            drop(state);
            self.stop(key).await?;
            return Ok(Response::Absent);
        }
        let Phase::Ready(service) = &d.phase else {
            return Ok(Response::Stopping { id: d.id });
        };
        let id = d.id;
        let service = service.clone();
        let idle = d.policy.idle;
        let lifetime = policy.lifetime;
        drop(state);
        let seconds = match request {
            Change::Keepalive(_, seconds) if seconds > 0 && seconds <= lifetime => seconds,
            Change::Keepalive(..) => return Err(Failure::Invalid),
            Change::Open => idle,
            _ => 0,
        };
        let access = service.probe(id).await?;
        let mut state = self.state.lock().await;
        let i = state.index(key)?;
        if seconds > 0 {
            state.renew(i, seconds)?;
        }
        state.ready(i, access)
    }

    async fn launch(&self, key: &Session, id: Uuid, setup: Setup) -> Result<Access> {
        let result = async {
            let (service, access) = unit::start(id, setup).await?;
            self.memory
                .cast(MemoryMsg::DesktopGroup {
                    id,
                    group: service.group.clone(),
                })
                .map_err(|_| Failure::Memory)?;
            let mut state = self.state.lock().await;
            let i = state.index(key)?;
            let desktop = state.registry.sessions[i]
                .desktop
                .as_mut()
                .ok_or(Failure::Journal)?;
            if desktop.expires <= now() {
                return Err(Failure::Expired);
            }
            desktop.phase = Phase::Ready(service);
            state.save()?;
            Ok(access)
        }
        .await;
        if let Err(error) = result {
            warn!(%id,?error,"desktop startup failed");
            if let Err(error) = self.stop(key).await {
                warn!(%id,?error,"desktop cleanup pending");
            }
        }
        result
    }

    async fn stop(&self, key: &Session) -> Result<()> {
        let mut state = self.state.lock().await;
        state.recent.remove(key);
        let Ok(i) = state.index(key) else {
            return Ok(());
        };
        let Some(desktop) = state.registry.sessions[i].desktop.as_mut() else {
            return Ok(());
        };
        let id = desktop.id;
        desktop.phase = Phase::Stopping(desktop.service().cloned());
        let stopping = desktop.clone();
        state.save()?;
        let machine = state.machine;
        drop(state);
        unit::stop(machine, id, stopping.service()).await?;
        storage::clear_display(id)?;
        storage::remove(&storage::runtime(id))?;
        stopping.policy.storage.mounted()?;
        tokio::task::spawn_blocking(move || storage::remove(&storage::scratch(id)))
            .await
            .map_err(|_| Failure::Storage)??;
        let mut state = self.state.lock().await;
        let i = state.index(key)?;
        state.registry.sessions[i].desktop = None;
        if !matches!(key, Session::Manual(_)) && stopping.expires <= now() {
            // report expiry to callers that just missed the cleanup tick
            state
                .recent
                .insert(key.clone(), (Instant::now(), Recent::Expired));
        }
        if let Err(e) = state.save() {
            state.registry.sessions[i].desktop = Some(stopping);
            return Err(e);
        }
        self.memory
            .cast(MemoryMsg::ReleaseDesktop { id })
            .map_err(|_| Failure::Memory)
    }
}

fn now() -> i64 {
    Utc::now().timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn failed_create_does_not_consume_a_session_slot() {
        let dir = tempfile::tempdir().unwrap();
        let mut owner = Owner {
            policy: Config::parse(include_str!("../../tests/fixtures/homebased-desktop.toml"))
                .unwrap()
                .desktop,
            machine: MachineId::new(),
            boot: Uuid::now_v7(),
            journal: dir.path().join("missing/desktops.json"),
            registry: Registry::default(),
            recent: HashMap::new(),
        };
        assert!(matches!(owner.create(dir.path()), Err(Failure::Journal)));
        assert!(owner.registry.sessions.is_empty());
        owner.journal = dir.path().join("desktops.json");
        assert!(matches!(
            owner.create(dir.path()),
            Ok(Response::Created { .. })
        ));
        assert_eq!(owner.registry.sessions.len(), 1);
    }

    #[test]
    fn idle_renewal_cannot_shorten_keepalive_or_extend_lifetime() {
        let policy = Config::parse(include_str!("../../tests/fixtures/homebased-desktop.toml"))
            .unwrap()
            .desktop
            .unwrap();
        let mut desktop = Desktop::new(MachineId::new(), policy, 100);
        let mut access = Access {
            control: Control::Agent,
            viewer: None,
            automation: false,
        };
        assert!(!desktop.observe(300, access, 28900));
        access.viewer = Some(Uuid::now_v7());
        let mut viewed = desktop.clone();
        assert!(viewed.observe(300, access, 28900));
        assert_eq!(viewed.expires, 2100);
        assert!(!desktop.warning(1599));
        assert!(desktop.warning(1600));
        desktop.renew(1600, 3600);
        desktop.renew(1700, 1800);
        assert_eq!(desktop.expires, 5200);
        desktop.renew(5000, 28800);
        assert_eq!(desktop.expires, 28900);
        assert!(desktop.warning(28600));
    }

    #[test]
    fn manual_binding_is_a_capability_not_a_claimed_identity() {
        let first = Token::issue().unwrap();
        let second = Token::issue().unwrap();
        assert!(first.key() != second.key());
        let key = serde_json::to_value(first.key()).unwrap();
        assert!(
            !key.to_string()
                .contains(serde_json::to_value(&first).unwrap().as_str().unwrap())
        );
        for body in [
            r#"{"op":"open","session":"fake"}"#,
            r#"{"op":"open","token":"t","caller":"operator"}"#,
            r#"{"op":"create","project":"/tmp","display":":9"}"#,
        ] {
            assert!(serde_json::from_str::<Request>(body).is_err());
        }
        for control in [Control::Paused, Control::Human, Control::Transferring] {
            assert_eq!(
                Access {
                    control,
                    viewer: None,
                    automation: false
                }
                .permit(),
                Err(Failure::Paused)
            );
        }
        assert_eq!(
            Access {
                control: Control::Agent,
                viewer: None,
                automation: true
            }
            .permit(),
            Ok(())
        );
    }
}
