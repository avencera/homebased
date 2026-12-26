//! One mailbox serializes allocation, memory grants, actions and teardown
//! independently of HTTP connection lifetimes

mod helper;
pub(crate) mod protocol;
mod screen;
mod storage;
mod unit;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    extract::{ConnectInfo, connect_info::Connected},
    routing::post,
    serve::IncomingStream,
};
use chrono::Utc;
use nix::unistd::Uid;
use ractor::ActorRef;
use serde::{Deserialize, Serialize};
use tokio::net::UnixListener;
use tokio::sync::{mpsc, oneshot};
use tracing::warn;
use uuid::Uuid;

use self::protocol::*;
use self::unit::{Service, Setup};
use super::Policy;
use crate::daemon::AppState;
use crate::daemon::actors::{
    call,
    memory::{DesktopClaim, MemoryLimits, MemoryMsg},
};
use crate::daemon::web::SocketCaller;
use crate::error::AppError;
use crate::home::Home;
use crate::machine::MachineId;

pub(crate) use helper::run as helper;

#[derive(Clone)]
pub(crate) struct Peer(bool);

impl Connected<IncomingStream<'_, UnixListener>> for Peer {
    fn connect_info(stream: IncomingStream<'_, UnixListener>) -> Self {
        Self(
            stream
                .io()
                .peer_cred()
                .is_ok_and(|cred| cred.uid() == Uid::effective().as_raw()),
        )
    }
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new().route("/v1/desktop", post(request))
}

async fn request(
    _: SocketCaller,
    ConnectInfo(peer): ConnectInfo<Peer>,
    axum::Extension(desktops): axum::Extension<Option<Handle>>,
    body: std::result::Result<Json<Request>, axum::extract::rejection::JsonRejection>,
) -> Json<Response> {
    let result = async {
        if !peer.0 {
            return Err(Failure::Caller);
        }
        let owner = desktops.ok_or(Failure::Disabled)?;
        let Json(request) = body.map_err(|_| Failure::Invalid)?;
        let (reply, rx) = oneshot::channel();
        owner
            .0
            .try_send(Message {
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
    request: Request,
    received: Instant,
    reply: oneshot::Sender<Result<Response>>,
}

#[derive(Clone)]
pub(crate) struct Handle(mpsc::Sender<Message>);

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

pub(crate) struct Owner {
    machine: MachineId,
    boot: Uuid,
    policy: Option<Policy>,
    journal: PathBuf,
    registry: Registry,
    starts: HashMap<Session, (Instant, Result<Access>)>,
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
                starts: HashMap::new(),
            };
            let mut keys = HashSet::new();
            let mut ids = HashSet::new();
            for binding in &mut owner.registry.sessions {
                if !keys.insert(binding.session) {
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

    pub(crate) fn start(self, memory: ActorRef<MemoryMsg>) -> (Handle, impl Future<Output = ()>) {
        let (tx, rx) = mpsc::channel(32);
        (Handle(tx), self.run(memory, rx))
    }

    async fn run(mut self, memory: ActorRef<MemoryMsg>, mut rx: mpsc::Receiver<Message>) {
        let mut tick = tokio::time::interval(Duration::from_secs(3));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = tick.tick()=>self.sweep(&memory).await,
                Some(message) = rx.recv()=>{
                    let result = self.handle(&memory,message.request,message.received).await;
                    let _ = message.reply.send(result);
                }
            }
        }
    }

    async fn sweep(&mut self, memory: &ActorRef<MemoryMsg>) {
        let time = now();
        let mut renewed = false;
        for i in 0..self.registry.sessions.len() {
            let binding = &mut self.registry.sessions[i];
            let Some(d) = &mut binding.desktop else {
                continue;
            };
            let id = d.id;
            if let Phase::Ready(service) = &d.phase
                && d.expires > time
                && binding.valid_until > time
                && binding.boot == self.boot
                && let Ok(access) = service.probe(id).await
            {
                renewed |= d.observe(time, access, binding.valid_until);
                if !d.warned && d.warning(time) {
                    d.warned = true;
                    warn!(%id, seconds=d.expires-time,"desktop expires soon");
                }
                continue;
            }
            if let Err(error) = self.stop(i, memory).await {
                warn!(%id,?error,"desktop cleanup pending");
            }
        }
        let count = self.registry.sessions.len();
        self.registry.sessions.retain(|b| {
            b.desktop.is_some()
                || (b.boot == self.boot && b.valid_until > time && self.policy.is_some())
        });
        if (renewed || count != self.registry.sessions.len()) && self.save().is_err() {
            warn!("desktop session cleanup could not be saved");
        }
        self.starts
            .retain(|_, (at, _)| at.elapsed() < Duration::from_secs(60));
    }

    async fn handle(
        &mut self,
        memory: &ActorRef<MemoryMsg>,
        request: Request,
        received: Instant,
    ) -> Result<Response> {
        if matches!(request, Request::Inventory) {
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
            return Ok(Response::Inventory {
                entries,
                claims_mib,
            });
        }
        let policy = self.policy.as_ref().ok_or(Failure::Disabled)?;
        let key = match &request {
            Request::Inventory => unreachable!("inventory handled above"),
            Request::Create { project } => {
                if !project.is_absolute()
                    || !project.is_dir()
                    || self.registry.sessions.len() >= 128
                {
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
                self.save()?;
                return Ok(Response::Created { token });
            }
            Request::Open { token }
            | Request::End { token }
            | Request::Status { token }
            | Request::Close { token, .. }
            | Request::Keepalive { token, .. }
            | Request::Act { token, .. } => token.key(),
        };
        let i = self
            .registry
            .sessions
            .iter()
            .position(|b| b.session == key && b.boot == self.boot)
            .ok_or(Failure::Session)?;
        let binding = &self.registry.sessions[i];
        if matches!(request, Request::End { .. }) {
            self.registry.sessions[i].valid_until = 0;
            self.stop(i, memory).await?;
            self.registry.sessions.remove(i);
            self.save()?;
            return Ok(Response::Absent);
        }
        if binding.valid_until <= now()
            || binding.desktop.as_ref().is_some_and(|d| d.expires <= now())
        {
            self.stop(i, memory).await?;
            return Err(Failure::Expired);
        }
        if matches!(request, Request::Open { .. }) {
            // requests already in the mailbox when the launch settled share its outcome
            if let Some((at, result)) = self.starts.get(&key)
                && *at >= received
            {
                return self.ready(i, (*result)?);
            }
            if binding.desktop.is_none() {
                let result = self.open(i, memory).await;
                self.starts.insert(key, (Instant::now(), result));
                return self.ready(i, result?);
            }
        }
        let Some(d) = &binding.desktop else {
            return if matches!(request, Request::Status { .. }) {
                Ok(Response::Absent)
            } else {
                Err(Failure::Stale)
            };
        };
        if let Request::Close { id, .. } | Request::Act { id, .. } | Request::Keepalive { id, .. } =
            &request
            && *id != d.id
        {
            return Err(Failure::Stale);
        }
        if matches!(request, Request::Close { .. }) {
            self.stop(i, memory).await?;
            return Ok(Response::Absent);
        }
        let Phase::Ready(service) = &d.phase else {
            return Ok(Response::Stopping { id: d.id });
        };
        let seconds = match request {
            Request::Act { action, .. } => {
                let output = service.send(d.id, Command::Act(action)).await?;
                self.renew(i, d.policy.idle)?;
                return Ok(Response::Action { output });
            }
            Request::Keepalive { seconds, .. } if seconds > 0 && seconds <= policy.lifetime => {
                seconds
            }
            Request::Keepalive { .. } => return Err(Failure::Invalid),
            Request::Open { .. } => policy.idle,
            _ => 0,
        };
        let access = service.probe(d.id).await?;
        if seconds > 0 {
            self.renew(i, seconds)?;
        }
        self.ready(i, access)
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
        })
    }

    async fn open(&mut self, i: usize, memory: &ActorRef<MemoryMsg>) -> Result<Access> {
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
        let result = async {
            self.save()?;
            let (service, access) = unit::start(id, setup).await?;
            memory
                .cast(MemoryMsg::DesktopGroup {
                    id,
                    group: service.group.clone(),
                })
                .map_err(|_| Failure::Memory)?;
            let desktop = self.registry.sessions[i]
                .desktop
                .as_mut()
                .ok_or(Failure::Journal)?;
            desktop.phase = Phase::Ready(service);
            self.save()?;
            Ok(access)
        }
        .await;
        if let Err(error) = result {
            warn!(%id,?error,"desktop startup failed");
            if let Err(error) = self.stop(i, memory).await {
                warn!(%id,?error,"desktop cleanup pending");
            }
        }
        result
    }

    async fn stop(&mut self, i: usize, memory: &ActorRef<MemoryMsg>) -> Result<()> {
        self.starts.remove(&self.registry.sessions[i].session);
        let Some(desktop) = self.registry.sessions[i].desktop.as_mut() else {
            return Ok(());
        };
        let id = desktop.id;
        desktop.phase = Phase::Stopping(desktop.service().cloned());
        let stopping = desktop.clone();
        self.save()?;
        unit::stop(self.machine, id, stopping.service()).await?;
        storage::clear_display(id)?;
        storage::remove(&storage::runtime(id))?;
        stopping.policy.storage.mounted()?;
        let removed =
            tokio::task::spawn_blocking(move || storage::remove(&storage::scratch(id))).await;
        removed.map_err(|_| Failure::Storage)??;
        self.registry.sessions[i].desktop = None;
        if let Err(e) = self.save() {
            self.registry.sessions[i].desktop = Some(stopping);
            return Err(e);
        }
        memory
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
