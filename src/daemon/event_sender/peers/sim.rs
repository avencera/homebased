//! Deterministic simulation of task events crossing Fleet to their origin
//!
//! The executor runs its real store actor and the real outbox sender in the
//! real scan loop, on a paused current-thread runtime. [`Network`] stands in
//! for Fleet: it carries each request to an origin daemon that answers with
//! the real route checks, its own store, and the real error bodies, after a
//! seeded delay. On the way it loses requests and answers, delivers requests
//! twice, answers from a proxy that is not the origin, from another machine
//! that took the origin's address, and replays old requests late. The origin
//! restarts with a new boot and is unreachable meanwhile, Fleet's directory
//! may still name its old boot, and the executor sees its own identity
//! claimed twice now and then. One task in some seeds has no route on the
//! origin, as after the origin lost its database. A seeded driver appends
//! events to the executor's outbox and restarts the executor. After each step
//! it checks:
//!
//! - the executor's outbox only grows: no event it held disappears or changes
//! - the origin's inbox holds exactly the executor's events, dense from 1
//! - the executor acknowledges only events the origin accepted, in order
//! - only a task the origin has no route for is ever orphaned
//!
//! Then the network heals, and every routed task's events must be accepted
//! and acknowledged, and the routeless task orphaned

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::IntoResponse;
use bytes::Bytes;
use chrono::TimeZone;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use serde::Serialize;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use super::{Destination, Peers};
use crate::clock::Clock;
use crate::daemon::actors::store::{StoreArgs, event_error};
use crate::daemon::actors::{StoreActor, StoreMsg, SupervisorMsg};
use crate::daemon::cluster::{EventBody, ReceiveEvent, check_api_version, check_protocol};
use crate::daemon::event_sender::scan::{self, Limits};
use crate::daemon::event_sender::{EVENTS_PATH, MAX_TASKS, Sender};
use crate::domain::{API_VERSION, ProcessStatus, TaskEnv, TaskId};
use crate::error::AppError;
use crate::events::{DeliveryGroup, EventPayload, EventRouteState, OutboxState, TaskEvent};
use crate::fleet::address::MachineAddress;
use crate::fleet::http::{ClusterResponse, DEFAULT_REQUEST_TIMEOUT, TransportError};
use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
use crate::home::Home;
use crate::machine::{BootId, LocalIdentity, MachineId};
use crate::spec::NormalizedSpec;
use crate::store::Store;
use crate::submission::{
    CallbackContext, ExecutionRecord, OriginRoute, RequestId, SubmissionState,
};
use crate::test_support::sim::{Rng, run_seeds, scratch_dir, seeds};

const TEST: &str = "daemon::event_sender::peers::sim::fleet_transport_simulation";
const TASKS: usize = 4;
const STEPS: usize = 200;
/// Longest the drain may take: the longest backoff a few times over
const DRAIN_LIMIT: Duration = Duration::from_secs(10 * 60);

/// Out of every hundred requests: lost before the origin
const REQUEST_LOST: u64 = 6;
/// ... then answered by a proxy that never reached the origin
const PROXY_ERROR: u64 = 9;
/// ... then reaching another machine that took the origin's address
const IMPOSTOR: u64 = 12;
/// ... then reaching the origin twice
const DUPLICATED: u64 = 20;
/// ... then answered, with the answer lost on the way back
const ANSWER_LOST: u64 = 28;

/// The origin daemon, as the network reaches it
struct Origin {
    home: Home,
    identity: LocalIdentity,
    store: Store,
    clock: Clock,
    /// Unreachable until then, while it restarts
    down_until: Option<Instant>,
    /// The boot Fleet's directory last verified
    directory_boot: BootId,
}

impl Origin {
    fn up(&self, now: Instant) -> bool {
        self.down_until.is_none_or(|until| now >= until)
    }

    /// Restart on the same database with a new boot, unreachable meanwhile
    fn restart(&mut self, down: Duration) -> Result<(), String> {
        self.store = Store::open(&self.home.db_path())
            .map_err(text)?
            .with_clock(self.clock);
        self.identity = LocalIdentity::start(&self.home).map_err(text)?;
        self.down_until = Some(Instant::now() + down);
        Ok(())
    }
}

struct World {
    rng: Rng,
    faults: bool,
    origin: Origin,
    /// Another daemon, as one that took the origin's address answers
    impostor: LocalIdentity,
    /// The executor's own connection, as its task actors append events
    executor: Store,
    tasks: Vec<TaskId>,
    /// The task whose route the origin lost, if this seed has one
    routeless: Option<usize>,
    origin_machine: MachineId,
    execution_machine: MachineId,
    address: MachineAddress,
    /// Every event each task's outbox held at an earlier check
    outbox: BTreeMap<usize, Vec<TaskEvent>>,
    /// Requests that reached the origin, which the network may replay late
    sent: Vec<Bytes>,
    violations: Vec<String>,
    trace: Vec<String>,
}

impl World {
    fn violate(&mut self, message: String) {
        self.trace.push(format!("VIOLATION {message}"));
        self.violations.push(message);
    }

    fn index(&self, task: TaskId) -> usize {
        self.tasks
            .iter()
            .position(|known| *known == task)
            .unwrap_or(usize::MAX)
    }
}

type Shared = Arc<Mutex<World>>;

fn lock(world: &Shared) -> MutexGuard<'_, World> {
    world
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// A response as the origin's HTTP server writes it
async fn respond(result: Result<EventBody, AppError>) -> ClusterResponse {
    let response = match result {
        Ok(body) => axum::Json(body).into_response(),
        Err(error) => error.into_response(),
    };
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    ClusterResponse { status, body }
}

/// The checks `POST /v1/cluster/events` makes before the origin's store
/// takes the event, as the daemon answering at the address runs them
fn accept(
    identity: &LocalIdentity,
    store: &mut Store,
    request: &[u8],
) -> Result<EventBody, AppError> {
    let body: ReceiveEvent = serde_json::from_slice(request).map_err(|error| AppError::Usage {
        message: format!("invalid request body: {error}"),
    })?;
    identity.check_destination(body.destination_machine)?;
    check_api_version(body.api_version)?;
    check_protocol(body.protocol_version, body.event.execution_machine)?;
    if body.event.origin_machine != body.destination_machine {
        return Err(AppError::ClusterTaskConflict {
            task: body.event.task,
        });
    }
    let result = store
        .accept_inbound_event(&body.event)
        .map_err(event_error)?;
    Ok(EventBody {
        api_version: API_VERSION,
        protocol_version: body.protocol_version,
        result,
    })
}

/// Fleet between the executor and the origin
#[derive(Clone)]
struct Network(Shared);

impl Peers for Network {
    async fn identity_consistent(&self) -> bool {
        let mut world = lock(&self.0);
        !(world.faults && world.rng.chance(3))
    }

    async fn connect(&self, origin: MachineId) -> Result<Destination, AppError> {
        let latency = Duration::from_millis(lock(&self.0).rng.below(300));
        tokio::time::sleep(latency).await;
        let mut world = lock(&self.0);
        if !world.origin.up(Instant::now()) {
            return Err(AppError::MachineUnavailable {
                machine: origin,
                message: "simulated origin unreachable".into(),
            });
        }
        // Fleet's directory sees a restarted origin's new boot only sometimes
        if !world.faults || world.rng.chance(70) {
            world.origin.directory_boot = world.origin.identity.boot;
        }
        Ok(Destination {
            address: world.address.clone(),
            boot: world.origin.directory_boot,
            protocol: SUPPORTED_PROTOCOLS.max(),
        })
    }

    async fn post<T: Serialize + Sync>(
        &self,
        to: &Destination,
        path: &str,
        body: &T,
    ) -> Result<ClusterResponse, TransportError> {
        let request =
            Bytes::from(
                serde_json::to_vec(body).map_err(|error| TransportError::Http {
                    address: to.address.clone(),
                    message: error.to_string(),
                })?,
            );
        let (out, back, roll) = {
            let mut world = lock(&self.0);
            if path != EVENTS_PATH {
                world.violate(format!("the sender posted to {path}"));
            }
            let roll = if world.faults {
                world.rng.below(100)
            } else {
                100
            };
            (
                Duration::from_millis(world.rng.below(800)),
                Duration::from_millis(world.rng.below(800)),
                roll,
            )
        };
        let timeout = || TransportError::Timeout {
            address: to.address.clone(),
            timeout: DEFAULT_REQUEST_TIMEOUT,
        };
        tokio::time::sleep(out).await;
        let answer = {
            let mut world = lock(&self.0);
            if !world.origin.up(Instant::now()) {
                return Err(TransportError::Refused {
                    address: to.address.clone(),
                });
            }
            match roll {
                0..REQUEST_LOST => None,
                REQUEST_LOST..PROXY_ERROR => Some(Err(StatusCode::BAD_GATEWAY)),
                PROXY_ERROR..IMPOSTOR => {
                    let World {
                        impostor, origin, ..
                    } = &mut *world;
                    // the other daemon refuses an event meant for another machine
                    Some(Ok(accept(impostor, &mut origin.store, &request)))
                }
                _ => {
                    let World { origin, .. } = &mut *world;
                    let answer = accept(&origin.identity, &mut origin.store, &request);
                    if roll < DUPLICATED {
                        let again = accept(&origin.identity, &mut origin.store, &request);
                        let same = match (&answer, &again) {
                            (Ok(first), Ok(second)) => first.result == second.result,
                            (Err(first), Err(second)) => first.code() == second.code(),
                            _ => false,
                        };
                        if !same {
                            world.violate(format!(
                                "a duplicated request was answered {answer:?}, then {again:?}"
                            ));
                        }
                    }
                    world.sent.push(request.clone());
                    Some(Ok(answer))
                }
            }
        };
        {
            let mut world = lock(&self.0);
            let event = serde_json::from_slice::<ReceiveEvent>(&request)
                .map(|body| (world.index(body.event.task), body.event.seq.get()))
                .unwrap_or((usize::MAX, 0));
            let fate = match (&answer, roll) {
                (None, _) => "request lost".to_owned(),
                (Some(Err(status)), _) => format!("proxy answered {status}"),
                (Some(Ok(Err(error))), _) => format!("refused: {}", error.code()),
                (Some(Ok(Ok(body))), DUPLICATED..ANSWER_LOST) => {
                    format!("{:?}, answer lost", body.result)
                }
                (Some(Ok(Ok(body))), _) => format!("{:?}", body.result),
            };
            world
                .trace
                .push(format!("task#{} event {}: {fate}", event.0, event.1));
        }
        let response = match answer {
            None => {
                tokio::time::sleep(DEFAULT_REQUEST_TIMEOUT.saturating_sub(out)).await;
                return Err(timeout());
            }
            Some(Err(status)) => ClusterResponse {
                status,
                body: Bytes::from_static(b"upstream connection reset"),
            },
            Some(Ok(answer)) => respond(answer).await,
        };
        tokio::time::sleep(back).await;
        if (DUPLICATED..ANSWER_LOST).contains(&roll) {
            return Err(timeout());
        }
        Ok(response)
    }

    async fn boot_at(&self, _: &Destination, origin: MachineId) -> Option<BootId> {
        let latency = Duration::from_millis(lock(&self.0).rng.below(300));
        tokio::time::sleep(latency).await;
        let world = lock(&self.0);
        (world.origin.up(Instant::now()) && world.origin.identity.machine == origin)
            .then_some(world.origin.identity.boot)
    }

    async fn reprobe(&self, _: &Destination) {
        let mut world = lock(&self.0);
        if world.origin.up(Instant::now()) {
            world.origin.directory_boot = world.origin.identity.boot;
        }
    }
}

/// A supervisor that takes the casts a local origin would get; the
/// simulated origin is always remote
struct NoSupervisor;

impl Actor for NoSupervisor {
    type Msg = SupervisorMsg;
    type State = ();
    type Arguments = ();

    async fn pre_start(
        &self,
        _: ActorRef<SupervisorMsg>,
        (): (),
    ) -> Result<(), ActorProcessingErr> {
        Ok(())
    }

    async fn handle(
        &self,
        _: ActorRef<SupervisorMsg>,
        _: SupervisorMsg,
        (): &mut (),
    ) -> Result<(), ActorProcessingErr> {
        Ok(())
    }
}

/// One life of the executor daemon: its store actor and its outbox sender
struct Executor {
    store: ActorRef<StoreMsg>,
    store_handle: JoinHandle<()>,
    supervisor: ActorRef<SupervisorMsg>,
    supervisor_handle: JoinHandle<()>,
    sender: JoinHandle<()>,
}

impl Executor {
    async fn start(shared: &Shared, home: &Home, clock: Clock) -> Result<Self, String> {
        let (store, store_handle) = Actor::spawn(
            None,
            StoreActor,
            StoreArgs {
                path: home.db_path(),
                clock,
            },
        )
        .await
        .map_err(text)?;
        let (supervisor, supervisor_handle) =
            Actor::spawn(None, NoSupervisor, ()).await.map_err(text)?;
        let changes = crate::daemon::actors::store::StoreChanges::subscribe(&store).await;
        let sender = Sender {
            group: DeliveryGroup::Remote,
            store: store.clone(),
            supervisor: supervisor.clone(),
            local: lock(shared).execution_machine,
            peers: Some(Network(Arc::clone(shared))),
        };
        let sender = tokio::spawn(scan::run(
            sender,
            changes,
            clock,
            Limits::unbudgeted(MAX_TASKS),
        ));
        Ok(Self {
            store,
            store_handle,
            supervisor,
            supervisor_handle,
            sender,
        })
    }

    /// Kill the sender wherever it is, then stop the actors
    async fn stop(self) {
        self.sender.abort();
        let _ = self.sender.await;
        self.supervisor.stop(None);
        let _ = self.supervisor_handle.await;
        self.store.stop(None);
        let _ = self.store_handle.await;
    }
}

fn spec(index: usize, cwd: &Path) -> Result<NormalizedSpec, String> {
    serde_json::from_value(serde_json::json!({
        "api_version": 1,
        "thread": Uuid::from_u128(0x0100_0000_0000_7000_8000_0000_0000_0000 + index as u128),
        "name": format!("simulated task {index}"),
        "cwd": cwd,
        "timeout": "4h",
        "workload": { "type": "task", "command": ["true"] }
    }))
    .map_err(text)
}

/// Save task `index` on both machines: its route on the origin, unless the
/// origin lost it, and its execution on the executor
fn submit(world: &mut World, index: usize, cwd: &Path) -> Result<(), String> {
    let spec = spec(index, cwd)?;
    let task = TaskId(Uuid::from_u128(
        0x0300_0000_0000_7000_8000_0000_0000_0000 + index as u128,
    ));
    let route = OriginRoute {
        request: RequestId(Uuid::from_u128(
            0x0200_0000_0000_7000_8000_0000_0000_0000 + index as u128,
        )),
        task,
        origin_machine: world.origin_machine,
        execution_machine: world.execution_machine,
        thread: spec.thread,
        callback: CallbackContext {
            env: TaskEnv {
                path: "/bin".into(),
                home: cwd.display().to_string(),
            },
            cwd: cwd.to_path_buf(),
            codex: Path::new("/bin/sh").to_path_buf().into(),
        },
        spec: spec.clone(),
        submission: SubmissionState::AcceptanceUnknown,
        last_execution_state: None,
        last_updated_at: chrono::Utc::now(),
        last_accepted_seq: 0,
        last_settled_seq: 0,
    };
    if world.routeless != Some(index) {
        world
            .origin
            .store
            .insert_origin_route(&route)
            .map_err(text)?;
    }
    world
        .executor
        .accept_execution(&ExecutionRecord {
            task,
            origin_machine: world.origin_machine,
            execution_machine: world.execution_machine,
            spec,
            state: ProcessStatus::Queued,
        })
        .map_err(text)?;
    world.tasks.push(task);
    Ok(())
}

/// Append one event to a task's outbox, as its task actor does
fn append(world: &mut World, index: usize) -> Result<(), String> {
    let task = world.tasks[index];
    let payload = if world.rng.chance(70) {
        let callback = serde_json::from_value(serde_json::json!({
            "api_version": 1,
            "event": "TASK_REPORTED",
            "task": task,
            "name": format!("simulated task {index}"),
            "workload": { "type": "task", "command": ["true"] },
            "thread": Uuid::from_u128(0x0100_0000_0000_7000_8000_0000_0000_0000 + index as u128),
            "cwd": "/tmp",
            "evidence": "/tmp",
            "reports": [],
            "process": null,
            "next_action": "read_report"
        }))
        .map_err(text)?;
        EventPayload::Callback {
            event: Box::new(callback),
            state: None,
        }
    } else {
        EventPayload::State {
            status: ProcessStatus::Running,
        }
    };
    let (origin, execution) = (world.origin_machine, world.execution_machine);
    let row = world
        .executor
        .append_outbound_event(task, origin, execution, payload)
        .map_err(text)?;
    world
        .trace
        .push(format!("task#{index} event {} appended", row.event.seq));
    Ok(())
}

/// Every event a task's outbox holds, and how many from the first the
/// origin acknowledged
fn outbox(store: &Store, task: TaskId) -> Result<(Vec<TaskEvent>, u64), String> {
    let mut events = Vec::new();
    let mut acknowledged = 0;
    let mut seq = NonZeroU64::MIN;
    while let Some(row) = store.outbound_event_at_or_after(task, seq).map_err(text)? {
        if row.state == OutboxState::Acknowledged && acknowledged + 1 == row.event.seq.get() {
            acknowledged += 1;
        }
        seq = row.event.seq.checked_add(1).ok_or("seq overflow")?;
        events.push(row.event);
    }
    Ok((events, acknowledged))
}

/// The checks after each step; `complete` also requires every event through
fn check(world: &mut World, complete: bool) -> Result<(), String> {
    let mut violations = Vec::new();
    for index in 0..world.tasks.len() {
        let task = world.tasks[index];
        let (events, acknowledged) = outbox(&world.executor, task)?;
        let acknowledged_any = events.len() as u64;
        let earlier = world.outbox.insert(index, events.clone());
        if let Some(earlier) = earlier
            && !events.starts_with(&earlier)
        {
            violations.push(format!(
                "task#{index} outbox held {} events, now {} that do not extend them",
                earlier.len(),
                events.len()
            ));
        }
        let pending = world
            .executor
            .pending_outbound_events(task)
            .map_err(text)?
            .len() as u64;
        if acknowledged_any - pending != acknowledged {
            violations.push(format!(
                "task#{index} acknowledged {} events, not the first {acknowledged}",
                acknowledged_any - pending
            ));
        }
        let orphaned = world
            .executor
            .outbound_route_status(task)
            .map_err(text)?
            .is_some_and(|status| status.state == EventRouteState::Orphaned);
        if world.routeless == Some(index) {
            if complete && !orphaned {
                violations.push(format!(
                    "task#{index} has no origin route but is not orphaned"
                ));
            }
            if acknowledged > 0 {
                violations.push(format!(
                    "task#{index} has no origin route but {acknowledged} events are acknowledged"
                ));
            }
            continue;
        }
        if orphaned {
            violations.push(format!(
                "task#{index} was orphaned while its origin has its route"
            ));
        }
        let inbox = world.origin.store.inbound_events(task).map_err(text)?;
        let seqs: Vec<u64> = inbox.iter().map(|entry| entry.event.seq.get()).collect();
        let accepted = seqs.len() as u64;
        if seqs != (1..=accepted).collect::<Vec<_>>() {
            violations.push(format!("task#{index} origin inbox holds {seqs:?}"));
        }
        for entry in &inbox {
            let at = usize::try_from(entry.event.seq.get() - 1).map_err(text)?;
            if events.get(at) != Some(&entry.event) {
                violations.push(format!(
                    "task#{index} origin event {} differs from the executor's",
                    entry.event.seq
                ));
            }
        }
        if acknowledged > accepted {
            violations.push(format!(
                "task#{index} acknowledged through {acknowledged} but the origin accepted {accepted}"
            ));
        }
        let total = events.len() as u64;
        if complete && (acknowledged, accepted) != (total, total) {
            violations.push(format!(
                "task#{index} has {total} events, {acknowledged} acknowledged, {accepted} accepted"
            ));
        }
    }
    for violation in violations {
        world.violate(violation);
    }
    Ok(())
}

/// Deliver an old request again, as a slow network might; the origin must
/// answer it from what it stored
fn replay(world: &mut World) {
    let Some(request) = world.rng.pick(&world.sent).cloned() else {
        return;
    };
    let World { origin, .. } = &mut *world;
    let answer = accept(&origin.identity, &mut origin.store, &request);
    if let Err(error) = &answer
        && error.code() != "route_not_found"
    {
        world.violate(format!("the origin refused a replayed request: {error}"));
    }
}

/// Whether every routed task's events were acknowledged and the routeless
/// one orphaned
fn drained(world: &World) -> Result<bool, String> {
    for (index, task) in world.tasks.iter().enumerate() {
        let status = world
            .executor
            .outbound_route_status(*task)
            .map_err(text)?
            .ok_or("an accepted execution has no route status")?;
        let done = if world.routeless == Some(index) {
            status.state == EventRouteState::Orphaned
        } else {
            status.pending == 0
        };
        if !done {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn simulate(seed: u64) -> Result<(), String> {
    let dir = scratch_dir()?;
    let start = chrono::Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap();
    let clock = Clock::following_tokio(start);
    let executor_home = Home::resolve(Some(dir.path().join("executor"))).map_err(text)?;
    executor_home.ensure().map_err(text)?;
    let origin_home = Home::resolve(Some(dir.path().join("origin"))).map_err(text)?;
    origin_home.ensure().map_err(text)?;
    let impostor_home = Home::resolve(Some(dir.path().join("impostor"))).map_err(text)?;
    impostor_home.ensure().map_err(text)?;
    let identity = LocalIdentity::start(&origin_home).map_err(text)?;
    let mut rng = Rng::new(seed);
    let routeless = rng.chance(50).then_some(0);
    let shared: Shared = Arc::new(Mutex::new(World {
        faults: true,
        origin: Origin {
            store: Store::open(&origin_home.db_path())
                .map_err(text)?
                .with_clock(clock),
            home: origin_home,
            clock,
            down_until: None,
            directory_boot: identity.boot,
            identity,
        },
        impostor: LocalIdentity::start(&impostor_home).map_err(text)?,
        executor: Store::open(&executor_home.db_path())
            .map_err(text)?
            .with_clock(clock),
        tasks: Vec::new(),
        routeless,
        origin_machine: MachineId::from_uuid(Uuid::nil()),
        execution_machine: MachineId::from_uuid(Uuid::from_u128(
            0x0400_0000_0000_7000_8000_0000_0000_0002,
        )),
        address: "http://origin.sim:7444".parse().map_err(text)?,
        outbox: BTreeMap::new(),
        sent: Vec::new(),
        violations: Vec::new(),
        trace: Vec::new(),
        rng,
    }));
    {
        let mut world = lock(&shared);
        world.origin_machine = world.origin.identity.machine;
        for index in 0..TASKS {
            submit(&mut world, index, dir.path())?;
        }
    }
    let mut executor = Executor::start(&shared, &executor_home, clock).await?;
    for step in 0..STEPS {
        let (pause, roll) = {
            let mut world = lock(&shared);
            (world.rng.below(4000), world.rng.below(100))
        };
        tokio::time::sleep(Duration::from_millis(pause)).await;
        match roll {
            0..3 => {
                lock(&shared)
                    .trace
                    .push(format!("step {step}: executor restart"));
                executor.stop().await;
                executor = Executor::start(&shared, &executor_home, clock).await?;
            }
            3..6 => {
                let mut world = lock(&shared);
                let down = Duration::from_secs(world.rng.below(30));
                world
                    .trace
                    .push(format!("step {step}: origin restart, down {down:?}"));
                world.origin.restart(down)?;
            }
            6..12 => replay(&mut lock(&shared)),
            12..55 => {
                let mut world = lock(&shared);
                let index = usize::try_from(world.rng.below(TASKS as u64)).map_err(text)?;
                append(&mut world, index)?;
            }
            _ => {}
        }
        let mut world = lock(&shared);
        check(&mut world, false)?;
        if !world.violations.is_empty() {
            break;
        }
    }
    {
        let mut world = lock(&shared);
        world.faults = false;
        world.origin.down_until = None;
    }
    let deadline = Instant::now() + DRAIN_LIMIT;
    loop {
        let done = {
            let world = lock(&shared);
            !world.violations.is_empty() || drained(&world)?
        };
        if done || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    executor.stop().await;
    let mut world = lock(&shared);
    check(&mut world, true)?;
    if world.violations.is_empty() {
        return Ok(());
    }
    let tail = world.trace.len().saturating_sub(40);
    Err(format!(
        "{}\nlast trace:\n{}",
        world.violations.join("\n"),
        world.trace[tail..].join("\n")
    ))
}

#[test]
fn fleet_transport_simulation() {
    run_seeds(TEST, &seeds(0..32), simulate);
}
