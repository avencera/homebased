//! Deterministic simulation of origin thread delivery
//!
//! The real callback actor drains the real origin inbox of a few tasks on a
//! paused current-thread runtime. Its store is the real store actor behind a
//! slow front: each message waits a seeded time in order, sometimes past the
//! call timeout, so a write the caller gave up on still commits later. A
//! simulated thread stands where the agent's session would: it takes the
//! event, refuses it, takes it without saying so, is away, cannot be woken,
//! or the daemon is too busy to try. A seeded driver accepts events into the
//! inbox, restarts the daemon, and restarts the callback actor alone by a
//! graceful stop, which lets a knock under way settle, or a panic, which kills
//! every inbox worker wherever it was. Each knock on the thread checks:
//!
//! - no other knock on the same thread is still in flight, so a worker left
//!   over from a stopped actor never races its replacement
//! - every earlier event of the task settled, so the thread reads them in order
//! - the event itself has not settled, so no event goes out again after it
//!   was delivered or failed
//! - the event has not used up its three attempts that spend the budget
//! - the store counts at least every spent attempt plus this one, so no
//!   attempt is refunded twice
//!
//! Then faults stop and every event must settle, each delivered one was
//! received by its thread, each that failed three times settled as failed,
//! and each failed one reached the fallback log

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU64;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::TimeZone;
use ractor::{Actor, ActorProcessingErr, ActorRef, SupervisionEvent};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use super::{AttemptOutcome, CallbackActor, CallbackArgs, CallbackMsg, ThreadDoor};
use crate::clock::Clock;
use crate::daemon::actors::store::StoreArgs;
use crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK;
use crate::daemon::actors::{
    CALL_TIMEOUT, StoreActor, StoreMsg, SupervisorActor, SupervisorArgs, WaiterRegistry,
};
use crate::domain::{ProcessStatus, TaskEnv, TaskId, ThreadId};
use crate::error::AppError;
use crate::events::{DeliveryOutcome, DeliveryState, EventPayload, TaskEvent};
use crate::home::Home;
use crate::machine::MachineId;
use crate::store::Store;
use crate::submission::{CallbackContext, OriginRoute, RequestId, SubmissionState};
use crate::test_support::sim::{Rng, run_seeds, scratch_dir, seeds};

const TEST: &str = "daemon::actors::callback::sim::origin_thread_delivery_simulation";
const TASK_THREADS: [usize; 4] = [0, 0, 1, 2];
const STEPS: usize = 150;
/// Attempts an event may spend before it settles as failed
const BUDGET: u32 = 3;
/// Longest the drain may take: the inbox retry tick, a slow store, and a
/// worker that waits out its busy retries
const DRAIN_LIMIT: Duration = Duration::from_secs(10 * 60);

/// A thread a simulation stands in place of an agent
pub(crate) trait SimulatedThread: Send + Sync {
    /// Offer `line` to `thread` once
    fn knock(
        &self,
        thread: ThreadId,
        line: String,
    ) -> Pin<Box<dyn Future<Output = Result<AttemptOutcome, AppError>> + Send + '_>>;
}

/// What a knock on the thread did
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// The thread took the event
    Took,
    /// The send failed before the thread saw it
    Refused,
    /// The thread took it, but the send could not tell
    TookUnsure,
    /// The thread's session is not running
    Away,
    /// A wake was claimed and failed
    WakeFailed,
    /// The daemon timed out on itself during the send
    Busy,
    /// The route can never deliver
    Broken,
}

/// Everything outside the daemon: the thread, the driver's random source,
/// and what the checks need
struct World {
    rng: Rng,
    /// The driver's own database connection, as the cluster route's store
    store: Store,
    tasks: Vec<OriginRoute>,
    /// Events accepted per task
    accepted: Vec<u64>,
    faults: bool,
    life: u32,
    /// Knocks per event that spent an attempt, by task index and seq
    spent: BTreeMap<(usize, u64), u32>,
    /// Each event the thread saw, with how many times
    received: BTreeMap<(usize, u64), u32>,
    /// The daemon life of each event's last knock
    knocked_in: BTreeMap<(usize, u64), u32>,
    /// Knocks in flight per thread and daemon life; an aborted worker's knock
    /// stays counted under its ended life until the runtime drops it
    knocking: BTreeMap<(Uuid, u32), u32>,
    violations: Vec<String>,
    trace: Vec<String>,
}

impl World {
    fn violate(&mut self, message: String) {
        self.trace.push(format!("VIOLATION {message}"));
        self.violations.push(message);
    }

    fn task_index(&self, task: TaskId) -> Option<usize> {
        self.tasks.iter().position(|route| route.task == task)
    }
}

type Shared = Arc<Mutex<World>>;

/// A knock in flight on a task's thread, until it answers or its worker dies
struct Knocking {
    world: Shared,
    task: usize,
    life: u32,
}

impl Knocking {
    /// A knock by a worker of the callback actor of daemon life `life`
    fn start(world: &Shared, guard: &mut World, task: usize, life: u32) -> Self {
        if life != guard.life {
            guard.violate(format!(
                "task#{task} got a knock from daemon life {life} in life {}",
                guard.life
            ));
        }
        let thread = guard.tasks[task].thread;
        let count = guard.knocking.entry((thread.0, life)).or_default();
        *count += 1;
        if *count > 1 {
            guard.violate(format!("two knocks on task#{task}'s thread at once"));
        }
        Self {
            world: Arc::clone(world),
            task,
            life,
        }
    }

    /// An aborted worker never runs again, but its knock is dropped only when
    /// the runtime gets to it; one that answers outlived its actor
    fn answer(&self, world: &mut World) {
        if self.life != world.life {
            world.violate(format!(
                "task#{} got a knock from daemon life {} answered in life {}",
                self.task, self.life, world.life
            ));
        }
    }
}

impl Drop for Knocking {
    fn drop(&mut self) {
        let mut world = lock(&self.world);
        let thread = world.tasks[self.task].thread;
        if let Some(count) = world.knocking.get_mut(&(thread.0, self.life)) {
            *count = count.saturating_sub(1);
        }
    }
}

fn lock(world: &Shared) -> MutexGuard<'_, World> {
    world
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// The thread of every simulated task, as one door, given to the callback
/// actor of one daemon life
struct Threads {
    world: Shared,
    life: u32,
}

impl SimulatedThread for Threads {
    fn knock(
        &self,
        thread: ThreadId,
        line: String,
    ) -> Pin<Box<dyn Future<Output = Result<AttemptOutcome, AppError>> + Send + '_>> {
        Box::pin(knock(&self.world, self.life, thread, line))
    }
}

/// Read the task and seq a callback line carries
fn identify(line: &str) -> Option<(TaskId, u64)> {
    let json = line.strip_prefix("HOMEBASED_EVENT ")?;
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    let task = value.get("task")?.as_str()?.parse::<Uuid>().ok()?;
    Some((TaskId(task), value.get("seq")?.as_u64()?))
}

async fn knock(
    shared: &Shared,
    life: u32,
    thread: ThreadId,
    line: String,
) -> Result<AttemptOutcome, AppError> {
    let (key, answer, latency, knocking) = {
        let mut world = lock(shared);
        let Some((task, seq)) = identify(&line) else {
            world.violate(format!("the thread got a line it cannot read: {line}"));
            return Err(AppError::Internal {
                message: "unreadable line".into(),
            });
        };
        let Some(index) = world.task_index(task) else {
            world.violate(format!("the thread got an event of unknown task {task}"));
            return Err(AppError::Internal {
                message: "unknown task".into(),
            });
        };
        let key = (index, seq);
        if world.tasks[index].thread != thread {
            world.violate(format!(
                "task#{index} event {seq} went to thread {thread}, not its origin thread"
            ));
        }
        let knocking = Knocking::start(shared, &mut world, index, life);
        check_knock(&mut world, task, key);
        world.knocked_in.insert(key, life);
        let roll = if world.faults {
            world.rng.below(100)
        } else {
            99
        };
        let answer = match roll {
            0..10 => Answer::Refused,
            10..15 => Answer::TookUnsure,
            15..27 => Answer::Away,
            27..32 => Answer::WakeFailed,
            32..37 => Answer::Busy,
            37 => Answer::Broken,
            _ => Answer::Took,
        };
        let latency = if !world.faults {
            Duration::from_secs(1)
        } else if world.rng.chance(5) {
            Duration::from_secs(world.rng.range(10..40))
        } else {
            Duration::from_millis(world.rng.below(1500))
        };
        (key, answer, latency, knocking)
    };
    // the daemon may die here, before the thread sees anything
    tokio::time::sleep(latency).await;
    let mut world = lock(shared);
    knocking.answer(&mut world);
    let (task, seq) = key;
    world.trace.push(format!(
        "task#{task} event {seq}: knock answered {answer:?}"
    ));
    if matches!(answer, Answer::Took | Answer::TookUnsure) {
        *world.received.entry(key).or_default() += 1;
    }
    if matches!(answer, Answer::Refused | Answer::TookUnsure) {
        *world.spent.entry(key).or_default() += 1;
    }
    Ok(match answer {
        Answer::Took => AttemptOutcome::Settle(DeliveryOutcome::Delivered),
        Answer::Refused => {
            AttemptOutcome::Settle(DeliveryOutcome::Retryable("simulated send failure".into()))
        }
        Answer::TookUnsure => AttemptOutcome::Settle(DeliveryOutcome::Retryable(
            "simulated send with no answer".into(),
        )),
        Answer::Away => AttemptOutcome::Settle(DeliveryOutcome::Deferred(
            "simulated session not running".into(),
        )),
        Answer::WakeFailed => AttemptOutcome::WakeFailed("simulated wake failure".into()),
        Answer::Busy => return Err(AppError::DaemonBusy),
        Answer::Broken => {
            AttemptOutcome::Settle(DeliveryOutcome::Permanent("simulated route gone".into()))
        }
    })
}

/// The checks a knock makes before the thread sees the event
fn check_knock(world: &mut World, task: TaskId, (index, seq): (usize, u64)) {
    let inbox = match world.store.inbound_events(task) {
        Ok(inbox) => inbox,
        Err(error) => {
            world.violate(format!("reading task#{index}'s inbox: {error}"));
            return;
        }
    };
    let spent = world.spent.get(&(index, seq)).copied().unwrap_or(0);
    let mut violations = Vec::new();
    for entry in &inbox {
        let at = entry.event.seq.get();
        if at < seq && entry.delivery.is_unsettled() {
            violations.push(format!(
                "task#{index} event {seq} went out before event {at} settled"
            ));
        }
        let reserved = match &entry.delivery {
            DeliveryState::PendingDelivery { attempts, .. }
            | DeliveryState::AwaitingThread { attempts, .. } => Some(u32::from(*attempts)),
            _ => None,
        };
        if at == seq
            && let Some(reserved) = reserved
            && reserved < spent + 1
        {
            violations.push(format!(
                "task#{index} event {seq} went out with {reserved} attempts counted after \
                 {spent} spent ones"
            ));
        }
        if at == seq && !entry.delivery.is_unsettled() {
            violations.push(format!(
                "task#{index} event {seq} went out again after it settled as {:?}",
                entry.delivery
            ));
        }
    }
    if spent >= BUDGET {
        violations.push(format!(
            "task#{index} event {seq} went out after spending {spent} attempts"
        ));
    }
    for violation in violations {
        world.violate(violation);
    }
}

/// The store actor as a slow disk makes it: messages wait their turn, each a
/// seeded time, so a caller may give up on one that still commits later
struct SlowStore;

struct SlowState {
    store: ActorRef<StoreMsg>,
    world: Shared,
}

impl Actor for SlowStore {
    type Msg = StoreMsg;
    type State = SlowState;
    type Arguments = SlowState;

    async fn pre_start(
        &self,
        _: ActorRef<StoreMsg>,
        state: SlowState,
    ) -> Result<SlowState, ActorProcessingErr> {
        Ok(state)
    }

    async fn handle(
        &self,
        _: ActorRef<StoreMsg>,
        message: StoreMsg,
        state: &mut SlowState,
    ) -> Result<(), ActorProcessingErr> {
        let delay = {
            let mut world = lock(&state.world);
            match world.rng.below(100) {
                0..4 if world.faults => CALL_TIMEOUT + Duration::from_secs(world.rng.range(0..3)),
                _ => Duration::from_millis(world.rng.below(200)),
            }
        };
        tokio::time::sleep(delay).await;
        state.store.send_message(message)?;
        Ok(())
    }
}

/// Stands where the daemon supervisor would: it keeps each ended callback
/// actor's event until it stops, and ractor hands a gracefully stopped
/// actor's state over in that event, so the state outlives the actor as it
/// does under a busy supervisor
struct Keeper;

impl Actor for Keeper {
    type Msg = ();
    type State = Vec<SupervisionEvent>;
    type Arguments = ();

    async fn pre_start(
        &self,
        _: ActorRef<()>,
        (): (),
    ) -> Result<Vec<SupervisionEvent>, ActorProcessingErr> {
        Ok(Vec::new())
    }

    async fn handle_supervisor_evt(
        &self,
        _: ActorRef<()>,
        event: SupervisionEvent,
        kept: &mut Vec<SupervisionEvent>,
    ) -> Result<(), ActorProcessingErr> {
        kept.push(event);
        Ok(())
    }
}

/// One daemon life's actors
struct Daemon {
    store: ActorRef<StoreMsg>,
    store_handle: JoinHandle<()>,
    slow: ActorRef<StoreMsg>,
    slow_handle: JoinHandle<()>,
    keeper: ActorRef<()>,
    keeper_handle: JoinHandle<()>,
    callback: ActorRef<CallbackMsg>,
    callback_handle: JoinHandle<()>,
}

impl Daemon {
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
        let (slow, slow_handle) = Actor::spawn(
            None,
            SlowStore,
            SlowState {
                store: store.clone(),
                world: Arc::clone(shared),
            },
        )
        .await
        .map_err(text)?;
        let (keeper, keeper_handle) = Actor::spawn(None, Keeper, ()).await.map_err(text)?;
        let (callback, callback_handle) = spawn_callback(shared, home, &slow, &keeper).await?;
        Ok(Self {
            store,
            store_handle,
            slow,
            slow_handle,
            keeper,
            keeper_handle,
            callback,
            callback_handle,
        })
    }

    /// Restart the callback actor alone, by a graceful stop or by a panic,
    /// which skips `post_stop`, so workers must die with the actor's state too
    async fn restart_callback(
        &mut self,
        shared: &Shared,
        home: &Home,
        halt: Halt,
    ) -> Result<(), String> {
        match halt {
            Halt::Stop => self.callback.stop(None),
            Halt::Crash => self.callback.cast(CallbackMsg::Crash).map_err(text)?,
        }
        let _ = (&mut self.callback_handle).await;
        lock(shared).life += 1;
        (self.callback, self.callback_handle) =
            spawn_callback(shared, home, &self.slow, &self.keeper).await?;
        Ok(())
    }

    /// Stop every actor, the callback actor first, as the daemon supervisor
    /// does, so a knock under way settles while the store still runs
    async fn stop(self) {
        self.callback.stop(None);
        let _ = self.callback_handle.await;
        self.keeper.stop(None);
        let _ = self.keeper_handle.await;
        self.slow.stop(None);
        let _ = self.slow_handle.await;
        self.store.stop(None);
        let _ = self.store_handle.await;
    }
}

/// How a callback-only restart ends the old actor: the two ways the daemon's
/// callback actor ends, since the daemon kills it only past its stop limit
#[derive(Debug, Clone, Copy)]
enum Halt {
    /// A graceful stop, which runs `post_stop`
    Stop,
    /// A panic in its handler, which skips `post_stop`
    Crash,
}

/// Start a callback actor that dispatches every inbox with an unsettled event,
/// as a starting one does
async fn spawn_callback(
    shared: &Shared,
    home: &Home,
    slow: &ActorRef<StoreMsg>,
    keeper: &ActorRef<()>,
) -> Result<(ActorRef<CallbackMsg>, JoinHandle<()>), String> {
    let life = lock(shared).life;
    let (callback, handle) = Actor::spawn_linked(
        None,
        CallbackActor,
        CallbackArgs {
            store: slow.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "simulation".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.map_err(text)?,
            door: ThreadDoor::Simulated(Arc::new(Threads {
                world: Arc::clone(shared),
                life,
            })),
        },
        keeper.get_cell(),
    )
    .await
    .map_err(text)?;
    callback.cast(CallbackMsg::RetryInbox).map_err(text)?;
    Ok((callback, handle))
}

/// A route for task `index`, with a thread that is not detached and a saved
/// callback that passes the Codex check
fn route(
    index: usize,
    thread: usize,
    origin: MachineId,
    execution: MachineId,
    cwd: &Path,
) -> Result<OriginRoute, String> {
    let n = u128::try_from(index).map_err(text)?;
    let thread = Uuid::from_u128(0x0100_0000_0000_7000_8000_0000_0000_0000 + thread as u128);
    let spec: crate::spec::NormalizedSpec = serde_json::from_value(serde_json::json!({
        "api_version": 1,
        "thread": thread,
        "name": format!("simulated task {index}"),
        "cwd": cwd,
        "timeout": "4h",
        "workload": { "type": "task", "command": ["true"] }
    }))
    .map_err(text)?;
    Ok(OriginRoute {
        request: RequestId(Uuid::from_u128(
            0x0200_0000_0000_7000_8000_0000_0000_0000 + n,
        )),
        task: TaskId(Uuid::from_u128(
            0x0300_0000_0000_7000_8000_0000_0000_0000 + n,
        )),
        origin_machine: origin,
        execution_machine: execution,
        thread: spec.thread,
        callback: CallbackContext {
            env: TaskEnv {
                path: "/bin".into(),
                home: cwd.display().to_string(),
            },
            cwd: cwd.to_path_buf(),
            codex: Path::new("/bin/sh").to_path_buf().into(),
        },
        spec,
        submission: SubmissionState::AcceptanceUnknown,
        last_execution_state: None,
        last_updated_at: chrono::Utc::now(),
        last_accepted_seq: 0,
        last_settled_seq: 0,
    })
}

/// The next event of `route`: mostly reports, which need the thread, and
/// now and then a state change, which does not
fn next_event(route: &OriginRoute, seq: u64, report: bool) -> Result<TaskEvent, String> {
    let payload = if report {
        let callback = serde_json::from_value(serde_json::json!({
            "api_version": 1,
            "event": "TASK_REPORTED",
            "task": route.task,
            "name": route.spec.name,
            "workload": { "type": "task", "command": ["true"] },
            "thread": route.thread,
            "cwd": route.callback.cwd,
            "evidence": route.callback.cwd,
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
    Ok(TaskEvent {
        task: route.task,
        seq: NonZeroU64::new(seq).ok_or("zero seq")?,
        origin_machine: route.origin_machine,
        execution_machine: route.execution_machine,
        payload,
    })
}

/// Accept one more event for a task, as the cluster route does, and wake its
/// inbox worker
fn accept(world: &mut World, index: usize, callback: &ActorRef<CallbackMsg>) -> Result<(), String> {
    let seq = world.accepted[index] + 1;
    let report = world.rng.chance(85);
    let event = next_event(&world.tasks[index], seq, report)?;
    world.store.accept_inbound_event(&event).map_err(text)?;
    world.accepted[index] = seq;
    world.trace.push(format!(
        "task#{index} event {seq} accepted{}",
        if report { "" } else { " (state)" }
    ));
    // a stopped callback actor misses the wake; its restart scans instead
    let _ = callback.cast(CallbackMsg::DispatchInbox {
        id: world.tasks[index].task,
    });
    Ok(())
}

/// The checks once every event settled
fn check_end(world: &mut World, fallback: &str) -> Result<(), String> {
    let mut violations = Vec::new();
    for (index, route) in world.tasks.iter().enumerate() {
        let inbox = world.store.inbound_events(route.task).map_err(text)?;
        let seqs: Vec<u64> = inbox.iter().map(|entry| entry.event.seq.get()).collect();
        if seqs != (1..=world.accepted[index]).collect::<Vec<_>>() {
            violations.push(format!("task#{index} inbox holds {seqs:?}"));
        }
        for entry in inbox {
            let seq = entry.event.seq.get();
            let key = (index, seq);
            let received = world.received.get(&key).copied().unwrap_or(0);
            let spent = world.spent.get(&key).copied().unwrap_or(0);
            match &entry.delivery {
                DeliveryState::PendingDelivery { .. } | DeliveryState::AwaitingThread { .. } => {
                    violations.push(format!(
                        "task#{index} event {seq} still {:?} after the drain",
                        entry.delivery
                    ));
                }
                DeliveryState::Delivered { .. } if received == 0 => {
                    violations.push(format!(
                        "task#{index} event {seq} settled as delivered but its thread never saw it"
                    ));
                }
                DeliveryState::DeliveryFailed { .. } => {
                    let line = format!("\"seq\":{seq}");
                    let logged = fallback
                        .lines()
                        .any(|text| text.contains(&route.task.to_string()) && text.contains(&line));
                    // a daemon that died after settling it and before the log
                    // write loses the copy; the inbox still says it failed
                    let died_after = world
                        .knocked_in
                        .get(&key)
                        .is_none_or(|life| *life < world.life);
                    if !logged && !died_after {
                        violations.push(format!(
                            "task#{index} event {seq} failed but is not in the fallback log"
                        ));
                    }
                }
                _ if spent >= BUDGET => {
                    violations.push(format!(
                        "task#{index} event {seq} spent {spent} attempts but settled as {:?}",
                        entry.delivery
                    ));
                }
                _ => {}
            }
        }
    }
    for violation in violations {
        world.violate(violation);
    }
    Ok(())
}

fn fixture(dir: &Path, seed: u64, threads: &[usize]) -> Result<(Home, Clock, Shared), String> {
    let home = Home::resolve(Some(dir.join("state"))).map_err(text)?;
    home.ensure().map_err(text)?;
    let start = chrono::Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap();
    let clock = Clock::following_tokio(start);
    let mut store = Store::open(&home.db_path())
        .map_err(text)?
        .with_clock(clock);
    let origin = MachineId::from_uuid(Uuid::from_u128(0x0400_0000_0000_7000_8000_0000_0000_0001));
    let execution =
        MachineId::from_uuid(Uuid::from_u128(0x0400_0000_0000_7000_8000_0000_0000_0002));
    let mut tasks = Vec::new();
    for (index, &thread) in threads.iter().enumerate() {
        let route = route(index, thread, origin, execution, dir)?;
        store.insert_origin_route(&route).map_err(text)?;
        tasks.push(route);
    }
    let shared: Shared = Arc::new(Mutex::new(World {
        rng: Rng::new(seed),
        store,
        tasks,
        accepted: vec![0; threads.len()],
        faults: true,
        life: 0,
        spent: BTreeMap::new(),
        received: BTreeMap::new(),
        knocked_in: BTreeMap::new(),
        knocking: BTreeMap::new(),
        violations: Vec::new(),
        trace: Vec::new(),
    }));
    Ok((home, clock, shared))
}

#[tokio::test(start_paused = true)]
async fn two_tasks_cannot_knock_on_one_thread_at_once() -> Result<(), String> {
    let dir = scratch_dir()?;
    let (home, clock, shared) = fixture(dir.path(), 0, &[0, 0])?;
    {
        let mut world = lock(&shared);
        world.faults = false;
        for index in 0..2 {
            let event = next_event(&world.tasks[index], 1, true)?;
            world.store.accept_inbound_event(&event).map_err(text)?;
            world.accepted[index] = 1;
        }
    }
    let daemon = Daemon::start(&shared, &home, clock).await?;
    tokio::time::sleep(Duration::from_secs(10)).await;
    daemon.stop().await;
    let mut world = lock(&shared);
    check_end(&mut world, "")?;
    assert!(world.violations.is_empty(), "{:?}", world.trace);
    assert_eq!(world.received, BTreeMap::from([((0, 1), 1), ((1, 1), 1)]));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stop_while_waiting_for_a_shared_thread_spends_no_attempt() -> Result<(), String> {
    let dir = scratch_dir()?;
    let (home, clock, shared) = fixture(dir.path(), 0, &[0, 0])?;
    let enqueue = |index: usize| -> Result<TaskId, String> {
        let mut world = lock(&shared);
        let event = next_event(&world.tasks[index], 1, true)?;
        world.store.accept_inbound_event(&event).map_err(text)?;
        world.accepted[index] = 1;
        Ok(event.task)
    };
    lock(&shared).faults = false;
    enqueue(0)?;
    let daemon = Daemon::start(&shared, &home, clock).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !lock(&shared).knocked_in.contains_key(&(0, 1)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(text)?;
    let id = enqueue(1)?;
    daemon
        .callback
        .cast(CallbackMsg::DispatchInbox { id })
        .map_err(text)?;
    // on this single-thread runtime the worker creates its directory and
    // polls the thread lock in the same turn, before it can reserve an attempt
    tokio::time::timeout(Duration::from_secs(1), async {
        while !home.task_dir(id).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(text)?;
    assert!(lock(&shared).received.is_empty());
    daemon.stop().await;
    {
        let mut world = lock(&shared);
        assert_eq!(world.received, BTreeMap::from([((0, 1), 1)]));
        assert_eq!(world.knocked_in, BTreeMap::from([((0, 1), 0)]));
        let inbox = world.store.inbound_events(id).map_err(text)?;
        assert!(matches!(
            inbox[0].delivery,
            DeliveryState::PendingDelivery { attempts: 0, .. }
        ));
        assert!(world.violations.is_empty(), "{:?}", world.trace);
        world.life += 1;
    }
    let restarted = Daemon::start(&shared, &home, clock).await?;
    tokio::time::sleep(Duration::from_secs(10)).await;
    restarted.stop().await;
    let mut world = lock(&shared);
    check_end(&mut world, "")?;
    assert!(world.violations.is_empty(), "{:?}", world.trace);
    assert_eq!(world.received, BTreeMap::from([((0, 1), 1), ((1, 1), 1)]));
    Ok(())
}

async fn simulate(seed: u64) -> Result<(), String> {
    let dir = scratch_dir()?;
    let (home, clock, shared) = fixture(dir.path(), seed, &TASK_THREADS)?;
    let mut daemon = Daemon::start(&shared, &home, clock).await?;
    for step in 0..STEPS {
        let (pause, roll) = {
            let mut world = lock(&shared);
            (world.rng.below(5000), world.rng.below(100))
        };
        tokio::time::sleep(Duration::from_millis(pause)).await;
        match roll {
            0..3 => {
                lock(&shared).trace.push(format!("step {step}: restart"));
                daemon.stop().await;
                // a new life starts once the old actors are gone, so a knock
                // the old one made while stopping still counts as its own
                lock(&shared).life += 1;
                daemon = Daemon::start(&shared, &home, clock).await?;
            }
            3..6 => {
                let halt = {
                    let mut world = lock(&shared);
                    let halt = if world.rng.chance(50) {
                        Halt::Crash
                    } else {
                        Halt::Stop
                    };
                    world.trace.push(format!("step {step}: callback {halt:?}"));
                    halt
                };
                daemon.restart_callback(&shared, &home, halt).await?;
            }
            6..48 => {
                let mut world = lock(&shared);
                let index =
                    usize::try_from(world.rng.below(TASK_THREADS.len() as u64)).map_err(text)?;
                accept(&mut world, index, &daemon.callback)?;
            }
            _ => {}
        }
        if !lock(&shared).violations.is_empty() {
            break;
        }
    }
    lock(&shared).faults = false;
    let deadline = Instant::now() + DRAIN_LIMIT;
    loop {
        let drained = {
            let world = lock(&shared);
            !world.violations.is_empty()
                || world.store.pending_inbox_tasks().map_err(text)?.is_empty()
        };
        if drained || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    daemon.stop().await;
    let fallback = std::fs::read_to_string(home.fallback_log_path()).unwrap_or_default();
    let mut world = lock(&shared);
    check_end(&mut world, &fallback)?;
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
fn origin_thread_delivery_simulation() {
    run_seeds(TEST, &seeds(0..32), simulate);
}

/// A thread whose send runs on a blocking thread, as an agent's does, and
/// finishes only when the test lets it
struct BlockingThread {
    started: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl SimulatedThread for BlockingThread {
    fn knock(
        &self,
        _: ThreadId,
        _: String,
    ) -> Pin<Box<dyn Future<Output = Result<AttemptOutcome, AppError>> + Send + '_>> {
        let started = self
            .started
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let release = self
            .release
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        Box::pin(async move {
            let Some(release) = release else {
                return Err(AppError::Internal {
                    message: "the event went out a second time".into(),
                });
            };
            tokio::task::spawn_blocking(move || {
                if let Some(started) = started {
                    let _ = started.send(());
                }
                let _ = release.recv();
            })
            .await
            .map_err(|error| AppError::Internal {
                message: error.to_string(),
            })?;
            Ok(AttemptOutcome::Settle(DeliveryOutcome::Delivered))
        })
    }
}

/// A home whose one task holds one event for its origin thread, and a thread
/// that takes it on a blocking thread once released
struct SendUnderWay {
    _dir: tempfile::TempDir,
    home: Home,
    task: TaskId,
    thread: Option<BlockingThread>,
    started: tokio::sync::oneshot::Receiver<()>,
    release: std::sync::mpsc::Sender<()>,
}

impl SendUnderWay {
    fn new() -> Result<Self, String> {
        let dir = scratch_dir()?;
        let home = Home::resolve(Some(dir.path().join("state"))).map_err(text)?;
        home.ensure().map_err(text)?;
        let machine =
            MachineId::from_uuid(Uuid::from_u128(0x0400_0000_0000_7000_8000_0000_0000_0001));
        let route = route(0, 0, machine, machine, dir.path())?;
        let mut store = Store::open(&home.db_path()).map_err(text)?;
        store.insert_origin_route(&route).map_err(text)?;
        store
            .accept_inbound_event(&next_event(&route, 1, true)?)
            .map_err(text)?;
        let (started_tx, started) = tokio::sync::oneshot::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        Ok(Self {
            _dir: dir,
            home,
            task: route.task,
            thread: Some(BlockingThread {
                started: Mutex::new(Some(started_tx)),
                release: Mutex::new(Some(release_rx)),
            }),
            started,
            release,
        })
    }

    fn door(&mut self) -> Result<ThreadDoor, String> {
        let thread = self.thread.take().ok_or("the door is already taken")?;
        Ok(ThreadDoor::Simulated(Arc::new(thread)))
    }

    /// Wait until the send runs on its blocking thread
    async fn started(&mut self) -> Result<(), String> {
        tokio::time::timeout(Duration::from_secs(30), &mut self.started)
            .await
            .map_err(text)?
            .map_err(text)
    }

    /// How the event stands in the inbox
    fn delivery(&self) -> Result<Option<DeliveryState>, String> {
        let inbox = Store::open(&self.home.db_path())
            .map_err(text)?
            .inbound_events(self.task)
            .map_err(text)?;
        Ok(inbox.into_iter().next().map(|entry| entry.delivery))
    }
}

/// A daemon that stops while a send to the origin thread is under way waits
/// for the send and saves its result, so the next daemon does not send the
/// event again
#[tokio::test]
async fn daemon_stop_saves_a_send_under_way() -> Result<(), String> {
    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    let mut send = SendUnderWay::new()?;
    let args = SupervisorArgs::new(send.home.clone(), None).with_door(send.door()?);
    let (supervisor, handle) = Actor::spawn(None, SupervisorActor, args)
        .await
        .map_err(text)?;
    send.started().await?;
    supervisor.stop(None);
    // a stop that cut the send off would be done by now
    tokio::time::sleep(Duration::from_millis(300)).await;
    send.release.send(()).map_err(text)?;
    handle.await.map_err(text)?;
    match send.delivery()? {
        Some(DeliveryState::Delivered { .. }) => Ok(()),
        other => Err(format!("the sent event settled as {other:?}")),
    }
}

/// A callback actor killed while its stop waits for a send aborts the worker,
/// so nothing it left behind delivers or settles after the actor ended
#[tokio::test]
async fn a_kill_during_the_stop_wait_aborts_the_worker() -> Result<(), String> {
    let mut send = SendUnderWay::new()?;
    let clock = Clock::System;
    let (store, store_handle) = Actor::spawn(
        None,
        StoreActor,
        StoreArgs {
            path: send.home.db_path(),
            clock,
        },
    )
    .await
    .map_err(text)?;
    let (callback, handle) = Actor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: store.clone(),
            home: send.home.clone(),
            notifier: None,
            machine_name: "simulation".into(),
            claude_sessions: None,
            waiters: WaiterRegistry::spawn(None).await.map_err(text)?,
            door: send.door()?,
        },
    )
    .await
    .map_err(text)?;
    callback
        .cast(CallbackMsg::DispatchInbox { id: send.task })
        .map_err(text)?;
    send.started().await?;
    callback.stop(None);
    // let the stop reach its wait for the worker
    tokio::time::sleep(Duration::from_millis(100)).await;
    callback.kill();
    handle.await.map_err(text)?;
    send.release.send(()).map_err(text)?;
    // a worker that outlived its actor would settle the event by now
    tokio::time::sleep(Duration::from_millis(300)).await;
    let delivery = send.delivery()?;
    store.stop(None);
    let _ = store_handle.await;
    match delivery {
        Some(DeliveryState::PendingDelivery { .. }) => Ok(()),
        other => Err(format!(
            "a worker outlived its killed actor and settled the event as {other:?}"
        )),
    }
}
