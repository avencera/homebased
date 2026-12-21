//! Deterministic simulation of the queue actor
//!
//! The real queue, store, and memory actors run on a paused current-thread
//! runtime against a SQLite file. Fake workers replace the supervisor, the
//! `task run` worker processes, and the task actor that watches them; each
//! makes the same store transitions as the code it stands for. A seeded
//! driver submits, cancels, and preempts jobs, moves workers through claim,
//! start, exit, yield, and crash, fails cleanups, releases attention, jumps
//! the clock past the launch bound and the hold, and restarts the daemon.
//! After each step it checks:
//!
//! - no job or resource ever has two children running, counting a lost
//!   worker's children until cleanup removes them
//! - no run stays `Launching` past the confirmation bound while the daemon is up
//! - the stored queue invariants hold
//!
//! Then it lets everything finish and checks that every job ended once, with
//! dense event sequences and one final event that matches its state.
//! [`outbox`] carries the jobs' events to their origin over a faulty network
//! and checks that each one arrives and settles exactly once

mod outbox;

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use nix::unistd::Pid;
use ractor::{Actor, ActorRef};
use serde_json::json;
use tempfile::TempDir;
use tokio::task::JoinHandle;

use self::outbox::Origin;
use super::super::{LAUNCH_CONFIRMATION_BOUND, QueueActor, QueueArgs, RunProcesses};
use crate::clock::Clock;
use crate::config::MemoryConfig;
use crate::daemon::actors::memory::{MemoryActor, MemoryArgs, MemoryLimits, MemoryMsg};
use crate::daemon::actors::store::StoreArgs;
use crate::daemon::actors::{StoreActor, StoreMsg, call};
use crate::domain::{
    ExitReason, ProcessGroupExitEvidence, ProcessStatus, TaskEnv, TaskId, TaskRow,
};
use crate::error::AppError;
use crate::home::Home;
use crate::machine::{MachineId, load_or_create_machine_id};
use crate::queue::checkpoint::Checkpoint;
use crate::queue::ci::{CiConfig, CommitFrom, CommitOrigin};
use crate::queue::classify::YIELD_EXIT_CODE;
use crate::queue::gpu::DetectedResource;
use crate::queue::schedule::NoticeThresholds;
use crate::queue::spec::JobSpec;
use crate::queue::{
    CleanupFailure, JobEventKind, JobId, JobState, OperationId, QueueError, ResourceId,
    ResourceName, RunPhase,
};
use crate::store::queue::{CancelResult as JobCancel, NewJob};
use crate::store::{CancelResult, Store};
use crate::test_support::sim::{Rng, run_seeds, seeds};

const TEST: &str = "daemon::actors::queue::tests::sim::queue_simulation";
/// Chaos steps per seed before the drain
const STEPS: usize = 160;
const MAX_JOBS: usize = 10;
const MAX_RESTARTS: u32 = 6;
/// Slack past the confirmation bound before a `Launching` run counts as stuck:
/// a few reconcile passes
const STUCK_SLACK: Duration = Duration::from_secs(2);
/// How often a child that exits leaves a detached helper running, which only
/// the run's cleanup sweep removes
const HELPER_PERCENT: u64 = 15;

/// One worker process, from spawn until it is gone
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Life {
    /// Holds the runner lock and has not claimed its task
    Spawned,
    /// Won `Queued -> Running`; its child has not started
    Claimed,
    /// Its child runs and the run is confirmed
    Running,
    /// The worker exited or died; `orphans` while a lost child or a detached
    /// helper it left behind may still run, until a cleanup or a release
    /// removes them
    Gone { orphans: bool },
}

struct Worker {
    task: TaskId,
    job: usize,
    resource: ResourceId,
    life: Life,
    sigterm: bool,
    yield_asked: bool,
    /// `exit.json` written but not committed: the worker died in between
    exit_file: Option<(ExitReason, ProcessGroupExitEvidence)>,
}

impl Worker {
    fn alive(&self) -> bool {
        !matches!(self.life, Life::Gone { .. })
    }

    /// Whether children of this worker may still run on its resource
    fn occupies(&self) -> bool {
        matches!(self.life, Life::Running | Life::Gone { orphans: true })
    }
}

/// What a submit asks for
#[derive(Debug, Clone, Copy)]
struct Submission {
    priority: &'static str,
    mode: &'static str,
    hold: bool,
    steps: u64,
    pin: bool,
}

/// Everything outside the daemon: worker processes, the driver's random
/// source, and the trace a replay reproduces
struct World {
    rng: Rng,
    /// The workers' own database connection, like `task run`'s
    store: Store,
    machine: MachineId,
    jobs: Vec<JobId>,
    resources: Vec<(ResourceId, String)>,
    workers: Vec<Worker>,
    /// A scripted sweep that must leave its orphan in place
    fail_cleanup: Option<TaskId>,
    /// Tasks the current daemon life watches, as its task actors would, in
    /// the order it began watching them
    watched: Vec<TaskId>,
    next_pid: i32,
    trace: Vec<String>,
    violations: Vec<String>,
    /// Children started on any resource
    children: usize,
    /// The machine that submitted every job
    origin: Origin,
}

impl World {
    fn job_index(&self, job: JobId) -> usize {
        self.jobs
            .iter()
            .position(|known| *known == job)
            .unwrap_or(usize::MAX)
    }

    fn resource_name(&self, resource: ResourceId) -> &str {
        self.resources
            .iter()
            .find(|(id, _)| *id == resource)
            .map_or("?", |(_, name)| name.as_str())
    }

    fn worker(&mut self, task: TaskId) -> Option<&mut Worker> {
        self.workers
            .iter_mut()
            .rev()
            .find(|worker| worker.task == task)
    }

    fn watch(&mut self, task: TaskId) {
        if !self.watched.contains(&task) {
            self.watched.push(task);
        }
    }

    fn note(&mut self, line: String) {
        self.trace.push(line);
    }

    fn violate(&mut self, line: String) {
        self.trace.push(format!("VIOLATION {line}"));
        self.violations.push(line);
    }
}

type Shared = Arc<Mutex<World>>;

fn lock(world: &Shared) -> std::sync::MutexGuard<'_, World> {
    world
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The supervisor, its task actors, and the cleanup sweep, as one daemon
/// life sees them
struct SimProcesses {
    world: Shared,
    store: ActorRef<StoreMsg>,
}

impl RunProcesses for SimProcesses {
    async fn launch(&self, task: TaskId, prepared: Result<(), AppError>) -> Result<(), AppError> {
        if let Err(error) = prepared {
            // supervisor::finish_spawn_failed
            call(&self.store, |reply| StoreMsg::CasExit {
                id: task,
                from: ProcessStatus::Queued,
                reason: ExitReason::SpawnFailed {
                    message: error.to_string(),
                },
                evidence: ProcessGroupExitEvidence::NoChildSpawned.into(),
                worker_thread: None,
                reply,
            })
            .await?;
            return Ok(());
        }
        // supervisor::launch_queue_run: only a launching run whose task is
        // still queued gets a worker
        let checkpoint = call(&self.store, |reply| StoreMsg::QueueCheckpoint {
            task,
            reply,
        })
        .await?;
        let Some(checkpoint) = checkpoint else {
            return Ok(());
        };
        let row = call(&self.store, |reply| StoreMsg::GetTask { id: task, reply })
            .await?
            .ok_or(AppError::TaskNotFound { id: task })?;
        if !matches!(checkpoint.run.phase, RunPhase::Launching { .. })
            || row.status() != ProcessStatus::Queued
        {
            return Ok(());
        }
        let pid = {
            let mut world = lock(&self.world);
            // supervisor::launch_accepted: a held runner lock means a worker
            // already exists, so it is only watched
            if world.worker(task).is_some_and(|worker| worker.alive()) {
                world.watch(task);
                return Ok(());
            }
            let job = world.job_index(checkpoint.run.job);
            let resource = checkpoint.run.resource;
            let line = format!(
                "spawn worker job#{job} on {}",
                world.resource_name(resource)
            );
            world.note(line);
            world.workers.push(Worker {
                task,
                job,
                resource,
                life: Life::Spawned,
                sigterm: false,
                yield_asked: false,
                exit_file: None,
            });
            world.watch(task);
            world.next_pid += 1;
            world.next_pid
        };
        call(&self.store, |reply| StoreMsg::SetPid {
            id: task,
            pid,
            reply,
        })
        .await
    }

    async fn observe(&self, task: TaskId) -> Result<(), AppError> {
        let row = call(&self.store, |reply| StoreMsg::GetTask { id: task, reply })
            .await?
            .ok_or(AppError::TaskNotFound { id: task })?;
        if row.status() == ProcessStatus::Running {
            lock(&self.world).watch(task);
        }
        Ok(())
    }

    fn signal_stop(&self, task: TaskId, result: &CancelResult) {
        if !matches!(result, CancelResult::SignalWorker(_)) {
            return;
        }
        let mut world = lock(&self.world);
        if let Some(worker) = world.worker(task).filter(|worker| worker.alive()) {
            worker.sigterm = true;
            let job = worker.job;
            world.note(format!("sigterm job#{job}"));
        }
    }

    fn request_yield(&self, checkpoint: &Checkpoint) -> Result<(), AppError> {
        let mut world = lock(&self.world);
        // each reconcile repeats the request until the run ends
        if let Some(worker) = world
            .worker(checkpoint.run.task)
            .filter(|worker| !worker.yield_asked)
        {
            worker.yield_asked = true;
            let job = worker.job;
            world.note(format!("yield asked job#{job}"));
        }
        Ok(())
    }

    async fn cleanup(&self, row: TaskRow, _protected: BTreeSet<Pid>) -> Result<(), CleanupFailure> {
        let (pause, result) = {
            let mut world = lock(&self.world);
            let pause = Duration::from_millis(world.rng.range(0..2_000));
            let orphans = world
                .worker(row.id)
                .is_some_and(|worker| worker.life == (Life::Gone { orphans: true }));
            // a sweep fails more often when a dead worker left processes behind
            let result = if world.fail_cleanup == Some(row.id)
                || (orphans && world.rng.chance(30))
                || world.rng.chance(4)
            {
                Err(CleanupFailure::ProcessGroupUnconfirmed)
            } else {
                Ok(())
            };
            (pause, result)
        };
        tokio::time::sleep(pause).await;
        let mut world = lock(&self.world);
        let job = world.worker(row.id).map_or(usize::MAX, |worker| worker.job);
        if result.is_ok()
            && let Some(worker) = world.worker(row.id)
            && worker.life == (Life::Gone { orphans: true })
        {
            worker.life = Life::Gone { orphans: false };
        }
        world.note(format!("cleanup job#{job} ok={}", result.is_ok()));
        result
    }
}

/// One daemon life: the actors a restart replaces
struct Daemon {
    store: ActorRef<StoreMsg>,
    memory: ActorRef<MemoryMsg>,
    queue: ActorRef<super::super::QueueMsg>,
    handles: Vec<JoinHandle<()>>,
    /// Job event deliveries in flight, which a crash abandons
    deliveries: Vec<JoinHandle<()>>,
    up_since: DateTime<Utc>,
}

struct Sim {
    _dir: TempDir,
    home: Home,
    clock: Clock,
    world: Shared,
    daemon: Option<Daemon>,
    restarts: u32,
}

fn origin() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0)
        .single()
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

impl Sim {
    async fn new(seed: u64) -> Result<Self, String> {
        let dir = crate::test_support::sim::scratch_dir()?;
        let home = Home::resolve(Some(dir.path().join("state"))).map_err(text)?;
        home.ensure().map_err(text)?;
        let machine = load_or_create_machine_id(&home).map_err(text)?;
        let clock = Clock::following_tokio(origin());
        let store = Store::open(&home.db_path())
            .map_err(text)?
            .with_clock(clock);
        let detected: Vec<_> = ["gpu0", "gpu1"]
            .into_iter()
            .enumerate()
            .map(|(index, name)| {
                Ok(DetectedResource {
                    name: ResourceName::parse(name).map_err(text)?,
                    device: Some(u32::try_from(index).map_err(text)?),
                    uuid: None,
                })
            })
            .collect::<Result<_, String>>()?;
        store
            .ensure_detected_resources(machine, &detected)
            .map_err(text)?;
        let resources = store
            .resources_on(machine)
            .map_err(text)?
            .into_iter()
            .map(|record| (record.resource.id, record.resource.name.to_string()))
            .collect();
        let world = Arc::new(Mutex::new(World {
            rng: Rng::new(seed),
            store,
            machine,
            jobs: Vec::new(),
            resources,
            workers: Vec::new(),
            fail_cleanup: None,
            watched: Vec::new(),
            next_pid: 1000,
            trace: Vec::new(),
            violations: Vec::new(),
            children: 0,
            origin: Origin::open(dir.path(), clock)?,
        }));
        let mut sim = Self {
            _dir: dir,
            home,
            clock,
            world,
            daemon: None,
            restarts: 0,
        };
        sim.start().await?;
        Ok(sim)
    }

    async fn start(&mut self) -> Result<(), String> {
        let machine = lock(&self.world).machine;
        let (store, store_handle) = Actor::spawn(
            None,
            StoreActor,
            StoreArgs {
                path: self.home.db_path(),
                clock: self.clock,
            },
        )
        .await
        .map_err(text)?;
        let (memory, memory_handle) = Actor::spawn(
            None,
            MemoryActor,
            MemoryArgs {
                limits: MemoryLimits::new(&MemoryConfig::default()),
                store: store.clone(),
                machine,
            },
        )
        .await
        .map_err(text)?;
        // supervisor recovery: every non-terminal task outside a queue
        // reservation gets a task actor, so a worker that died while the
        // daemon was down is noticed
        let rows = call(&store, |reply| StoreMsg::NonTerminal { reply })
            .await
            .map_err(text)?;
        {
            let mut world = lock(&self.world);
            world.watched.clear();
            for row in rows {
                if row.status() != ProcessStatus::Queued {
                    world.watch(row.id);
                }
            }
        }
        let processes = Arc::new(SimProcesses {
            world: Arc::clone(&self.world),
            store: store.clone(),
        });
        let (queue, queue_handle) = Actor::spawn(
            None,
            QueueActor::<SimProcesses>::new(),
            QueueArgs {
                home: self.home.clone(),
                machine,
                store: store.clone(),
                processes,
                thresholds: NoticeThresholds::default(),
                ci: CiConfig::default(),
                commits: CommitOrigin {
                    from: CommitFrom::Remote,
                    program: PathBuf::from("homebased"),
                },
                memory: memory.clone(),
                clock: self.clock,
                stall: None,
            },
        )
        .await
        .map_err(text)?;
        self.daemon = Some(Daemon {
            store,
            memory,
            queue,
            handles: vec![queue_handle, memory_handle, store_handle],
            deliveries: Vec::new(),
            up_since: self.clock.now(),
        });
        Ok(())
    }

    /// Kill the daemon's actors mid-flight, as a crash would, leave it down
    /// for a while, and start again
    ///
    /// Long jumps of the clock, past the hold and the notice thresholds,
    /// happen here: a running daemon reconciles every 250 ms, so moving its
    /// clock by half an hour would cost thousands of passes
    async fn restart(&mut self) -> Result<(), String> {
        self.shutdown().await;
        self.restarts += 1;
        // the API commits a cancel on its own connection, so one can land
        // while the queue actor is down and must still stop the run later
        if lock(&self.world).rng.chance(30) {
            lock(&self.world).note("while the daemon is down:".into());
            self.control(true)?;
        }
        let down = {
            let mut world = lock(&self.world);
            let down = match world.rng.below(100) {
                0..20 => Duration::from_secs(31 * 60),
                20..35 => Duration::from_secs(16 * 60),
                _ => Duration::from_millis(world.rng.range(0..15_000)),
            };
            world.note(format!("daemon restart after {}s down", down.as_secs()));
            down
        };
        tokio::time::sleep(down).await;
        self.start().await
    }

    fn store(&self) -> Result<ActorRef<StoreMsg>, String> {
        self.daemon
            .as_ref()
            .map(|daemon| daemon.store.clone())
            .ok_or_else(|| "the daemon is down".to_owned())
    }

    /// The task actors of watched tasks whose worker released its lock
    async fn watch_pass(&mut self) -> Result<(), String> {
        let store = self.store()?;
        let due: Vec<(TaskId, Option<(ExitReason, ProcessGroupExitEvidence)>)> = {
            let mut world = lock(&self.world);
            let watched = world.watched.clone();
            watched
                .into_iter()
                .filter_map(|task| match world.worker(task) {
                    Some(worker) if worker.alive() => None,
                    Some(worker) => Some((task, worker.exit_file.clone())),
                    None => Some((task, None)),
                })
                .collect()
        };
        for (task, exit_file) in due {
            let row = call(&store, |reply| StoreMsg::GetTask { id: task, reply })
                .await
                .map_err(text)?
                .ok_or_else(|| format!("watched task {task} is missing"))?;
            lock(&self.world).watched.retain(|watched| *watched != task);
            if row.state.is_terminal() {
                continue;
            }
            // task actor apply_exit or apply_lost
            let from = row.status();
            let applied = match exit_file {
                Some((reason, evidence)) => call(&store, |reply| StoreMsg::CasExit {
                    id: task,
                    from,
                    reason,
                    evidence: evidence.into(),
                    worker_thread: None,
                    reply,
                })
                .await
                .map_err(text)?,
                None => call(&store, |reply| StoreMsg::CasStatus {
                    id: task,
                    from,
                    to: ProcessStatus::Lost,
                    worker_thread: None,
                    reply,
                })
                .await
                .map_err(text)?,
            };
            let mut world = lock(&self.world);
            let job = world.worker(task).map_or(usize::MAX, |worker| worker.job);
            let status = applied.map_or_else(|| "raced".to_owned(), |row| row.status().to_string());
            world.note(format!("watch settles job#{job} as {status}"));
        }
        Ok(())
    }

    /// Advance one worker process by one step
    fn step_worker(&mut self, index: usize, chaos: bool) -> Result<(), String> {
        let mut world = lock(&self.world);
        let world = &mut *world;
        let Some(worker) = world.workers.get(index) else {
            return Ok(());
        };
        let (task, job, resource, life, sigterm, yield_asked) = (
            worker.task,
            worker.job,
            worker.resource,
            worker.life,
            worker.sigterm,
            worker.yield_asked,
        );
        let roll = world.rng.below(100);
        let next = match life {
            Life::Gone { .. } => return Ok(()),
            Life::Spawned if chaos && roll < 6 => {
                world.note(format!("worker job#{job} dies before its claim"));
                Life::Gone { orphans: false }
            }
            Life::Spawned => {
                let claimed = world
                    .store
                    .cas_status_with_worker_thread(
                        task,
                        ProcessStatus::Queued,
                        ProcessStatus::Running,
                        None,
                    )
                    .map_err(text)?
                    .is_some();
                if claimed {
                    world.note(format!("worker job#{job} claims"));
                    Life::Claimed
                } else {
                    world.note(format!("worker job#{job} lost the claim and exits"));
                    Life::Gone { orphans: false }
                }
            }
            Life::Claimed if sigterm => {
                world.note(format!("worker job#{job} cancelled before its child"));
                commit_exit(world, task, &ExitReason::Cancelled)?;
                Life::Gone { orphans: false }
            }
            Life::Claimed if chaos && roll < 5 => {
                world.note(format!("worker job#{job} dies before its child"));
                Life::Gone { orphans: false }
            }
            Life::Claimed => {
                check_start(world, index, task, job, resource);
                world.store.confirm_job_run_started(task).map_err(text)?;
                world.children += 1;
                world.note(format!(
                    "child starts job#{job} on {}",
                    world.resource_name(resource)
                ));
                Life::Running
            }
            Life::Running if sigterm => {
                let orphans = chaos && world.rng.chance(HELPER_PERCENT);
                world.note(format!(
                    "child job#{job} stops on sigterm, helpers={orphans}"
                ));
                commit_exit(world, task, &ExitReason::Cancelled)?;
                Life::Gone { orphans }
            }
            Life::Running if yield_asked && (!chaos || roll < 60) => {
                let orphans = chaos && world.rng.chance(HELPER_PERCENT);
                world.note(format!("child job#{job} yields, helpers={orphans}"));
                let reason = ExitReason::Exit {
                    code: YIELD_EXIT_CODE,
                };
                commit_exit(world, task, &reason)?;
                Life::Gone { orphans }
            }
            Life::Running if chaos && roll < 55 => Life::Running,
            Life::Running if !chaos || roll < 89 => {
                let code = if !chaos || roll < 82 { 0 } else { 1 };
                let orphans = chaos && world.rng.chance(HELPER_PERCENT);
                world.note(format!("child job#{job} exits {code}, helpers={orphans}"));
                commit_exit(world, task, &ExitReason::Exit { code })?;
                Life::Gone { orphans }
            }
            Life::Running if roll < 96 => {
                let orphans = world.rng.chance(50);
                world.note(format!("worker job#{job} dies, orphans={orphans}"));
                Life::Gone { orphans }
            }
            Life::Running => {
                world.note(format!("worker job#{job} dies after writing exit.json"));
                if let Some(worker) = world.workers.get_mut(index) {
                    worker.exit_file = Some((
                        ExitReason::Exit { code: 0 },
                        ProcessGroupExitEvidence::ConfirmedExited,
                    ));
                }
                Life::Gone { orphans: false }
            }
        };
        if let Some(worker) = world.workers.get_mut(index) {
            worker.life = next;
        }
        Ok(())
    }

    async fn submit(&mut self) -> Result<(), String> {
        let submission = {
            let mut world = lock(&self.world);
            Submission {
                priority: world
                    .rng
                    .pick(&["low", "medium", "high"])
                    .copied()
                    .unwrap_or("low"),
                mode: world
                    .rng
                    .pick(&["wait", "restart", "yield"])
                    .copied()
                    .unwrap_or("wait"),
                hold: world.rng.chance(30),
                steps: world.rng.range(1..3),
                pin: world.rng.chance(15),
            }
        };
        self.submit_with(submission)
    }

    fn submit_with(&mut self, submission: Submission) -> Result<(), String> {
        let Submission {
            priority,
            mode,
            hold,
            steps,
            pin,
        } = submission;
        let mut world = lock(&self.world);
        let mut spec = json!({
            "api_version": 1,
            "thread": "77777777-7777-4777-8777-777777777777",
            "name": "sim",
            "cwd": self.home.root(),
            "priority": priority,
            "preempt": { "mode": mode, "hold": hold },
            // found on the job's path: macOS has no /bin/true
            "steps": vec![json!({ "type": "task", "command": ["true"] }); usize::try_from(steps).map_err(text)?],
        });
        if pin {
            spec["resource"] = json!("gpu0");
        }
        let id = JobId::new();
        let machine = world.machine;
        let spec = JobSpec::parse_value(&spec).map_err(text)?;
        let env = TaskEnv {
            path: "/usr/bin:/bin".into(),
            home: "/tmp".into(),
        };
        // the origin saves its route before it sends the job
        world
            .origin
            .route(id, machine, &spec, env.clone(), &self.home)?;
        let origin = world.origin.machine;
        world
            .store
            .submit_job(&NewJob {
                id,
                machine,
                origin,
                spec,
                env,
                origin_protocol: crate::fleet::protocol::CLUSTER_PROTOCOL_VERSION,
                submitted_at: None,
                placement: None,
            })
            .map_err(text)?;
        world.jobs.push(id);
        let index = world.jobs.len() - 1;
        world.note(format!(
            "submit job#{index} {priority} {mode} hold={hold} steps={steps} pin={pin}"
        ));
        Ok(())
    }

    /// Cancel or preempt a random unfinished job through the store, as the
    /// API would
    fn control(&mut self, cancel: bool) -> Result<(), String> {
        let mut world = lock(&self.world);
        // a manual preempt stops a running job for a waiting one
        let mut open = Vec::new();
        for job in world.jobs.clone() {
            let record = world.store.job(job).map_err(text)?;
            if record.is_some_and(|record| match record.state {
                JobState::Active { .. } => true,
                JobState::Queued { .. } => cancel,
                _ => false,
            }) {
                open.push(job);
            }
        }
        let Some(&job) = world.rng.pick(&open) else {
            return Ok(());
        };
        let index = world.job_index(job);
        let machine = world.machine;
        let now = world.store.now();
        if cancel {
            let result = world
                .store
                .cancel_job(machine, OperationId::new(), job, now)
                .map_err(text)?;
            let kind = match result {
                JobCancel::Cancelled => "queued",
                JobCancel::Stopping { .. } => "stopping",
                JobCancel::AlreadyTerminal { .. } => "terminal",
            };
            world.note(format!("cancel job#{index}: {kind}"));
        } else {
            let result = match world
                .store
                .preempt_job(machine, OperationId::new(), job, now, None)
            {
                Ok(_) => "ok".to_owned(),
                // the reason alone, since ids differ between runs of a seed
                Err(AppError::Queue(QueueError::PreemptRefused { reason, .. })) => {
                    format!("refused: {reason}")
                }
                Err(error) => return Err(error.to_string()),
            };
            world.note(format!("preempt job#{index}: {result}"));
        }
        Ok(())
    }

    /// A person releases each resource held for attention, as `resource release` does
    fn release_attention(&mut self, all: bool) -> Result<(), String> {
        let mut world = lock(&self.world);
        let machine = world.machine;
        let records = world.store.resources_on(machine).map_err(text)?;
        for run in records.into_iter().filter_map(|record| record.run) {
            let RunPhase::Attention { id, .. } = run.phase else {
                continue;
            };
            if !all && !world.rng.chance(40) {
                continue;
            }
            // the person checked the leftovers before releasing
            if let Some(worker) = world.worker(run.task)
                && worker.life == (Life::Gone { orphans: true })
            {
                worker.life = Life::Gone { orphans: false };
            }
            world
                .store
                .release_resource_attention(machine, OperationId::new(), id)
                .map_err(text)?;
            let job = world.job_index(run.job);
            world.note(format!("release attention job#{job}"));
        }
        Ok(())
    }

    /// Fail any run that stayed `Launching` past the bound while the daemon
    /// was up, or after its worker confirmed the child started
    fn check_launching(&mut self) -> Result<(), String> {
        let up_since = self
            .daemon
            .as_ref()
            .map_or(self.clock.now(), |daemon| daemon.up_since);
        let now = self.clock.now();
        let bound =
            chrono::Duration::from_std(LAUNCH_CONFIRMATION_BOUND + STUCK_SLACK).map_err(text)?;
        let mut world = lock(&self.world);
        let machine = world.machine;
        let records = world.store.resources_on(machine).map_err(text)?;
        for run in records.into_iter().filter_map(|record| record.run) {
            let RunPhase::Launching { reserved_at } = run.phase else {
                continue;
            };
            let confirmed = world
                .workers
                .iter()
                .any(|worker| worker.task == run.task && worker.life == Life::Running);
            if confirmed {
                let job = world.job_index(run.job);
                world.violate(format!(
                    "run of job#{job} is Launching after its worker confirmed the child"
                ));
                continue;
            }
            let status = world.store.require_task(run.task).map_err(text)?.status();
            if status == ProcessStatus::Queued && now - reserved_at.max(up_since) > bound {
                let job = world.job_index(run.job);
                world.violate(format!(
                    "run of job#{job} stayed Launching since {reserved_at} (now {now})"
                ));
            }
        }
        if let Err(message) = world.store.check_queue_invariants() {
            world.violate(message);
        }
        Ok(())
    }

    async fn advance(&mut self, long: bool) {
        let pause = {
            let mut world = lock(&self.world);
            let roll = world.rng.below(100);
            match roll {
                0..25 if long => Duration::from_millis(world.rng.range(500..13_000)),
                _ => Duration::from_millis(world.rng.range(0..400)),
            }
        };
        tokio::time::sleep(pause).await;
    }

    async fn chaos_step(&mut self) -> Result<(), String> {
        self.watch_pass().await?;
        let (roll, jobs) = {
            let mut world = lock(&self.world);
            (world.rng.below(100), world.jobs.len())
        };
        match roll {
            0..14 if jobs < MAX_JOBS => self.submit().await?,
            14..18 => self.control(true)?,
            18..28 => self.control(false)?,
            28..32 => self.release_attention(false)?,
            32..36 if self.restarts < MAX_RESTARTS => self.restart().await?,
            _ => {}
        }
        self.pump_outbox(true).await?;
        self.settle_inbox(true)?;
        // each worker process moves on its own, some slower than others
        let count = lock(&self.world).workers.len();
        for index in 0..count {
            if lock(&self.world).rng.chance(35) {
                self.step_worker(index, true)?;
            }
        }
        self.advance(true).await;
        self.check_launching()?;
        self.check_outbox(false)
    }

    /// Let every worker finish without faults until the queue is empty
    async fn drain(&mut self) -> Result<(), String> {
        self.run_until("the queue settles", |sim| {
            Ok(sim.settled()? && sim.delivered()?)
        })
        .await
    }

    /// Move every worker without faults, release attention, and deliver
    /// events until `done`
    async fn run_until(
        &mut self,
        what: &str,
        done: impl Fn(&Self) -> Result<bool, String>,
    ) -> Result<(), String> {
        for _ in 0..600 {
            self.watch_pass().await?;
            self.release_attention(true)?;
            let count = lock(&self.world).workers.len();
            for index in 0..count {
                self.step_worker(index, false)?;
            }
            self.pump_outbox(false).await?;
            self.settle_inbox(false)?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            self.check_launching()?;
            if done(self)? {
                return Ok(());
            }
        }
        Err(format!("{what} never happened:\n{}", self.state()?))
    }

    /// Whether the worker of job `index` runs its child
    fn running(&self, index: usize) -> bool {
        lock(&self.world)
            .workers
            .iter()
            .any(|worker| worker.job == index && worker.life == Life::Running)
    }

    /// Job `index`'s state and its events other than attention notices
    fn outcome(&self, index: usize) -> Result<(String, Vec<JobEventKind>), String> {
        let world = lock(&self.world);
        let job = *world.jobs.get(index).ok_or("no such job")?;
        let state = world
            .store
            .job(job)
            .map_err(text)?
            .ok_or("a submitted job is missing")?
            .state;
        let events = world
            .store
            .job_events(job)
            .map_err(text)?
            .into_iter()
            .map(|event| event.event)
            .filter(|kind| *kind != JobEventKind::JobAttention)
            .collect();
        Ok((state.as_str().to_owned(), events))
    }

    fn ended(&self, index: usize) -> Result<bool, String> {
        let world = lock(&self.world);
        let job = *world.jobs.get(index).ok_or("no such job")?;
        Ok(world
            .store
            .job(job)
            .map_err(text)?
            .is_some_and(|record| record.state.is_terminal()))
    }

    fn settled(&self) -> Result<bool, String> {
        let world = lock(&self.world);
        let idle = world
            .store
            .resources_on(world.machine)
            .map_err(text)?
            .iter()
            .all(|record| record.run.is_none());
        let mut ended = true;
        for job in &world.jobs {
            let record = world
                .store
                .job(*job)
                .map_err(text)?
                .ok_or("a submitted job is missing")?;
            ended &= record.state.is_terminal();
        }
        Ok(idle && ended && world.workers.iter().all(|worker| !worker.alive()))
    }

    fn state(&self) -> Result<String, String> {
        let world = lock(&self.world);
        let mut out = String::new();
        for record in world.store.resources_on(world.machine).map_err(text)? {
            let _ = writeln!(out, "{}: {:?}", record.resource.name, record.run);
        }
        for (index, job) in world.jobs.iter().enumerate() {
            let state = world
                .store
                .job(*job)
                .map_err(text)?
                .map(|record| record.state.as_str().to_owned());
            let _ = writeln!(out, "job#{index}: {state:?}");
        }
        Ok(out)
    }

    /// Every job ended once, with dense events and exactly one final event,
    /// which matches its stored state
    fn check_events(&self) -> Result<(), String> {
        let mut world = lock(&self.world);
        let jobs = world.jobs.clone();
        for (index, job) in jobs.into_iter().enumerate() {
            let record = world
                .store
                .job(job)
                .map_err(text)?
                .ok_or("a submitted job is missing")?;
            let events = world.store.job_events(job).map_err(text)?;
            let seqs: Vec<u64> = events.iter().map(|event| event.seq).collect();
            let dense: Vec<u64> = (1..=events.len() as u64).collect();
            if seqs != dense {
                world.violate(format!("job#{index} event sequence {seqs:?} is not dense"));
            }
            let finals: Vec<_> = events
                .iter()
                .filter_map(|event| event.event.final_state())
                .collect();
            let kinds: Vec<_> = events.iter().map(|event| event.event).collect();
            world.note(format!("events job#{index}: {kinds:?}"));
            // an attention notice may follow the final event when the ended
            // run's cleanup fails
            if finals != [record.state.as_str()] {
                world.violate(format!(
                    "job#{index} ended {} with final events {finals:?}",
                    record.state.as_str()
                ));
            }
        }
        Ok(())
    }

    /// At least one child started, so a launch path that fails every job
    /// before it spawns a worker, which no other check notices, fails the seed
    fn check_some_started(&self) -> Result<(), String> {
        let world = lock(&self.world);
        if world.children == 0 {
            return Err(format!("none of {} jobs started a child", world.jobs.len()));
        }
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(daemon) = self.daemon.take() {
            for delivery in &daemon.deliveries {
                delivery.abort();
            }
            for delivery in daemon.deliveries {
                let _ = delivery.await;
            }
            lock(&self.world).origin.delivering.clear();
            daemon.queue.kill();
            daemon.memory.kill();
            daemon.store.kill();
            for handle in daemon.handles {
                let _ = handle.await;
            }
        }
    }
}

/// Record a worker's exit the way `task run` does: `exit.json`, then the commit
fn commit_exit(world: &mut World, task: TaskId, reason: &ExitReason) -> Result<(), String> {
    world
        .store
        .cas_worker_exit(
            task,
            ProcessStatus::Running,
            reason,
            ProcessGroupExitEvidence::ConfirmedExited.into(),
            None,
            None,
        )
        .map_err(text)?;
    Ok(())
}

/// No job or resource may have two children at once
fn check_start(world: &mut World, index: usize, task: TaskId, job: usize, resource: ResourceId) {
    let mut clashes = Vec::new();
    for (other, worker) in world.workers.iter().enumerate() {
        if other == index || !worker.occupies() {
            continue;
        }
        if worker.task == task || worker.job == job {
            clashes.push(format!("job#{job} launched twice"));
        } else if worker.resource == resource {
            clashes.push(format!(
                "job#{job} started on {} while job#{} still runs there",
                world.resource_name(resource),
                worker.job
            ));
        }
    }
    for clash in clashes {
        world.violate(clash);
    }
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// Run one seed and return its trace, or the violations with the trace's tail
async fn simulate(seed: u64) -> Result<Vec<String>, String> {
    let mut sim = Sim::new(seed).await?;
    let mut outcome = Ok(());
    for _ in 0..STEPS {
        outcome = sim.chaos_step().await;
        if outcome.is_err() || !lock(&sim.world).violations.is_empty() {
            break;
        }
    }
    if outcome.is_ok() && lock(&sim.world).violations.is_empty() {
        outcome = sim.drain().await;
    }
    if outcome.is_ok() {
        outcome = sim.check_events();
    }
    if outcome.is_ok() {
        outcome = sim.check_outbox(true);
    }
    if outcome.is_ok() {
        outcome = sim.check_some_started();
    }
    sim.shutdown().await;
    let world = lock(&sim.world);
    let trace = world.trace.clone();
    if std::env::var_os("HOMEBASED_SIM_TRACE").is_some() {
        eprintln!("seed {seed} trace:\n{}", trace.join("\n"));
    }
    let violations = world.violations.clone();
    drop(world);
    if let Err(error) = outcome {
        return Err(report(&trace, &[error]));
    }
    if !violations.is_empty() {
        return Err(report(&trace, &violations));
    }
    Ok(trace)
}

fn report(trace: &[String], problems: &[String]) -> String {
    let tail = trace.len().saturating_sub(60);
    format!(
        "{}\nlast steps:\n{}",
        problems.join("\n"),
        trace.get(tail..).unwrap_or_default().join("\n")
    )
}

#[test]
fn queue_simulation() {
    run_seeds(TEST, &seeds(0..24), |seed| async move {
        simulate(seed).await.map(|_| ())
    });
}

/// A long sweep: `HOMEBASED_SIM_SEEDS=2000 cargo test --lib queue_simulation_sweep -- --ignored`
#[test]
#[ignore = "long sweep; run with --ignored"]
fn queue_simulation_sweep() {
    run_seeds(TEST, &seeds(0..500), |seed| async move {
        simulate(seed).await.map(|_| ())
    });
}

/// The recovery half of `recovery_user_cancel_before_marker_and_lost_worker_children`
/// in paused time: a cancel committed while the daemon is down stops the run
/// once it is back, a worker killed with its child left behind fails its job,
/// and the next job still runs
async fn recovery(sim: &mut Sim) -> Result<(), String> {
    let quiet = Submission {
        priority: "low",
        mode: "wait",
        hold: false,
        steps: 1,
        pin: false,
    };
    sim.submit_with(quiet)?;
    sim.run_until("job#0 runs", |sim| Ok(sim.running(0)))
        .await?;
    sim.shutdown().await;
    {
        let world = lock(&sim.world);
        let job = *world.jobs.first().ok_or("no job")?;
        let now = world.store.now();
        let result = world
            .store
            .cancel_job(world.machine, OperationId::new(), job, now)
            .map_err(text)?;
        let JobCancel::Stopping { task, .. } = result else {
            return Err(format!("cancel while down answered {result:?}"));
        };
        // the API sets the marker only through a running daemon
        let marker = world
            .store
            .require_task(task)
            .map_err(text)?
            .cancel_requested_at;
        if marker.is_some() {
            return Err("the cancel set the marker while the daemon was down".into());
        }
    }
    sim.start().await?;
    // the child loops until stopped; give the restarted queue actor a few
    // reconcile passes to signal it before the worker moves again
    tokio::time::sleep(Duration::from_secs(1)).await;
    if !lock(&sim.world)
        .workers
        .iter()
        .any(|worker| worker.job == 0 && worker.sigterm)
    {
        return Err("the restarted daemon never signalled job#0's run to stop".into());
    }
    sim.run_until("job#0 ends", |sim| sim.ended(0)).await?;
    let cancelled = ("cancelled".to_owned(), vec![JobEventKind::JobCancelled]);
    if sim.outcome(0)? != cancelled {
        return Err(format!("job#0 ended {:?}", sim.outcome(0)?));
    }

    sim.submit_with(quiet)?;
    sim.run_until("job#1 runs", |sim| Ok(sim.running(1)))
        .await?;
    let task = {
        let mut world = lock(&sim.world);
        let worker = world
            .workers
            .iter_mut()
            .find(|worker| worker.job == 1)
            .ok_or("job#1 has no worker")?;
        // SIGKILL: the worker is gone and its child runs on until cleanup
        worker.life = Life::Gone { orphans: true };
        worker.task
    };
    sim.run_until("job#1 ends", |sim| sim.ended(1)).await?;
    let failed = ("failed".to_owned(), vec![JobEventKind::JobFailed]);
    if sim.outcome(1)? != failed {
        return Err(format!("job#1 ended {:?}", sim.outcome(1)?));
    }
    let status = lock(&sim.world)
        .store
        .require_task(task)
        .map_err(text)?
        .status();
    if status != ProcessStatus::Lost {
        return Err(format!("job#1's task is {status}, not lost"));
    }

    sim.submit_with(quiet)?;
    sim.run_until("job#2 ends", |sim| sim.ended(2)).await?;
    let succeeded = ("succeeded".to_owned(), vec![JobEventKind::JobSucceeded]);
    if sim.outcome(2)? != succeeded {
        return Err(format!("job#2 ended {:?}", sim.outcome(2)?));
    }
    sim.drain().await?;
    sim.check_events()?;
    sim.check_outbox(true)?;
    let violations = lock(&sim.world).violations.clone();
    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations.join("\n"))
    }
}

#[test]
fn a_cancel_while_down_and_a_lost_worker_recover() {
    let test = "daemon::actors::queue::tests::sim::a_cancel_while_down_and_a_lost_worker_recover";
    run_seeds(test, &seeds(0..4), |seed| async move {
        let mut sim = Sim::new(seed).await?;
        let outcome = recovery(&mut sim).await;
        sim.shutdown().await;
        outcome
    });
}

#[tokio::test(start_paused = true)]
async fn attention_keeps_a_cancelled_workers_gpu_across_restart() -> Result<(), String> {
    let mut sim = Sim::new(0).await?;
    let pinned = Submission {
        priority: "medium",
        mode: "yield",
        hold: false,
        steps: 1,
        pin: true,
    };
    sim.submit_with(pinned)?;
    sim.run_until("first child starts", |sim| Ok(sim.running(0)))
        .await?;
    sim.shutdown().await;
    {
        let mut world = lock(&sim.world);
        let stopped = world
            .store
            .cancel_job(
                world.machine,
                OperationId::new(),
                world.jobs[0],
                world.store.now(),
            )
            .map_err(text)?;
        let JobCancel::Stopping { task, .. } = stopped else {
            return Err(format!("unexpected cancel result {stopped:?}"));
        };
        world.worker(task).ok_or("missing worker")?.life = Life::Gone { orphans: true };
        world.fail_cleanup = Some(task);
    }
    sim.submit_with(pinned)?;
    sim.start().await?;
    sim.watch_pass().await?;
    // let the sweep finish without the drain's automatic attention release
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        sim.outcome(0)?,
        ("cancelled".into(), vec![JobEventKind::JobCancelled])
    );
    sim.shutdown().await;
    sim.start().await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    {
        let world = lock(&sim.world);
        let events = world.store.job_events(world.jobs[0]).map_err(text)?;
        assert_eq!(
            events.last().map(|e| e.event),
            Some(JobEventKind::JobAttention)
        );
        assert_eq!(world.workers.len(), 1);
        assert!(world.workers[0].occupies());
    }
    assert_eq!(sim.outcome(1)?, ("queued".into(), vec![]));
    sim.release_attention(true)?;
    sim.drain().await?;
    assert_eq!(
        sim.outcome(1)?,
        ("succeeded".into(), vec![JobEventKind::JobSucceeded])
    );
    sim.check_events()?;
    sim.check_outbox(true)?;
    sim.shutdown().await;
    let world = lock(&sim.world);
    assert_eq!(world.children, 2);
    assert!(world.violations.is_empty(), "{:?}", world.trace);
    Ok(())
}

#[test]
fn a_seed_replays_the_same_run() {
    let traces: Vec<Vec<String>> = (0..2)
        .map(|_| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap_or_else(|error| panic!("runtime: {error}"));
            let trace = runtime
                .block_on(simulate(3))
                .unwrap_or_else(|error| panic!("seed 3: {error}"));
            runtime.shutdown_background();
            trace
        })
        .collect();
    assert!(traces[0].len() > 50, "{:?}", traces[0]);
    if let Some(step) = (0..traces[0].len().max(traces[1].len()))
        .find(|step| traces[0].get(*step) != traces[1].get(*step))
    {
        panic!(
            "seed 3 ran differently at step {step}: {:?} then {:?}\nreplay: cargo test --lib \
             daemon::actors::queue::tests::sim::a_seed_replays_the_same_run -- --exact \
             --nocapture",
            traces[0].get(step),
            traces[1].get(step)
        );
    }
}
