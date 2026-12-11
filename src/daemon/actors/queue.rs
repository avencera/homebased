//! One machine queue: reconcile stored runs, schedule work, and drive cleanup

use std::collections::{BTreeSet, HashMap};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};

use nix::unistd::Pid;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::task::AbortHandle;

use crate::clock::Clock;
use crate::daemon::actors::memory::{AtLevel, Grant, JobMemory, MemoryMsg};
use crate::daemon::actors::store::CHANGE_FALLBACK;
use crate::daemon::actors::{StoreMsg, call};
use crate::daemon::ci_gauge::{checkout_root, read_gauge};
use crate::domain::{
    API_VERSION, ActiveTurn, ProcessStatus, TaskId, TaskWorkload, ThreadId, Workload,
};
use crate::envrc::EnvrcPolicy;
use crate::error::AppError;
use crate::home::Home;
use crate::invocation::CommandLine;
use crate::invocation::{resolve_docker_binary, resolve_executable};
use crate::machine::MachineId;
use crate::memory::{MemPeak, TaskMemoryWait};
use crate::message::schedule::ScheduleMessageRequest;
use crate::message::{MessageId, MessageSendRequest, MessageSourceSelector, MessageTarget};
use crate::queue::ci::{Admission, CiConfig};
use crate::queue::schedule::{NoticeThresholds, QueuedState, decide};
use crate::queue::stall::{
    GpuStallConfig, IdleGpu, StallDue, StallWatch, StalledHead, alert_body, idle_gpus,
};
use crate::queue::{
    ActiveRun, CleanupFailure, JobId, Priority, QueueError, ResourceId, RunPhase, StepWorkload,
    StopCause,
};
use crate::store::queue::JobRecord;
use crate::store::queue::ci::CheckoutRun;

mod processes;

pub(crate) use processes::{RunProcesses, Supervised};

/// A reserved worker has this long to claim its task before the launch is abandoned
pub(crate) const LAUNCH_CONFIRMATION_BOUND: Duration = Duration::from_secs(10);
/// Pass interval while queued jobs wait, since memory room, preemption delays,
/// and CI admission change without a store commit
const RECONCILE_INTERVAL: Duration = Duration::from_millis(250);

pub(crate) const QUEUE_NAME: &str = "homebased.queue";

/// Wakeups are hints; each reconciliation rereads durable state
pub(crate) enum QueueMsg {
    /// Store mutation, task progress, startup, or recovery scan
    Reconcile,
    /// Completion belongs to an exact task and cleanup attempt
    CleanupFinished {
        resource: ResourceId,
        task: TaskId,
        attempt: u32,
        result: Result<(), CleanupFailure>,
    },
}

/// The store's handle to wake the queue after a committed change
///
/// Wakes coalesce: every commit made before a pass starts asks for that one
/// pass, so the queue's own writes during a pass ask for one more, not one each
#[derive(Clone)]
pub(crate) struct QueueWake {
    queue: ActorRef<QueueMsg>,
    /// Set while a wake is in the queue's mailbox and its pass has not started
    pending: Arc<AtomicBool>,
}

impl QueueWake {
    /// Ask for a pass unless one is already asked for
    pub(crate) fn wake(&self) {
        if !self.pending.swap(true, Ordering::AcqRel) {
            let _ = self.queue.cast(QueueMsg::Reconcile);
        }
    }
}

/// When the queue reconciles again if nothing is committed meanwhile
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pace {
    /// Queued jobs wait on memory room, a preemption delay, or CI admission,
    /// which change without a commit
    Poll,
    /// Only a commit or this time, a launch's confirmation bound or a CI
    /// run's `kill_after`, moves anything
    Until(Option<DateTime<Utc>>),
}

impl Pace {
    /// The earlier of two paces
    fn min(self, other: Self) -> Self {
        match (self, other) {
            (Self::Poll, _) | (_, Self::Poll) => Self::Poll,
            (Self::Until(a), Self::Until(b)) => Self::Until(match (a, b) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            }),
        }
    }

    /// How long the queue sleeps before its next pass with no commit
    ///
    /// A time the pass already reached was acted on in that pass, so it waits
    /// the poll interval rather than running the next pass at once, which
    /// would spin while nothing changes
    fn wait(self, now: DateTime<Utc>) -> Duration {
        match self {
            Self::Poll => RECONCILE_INTERVAL,
            Self::Until(None) => CHANGE_FALLBACK,
            Self::Until(Some(at)) => (at - now)
                .to_std()
                .unwrap_or(Duration::ZERO)
                .clamp(RECONCILE_INTERVAL, CHANGE_FALLBACK),
        }
    }
}

/// The machine-local queue actor, over the worker processes `P`
pub(crate) struct QueueActor<P>(PhantomData<fn() -> P>);

impl<P> QueueActor<P> {
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }
}

/// Fixed actor dependencies
pub(crate) struct QueueArgs<P> {
    /// State directory of this daemon
    pub home: Home,
    /// Authority that owns the queue
    pub machine: MachineId,
    /// Owner of the daemon store connection
    pub store: ActorRef<StoreMsg>,
    /// Starts, watches, signals and sweeps run workers
    pub processes: Arc<P>,
    /// Blocked notice settings from config.toml
    pub thresholds: NoticeThresholds,
    /// CI admission and checkout settings from config.toml
    pub ci: CiConfig,
    /// Where slot clones get the commits of CI jobs
    pub commits: crate::queue::ci::CommitOrigin,
    /// Owner of host memory admission, shared with the task release loop
    pub memory: ActorRef<MemoryMsg>,
    /// The daemon's clock; only simulation tests pass another
    pub clock: Clock,
    /// Where GPU stall alerts go; `None` sends none
    pub stall: Option<StallAlerts>,
}

/// GPU stall alert settings and the machine name the alert text uses
#[derive(Debug, Clone)]
pub(crate) struct StallAlerts {
    /// `[resource.gpu_stall]`
    pub config: GpuStallConfig,
    /// This machine's Fleet name, for people reading the alert
    pub machine_name: String,
}

/// Only timers, cleanup handles, and stall tracking are transient; all
/// domain state is in the store
///
/// A restart forgets stall tracking, so a stall that outlives the restart
/// alerts again once `after` passes, whatever the cooldown
pub(crate) struct QueueState<P> {
    args: QueueArgs<P>,
    /// Shared with the store's [`QueueWake`]
    wake_pending: Arc<AtomicBool>,
    timer: AbortHandle,
    notice: Option<AbortHandle>,
    cleanups: HashMap<TaskId, AbortHandle>,
    stalls: HashMap<ResourceId, StallWatch>,
}

impl<P> Drop for QueueState<P> {
    fn drop(&mut self) {
        self.timer.abort();
        if let Some(timer) = self.notice.take() {
            timer.abort();
        }
        for (_, cleanup) in self.cleanups.drain() {
            cleanup.abort();
        }
    }
}

impl<P: RunProcesses> Actor for QueueActor<P> {
    type Msg = QueueMsg;
    type State = QueueState<P>;
    type Arguments = QueueArgs<P>;

    async fn pre_start(
        &self,
        myself: ActorRef<QueueMsg>,
        args: QueueArgs<P>,
    ) -> Result<QueueState<P>, ActorProcessingErr> {
        let wake_pending = Arc::new(AtomicBool::new(false));
        args.store.cast(StoreMsg::WatchQueue {
            queue: QueueWake {
                queue: myself.clone(),
                pending: Arc::clone(&wake_pending),
            },
        })?;
        let timer = myself
            .send_after(Duration::ZERO, || QueueMsg::Reconcile)
            .abort_handle();
        Ok(QueueState {
            args,
            wake_pending,
            timer,
            notice: None,
            cleanups: HashMap::new(),
            stalls: HashMap::new(),
        })
    }

    async fn handle(
        &self,
        myself: ActorRef<QueueMsg>,
        message: QueueMsg,
        state: &mut QueueState<P>,
    ) -> Result<(), ActorProcessingErr> {
        state.timer.abort();
        // a commit from here on asks for another pass, which reads it
        state.wake_pending.store(false, Ordering::Release);
        if let QueueMsg::CleanupFinished {
            resource,
            task,
            attempt,
            result,
        } = message
        {
            // the sweep is done before this message; a failed commit can safely
            // start a new idempotent attempt on the next stored-state scan
            let committed = call(&state.args.store, |reply| StoreMsg::QueueCleanupResult {
                resource,
                task,
                attempt,
                result,
                reply,
            })
            .await;
            state.cleanups.remove(&task);
            if let Err(error) = committed {
                tracing::warn!(%task, "queue cleanup commit: {error}");
            }
        }
        let pace = match reconcile(&myself, state).await {
            Ok(pace) => pace,
            Err(error) => {
                tracing::warn!("queue reconcile: {error}");
                Pace::Poll
            }
        };
        let wait = pace.wait(state.args.clock.now());
        state.timer = myself
            .send_after(wait, || QueueMsg::Reconcile)
            .abort_handle();
        Ok(())
    }
}

/// One pass over the stored runs and queue, returning when the next is due
async fn reconcile<P: RunProcesses>(
    myself: &ActorRef<QueueMsg>,
    state: &mut QueueState<P>,
) -> Result<Pace, AppError> {
    let args = &state.args;
    let resources = call(&args.store, |reply| StoreMsg::QueueResources {
        machine: args.machine,
        reply,
    })
    .await?;
    let mut pace = Pace::Until(None);
    let mut to_observe = Vec::new();
    for run in resources.into_iter().filter_map(|resource| resource.run) {
        pace = pace.min(reconcile_run(myself, state, run, &mut to_observe).await?);
    }
    if !to_observe.is_empty() {
        state.args.processes.observe_many(&to_observe).await?;
    }

    let args = &state.args;
    let mut snapshot = call(&args.store, |reply| StoreMsg::QueueSnapshot {
        machine: args.machine,
        now: args.clock.now(),
        thresholds: args.thresholds,
        reply,
    })
    .await?;
    let peaks: HashMap<JobId, MemPeak> = snapshot
        .queue
        .iter()
        .filter(|job| job.state == QueuedState::Queued)
        .filter_map(|job| Some((job.id, job.mem_peak?)))
        .collect();
    if !peaks.is_empty() {
        snapshot.memory = Some(call(&args.memory, |reply| MemoryMsg::JobRoom { reply }).await?);
    }
    if snapshot
        .queue
        .iter()
        .any(|job| job.state == QueuedState::Queued)
    {
        pace = Pace::Poll;
    }
    let decisions = decide(&snapshot);
    let mut memory_waits = decisions.memory_waits.clone();
    // a job refused below keeps its place, so jobs behind it in this pass
    // cannot start into its room
    // GPUs that got a run this pass, which are no longer stalled
    let mut started = Vec::new();
    let mut held_back = 0;
    for launch in &decisions.launches {
        let Some(&peak) = peaks.get(&launch.job) else {
            launch_job(args, launch.job, launch.resource).await?;
            started.push(launch.resource);
            continue;
        };
        // a task may have taken room since the read, so the grant checks again
        let granted = call(&args.memory, |reply| MemoryMsg::GrantJob {
            job: launch.job,
            peak,
            held_back,
            reply,
        })
        .await?;
        if let Err(wait) = granted {
            held_back += peak.bytes();
            memory_waits.insert(launch.job, wait);
            continue;
        }
        let launched = launch_job(args, launch.job, launch.resource).await;
        args.memory.cast(MemoryMsg::Settle {
            grant: Grant::Job(launch.job),
        })?;
        launched?;
        started.push(launch.resource);
    }
    let levels: HashMap<JobId, Priority> = snapshot
        .queue
        .iter()
        .map(|job| (job.id, job.priority))
        .collect();
    let at_level = |job: &JobId| levels.get(job).copied().unwrap_or_default();
    let jobs = JobMemory {
        waits: memory_waits
            .into_iter()
            .map(|(job, value)| {
                let priority = at_level(&job);
                (job, AtLevel { priority, value })
            })
            .collect(),
        holds: decisions
            .memory_holds
            .iter()
            .map(|(job, value)| {
                let priority = at_level(job);
                (
                    *job,
                    AtLevel {
                        priority,
                        value: value.clone(),
                    },
                )
            })
            .collect(),
    };
    // CI runs are tasks too: one at or below a GPU job that waits for memory
    // waits with the undeclared tasks, decided in this same pass
    let ci_yields_to = jobs.yields_to(Priority::Low).and_then(|wait| match wait {
        TaskMemoryWait::GpuJob { priority, .. } => Some(priority),
        _ => None,
    });
    if let Some(alerts) = &args.stall {
        let now = args.clock.now();
        let idle = idle_gpus(&snapshot);
        state
            .stalls
            .retain(|id, _| snapshot.resources.iter().any(|gpu| gpu.id == *id));
        for resource in &snapshot.resources {
            let gpu = idle
                .iter()
                .find(|gpu| gpu.resource == resource.id)
                .filter(|gpu| gpu.stalled() && !started.contains(&gpu.resource));
            let watch = state.stalls.entry(resource.id).or_default();
            let Some(due) = watch.observe(gpu.is_some(), now, &alerts.config) else {
                continue;
            };
            if let Some(gpu) = gpu
                && let Err(error) = send_stall_alert(args, alerts, gpu, due, &jobs).await
            {
                tracing::warn!(gpu = %gpu.name, "GPU stall alert: {error}");
            }
        }
    }
    args.memory.cast(MemoryMsg::JobsWaiting { jobs })?;
    if let Some(stop) = decisions.preemption {
        let committed = call(&args.store, |reply| StoreMsg::QueueStop {
            stop,
            now: args.clock.now(),
            reply,
        })
        .await?;
        if let Some(run) = committed
            && let RunPhase::Stopping { cause, .. } = run.phase
        {
            enact_stop(args, run.task, cause).await?;
        }
    }

    let head = decisions
        .blocked
        .as_ref()
        .map(|head| (head.job, head.blocked_since));
    let unchanged = snapshot.episode.map(|episode| episode.job) == head.map(|(job, _)| job);
    let episode = if unchanged {
        snapshot.episode
    } else {
        call(&args.store, |reply| StoreMsg::QueueRecordHead {
            machine: args.machine,
            head,
            reply,
        })
        .await?
    };
    if let Some(timer) = state.notice.take() {
        timer.abort();
    }
    if let (Some(head), Some(episode)) = (decisions.blocked, episode)
        && !episode.notified
    {
        if head.send_now {
            call(&args.store, |reply| StoreMsg::QueueBlocked {
                machine: args.machine,
                episode,
                thresholds: args.thresholds,
                now: args.clock.now(),
                reply,
            })
            .await?;
        } else {
            let wait = (head.due_at - args.clock.now())
                .to_std()
                .unwrap_or(Duration::ZERO);
            state.notice = Some(
                myself
                    .send_after(wait.min(Duration::from_secs(3600)), || QueueMsg::Reconcile)
                    .abort_handle(),
            );
        }
    }

    // ci runs last and only logs, so a CI fault never skips GPU preemption
    // or blocked-job notices
    match schedule_ci(&state.args, ci_yields_to).await {
        Ok(ci) => Ok(pace.min(ci)),
        Err(error) => {
            tracing::warn!("ci schedule: {error}");
            Ok(Pace::Poll)
        }
    }
}

/// Queue one stall alert for `gpu` to the configured thread
///
/// The alert goes through the scheduled message store, due now, so delivery
/// retries and survives a daemon restart like any `message send --in`. Its
/// source is the daemon itself, a thread id no session holds, since the
/// target is usually the very thread that submitted the job
async fn send_stall_alert<P>(
    args: &QueueArgs<P>,
    alerts: &StallAlerts,
    gpu: &IdleGpu,
    due: StallDue,
    jobs: &JobMemory,
) -> Result<(), AppError> {
    let Some(&first) = gpu.waiting.first() else {
        return Ok(());
    };
    let record = call(&args.store, |reply| StoreMsg::QueueJob { id: first, reply })
        .await?
        .ok_or_else(|| AppError::Internal {
            message: format!("queued job {first} has no record"),
        })?;
    let name = record.spec.name.to_string();
    let head = StalledHead {
        job: first,
        name: &name,
        priority: record.priority,
        mem_peak: record.spec.mem_peak,
        memory_wait: jobs.waits.get(&first).map(|wait| &wait.value),
    };
    let body = alert_body(
        &alerts.machine_name,
        gpu,
        due,
        &head,
        alerts.config.cooldown,
    );
    let message_id = MessageId::new();
    let request = ScheduleMessageRequest {
        api_version: API_VERSION,
        deliver_at: args.clock.now(),
        request: MessageSendRequest {
            api_version: API_VERSION,
            message_id,
            target: MessageTarget::Reference {
                machine: alerts
                    .config
                    .machine
                    .as_ref()
                    .map_or_else(|| alerts.machine_name.clone(), ToString::to_string),
                reference: alerts.config.thread.as_str().to_owned(),
                carried_by: None,
            },
            source: MessageSourceSelector::Thread {
                thread: ThreadId(args.machine.as_uuid()),
            },
            body,
            reply_to: None,
            conversation_id: message_id.as_uuid(),
            active_turn: ActiveTurn::Queue,
        },
    };
    request.validate()?;
    call(&args.store, |reply| StoreMsg::ScheduleMessage {
        request,
        now: args.clock.now(),
        reply,
    })
    .await?;
    tracing::info!(
        gpu = %gpu.name,
        job = %first,
        stalled_secs = due.stalled_for.as_secs(),
        "GPU stall alert queued for {}",
        alerts.config.thread
    );
    Ok(())
}

/// Kill CI runs past their limit, then start CI jobs on free slots while the
/// machine admits them
///
/// Each class is its own pool, so `decide` sees only that class's slots and
/// jobs. A pool starts at most its room, which a capacity cut lowers while
/// retired slots still finish their runs. CI jobs only `wait`, so `decide`
/// never asks to preempt one, and CI jobs have no blocked notices
///
/// A CI run is a task without a declared peak, so while a GPU job at its
/// level or higher waits for memory on a free GPU (`yields_to`), it waits
/// as such tasks do; runs already started are left alone
///
/// Returns [`Pace::Poll`] while a queued CI job has a free slot, since the
/// admission gauge reads the disk, and otherwise the next `kill_after`
async fn schedule_ci<P: RunProcesses>(
    args: &QueueArgs<P>,
    yields_to: Option<Priority>,
) -> Result<Pace, AppError> {
    let expired = call(&args.store, |reply| StoreMsg::CiExpire {
        machine: args.machine,
        now: args.clock.now(),
        reply,
    })
    .await?;
    for run in expired {
        if let RunPhase::Stopping { cause, .. } = run.phase {
            tracing::info!(job = %run.job, task = %run.task, "CI run passed its kill_after");
            enact_stop(args, run.task, cause).await?;
        }
    }

    let pools = call(&args.store, |reply| StoreMsg::CiPools {
        machine: args.machine,
        now: args.clock.now(),
        reply,
    })
    .await?;
    // a slot frees only by a commit, so a queued job with no room waits for one
    let ready = pools.iter().any(|pool| {
        pool.room() > 0
            && pool
                .snapshot
                .queue
                .iter()
                .any(|job| job.state == QueuedState::Queued)
    });
    if !ready {
        let kill = call(&args.store, |reply| StoreMsg::NextCiKill {
            machine: args.machine,
            reply,
        })
        .await?;
        return Ok(Pace::Until(kill));
    }
    let drain = call(&args.store, |reply| StoreMsg::CiSlotList {
        machine: args.machine,
        reply,
    })
    .await?
    .drain;
    let root = checkout_root(&args.home, &args.ci);
    let gauge = tokio::task::spawn_blocking(move || read_gauge(&root))
        .await
        .map_err(|error| AppError::Internal {
            message: format!("CI gauge thread: {error}"),
        })?;
    let admission = Admission::decide(drain.as_ref(), &gauge, &args.ci);
    if !admission.is_open() {
        tracing::debug!("CI admission closed: {}", admission.describe());
        return Ok(Pace::Poll);
    }
    for pool in pools {
        let room = pool.room();
        let level = |job: JobId| {
            pool.snapshot
                .queue
                .iter()
                .find(|view| view.id == job)
                .map_or(Priority::default(), |view| view.priority)
        };
        for launch in decide(&pool.snapshot).launches.into_iter().take(room) {
            if let Some(gpu_level) = yields_to
                && level(launch.job) <= gpu_level
            {
                tracing::debug!(
                    job = %launch.job,
                    "CI job waits for a {gpu_level} GPU job that waits for memory"
                );
                continue;
            }
            launch_job(args, launch.job, launch.resource).await?;
        }
    }
    Ok(Pace::Poll)
}

/// Move one stored run along, returning when it next needs a pass that no
/// commit announces
///
/// Only a launch whose worker has not started yet has such a time: its
/// confirmation bound, when the pass abandons it. A worker that started
/// commits its child's start, and any other phase moves by commits
async fn reconcile_run<P: RunProcesses>(
    myself: &ActorRef<QueueMsg>,
    state: &mut QueueState<P>,
    run: ActiveRun,
    to_observe: &mut Vec<TaskId>,
) -> Result<Pace, AppError> {
    let args = &state.args;
    match run.phase {
        RunPhase::Launching { reserved_at } => {
            let row = call(&args.store, |reply| StoreMsg::GetTask {
                id: run.task,
                reply,
            })
            .await?
            .ok_or(AppError::TaskNotFound { id: run.task })?;
            if row.status() == ProcessStatus::Running {
                to_observe.push(run.task);
                return Ok(Pace::Until(None));
            }
            let bound = chrono::Duration::from_std(LAUNCH_CONFIRMATION_BOUND)
                .map_or(reserved_at, |bound| reserved_at + bound);
            if args.clock.now() < bound {
                return Ok(Pace::Until(Some(bound)));
            }
            call(&args.store, |reply| StoreMsg::QueueAbandon {
                resource: run.resource,
                task: run.task,
                reply,
            })
            .await?;
        }
        RunPhase::Executing { .. } => to_observe.push(run.task),
        RunPhase::Stopping { cause, .. } => {
            enact_stop(args, run.task, cause).await?;
            to_observe.push(run.task);
        }
        RunPhase::Cleaning { .. } if !state.cleanups.contains_key(&run.task) => {
            start_cleanup(myself, state, run).await?;
        }
        RunPhase::Cleaning { .. } | RunPhase::Attention { .. } => {}
    }
    Ok(Pace::Until(None))
}

async fn enact_stop<P: RunProcesses>(
    args: &QueueArgs<P>,
    task: TaskId,
    cause: StopCause,
) -> Result<(), AppError> {
    if cause != StopCause::Yield {
        let row = call(&args.store, |reply| StoreMsg::GetTask { id: task, reply })
            .await?
            .ok_or(AppError::TaskNotFound { id: task })?;
        // the worker polls its durable marker; repeated recovery scans must not
        // send another signal or reset the stop time after the first request
        if row.cancel_requested_at.is_none() && !row.state.is_terminal() {
            let result = call(&args.store, |reply| StoreMsg::QueueSignalStop {
                id: task,
                reply,
            })
            .await?;
            args.processes.signal_stop(task, &result);
        }
        return Ok(());
    }
    if let Some(checkpoint) = call(&args.store, |reply| StoreMsg::QueueCheckpoint {
        task,
        reply,
    })
    .await?
    {
        args.processes.request_yield(&checkpoint)?;
    }
    Ok(())
}

async fn launch_job<P: RunProcesses>(
    args: &QueueArgs<P>,
    job: JobId,
    resource: ResourceId,
) -> Result<(), AppError> {
    let record = call(&args.store, |reply| StoreMsg::QueueJob { id: job, reply })
        .await?
        .ok_or_else(|| AppError::Internal {
            message: format!("scheduled job {job} is missing"),
        })?;
    let env = call(&args.store, |reply| StoreMsg::QueueJobEnv {
        id: job,
        reply,
    })
    .await?;
    let step = record
        .spec
        .steps
        .get(record.step)
        .ok_or_else(|| AppError::Internal {
            message: format!("scheduled job {job} has no next step"),
        })?;
    let task = TaskId::new();
    let checkout = match checkout_run(args, &record, step, resource).await {
        Ok(checkout) => checkout,
        Err(error) => {
            return call(&args.store, |reply| StoreMsg::QueueLaunchFailed {
                machine: args.machine,
                job,
                resource,
                task,
                message: error.to_string(),
                now: args.clock.now(),
                reply,
            })
            .await;
        }
    };
    let binary = match (step, &checkout) {
        (_, Some(checkout)) => {
            resolve_workload_binary(&checkout.workload, &env.path, &checkout.cwd)
        }
        (StepWorkload::Task(workload), None) => {
            resolve_executable(workload.command.program(), &env.path, &record.spec.cwd)
        }
        (StepWorkload::Container(_), None) => resolve_docker_binary(&env.path, &record.spec.cwd),
    };
    let binary = match binary {
        Ok(binary) => binary,
        Err(error) => {
            return call(&args.store, |reply| StoreMsg::QueueLaunchFailed {
                machine: args.machine,
                job,
                resource,
                task,
                message: error.to_string(),
                now: args.clock.now(),
                reply,
            })
            .await;
        }
    };
    let clone = checkout.as_ref().map(|checkout| checkout.cwd.clone());
    call(&args.store, |reply| StoreMsg::QueueReserve {
        machine: args.machine,
        job,
        resource,
        task,
        binary,
        checkout,
        now: args.clock.now(),
        reply,
    })
    .await?;
    let prepared = call(&args.store, |reply| StoreMsg::QueueCheckpoint {
        task,
        reply,
    })
    .await?
    .ok_or_else(|| AppError::Internal {
        message: "new reservation is missing".into(),
    })?
    .prepare(&args.home)
    .and_then(|prepared| {
        // a failed create fails the launch like any other run path
        if let Some(clone) = &clone {
            std::fs::create_dir_all(clone)?;
        }
        Ok(prepared)
    });
    args.processes.launch(task, prepared).await
}

/// The checkout wrapper of a CI job with `git`, run from the slot's own
/// clone, which `launch_job` creates once the run is reserved
async fn checkout_run<P>(
    args: &QueueArgs<P>,
    record: &JobRecord,
    step: &StepWorkload,
    resource: ResourceId,
) -> Result<Option<CheckoutRun>, AppError> {
    let Some(git) = record.spec.ci.as_ref().and_then(|ci| ci.git.as_ref()) else {
        return Ok(None);
    };
    let StepWorkload::Task(workload) = step else {
        return Err(QueueError::Invariant {
            message: format!("CI job {} has a container step", record.id),
        }
        .into());
    };
    let lane = call(&args.store, |reply| StoreMsg::QueueResources {
        machine: args.machine,
        reply,
    })
    .await?
    .into_iter()
    .find(|record| record.resource.id == resource)
    .ok_or_else(|| QueueError::ResourceNotFound {
        resource: resource.to_string(),
    })?
    .resource
    .name;
    let workdir = record
        .spec
        .checkout_workdir()
        .ok_or_else(|| QueueError::Invariant {
            message: format!("CI job {} has no checkout directory", record.id),
        })?;
    // the clone is created once the run is reserved, so retention, which
    // retires an idle slot's clone only while the slot has no run, never moves
    // a clone a launch is about to enter
    let clone = git.clone_dir(&checkout_root(&args.home, &args.ci), &lane);
    let source = args.commits.source(args.home.root(), record.id);
    let command =
        CommandLine::try_from_argv(git.wrap(&clone, &workdir, &workload.command, &source))
            .map_err(|error| AppError::Internal {
                message: format!("checkout wrapper: {error}"),
            })?;
    Ok(Some(CheckoutRun {
        workload: Workload::Task(TaskWorkload {
            command,
            // the runner would read the `.envrc` of the clone's previous
            // commit, before the wrapper checks out this one and enters
            // `workdir`, so a checkout run starts without one
            envrc: EnvrcPolicy::Ignore,
        }),
        cwd: clone,
    }))
}

/// The executable of a checkout wrapper, which is a plain command
fn resolve_workload_binary(
    workload: &Workload,
    path: &str,
    cwd: &std::path::Path,
) -> Result<std::path::PathBuf, AppError> {
    match workload {
        Workload::Task(task) => resolve_executable(task.command.program(), path, cwd),
        _ => Err(AppError::Internal {
            message: "a checkout wrapper is always a task command".into(),
        }),
    }
}

async fn start_cleanup<P: RunProcesses>(
    myself: &ActorRef<QueueMsg>,
    state: &mut QueueState<P>,
    run: ActiveRun,
) -> Result<(), AppError> {
    let args = &state.args;
    let row = call(&args.store, |reply| StoreMsg::GetTask {
        id: run.task,
        reply,
    })
    .await?
    .ok_or(AppError::TaskNotFound { id: run.task })?;
    let mut protected: BTreeSet<_> = call(&args.store, |reply| StoreMsg::QueueProtected { reply })
        .await?
        .into_iter()
        .map(Pid::from_raw)
        .collect();
    protected.insert(Pid::this());
    let attempt = call(&args.store, |reply| StoreMsg::QueueBeginCleanup {
        resource: run.resource,
        task: run.task,
        reply,
    })
    .await?;
    let myself = myself.clone();
    let task = run.task;
    let processes = Arc::clone(&args.processes);
    let handle = tokio::spawn(async move {
        let result = processes.cleanup(row, protected).await;
        let _ = myself.cast(QueueMsg::CleanupFinished {
            resource: run.resource,
            task,
            attempt,
            result,
        });
    })
    .abort_handle();
    state.cleanups.insert(task, handle);
    Ok(())
}

#[cfg(test)]
mod tests;
