//! The one owner of host memory admission on this daemon
//!
//! Two places start work that declared a peak: the queue actor starts GPU
//! queue runs, and the release loop starts held tasks. Neither takes room by
//! itself. Each asks this actor for a grant, which it checks against the room
//! it sees now and records in the same message, so two passes never spend the
//! same room. A grant counts against the room until its launch settles; by
//! then the started item is a durable claim in the store, or it never started.
//! A task launch that timed out has not settled, so its grant lasts while the
//! task is still held, until a later release attempt gets an answer
//!
//! The order is the GPU queue's serving order, then tasks by priority and
//! submit order. A GPU job that waits for memory reserves its peak for every
//! task at its level or lower, and a task that waits reserves its peak for
//! every later task; a task of a higher level goes ahead of the job. A job
//! whose resources are busy reserves nothing, since it cannot start anyway,
//! unless it asked to hold room: then, next in line, it reserves the part of
//! its peak that the job ahead of it will not free
//!
//! A task without a declared peak takes no room, so nothing bounds what it
//! will spend. While a GPU job at its level or higher has a free GPU and waits
//! for memory, such a task is held, and this actor releases it once no such
//! job waits, so a stream of small undeclared tasks cannot keep the job out.
//! Running work is never stopped
//!
//! A started task keeps its whole peak until it ends, since a late phase may
//! need it. When the part of one task's peak it has not allocated is alone what
//! keeps the first waiting task from starting, for ten minutes, its owner
//! gets one `TASK_MEMORY_REVIEW` and decides whether the peak was right

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};
use tracing::{info, warn};

use crate::config::MemoryConfig;
use crate::daemon::actors::{StoreMsg, call, send_reply};
use crate::domain::TaskId;
use crate::error::AppError;
use crate::machine::MachineId;
use crate::memory::{
    Claim, ClaimOwner, Gauge, Gib, GpuJobWait, HostMemoryPeak, MemPeak, MemoryHold, MemoryReview,
    MemoryWait, Residence, Room, TaskMemoryWait,
};
use crate::queue::{JobId, Priority};

pub(crate) const MEMORY_NAME: &str = "homebased.memory";

// a lost job settle must not hold room for good, and a run writes its durable
// claim within seconds, far inside this bound; task grants are cleared by the
// release passes instead
const GRANT_BOUND: Duration = Duration::from_secs(120);

/// How long one running task's unallocated peak must alone keep the first
/// waiting task from starting before its owner is asked to review the peak
///
/// Long enough that a task still loading or between phases is not flagged,
/// and short against the hour or more an overstated peak can hold others back
const REVIEW_AFTER: Duration = Duration::from_secs(10 * 60);

/// Seconds instead of [`REVIEW_AFTER`], so integration tests see a review
/// without waiting minutes
const REVIEW_SECS_ENV: &str = "HOMEBASED_TEST_MEMORY_REVIEW_SECS";

/// How often running GPU queue runs' process trees are read for their peak
///
/// A proportional reading of a tree costs about 40 ms per GiB, and a reused
/// one far less, so a large model run costs a few percent of one core
const SAMPLE_EVERY: Duration = Duration::from_secs(10);

/// Seconds instead of [`SAMPLE_EVERY`], so integration tests see a peak
/// without waiting
const SAMPLE_SECS_ENV: &str = "HOMEBASED_TEST_PEAK_SAMPLE_SECS";

/// Least rise over a run's saved peak that is written again, so a tree that
/// creeps up does not write the store each sample
const PEAK_STEP: u64 = 64 << 20;

/// The bar, the gauge, how long a running task may keep the first waiting
/// task out before its owner reviews its peak, and how often runs' peaks are
/// sampled, fixed for the daemon's life
#[derive(Debug, Clone)]
pub(crate) struct MemoryLimits {
    #[cfg(target_os = "linux")]
    pub(crate) desktops: HashMap<uuid::Uuid, DesktopClaim>,
    bar: u64,
    gauge: Gauge,
    review_after: Duration,
    sample_every: Duration,
}

impl MemoryLimits {
    /// Limits from the daemon configuration
    pub(crate) fn new(config: &MemoryConfig) -> Self {
        let seconds = |name: &str, default: Duration| {
            std::env::var(name)
                .ok()
                .and_then(|seconds| seconds.trim().parse().ok())
                .map_or(default, Duration::from_secs)
        };
        Self {
            #[cfg(target_os = "linux")]
            desktops: HashMap::new(),
            bar: config.bar,
            gauge: Gauge::new(config.cgroup.clone()),
            review_after: seconds(REVIEW_SECS_ENV, REVIEW_AFTER),
            sample_every: seconds(SAMPLE_SECS_ENV, SAMPLE_EVERY).max(Duration::from_secs(1)),
        }
    }

    /// Refuse a peak this machine can never admit
    ///
    /// A machine without a cgroup gauge cannot measure what is in use, and a
    /// peak over the bar never fits
    pub(crate) fn check_peak(&self, peak: MemPeak) -> Result<(), AppError> {
        let refuse = |message: String| AppError::InvalidSpec {
            pointer: "/mem_peak".into(),
            value: serde_json::json!(peak),
            message,
        };
        if self.gauge.cgroup().is_none() {
            return Err(refuse(
                "mem_peak needs a cgroup v2 memory controller, which this machine's daemon does \
                 not run under"
                    .into(),
            ));
        }
        if peak.bytes() > self.bar {
            return Err(refuse(format!(
                "mem_peak {peak} is over this machine's {} memory bar, so it could never start",
                Gib(self.bar)
            )));
        }
        Ok(())
    }
}

/// Work holding room it was granted, until its launch settles
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Grant {
    /// A GPU queue job's run
    Job(JobId),
    /// A held task's release
    Task(TaskId),
}

/// What a ready task asks of the memory gate
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Demand {
    /// A declared peak, granted from the room under the bar
    Peak(MemPeak),
    /// No declared peak: it takes no room, and yields to a GPU job at its
    /// level or higher that waits for memory
    Undeclared,
}

/// A held local task ready to start once the memory gate admits it
#[derive(Debug, Clone, Copy)]
pub(crate) struct TaskCandidate {
    /// The task
    pub task: TaskId,
    /// What it asks of the gate
    pub demand: Demand,
    /// The level it is admitted at
    pub priority: Priority,
    /// Whether its last launch failed too recently to try now; a peak keeps its room
    pub backing_off: bool,
}

/// A sibling service holds its entire hard limit until cleanup finishes
#[cfg(target_os = "linux")]
#[derive(Clone, Debug)]
pub(crate) struct DesktopClaim {
    pub peak: MemPeak,
    pub group: Option<std::path::PathBuf>,
}

/// Requests to the memory actor
pub(crate) enum MemoryMsg {
    #[cfg(target_os = "linux")]
    DesktopClaims {
        reply: RpcReplyPort<Result<BTreeMap<uuid::Uuid, u64>, AppError>>,
    },
    #[cfg(target_os = "linux")]
    StartDesktop {
        id: uuid::Uuid,
        peak: MemPeak,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    #[cfg(target_os = "linux")]
    DesktopGroup {
        id: uuid::Uuid,
        group: std::path::PathBuf,
    },
    #[cfg(target_os = "linux")]
    ReleaseDesktop { id: uuid::Uuid },
    /// Room for GPU queue jobs: the bar less memory in use, the room started
    /// work has not allocated yet, and live grants
    JobRoom {
        reply: RpcReplyPort<Result<Room, AppError>>,
    },
    /// Grant a job's peak against the room now, less `held_back` for jobs
    /// ahead of it in this pass that were refused, or say why it waits
    GrantJob {
        job: JobId,
        peak: MemPeak,
        held_back: u64,
        reply: RpcReplyPort<Result<Result<(), MemoryWait>, AppError>>,
    },
    /// The queue pass's waiting jobs, which hold room back from tasks
    JobsWaiting { jobs: JobMemory },
    /// Grant the ready tasks that fit, in the given order, and record why the
    /// rest wait; replies with the granted tasks
    AdmitTasks {
        ready: Vec<TaskCandidate>,
        reply: RpcReplyPort<Result<Vec<TaskId>, AppError>>,
    },
    /// A granted launch ended: its claim is in the store, or it never started
    Settle { grant: Grant },
    /// Why each GPU queue job waits, and the room jobs hold, from the last
    /// queue pass
    JobWaits {
        reply: RpcReplyPort<Result<JobMemory, AppError>>,
    },
    /// Why a held task waits, from the last release pass
    TaskWait {
        task: TaskId,
        reply: RpcReplyPort<Result<Option<TaskMemoryWait>, AppError>>,
    },
    /// Whether a new local task without a peak, at `priority`, must be held
    /// because a GPU job at that level or higher waits for memory
    Yields {
        priority: Priority,
        reply: RpcReplyPort<Result<Option<GpuJobWait>, AppError>>,
    },
    /// Read running GPU queue runs' process trees and save each run's peak
    SampleRuns,
}

/// A job's memory wait or hold, with the level the job is queued at
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AtLevel<T> {
    /// The job's level
    pub priority: Priority,
    /// Its wait or hold
    pub value: T,
}

/// The room GPU queue jobs that have not started hold back from tasks
#[derive(Debug, Clone, Default)]
pub(crate) struct JobMemory {
    /// Jobs with a free resource that wait for memory, which reserve their peaks
    pub waits: BTreeMap<JobId, AtLevel<MemoryWait>>,
    /// Jobs next in line for a busy resource that asked to hold room
    pub holds: BTreeMap<JobId, AtLevel<MemoryHold>>,
}

impl JobMemory {
    /// Bytes each job keeps from tasks at its level or lower, highest level
    /// first, given the jobs whose runs claim memory now
    ///
    /// An unreadable gauge already starts nothing, so its waits reserve
    /// nothing extra. A hold behind a job that waits for memory counts that
    /// job as claiming, since its wait reserves its peak already
    fn reservations(&self, claiming: &HashSet<JobId>) -> Vec<(Priority, u64)> {
        let waits = self.waits.values().map(|wait| match wait.value {
            MemoryWait::Room { peak, .. } => (wait.priority, peak.bytes()),
            MemoryWait::Unreadable { .. } => (wait.priority, 0),
        });
        let still_claims = |job| claiming.contains(&job) || self.waits.contains_key(&job);
        let holds = self
            .holds
            .values()
            .map(|hold| (hold.priority, hold.value.bytes(still_claims)));
        let mut reservations: Vec<(Priority, u64)> = waits.chain(holds).collect();
        reservations.sort_by_key(|(priority, _)| std::cmp::Reverse(*priority));
        reservations
    }

    /// Why a task without a peak at `priority` must wait: the highest-level
    /// job that has a free resource and waits for room, when that level is
    /// at or above the task's
    ///
    /// A job that waits on an unreadable gauge is left out: nothing with a
    /// peak starts then, and holding every other task too would stall the
    /// machine for a fault of the gauge
    pub(crate) fn yields_to(&self, priority: Priority) -> Option<GpuJobWait> {
        self.waits
            .iter()
            .filter(|(_, wait)| matches!(wait.value, MemoryWait::Room { .. }))
            .filter(|(_, wait)| wait.priority >= priority)
            .max_by_key(|(_, wait)| wait.priority)
            .map(|(job, wait)| GpuJobWait {
                job: *job,
                priority: wait.priority,
            })
    }

    /// The waits without their levels, as the queue listing shows them
    pub(crate) fn plain_waits(&self) -> BTreeMap<JobId, MemoryWait> {
        self.waits
            .iter()
            .map(|(job, wait)| (*job, wait.value.clone()))
            .collect()
    }

    /// The holds without their levels, as the queue listing shows them
    pub(crate) fn plain_holds(&self) -> BTreeMap<JobId, MemoryHold> {
        self.holds
            .iter()
            .map(|(job, hold)| (*job, hold.value.clone()))
            .collect()
    }
}

/// Fixed actor dependencies
pub(crate) struct MemoryArgs {
    pub limits: MemoryLimits,
    /// Owner of the store, which holds every started item's claim
    pub store: ActorRef<StoreMsg>,
    /// This daemon's machine
    pub machine: MachineId,
}

/// The memory admission actor
pub(crate) struct MemoryActor;

/// Grants, wait reasons, and the running tasks keeping the first waiting
/// task out; all are rebuilt by the next passes after a restart
pub(crate) struct MemoryState {
    args: MemoryArgs,
    grants: HashMap<Grant, (MemPeak, Instant)>,
    jobs: JobMemory,
    task_waits: HashMap<TaskId, TaskMemoryWait>,
    /// Since when each running task has alone kept the first waiting task,
    /// named here, out; a new first waiting task starts the time again
    blocking: HashMap<TaskId, (TaskId, Instant)>,
    /// Tasks whose review the store already answered for, so a pass does not
    /// ask it again each second; the store keeps the durable once-only mark
    reviewed: HashSet<TaskId>,
    /// What running claims' process trees hold, with the readings it reuses
    residence: Residence,
    /// What running GPU queue runs' trees hold, read for their peaks apart
    /// from the claims, which a run without a peak is not among
    run_residence: Residence,
    /// The peak saved for each running GPU queue run, and whether its going
    /// over the declared peak was logged
    run_peaks: HashMap<TaskId, SavedPeak>,
}

/// What the actor last saved for one run's peak
#[derive(Debug, Clone, Copy, Default)]
struct SavedPeak {
    bytes: u64,
    warned: bool,
}

/// The room under the bar now, what each running task held, and the jobs
/// whose runs claim memory, from one read of the claims
struct Measured {
    room: Room,
    holdings: Vec<Holding>,
    claiming: HashSet<JobId>,
}

/// A running task's share of what started work holds
#[derive(Debug, Clone, Copy)]
struct Holding {
    task: TaskId,
    peak: MemPeak,
    /// Bytes its process tree held at the measurement
    held: u64,
}

impl Holding {
    /// The running tasks among `claims` whose process has spawned, with what
    /// each held; a claim without a process holds its whole peak only until
    /// its spawn, which is no reason to review it
    fn running(claims: &[Claim], held: &[u64]) -> Vec<Self> {
        claims
            .iter()
            .zip(held)
            .filter_map(|(claim, held)| match (claim.owner, claim.root) {
                (ClaimOwner::Task(task), Some(_)) => Some(Self {
                    task,
                    peak: claim.peak,
                    held: *held,
                }),
                _ => None,
            })
            .collect()
    }

    /// The part of its peak it has not allocated
    fn unallocated(self) -> u64 {
        self.peak.bytes().saturating_sub(self.held)
    }
}

/// The first ready task refused for room, with the room it saw
struct HeadWait {
    task: TaskId,
    peak: MemPeak,
    room: Room,
}

impl Actor for MemoryActor {
    type Msg = MemoryMsg;
    type State = MemoryState;
    type Arguments = MemoryArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<MemoryMsg>,
        args: MemoryArgs,
    ) -> Result<MemoryState, ActorProcessingErr> {
        // trees are read through procfs, which only Linux has
        if cfg!(target_os = "linux") {
            myself.send_interval(args.limits.sample_every, || MemoryMsg::SampleRuns);
        }
        Ok(MemoryState {
            args,
            grants: HashMap::new(),
            jobs: JobMemory::default(),
            task_waits: HashMap::new(),
            blocking: HashMap::new(),
            reviewed: HashSet::new(),
            residence: Residence::default(),
            run_residence: Residence::default(),
            run_peaks: HashMap::new(),
        })
    }

    async fn handle(
        &self,
        _myself: ActorRef<MemoryMsg>,
        message: MemoryMsg,
        state: &mut MemoryState,
    ) -> Result<(), ActorProcessingErr> {
        match message {
            #[cfg(target_os = "linux")]
            MemoryMsg::DesktopClaims { reply } => {
                let claims = state
                    .args
                    .limits
                    .desktops
                    .iter()
                    .map(|(&id, d)| (id, d.peak.mib()))
                    .collect();
                send_reply(reply, Ok(claims));
            }
            #[cfg(target_os = "linux")]
            MemoryMsg::StartDesktop { id, peak, reply } => {
                send_reply(reply, state.start_desktop(id, peak).await);
            }
            #[cfg(target_os = "linux")]
            MemoryMsg::DesktopGroup { id, group } => {
                if let Some(claim) = state.args.limits.desktops.get_mut(&id) {
                    claim.group = Some(group);
                }
            }
            #[cfg(target_os = "linux")]
            MemoryMsg::ReleaseDesktop { id } => {
                state.args.limits.desktops.remove(&id);
            }
            MemoryMsg::JobRoom { reply } => {
                send_reply(reply, state.room().await.map(|measured| measured.room));
            }
            MemoryMsg::GrantJob {
                job,
                peak,
                held_back,
                reply,
            } => {
                send_reply(reply, state.grant_job(job, peak, held_back).await);
            }
            MemoryMsg::JobsWaiting { jobs } => state.jobs = jobs,
            MemoryMsg::AdmitTasks { ready, reply } => {
                send_reply(reply, state.admit_tasks(ready, Instant::now()).await);
            }
            MemoryMsg::Settle { grant } => {
                state.grants.remove(&grant);
            }
            MemoryMsg::JobWaits { reply } => send_reply(reply, Ok(state.jobs.clone())),
            MemoryMsg::TaskWait { task, reply } => {
                send_reply(reply, Ok(state.task_waits.get(&task).cloned()));
            }
            MemoryMsg::Yields { priority, reply } => {
                send_reply(reply, Ok(state.jobs.yields_to(priority)));
            }
            MemoryMsg::SampleRuns => {
                if let Err(error) = state.sample_runs().await {
                    warn!("host memory peak sample: {error}");
                }
            }
        }
        Ok(())
    }
}

impl MemoryState {
    #[cfg(target_os = "linux")]
    async fn start_desktop(&mut self, id: uuid::Uuid, peak: MemPeak) -> Result<bool, AppError> {
        if let Some(claim) = self.args.limits.desktops.get(&id) {
            return Ok(claim.peak == peak);
        }
        let Measured {
            mut room, claiming, ..
        } = self.room().await?;
        for (_, bytes) in self.jobs.reservations(&claiming) {
            room.reserve(bytes);
        }
        for wait in self.task_waits.values() {
            if let TaskMemoryWait::Gate(MemoryWait::Room { peak, .. }) = wait {
                room.reserve(peak.bytes());
            }
        }
        if room.admit(peak).is_err() {
            return Ok(false);
        }
        self.args
            .limits
            .desktops
            .insert(id, DesktopClaim { peak, group: None });
        Ok(true)
    }

    /// The room under the bar, after started work and live grants, what
    /// each running task held, and the jobs whose runs claim memory
    ///
    /// Offloads procfs and cgroupfs reads onto the blocking pool
    async fn room(&mut self) -> Result<Measured, AppError> {
        let machine = self.args.machine;
        let claims = call(&self.args.store, |reply| StoreMsg::MemoryClaims {
            machine,
            reply,
        })
        .await?;
        let gauge = self.args.limits.gauge.clone();
        let bar = self.args.limits.bar;
        // the actor handles one message at a time, so moving the cache into the
        // blocking task and returning it preserves reuse without a lock
        let mut residence = std::mem::take(&mut self.residence);
        #[cfg(target_os = "linux")]
        let desktops = self.args.limits.desktops.clone();
        let (claims, residence, measured) = tokio::task::spawn_blocking(move || {
            #[cfg(target_os = "linux")]
            let before = desktops
                .values()
                .map(|d| gauge.included(d.group.as_deref()))
                .collect::<Vec<_>>();
            let measured = gauge.measure(&claims, &mut residence);
            #[cfg(target_os = "linux")]
            let measured = measured.map(|mut usage| {
                for (desktop, first) in desktops.values().zip(before) {
                    let held = first.min(gauge.included(desktop.group.as_deref()));
                    usage.outstanding += desktop.peak.bytes().saturating_sub(held);
                }
                usage
            });
            (claims, residence, measured)
        })
        .await
        .map_err(|error| AppError::Internal {
            message: format!("memory gauge thread: {error}"),
        })?;
        self.residence = residence;
        let (mut room, holdings) = match measured {
            Ok(usage) => (
                Room::new(bar, usage.used, usage.outstanding),
                Holding::running(&claims, &usage.held),
            ),
            Err(error) => (Room::Unreadable { error }, Vec::new()),
        };
        // a task grant ends only by a settle or the next release pass, which
        // drops it once the task is no longer ready; a timed-out launch may
        // still run after any bound
        self.grants.retain(|grant, (_, granted)| match grant {
            Grant::Job(_) => granted.elapsed() < GRANT_BOUND,
            Grant::Task(_) => true,
        });
        room.reserve(self.grants.values().map(|(peak, _)| peak.bytes()).sum());
        let claiming = claims
            .iter()
            .filter_map(|claim| match claim.owner {
                ClaimOwner::Job(job) => Some(job),
                ClaimOwner::Task(_) => None,
            })
            .collect();
        Ok(Measured {
            room,
            holdings,
            claiming,
        })
    }

    /// Read each running GPU queue run's process tree and raise its saved
    /// peak when the reading passed it
    ///
    /// Offloads procfs reads onto the blocking pool. A run seen past its
    /// declared peak by more than the flagged share is logged once; its job
    /// show and final events carry the saved peak
    async fn sample_runs(&mut self) -> Result<(), AppError> {
        let machine = self.args.machine;
        let runs = call(&self.args.store, |reply| StoreMsg::SampledRuns {
            machine,
            reply,
        })
        .await?;
        self.run_peaks
            .retain(|task, _| runs.iter().any(|run| run.task == *task));
        let roots: Vec<u32> = runs.iter().map(|run| run.root).collect();
        let mut residence = std::mem::take(&mut self.run_residence);
        let (residence, held) = tokio::task::spawn_blocking(move || {
            let held = residence.sample(&roots);
            (residence, held)
        })
        .await
        .map_err(|error| AppError::Internal {
            message: format!("run memory sample thread: {error}"),
        })?;
        self.run_residence = residence;
        for (run, bytes) in runs.iter().zip(held) {
            let saved = self.run_peaks.entry(run.task).or_default();
            let rose = if saved.bytes == 0 {
                bytes > 0
            } else {
                bytes >= saved.bytes.saturating_add(PEAK_STEP)
            };
            if !rose {
                continue;
            }
            let task = run.task;
            call(&self.args.store, |reply| StoreMsg::RecordHostPeak {
                task,
                bytes,
                reply,
            })
            .await?;
            saved.bytes = bytes;
            let peak = HostMemoryPeak::new(bytes, run.declared);
            if peak.over_declared() && !saved.warned {
                saved.warned = true;
                warn!(job = %run.job, %task, "GPU queue run passed its mem_peak: {peak}");
            }
        }
        Ok(())
    }

    async fn grant_job(
        &mut self,
        job: JobId,
        peak: MemPeak,
        held_back: u64,
    ) -> Result<Result<(), MemoryWait>, AppError> {
        let mut room = self.room().await?.room;
        room.reserve(held_back);
        let granted = room.admit(peak);
        if granted.is_ok() {
            self.grants.insert(Grant::Job(job), (peak, Instant::now()));
        }
        Ok(granted)
    }

    async fn admit_tasks(
        &mut self,
        ready: Vec<TaskCandidate>,
        now: Instant,
    ) -> Result<Vec<TaskId>, AppError> {
        // a task grant outlives its pass only when its launch timed out and may
        // still run. Its row and its released route commit in one transaction,
        // so a task no longer in `ready` holds a claim or never will, and its
        // grant goes. One still in `ready` keeps its grant until a release
        // attempt gets an answer and settles it; the supervisor answers in
        // order, so that answer comes after the timed-out launch
        let ready_tasks: HashSet<TaskId> = ready.iter().map(|candidate| candidate.task).collect();
        self.grants.retain(|grant, _| match grant {
            Grant::Task(task) => ready_tasks.contains(task),
            Grant::Job(_) => true,
        });
        let mut waits = HashMap::new();
        let mut admitted = Vec::new();
        let mut head = None;
        let mut holdings = Vec::new();
        // only a peak needs the room, which costs a procfs walk
        let measured = if ready
            .iter()
            .any(|candidate| matches!(candidate.demand, Demand::Peak(_)))
        {
            Some(self.room().await?)
        } else {
            None
        };
        let (mut room, mut reservations) = match measured {
            Some(measured) => {
                holdings = measured.holdings;
                let reservations = self.jobs.reservations(&measured.claiming);
                (Some(measured.room), reservations)
            }
            None => (None, Vec::new()),
        };
        let mut reservations = reservations.drain(..).peekable();
        let mut ready = ready;
        // stable, so submit order stays within each level
        ready.sort_by_key(|candidate| std::cmp::Reverse(candidate.priority));
        for candidate in ready {
            // jobs at this task's level or higher go ahead of it, so their
            // reservations apply from here on; higher tasks went before them
            while let Some((_, bytes)) =
                reservations.next_if(|(level, _)| *level >= candidate.priority)
            {
                if let Some(room) = &mut room {
                    room.reserve(bytes);
                }
            }
            let peak = match candidate.demand {
                Demand::Peak(peak) => peak,
                Demand::Undeclared => {
                    match self.jobs.yields_to(candidate.priority) {
                        Some(wait) => {
                            waits.insert(candidate.task, TaskMemoryWait::GpuJob(wait));
                        }
                        None if !candidate.backing_off => admitted.push(candidate.task),
                        None => {}
                    }
                    continue;
                }
            };
            let Some(room) = &mut room else {
                return Err(AppError::Internal {
                    message: "memory room was not measured for a task with a peak".into(),
                });
            };
            // a pending launch's grant is already in the room, and its
            // retry needs no more
            if self.grants.contains_key(&Grant::Task(candidate.task)) {
                if !candidate.backing_off {
                    admitted.push(candidate.task);
                }
                continue;
            }
            if candidate.backing_off {
                room.reserve(peak.bytes());
                continue;
            }
            let before = head.is_none().then(|| room.clone());
            match room.admit(peak) {
                Ok(()) => {
                    let grant = (peak, Instant::now());
                    self.grants.insert(Grant::Task(candidate.task), grant);
                    admitted.push(candidate.task);
                }
                Err(wait) => {
                    if let Some(room) = before {
                        head = Some(HeadWait {
                            task: candidate.task,
                            peak,
                            room,
                        });
                    }
                    waits.insert(candidate.task, wait.into());
                }
            }
        }
        self.task_waits = waits;
        self.review_blockers(head.as_ref(), &holdings, now).await;
        Ok(admitted)
    }

    /// Track the running tasks whose unallocated peak alone keeps `head` out,
    /// and ask the owner of each one that has for the review delay to review
    /// its peak
    ///
    /// Only the first refused task counts: every task behind it waits for it
    /// anyway. A blocker must free enough by itself, with the work ahead of the
    /// head still counted, so a task is never flagged for a wait that ending
    /// it would not have ended
    async fn review_blockers(
        &mut self,
        head: Option<&HeadWait>,
        holdings: &[Holding],
        now: Instant,
    ) {
        let blockers: Vec<Holding> = head.map_or_else(Vec::new, |head| {
            holdings
                .iter()
                .copied()
                .filter(|holding| head.room.fits_after(head.peak, holding.unallocated()))
                .collect()
        });
        self.blocking
            .retain(|task, _| blockers.iter().any(|holding| holding.task == *task));
        self.reviewed
            .retain(|task| holdings.iter().any(|holding| holding.task == *task));
        let Some(head) = head else {
            return;
        };

        for holding in blockers {
            let entry = self
                .blocking
                .entry(holding.task)
                .or_insert((head.task, now));
            if entry.0 != head.task {
                *entry = (head.task, now);
            }
            let blocked = now.saturating_duration_since(entry.1);
            if blocked < self.args.limits.review_after || self.reviewed.contains(&holding.task) {
                continue;
            }
            let review = MemoryReview {
                mem_peak: holding.peak,
                held_bytes: holding.held,
                waiting_task: head.task,
                waiting_peak: head.peak,
                blocked_secs: blocked.as_secs(),
            };
            let task = holding.task;
            match call(&self.args.store, |reply| StoreMsg::ProduceMemoryReview {
                id: task,
                review,
                reply,
            })
            .await
            {
                Ok(produced) => {
                    if produced {
                        info!(
                            "Asked for a memory peak review task={task} peak={} held={} waiting={}",
                            holding.peak,
                            Gib(holding.held),
                            head.task
                        );
                    }
                    self.reviewed.insert(task);
                }
                Err(error) => warn!("memory review of task={task}: {error}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use ractor::{Actor, ActorRef};
    use tempfile::{TempDir, tempdir};

    use std::collections::HashSet;

    use super::{
        AtLevel, Demand, JobMemory, MemoryActor, MemoryArgs, MemoryLimits, MemoryMsg, REVIEW_AFTER,
        SAMPLE_EVERY, TaskCandidate,
    };
    use crate::daemon::actors::{StoreActor, call};
    use crate::domain::TaskId;
    use crate::machine::MachineId;
    use crate::memory::{Gauge, GpuJobWait, MemPeak, MemoryHold, MemoryWait, Room, TaskMemoryWait};
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn desktop_claims_are_counted_once_inside_or_outside_the_gauge() {
        let dir = tempdir().unwrap();
        let memory = actor(&dir, 2, 7).await;
        let reserve = |id| {
            call(&memory, move |reply| MemoryMsg::StartDesktop {
                id,
                peak: MemPeak::from_gib(3.0).unwrap(),
                reply,
            })
        };
        let room = || call(&memory, |reply| MemoryMsg::JobRoom { reply });
        let id = uuid::Uuid::now_v7();
        let second = uuid::Uuid::now_v7();
        assert!(reserve(id).await.unwrap());
        assert!(reserve(id).await.unwrap());
        for base in [dir.path().to_owned(), dir.path().join("homebased.service")] {
            let group = base.join("desktop.service");
            fs::create_dir(&group).unwrap();
            fs::write(group.join("memory.current"), (2 * GIB).to_string()).unwrap();
            fs::write(group.join("memory.stat"), "file 0\n").unwrap();
            memory.cast(MemoryMsg::DesktopGroup { id, group }).unwrap();
            let included = base != dir.path();
            let expected = if included { 4 } else { 2 };
            assert_eq!(
                room().await.unwrap(),
                Room::Known {
                    free: i128::from(expected * GIB),
                    bar: 7 * GIB
                }
            );
            assert_eq!(reserve(second).await.unwrap(), included);
        }
        memory.cast(MemoryMsg::ReleaseDesktop { id }).unwrap();
        memory
            .cast(MemoryMsg::ReleaseDesktop { id: second })
            .unwrap();
        assert_eq!(
            room().await.unwrap(),
            Room::Known {
                free: i128::from(5 * GIB),
                bar: 7 * GIB
            }
        );
        fs::remove_file(dir.path().join("homebased.service/memory.current")).unwrap();
        assert!(!reserve(id).await.unwrap());
    }
    use crate::queue::{JobId, Priority};

    const GIB: u64 = 1 << 30;

    fn candidate(task: TaskId, gib: &str, backing_off: bool) -> TaskCandidate {
        TaskCandidate {
            task,
            demand: Demand::Peak(MemPeak::parse(gib).unwrap()),
            priority: Priority::Medium,
            backing_off,
        }
    }

    fn at<T>(priority: Priority, value: T) -> AtLevel<T> {
        AtLevel { priority, value }
    }

    fn total(jobs: &JobMemory, claiming: &HashSet<JobId>) -> u64 {
        jobs.reservations(claiming)
            .iter()
            .map(|(_, bytes)| bytes)
            .sum()
    }

    #[test]
    fn a_hold_counts_the_job_ahead_only_while_that_job_still_claims_its_peak() {
        let (predict, trace) = (JobId::new(), JobId::new());
        let mut jobs = JobMemory::default();
        jobs.holds.insert(
            trace,
            at(
                Priority::Medium,
                MemoryHold {
                    peak: MemPeak::parse("8").unwrap(),
                    held: 6 * GIB,
                    behind: vec![predict],
                },
            ),
        );

        // the predict runs: its 2 GiB claim comes back to the trace when it ends
        assert_eq!(total(&jobs, &HashSet::from([predict])), 6 * GIB);
        // the predict entered cleanup before the queue pass saw it: its claim
        // is gone, so a task cannot start into the 2 GiB the trace now needs
        assert_eq!(total(&jobs, &HashSet::new()), 8 * GIB);
        // a job ahead that waits for memory reserves its peak already
        jobs.waits.insert(
            predict,
            at(
                Priority::Medium,
                MemoryWait::Room {
                    peak: MemPeak::parse("2").unwrap(),
                    free: 0,
                    bar: 10 * GIB,
                },
            ),
        );
        assert_eq!(total(&jobs, &HashSet::new()), 8 * GIB);
    }

    #[test]
    fn tasks_without_a_peak_yield_only_to_a_job_at_their_level_or_higher_that_waits_for_room() {
        let (low_job, medium_job) = (JobId::new(), JobId::new());
        let room_wait = |gib: &str| MemoryWait::Room {
            peak: MemPeak::parse(gib).unwrap(),
            free: 0,
            bar: 40 * GIB,
        };
        let mut jobs = JobMemory::default();
        assert_eq!(jobs.yields_to(Priority::Low), None);
        jobs.waits
            .insert(low_job, at(Priority::Low, room_wait("10")));
        jobs.waits
            .insert(medium_job, at(Priority::Medium, room_wait("30")));

        // the highest-level waiting job is the one a task names
        let medium = Some(GpuJobWait {
            job: medium_job,
            priority: Priority::Medium,
        });
        assert_eq!(jobs.yields_to(Priority::Low), medium);
        assert_eq!(jobs.yields_to(Priority::Medium), medium);
        assert_eq!(jobs.yields_to(Priority::High), None);

        // a job behind an unreadable gauge holds nothing back
        let mut unreadable = JobMemory::default();
        unreadable.waits.insert(
            medium_job,
            at(
                Priority::Medium,
                MemoryWait::Unreadable {
                    error: "gone".into(),
                },
            ),
        );
        assert_eq!(unreadable.yields_to(Priority::Low), None);
    }

    /// A memory actor over a fake cgroup using `used` GiB under a `bar` GiB bar
    async fn actor(dir: &TempDir, used: u64, bar: u64) -> ActorRef<MemoryMsg> {
        let cgroup = dir.path().join("homebased.service");
        fs::create_dir(&cgroup).unwrap();
        fs::write(cgroup.join("memory.current"), format!("{}\n", used * GIB)).unwrap();
        fs::write(cgroup.join("memory.stat"), "file 0\nshmem 0\n").unwrap();
        let (store, _) = Actor::spawn(None, StoreActor, dir.path().join("homebased.db").into())
            .await
            .unwrap();
        let (memory, _) = Actor::spawn(
            None,
            MemoryActor,
            MemoryArgs {
                limits: MemoryLimits {
                    #[cfg(target_os = "linux")]
                    desktops: Default::default(),
                    bar: bar * GIB,
                    gauge: Gauge::new(Some(cgroup)),
                    review_after: REVIEW_AFTER,
                    sample_every: SAMPLE_EVERY,
                },
                store,
                machine: MachineId::new(),
            },
        )
        .await
        .unwrap();
        memory
    }

    #[tokio::test]
    async fn a_gpu_job_waiting_for_memory_is_not_starved_by_lower_tasks_but_leaves_room_for_small_ones()
     {
        let dir = tempdir().unwrap();
        // 8 GiB in use under a 40 GiB bar: 32 free, and the GPU job needs 30
        let memory = actor(&dir, 8, 40).await;
        let job = JobId::new();
        memory
            .cast(MemoryMsg::JobsWaiting {
                jobs: JobMemory {
                    waits: [(
                        job,
                        at(
                            Priority::Medium,
                            MemoryWait::Room {
                                peak: MemPeak::parse("30").unwrap(),
                                free: 29 * GIB,
                                bar: 40 * GIB,
                            },
                        ),
                    )]
                    .into(),
                    holds: Default::default(),
                },
            })
            .unwrap();
        let admit = |ready: Vec<TaskCandidate>| {
            let memory = memory.clone();
            async move {
                call(&memory, |reply| MemoryMsg::AdmitTasks { ready, reply })
                    .await
                    .unwrap()
            }
        };
        let task = |demand, priority| TaskCandidate {
            task: TaskId::new(),
            demand,
            priority,
            backing_off: false,
        };
        let peak = |gib: &str| Demand::Peak(MemPeak::parse(gib).unwrap());

        // the stream that starved it: small medium and low tasks, with and
        // without a peak, that would each eat into its 30 GiB
        let small_medium = task(peak("2.8"), Priority::Medium);
        let small_low = task(peak("0.5"), Priority::Low);
        let undeclared_medium = task(Demand::Undeclared, Priority::Medium);
        let undeclared_low = task(Demand::Undeclared, Priority::Low);
        // fits beside it: 32 free less its 30 leaves 2
        let fits_beside = task(peak("1.5"), Priority::Medium);
        let admitted = admit(vec![
            small_medium,
            small_low,
            undeclared_medium,
            undeclared_low,
        ])
        .await;
        assert!(admitted.is_empty(), "{admitted:?}");
        let wait = call(&memory, |reply| MemoryMsg::TaskWait {
            task: undeclared_low.task,
            reply,
        })
        .await
        .unwrap();
        assert_eq!(
            wait,
            Some(TaskMemoryWait::GpuJob(GpuJobWait {
                job,
                priority: Priority::Medium
            }))
        );
        // a new undeclared task at the job's level is held at submit too
        let yields = call(&memory, |reply| MemoryMsg::Yields {
            priority: Priority::Medium,
            reply,
        })
        .await
        .unwrap();
        assert!(yields.is_some());

        // a task that leaves the job its 30 GiB still starts
        assert_eq!(admit(vec![fits_beside]).await, [fits_beside.task]);

        // a higher level goes ahead of the job, with or without a peak
        let high = task(peak("2.8"), Priority::High);
        let high_undeclared = task(Demand::Undeclared, Priority::High);
        let admitted = admit(vec![small_low, high, high_undeclared]).await;
        assert_eq!(admitted, [high.task, high_undeclared.task]);

        // once the job starts, nothing waits and the undeclared task runs
        memory
            .cast(MemoryMsg::JobsWaiting {
                jobs: JobMemory::default(),
            })
            .unwrap();
        assert_eq!(admit(vec![undeclared_low]).await, [undeclared_low.task]);
    }

    #[tokio::test]
    async fn a_timed_out_task_launch_keeps_its_room_once_until_the_task_leaves_the_ready_list() {
        let dir = tempdir().unwrap();
        let cgroup = dir.path().join("homebased.service");
        fs::create_dir(&cgroup).unwrap();
        fs::write(cgroup.join("memory.current"), "0\n").unwrap();
        fs::write(cgroup.join("memory.stat"), "file 0\nshmem 0\n").unwrap();
        let (store, _) = Actor::spawn(None, StoreActor, dir.path().join("homebased.db").into())
            .await
            .unwrap();
        let (memory, _) = Actor::spawn(
            None,
            MemoryActor,
            MemoryArgs {
                limits: MemoryLimits {
                    #[cfg(target_os = "linux")]
                    desktops: Default::default(),
                    bar: 10 * GIB,
                    gauge: Gauge::new(Some(cgroup)),
                    review_after: REVIEW_AFTER,
                    sample_every: SAMPLE_EVERY,
                },
                store,
                machine: MachineId::new(),
            },
        )
        .await
        .unwrap();
        let admit = |ready: Vec<TaskCandidate>| {
            let memory = memory.clone();
            async move {
                call(&memory, |reply| MemoryMsg::AdmitTasks { ready, reply })
                    .await
                    .unwrap()
            }
        };
        let job_room = || async {
            call(&memory, |reply| MemoryMsg::JobRoom { reply })
                .await
                .unwrap()
        };
        let known = |free: u64| Room::Known {
            free: i128::from(free),
            bar: 10 * GIB,
        };
        let (timed_out, behind) = (TaskId::new(), TaskId::new());

        // granted, then its launch timed out, so nothing settles the grant
        assert_eq!(
            admit(vec![candidate(timed_out, "6", false)]).await,
            [timed_out]
        );
        assert_eq!(job_room().await, known(4 * GIB));

        // still held and backing off: its grant holds the room, counted once
        let next = vec![
            candidate(timed_out, "6", true),
            candidate(behind, "6", false),
        ];
        assert!(admit(next).await.is_empty());
        let wait = call(&memory, |reply| MemoryMsg::TaskWait {
            task: behind,
            reply,
        })
        .await
        .unwrap();
        assert!(
            matches!(wait, Some(TaskMemoryWait::Gate(MemoryWait::Room { free, .. })) if free == 4 * GIB),
            "{wait:?}"
        );
        assert_eq!(job_room().await, known(4 * GIB));

        // its backoff ends while the launch is still queued: the retry keeps
        // the grant and takes no new room, so nothing behind it fits yet
        let retry = vec![
            candidate(timed_out, "6", false),
            candidate(behind, "6", false),
        ];
        assert_eq!(admit(retry).await, [timed_out]);
        assert_eq!(job_room().await, known(4 * GIB));

        // launched: its row is a claim now, so the grant goes
        assert_eq!(admit(vec![candidate(behind, "6", false)]).await, [behind]);
        assert_eq!(job_room().await, known(4 * GIB));
    }

    #[tokio::test]
    async fn room_offloads_cgroup_reads_and_recovers_from_unreadable_gauge() {
        let dir = tempdir().unwrap();
        let cgroup = dir.path().join("homebased.service");
        fs::create_dir(&cgroup).unwrap();
        fs::write(cgroup.join("memory.current"), format!("{}\n", 2 * GIB)).unwrap();
        fs::write(cgroup.join("memory.stat"), "file 0\nshmem 0\n").unwrap();
        let (store, _) = Actor::spawn(None, StoreActor, dir.path().join("homebased.db").into())
            .await
            .unwrap();
        let (memory, _) = Actor::spawn(
            None,
            MemoryActor,
            MemoryArgs {
                limits: MemoryLimits {
                    #[cfg(target_os = "linux")]
                    desktops: Default::default(),
                    bar: 10 * GIB,
                    gauge: Gauge::new(Some(cgroup.clone())),
                    review_after: REVIEW_AFTER,
                    sample_every: SAMPLE_EVERY,
                },
                store,
                machine: MachineId::new(),
            },
        )
        .await
        .unwrap();

        let room = call(&memory, |reply| MemoryMsg::JobRoom { reply })
            .await
            .unwrap();
        assert_eq!(
            room,
            Room::Known {
                free: i128::from(8 * GIB),
                bar: 10 * GIB,
            }
        );

        // updated cgroup usage is observed on the next blocking read
        fs::write(cgroup.join("memory.current"), format!("{}\n", 3 * GIB)).unwrap();
        let room = call(&memory, |reply| MemoryMsg::JobRoom { reply })
            .await
            .unwrap();
        assert_eq!(
            room,
            Room::Known {
                free: i128::from(7 * GIB),
                bar: 10 * GIB,
            }
        );

        // unreadable cgroup returns Unreadable without poisoning actor state
        fs::remove_file(cgroup.join("memory.current")).unwrap();
        let room = call(&memory, |reply| MemoryMsg::JobRoom { reply })
            .await
            .unwrap();
        assert!(matches!(room, Room::Unreadable { .. }), "{room:?}");

        fs::write(cgroup.join("memory.current"), format!("{}\n", GIB)).unwrap();
        let room = call(&memory, |reply| MemoryMsg::JobRoom { reply })
            .await
            .unwrap();
        assert_eq!(
            room,
            Room::Known {
                free: i128::from(9 * GIB),
                bar: 10 * GIB,
            }
        );
    }
}
