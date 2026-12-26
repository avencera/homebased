//! Host memory admission: start work with a declared peak only while it fits
//!
//! Every task and GPU queue run shares the daemon's cgroup and the
//! `run-*.scope` cgroups that tasks start beside it, so one item's peak can
//! OOM the others. An item submitted with a peak starts only when the memory
//! in use, plus the room already promised to items that started or wait ahead
//! of it, plus its own peak, stays at or under a bar.
//!
//! The pieces here do no scheduling. [`Gauge`] reads what is in use,
//! [`outstanding`] measures how much of their peak running items have not
//! allocated yet, and [`Room`] hands out what is left in the caller's order.
//! The daemon's memory actor decides that order

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::domain::TaskId;
use crate::queue::{JobId, Priority};

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// Memory an item may use at its peak, in whole MiB
///
/// Written as a number of GiB, which may be fractional, and stored rounded up
/// to the next MiB. It serializes back as the GiB that MiB count is, which
/// is exact, so a spec's canonical form and digest are stable
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemPeak(u64);

impl MemPeak {
    /// Parse a number of GiB, with an optional `G` or `GiB` suffix
    pub fn parse(text: &str) -> Result<Self, String> {
        let trimmed = text.trim();
        let number = trimmed
            .strip_suffix("GiB")
            .or_else(|| trimmed.strip_suffix('G'))
            .unwrap_or(trimmed);
        let gib: f64 = number
            .trim()
            .parse()
            .map_err(|_| format!("`{text}` is not a number of GiB, such as 17 or 2.5"))?;
        Self::from_gib(gib)
    }

    /// The peak for a number of GiB
    pub fn from_gib(gib: f64) -> Result<Self, String> {
        // a terabyte peak is a typo, and the bound keeps the cast below exact
        if !gib.is_finite() || gib <= 0.0 || gib > 1024.0 {
            return Err(format!(
                "a memory peak must be more than 0 and at most 1024 GiB, not {gib}"
            ));
        }
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let mib = (gib * 1024.0).ceil() as u64;
        Ok(Self(mib))
    }

    /// The peak for a stored MiB count
    pub fn from_mib(mib: u64) -> Result<Self, String> {
        if mib == 0 || mib > 1024 * 1024 {
            return Err(format!("a memory peak of {mib} MiB is out of range"));
        }
        Ok(Self(mib))
    }

    /// The peak in MiB, its stored form
    #[must_use]
    pub fn mib(self) -> u64 {
        self.0
    }

    /// The MiB count as SQLite stores it; `from_mib` bounds it far below `i64::MAX`
    #[must_use]
    #[allow(clippy::cast_possible_wrap)]
    pub fn stored(self) -> i64 {
        self.0 as i64
    }

    /// The peak in bytes
    #[must_use]
    pub fn bytes(self) -> u64 {
        self.0 * MIB
    }

    /// The peak in GiB
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn gib(self) -> f64 {
        self.0 as f64 / 1024.0
    }
}

impl fmt::Display for MemPeak {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", Gib(self.bytes()))
    }
}

impl std::str::FromStr for MemPeak {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::parse(text)
    }
}

impl Serialize for MemPeak {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_f64(self.gib())
    }
}

impl<'de> Deserialize<'de> for MemPeak {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let gib = f64::deserialize(deserializer)?;
        Self::from_gib(gib).map_err(serde::de::Error::custom)
    }
}

impl schemars::JsonSchema for MemPeak {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "MemPeak".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "number",
            "exclusiveMinimum": 0,
            "maximum": 1024,
            "description": "Peak host memory in GiB"
        })
    }
}

/// How far, in percent, an observed peak may pass the declared one before it
/// is flagged
pub const OVER_DECLARED_PERCENT: u64 = 15;

/// The most host memory a run's processes were seen to hold, beside the peak
/// its job declared
///
/// Observed is the run's process tree, proportional anonymous plus shared
/// memory pages, so `/dev/shm` pages the run maps count and pages its forked
/// workers share count once. It is sampled, so a spike shorter than the
/// sampling gap can be missed, and a tmpfs file no process maps is not seen
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "HostMemoryWire", into = "HostMemoryWire")]
pub struct HostMemoryPeak {
    observed: u64,
    declared: Option<MemPeak>,
}

/// [`HostMemoryPeak`] as JSON carries it, with its verdict spelled out
#[derive(Serialize, Deserialize)]
struct HostMemoryWire {
    observed_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    declared: Option<MemPeak>,
    /// Derived, so a reader need not know the threshold; ignored on read
    #[serde(default)]
    over_declared: bool,
}

impl From<HostMemoryWire> for HostMemoryPeak {
    fn from(wire: HostMemoryWire) -> Self {
        Self::new(wire.observed_bytes, wire.declared)
    }
}

impl From<HostMemoryPeak> for HostMemoryWire {
    fn from(peak: HostMemoryPeak) -> Self {
        Self {
            observed_bytes: peak.observed,
            declared: peak.declared,
            over_declared: peak.over_declared(),
        }
    }
}

impl HostMemoryPeak {
    /// The peak `observed` bytes against `declared`
    #[must_use]
    pub fn new(observed: u64, declared: Option<MemPeak>) -> Self {
        Self { observed, declared }
    }

    /// Bytes observed at the highest sample
    #[must_use]
    pub fn observed(self) -> u64 {
        self.observed
    }

    /// The job's declared peak, when it has one
    #[must_use]
    pub fn declared(self) -> Option<MemPeak> {
        self.declared
    }

    /// Whether observed passed declared by more than [`OVER_DECLARED_PERCENT`]
    #[must_use]
    pub fn over_declared(self) -> bool {
        self.declared.is_some_and(|declared| {
            u128::from(self.observed) * 100
                > u128::from(declared.bytes()) * u128::from(100 + OVER_DECLARED_PERCENT)
        })
    }

    /// Whole percent observed is over declared, or `None` without a declared peak
    #[must_use]
    pub fn percent_over(self) -> Option<i64> {
        let declared = i128::from(self.declared?.bytes());
        let percent = (i128::from(self.observed) - declared) * 100 / declared;
        i64::try_from(percent).ok()
    }
}

impl fmt::Display for HostMemoryPeak {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let observed = Gib(self.observed);
        match (self.declared, self.percent_over()) {
            (Some(declared), Some(over)) if self.over_declared() => write!(
                f,
                "host memory peak {observed}, {over}% over its declared mem_peak {declared}: \
                 raise mem_peak before the next run"
            ),
            (Some(declared), _) => {
                write!(f, "host memory peak {observed} of its declared {declared}")
            }
            (None, _) => write!(
                f,
                "host memory peak {observed}, no mem_peak declared; about this plus 10% sizes one"
            ),
        }
    }
}

/// A byte count shown in GiB with one decimal
#[derive(Debug, Clone, Copy)]
pub struct Gib(pub u64);

impl fmt::Display for Gib {
    #[allow(clippy::cast_precision_loss)]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.1}G", self.0 as f64 / GIB as f64)
    }
}

/// Why an item with a peak has not started
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryWait {
    /// Its peak does not fit the room left under the bar
    Room {
        /// Its peak
        peak: MemPeak,
        /// Bytes left for it under the bar, after the items ahead of it
        free: u64,
        /// The bar in bytes
        bar: u64,
    },
    /// The memory in use could not be read
    Unreadable {
        /// What failed
        error: String,
    },
}

impl fmt::Display for MemoryWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Room { peak, free, bar } => write!(
                f,
                "waiting for memory: peak {peak}, {} free under the {} bar",
                Gib(*free),
                Gib(*bar)
            ),
            Self::Unreadable { error } => {
                write!(f, "waiting for memory: memory use is unreadable: {error}")
            }
        }
    }
}

/// Why a held task has not started
///
/// A task with a declared peak waits for room as a GPU job does. A task
/// without one takes no room, so it waits only while a GPU job at its level or
/// higher has a free GPU and waits for host memory: the task would spend
/// memory that job needs, and nothing says how much
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskMemoryWait {
    /// It waits at the gate as a job with a peak does
    Gate(MemoryWait),
    /// It has no peak and yields to a GPU job that waits for memory
    GpuJob(GpuJobWait),
}

/// The GPU job a task without a peak yields to
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GpuJobWait {
    /// The highest-level GPU job that waits for memory
    pub job: JobId,
    /// That job's level, at or above the task's
    pub priority: Priority,
}

impl From<MemoryWait> for TaskMemoryWait {
    fn from(wait: MemoryWait) -> Self {
        Self::Gate(wait)
    }
}

impl fmt::Display for TaskMemoryWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gate(wait) => wait.fmt(f),
            Self::GpuJob(GpuJobWait { job, priority }) => write!(
                f,
                "waiting for GPU job {job} ({priority}), which waits for host memory; a task \
                 without mem_peak at or below its level starts once it does"
            ),
        }
    }
}

/// [`TaskMemoryWait`] as task JSON carries it, flattened into the task
///
/// Peers on the previous release read `memory_wait` as a [`MemoryWait`], and
/// one reason they do not know would make them refuse this machine's whole
/// task list. So `memory_wait` keeps that shape, and a wait for a GPU job goes
/// in `gpu_job_wait`, which those peers ignore
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct TaskMemoryWaitWire {
    /// A wait at the gate, as before
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_wait: Option<MemoryWait>,
    /// The GPU job a task without a peak yields to
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_job_wait: Option<GpuJobWait>,
}

impl From<Option<TaskMemoryWait>> for TaskMemoryWaitWire {
    fn from(wait: Option<TaskMemoryWait>) -> Self {
        match wait {
            None => Self::default(),
            Some(TaskMemoryWait::Gate(wait)) => Self {
                memory_wait: Some(wait),
                gpu_job_wait: None,
            },
            Some(TaskMemoryWait::GpuJob(wait)) => Self {
                memory_wait: None,
                gpu_job_wait: Some(wait),
            },
        }
    }
}

impl TryFrom<TaskMemoryWaitWire> for Option<TaskMemoryWait> {
    type Error = &'static str;

    fn try_from(wire: TaskMemoryWaitWire) -> Result<Self, Self::Error> {
        match (wire.memory_wait, wire.gpu_job_wait) {
            (Some(_), Some(_)) => Err("a task waits on memory_wait or gpu_job_wait, not both"),
            (Some(wait), None) => Ok(Some(TaskMemoryWait::Gate(wait))),
            (None, Some(wait)) => Ok(Some(TaskMemoryWait::GpuJob(wait))),
            (None, None) => Ok(None),
        }
    }
}

/// Serde adapter for an `Option<TaskMemoryWait>` field flattened into a task
pub mod task_memory_wait_fields {
    use serde::de::Error as _;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::{TaskMemoryWait, TaskMemoryWaitWire};

    /// Write the wait as `memory_wait` or `gpu_job_wait`
    ///
    /// # Errors
    ///
    /// Whatever the serializer returns
    pub fn serialize<S: Serializer>(
        wait: &Option<TaskMemoryWait>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        TaskMemoryWaitWire::from(wait.clone()).serialize(serializer)
    }

    /// Read the wait from `memory_wait` or `gpu_job_wait`
    ///
    /// # Errors
    ///
    /// When both are present, or either is malformed
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<TaskMemoryWait>, D::Error> {
        Option::<TaskMemoryWait>::try_from(TaskMemoryWaitWire::deserialize(deserializer)?)
            .map_err(D::Error::custom)
    }
}

/// Room a queued job holds back from tasks while the resources it waits for
/// are busy, so tasks cannot take what it needs before the run ahead ends
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryHold {
    /// The job's peak
    pub peak: MemPeak,
    /// Bytes held: the peak less what the job ahead of it frees when it ends
    pub held: u64,
    /// The jobs ahead on the resources it waits for, whose least peak
    /// `held` leaves out; once any of them no longer claims its peak, the job
    /// may take that resource with that memory already back, so the whole
    /// peak is held
    // kept inside the daemon, so the listing reads the same to a CLI from the
    // release that added `memory_holds`, which refuses unknown fields
    #[serde(skip)]
    pub behind: Vec<JobId>,
}

impl MemoryHold {
    /// Bytes held from tasks while `claims` is what started work holds
    ///
    /// The queue pass that set the hold may be older than `claims`: a run
    /// that entered cleanup since gave its memory back, so its peak no longer
    /// comes off the hold
    #[must_use]
    pub fn bytes(&self, still_claims: impl Fn(JobId) -> bool) -> u64 {
        if self.behind.iter().all(|job| still_claims(*job)) {
            self.held
        } else {
            self.peak.bytes()
        }
    }
}

impl fmt::Display for MemoryHold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.held == 0 {
            return write!(
                f,
                "holds its {} peak from tasks once the job ahead of it ends",
                self.peak
            );
        }
        write!(
            f,
            "holding {} of its {} peak from tasks until its resource is free",
            Gib(self.held),
            self.peak
        )
    }
}

/// The room left under the bar, handed out in the caller's order
///
/// An item that fits takes its peak. An item that does not fit reserves its
/// peak anyway, so no item behind it can start into the room it waits for.
/// The room can go below zero, and then nothing behind it starts
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Room {
    /// What is in use was read
    Known {
        /// Bytes left under the bar; negative when over it
        free: i128,
        /// The bar in bytes
        bar: u64,
    },
    /// What is in use could not be read, so no item with a peak starts
    Unreadable {
        /// What failed
        error: String,
    },
}

impl Room {
    /// The room under `bar` with `used` bytes in use and `outstanding` bytes
    /// promised to started items that have not allocated them yet
    #[must_use]
    pub fn new(bar: u64, used: u64, outstanding: u64) -> Self {
        Self::Known {
            free: i128::from(bar) - i128::from(used) - i128::from(outstanding),
            bar,
        }
    }

    /// Take room for an item, or reserve it and say why the item waits
    pub fn admit(&mut self, peak: MemPeak) -> Result<(), MemoryWait> {
        match self {
            Self::Known { free, bar } => {
                let before = *free;
                *free -= i128::from(peak.bytes());
                if i128::from(peak.bytes()) <= before {
                    return Ok(());
                }
                Err(MemoryWait::Room {
                    peak,
                    free: u64::try_from(before.max(0)).unwrap_or(u64::MAX),
                    bar: *bar,
                })
            }
            Self::Unreadable { error } => Err(MemoryWait::Unreadable {
                error: error.clone(),
            }),
        }
    }

    /// Whether an item of `peak` would fit once `freed` more bytes come back
    #[must_use]
    pub fn fits_after(&self, peak: MemPeak, freed: u64) -> bool {
        match self {
            Self::Known { free, .. } => i128::from(peak.bytes()) <= free + i128::from(freed),
            Self::Unreadable { .. } => false,
        }
    }

    /// Remove room that items ahead of the caller's reserved
    pub fn reserve(&mut self, bytes: u64) {
        if let Self::Known { free, .. } = self {
            *free -= i128::from(bytes);
        }
    }
}

/// What started with a peak
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOwner {
    /// A task submitted on this machine
    Task(TaskId),
    /// A GPU queue job's run, which reports through its job
    Job(JobId),
}

/// An item with a peak that started and has not ended
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    /// What started
    pub owner: ClaimOwner,
    /// Its declared peak
    pub peak: MemPeak,
    /// Its child process, once spawned; `None` counts the whole peak as outstanding
    pub root: Option<u32>,
}

/// Memory in use, and the room started items still need, from one measurement
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Usage {
    /// Bytes in use, as [`Gauge::read`] counts them
    pub used: u64,
    /// What each claim's process tree held, in the order of the claims measured
    pub held: Vec<u64>,
    /// Bytes of their peaks that started items have not allocated yet
    pub outstanding: u64,
}

/// A running task whose peak, not yet allocated, alone keeps the first
/// waiting task from starting
///
/// The gate keeps a started task's whole peak until it ends, since a late
/// phase may still need it. Only the task's owner knows whether it will, so
/// the owner gets this once the wait has lasted, and decides whether to keep
/// the task or resubmit it with a smaller peak
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryReview {
    /// The running task's declared peak
    pub mem_peak: MemPeak,
    /// Bytes its process tree held at the last measurement
    pub held_bytes: u64,
    /// The waiting task its unallocated peak keeps from starting
    pub waiting_task: TaskId,
    /// That task's peak
    pub waiting_peak: MemPeak,
    /// Seconds the running task has kept `waiting_task` out this way
    pub blocked_secs: u64,
}

/// A memory review as the store produced it, kept on the task so its last
/// event can be read back
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducedMemoryReview {
    /// When it was produced
    pub at: DateTime<Utc>,
    /// What it said
    pub review: MemoryReview,
}

/// Bytes of their peaks that started items have not allocated yet, given
/// what each one's process tree holds
///
/// The gauge sees only what an item has allocated, so an item that just
/// started still needs most of its peak. Each item counts its peak less what
/// it holds, never less than zero
fn outstanding(claims: &[Claim], held: &[u64]) -> u64 {
    claims
        .iter()
        .zip(held)
        .map(|(claim, held)| claim.peak.bytes().saturating_sub(*held))
        .sum()
}

/// What each claim's process tree holds now; one without a process holds nothing
///
/// Trees are read through procfs, so off Linux, where no real cgroup gauge
/// exists and submit refuses a peak, every tree holds nothing
fn held_by(claims: &[Claim], residence: &mut Residence<impl ProcRead>) -> Vec<u64> {
    claims
        .iter()
        .map(|claim| claim.root.map_or(0, |root| residence.tree(root)))
        .collect()
}

/// How long a process's proportional reading is reused while its resident
/// count holds
const PROPORTIONAL_MAX_AGE: Duration = Duration::from_secs(30);

/// Least change of a process's resident count, since its proportional
/// reading, that takes a new one; a sixteenth of the count when larger
const PROPORTIONAL_DRIFT: u64 = 64 * MIB;

/// What process trees hold, with each process's proportional count reused
/// while its resident count holds
///
/// `smaps_rollup` walks every resident page to split shared ones, about 40 ms
/// per GiB, while `status` keeps counters. The memory actor measures several
/// times a second, so reading every tree's `smaps_rollup` each time held a CPU
/// on a machine running large workers. A reused reading is debited what the
/// process gave back since and never credited what it took, so it counts
/// at most what the process holds and the room it leaves promised can only
/// grow. A tree whose processes changed is read again in full, since a fork
/// or an exit moves the shares of pages the processes split
#[derive(Debug)]
pub struct Residence<R = Procfs> {
    procfs: R,
    readings: HashMap<u32, Reading>,
    trees: HashMap<u32, Vec<u32>>,
}

/// A process's proportional count and the resident count it was read with
#[derive(Debug, Clone, Copy)]
struct Reading {
    resident: u64,
    proportional: u64,
    at: Instant,
}

impl Default for Residence {
    fn default() -> Self {
        Self::with(Procfs)
    }
}

impl<R: ProcRead> Residence<R> {
    /// A reader over `procfs` with nothing read yet
    pub fn with(procfs: R) -> Self {
        Self {
            procfs,
            readings: HashMap::new(),
            trees: HashMap::new(),
        }
    }

    /// Bytes `root` and every descendant hold
    ///
    /// A process that exits mid-walk counts nothing
    fn tree(&mut self, root: u32) -> u64 {
        let pids = self.walk(root);
        let changed = self.trees.get(&root) != Some(&pids);
        let now = Instant::now();
        let mut total = 0;
        for &pid in &pids {
            let Some(resident) = self.procfs.resident(pid) else {
                self.readings.remove(&pid);
                continue;
            };
            let reused = self.readings.get(&pid).filter(|reading| {
                !changed
                    && now.saturating_duration_since(reading.at) < PROPORTIONAL_MAX_AGE
                    && resident.abs_diff(reading.resident)
                        < PROPORTIONAL_DRIFT.max(reading.resident / 16)
            });
            total += match reused {
                Some(reading) => reading
                    .proportional
                    .saturating_sub(reading.resident.saturating_sub(resident)),
                None => {
                    // kernels without the proportional fields count resident pages
                    let proportional = self.procfs.proportional(pid).unwrap_or(resident);
                    self.readings.insert(
                        pid,
                        Reading {
                            resident,
                            proportional,
                            at: now,
                        },
                    );
                    proportional
                }
            };
        }
        self.trees.insert(root, pids);
        total
    }

    /// `root` and its descendants, sorted
    fn walk(&self, root: u32) -> Vec<u32> {
        let mut pids = Vec::new();
        let mut frontier = vec![root];
        let mut seen = HashSet::new();
        while let Some(pid) = frontier.pop() {
            if !seen.insert(pid) {
                continue;
            }
            pids.push(pid);
            frontier.extend(self.procfs.children(pid));
        }
        pids.sort_unstable();
        pids
    }

    /// Forget the trees and processes no claim in `claims` still has
    fn retain(&mut self, claims: &[Claim]) {
        self.retain_roots(|root| claims.iter().any(|claim| claim.root == Some(root)));
    }

    /// Forget the trees whose root `keep` refuses, and their processes
    fn retain_roots(&mut self, keep: impl Fn(u32) -> bool) {
        self.trees.retain(|root, _| keep(*root));
        let live: HashSet<u32> = self.trees.values().flatten().copied().collect();
        self.readings.retain(|pid, _| live.contains(pid));
    }

    /// Bytes each tree in `roots` holds now, in order, forgetting every
    /// other tree
    ///
    /// A reused reading is never credited growth below its drift, so a
    /// sample can read up to a sixteenth, or 64 MiB, under a tree that grew
    /// within the last 30 seconds
    pub fn sample(&mut self, roots: &[u32]) -> Vec<u64> {
        self.retain_roots(|root| roots.contains(&root));
        roots.iter().map(|root| self.tree(*root)).collect()
    }
}

/// The procfs reads a tree walk makes, so a walk can be checked against a
/// process table it controls
pub trait ProcRead {
    /// Children of every thread of `pid`
    fn children(&self, pid: u32) -> Vec<u32>;
    /// Anonymous and shared-memory resident bytes, or `None` once it exited
    fn resident(&self, pid: u32) -> Option<u64>;
    /// Its proportional share of the same pages, when the kernel reports it
    fn proportional(&self, pid: u32) -> Option<u64>;
}

/// The running kernel's procfs
#[derive(Debug, Clone, Copy, Default)]
pub struct Procfs;

impl ProcRead for Procfs {
    /// Children come from `/proc/<pid>/task/<tid>/children`, so a walk reads
    /// only the tree, not every process on the machine
    fn children(&self, pid: u32) -> Vec<u32> {
        let Ok(threads) = fs::read_dir(format!("/proc/{pid}/task")) else {
            return Vec::new();
        };
        threads
            .flatten()
            .filter_map(|thread| fs::read_to_string(thread.path().join("children")).ok())
            .flat_map(|list| {
                list.split_whitespace()
                    .filter_map(|child| child.parse().ok())
                    .collect::<Vec<u32>>()
            })
            .collect()
    }

    fn resident(&self, pid: u32) -> Option<u64> {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        Some(
            (kib(&status, "RssAnon:").unwrap_or(0) + kib(&status, "RssShmem:").unwrap_or(0)) * 1024,
        )
    }

    /// Proportional counts split a page among every process that maps it, so
    /// forked workers that still share their parent's pages are not counted
    /// once each, which would leave too little room promised. File-backed
    /// pages are left out: the gauge already subtracts the reclaimable ones,
    /// and a smaller count here only keeps more room promised
    fn proportional(&self, pid: u32) -> Option<u64> {
        let text = fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok()?;
        Some((kib(&text, "Pss_Anon:")? + kib(&text, "Pss_Shmem:")?) * 1024)
    }
}

/// Where the memory in use is read
///
/// The default is the daemon's own cgroup, read from `/proc/self/cgroup`,
/// which is `homebased.service` under systemd. Every `run-*.scope` beside it
/// counts too: a task that starts a `systemd-run --scope` moves that process
/// out of the daemon's cgroup but not out of its machine's memory
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gauge {
    cgroup: Option<PathBuf>,
}

impl Gauge {
    /// A gauge on `cgroup`, or on the daemon's own cgroup when `None`
    #[must_use]
    pub fn new(cgroup: Option<PathBuf>) -> Self {
        Self {
            cgroup: cgroup.or_else(own_cgroup),
        }
    }

    /// The cgroup directory this gauge reads, when there is one
    #[must_use]
    pub fn cgroup(&self) -> Option<&Path> {
        self.cgroup.as_deref()
    }

    /// Memory in use and the room `claims` still need, read together
    ///
    /// The cgroup and each claim's process tree cannot be read at one
    /// instant. Each claim's residence is read before and after the cgroup,
    /// and the lower one counts, so memory a worker allocates or frees between
    /// the reads is at worst counted twice, never missed
    pub fn measure(&self, claims: &[Claim], residence: &mut Residence) -> Result<Usage, String> {
        residence.retain(claims);
        let before = held_by(claims, residence);
        let used = self.read()?;
        let after = held_by(claims, residence);
        let held: Vec<u64> = before
            .into_iter()
            .zip(after)
            .map(|(a, b)| a.min(b))
            .collect();
        let outstanding = outstanding(claims, &held);
        Ok(Usage {
            used,
            held,
            outstanding,
        })
    }

    /// Bytes of a service already counted by the main gauge
    #[cfg(target_os = "linux")]
    pub(crate) fn included(&self, group: Option<&Path>) -> u64 {
        match (self.cgroup(), group) {
            (Some(root), Some(path)) if path.starts_with(root) => cgroup_used(path).unwrap_or(0),
            _ => 0,
        }
    }

    /// Bytes in use: `memory.current` less its file pages other than shmem,
    /// for the cgroup and each `run-*.scope` beside it
    ///
    /// The kernel reclaims page cache, active or inactive, before it
    /// OOM-kills anything under the cgroup's cap, so counting it would hold
    /// work back for memory that is free in practice; data reads can fill
    /// most of the cgroup with active cache. Shmem (tmpfs) and unevictable
    /// (mlocked) pages cannot be reclaimed, so they stay counted
    pub fn read(&self) -> Result<u64, String> {
        let cgroup = self
            .cgroup
            .as_deref()
            .ok_or("this machine has no cgroup v2 memory controller")?;
        let mut used = cgroup_used(cgroup)?;
        let Some(parent) = cgroup.parent() else {
            return Ok(used);
        };
        let Ok(entries) = fs::read_dir(parent) else {
            return Ok(used);
        };
        for entry in entries.flatten() {
            // a configured cgroup that is itself a scope is counted above
            if entry.path() == cgroup {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("run-") && name.ends_with(".scope") {
                // a scope can end between the listing and the read
                used += cgroup_used(&entry.path()).unwrap_or(0);
            }
        }
        Ok(used)
    }
}

fn cgroup_used(dir: &Path) -> Result<u64, String> {
    let read = |name: &str| {
        fs::read_to_string(dir.join(name))
            .map_err(|error| format!("read {}: {error}", dir.join(name).display()))
    };
    let current = || -> Result<u64, String> {
        read("memory.current")?
            .trim()
            .parse()
            .map_err(|error| format!("parse {}/memory.current: {error}", dir.display()))
    };

    // the two files cannot be read at one instant, so `memory.current` is
    // read on both sides of `memory.stat` and the higher reading kept: a
    // burst between the reads can then only overcount, never let the
    // reclaimable estimate cancel memory that `current` has not seen yet
    let before = current()?;
    let stat = read("memory.stat")?;
    let current = before.max(current()?);
    let field = |key: &str| {
        stat.lines()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix(' '))
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(0)
    };
    // `file` counts shmem too, which reclaim cannot free, and mlocked file
    // pages; `unevictable` does not say which of its pages are file pages, so
    // leaving all of it counted can only understate what reclaim frees
    let reclaimable = field("file")
        .saturating_sub(field("shmem"))
        .saturating_sub(field("unevictable"));
    Ok(current.saturating_sub(reclaimable))
}

/// The daemon's cgroup v2 directory, when it has one with a memory controller
fn own_cgroup() -> Option<PathBuf> {
    let text = fs::read_to_string("/proc/self/cgroup").ok()?;
    let relative = text.lines().find_map(|line| line.strip_prefix("0::"))?;
    let dir = Path::new("/sys/fs/cgroup").join(relative.trim().trim_start_matches('/'));
    dir.join("memory.current").exists().then_some(dir)
}

/// The kB value of the `key` line of a procfs file
fn kib(text: &str, key: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix(key))
        .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::HashMap;

    use super::{
        Claim, ClaimOwner, Gauge, HostMemoryPeak, MemPeak, MemoryWait, ProcRead, Residence, Room,
        cgroup_used, kib, outstanding,
    };

    fn gib(value: f64) -> MemPeak {
        MemPeak::from_gib(value).unwrap()
    }

    #[test]
    fn a_host_peak_warns_only_past_fifteen_percent_over_its_declared_peak() {
        const GIB: u64 = 1 << 30;
        let declared = Some(gib(20.0));
        // 23 GiB is exactly 15% over: within the allowance
        let at_limit = HostMemoryPeak::new(23 * GIB, declared);
        assert!(!at_limit.over_declared());
        assert_eq!(
            at_limit.to_string(),
            "host memory peak 23.0G of its declared 20.0G"
        );
        let over = HostMemoryPeak::new(23 * GIB + (1 << 20), declared);
        assert!(over.over_declared());
        assert_eq!(over.percent_over(), Some(15));
        let far = HostMemoryPeak::new(31 * GIB, declared);
        assert_eq!(
            far.to_string(),
            "host memory peak 31.0G, 55% over its declared mem_peak 20.0G: raise mem_peak \
             before the next run"
        );
        let undeclared = HostMemoryPeak::new(31 * GIB, None);
        assert!(!undeclared.over_declared());
        assert_eq!(undeclared.percent_over(), None);

        // json spells the verdict out, and reading ignores it
        let json = serde_json::to_value(far).unwrap();
        assert_eq!(json["observed_bytes"], 31 * GIB);
        assert_eq!(json["over_declared"], true);
        let mut tampered = json.clone();
        tampered["over_declared"] = false.into();
        let back: HostMemoryPeak = serde_json::from_value(tampered).unwrap();
        assert_eq!(back, far);
        assert!(back.over_declared());
        let bare = serde_json::to_value(undeclared).unwrap();
        assert!(bare.get("declared").is_none(), "{bare}");
        assert_eq!(bare["over_declared"], false);
    }

    #[test]
    fn peaks_round_up_to_a_mib_and_serialize_back_exactly() {
        let peak = MemPeak::parse("1.3G").unwrap();
        assert_eq!(peak.bytes(), 1332 << 20);
        let json = serde_json::to_value(peak).unwrap();
        assert_eq!(serde_json::from_value::<MemPeak>(json).unwrap(), peak);
        assert_eq!(MemPeak::parse("17").unwrap(), gib(17.0));
        assert_eq!(MemPeak::parse("2.5GiB").unwrap(), gib(2.5));
        assert!(MemPeak::parse("0").is_err());
        assert!(MemPeak::parse("lots").is_err());
    }

    #[test]
    fn a_waiting_item_reserves_its_room_from_every_item_behind_it() {
        let gib_bytes = 1 << 30;
        let mut room = Room::new(40 * gib_bytes, 15 * gib_bytes, 0);
        room.admit(gib(10.0)).unwrap();
        // 15 left: the 20 GiB head waits and reserves, so 4 GiB cannot slip in
        let head = room.admit(gib(20.0)).unwrap_err();
        assert_eq!(
            head,
            MemoryWait::Room {
                peak: gib(20.0),
                free: 15 * gib_bytes,
                bar: 40 * gib_bytes,
            }
        );
        assert!(room.admit(gib(4.0)).is_err());
    }

    #[test]
    fn an_unreadable_gauge_starts_nothing() {
        let mut room = Room::Unreadable {
            error: "gone".into(),
        };
        assert!(matches!(
            room.admit(gib(1.0)),
            Err(MemoryWait::Unreadable { .. })
        ));
    }

    #[test]
    fn a_claim_without_a_process_counts_its_whole_peak() {
        let claims = [Claim {
            owner: super::ClaimOwner::Job(crate::queue::JobId::new()),
            peak: gib(3.0),
            root: None,
        }];
        assert_eq!(
            super::held_by(&claims, &mut super::Residence::default()),
            [0]
        );
        assert_eq!(outstanding(&claims, &[0]), 3 << 30);
        // a claim counts the lower of its two readings
        assert_eq!(outstanding(&claims, &[1 << 30]), 2 << 30);
    }

    #[test]
    fn proportional_fields_are_read_from_smaps_rollup_text() {
        let rollup = "Rss:             2048 kB\nPss:             1100 kB\n\
                      Pss_Anon:         900 kB\nPss_File:         150 kB\n\
                      Pss_Shmem:         50 kB\n";
        assert_eq!(kib(rollup, "Pss_Anon:"), Some(900));
        assert_eq!(kib(rollup, "Pss_Shmem:"), Some(50));
        // an older kernel without the split fields falls back to the status counts
        assert_eq!(kib("Pss: 1100 kB\n", "Pss_Anon:"), None);
    }

    #[test]
    fn use_leaves_out_active_and_inactive_page_cache_but_keeps_shmem() {
        let dir = tempfile::tempdir().unwrap();
        let gib = 1u64 << 30;
        // the 11-14 reading: 31 GiB charged, 25.5 GiB of it active cache
        std::fs::write(dir.path().join("memory.current"), (31 * gib).to_string()).unwrap();
        std::fs::write(
            dir.path().join("memory.stat"),
            format!(
                "anon {}\nfile {}\nshmem {}\nfile_mapped 0\nactive_file {}\ninactive_file {}\n",
                9 * gib,
                22 * gib,
                gib,
                19 * gib,
                2 * gib,
            ),
        )
        .unwrap();
        // 31 less the 21 GiB of file pages that are not shmem
        assert_eq!(cgroup_used(dir.path()).unwrap(), 10 * gib);
    }

    #[test]
    fn unevictable_pages_stay_counted() {
        let dir = tempfile::tempdir().unwrap();
        let gib = 1u64 << 30;
        std::fs::write(dir.path().join("memory.current"), (10 * gib).to_string()).unwrap();
        std::fs::write(
            dir.path().join("memory.stat"),
            format!("file {}\nshmem {}\nunevictable {}\n", 6 * gib, gib, 2 * gib),
        )
        .unwrap();
        // 10 less the 6 GiB of file pages, minus 1 of shmem and 2 locked
        assert_eq!(cgroup_used(dir.path()).unwrap(), 7 * gib);
    }

    #[test]
    fn a_configured_scope_is_counted_once() {
        let dir = tempfile::tempdir().unwrap();
        let gib = 1u64 << 30;
        let write = |name: &str, used: u64| {
            let scope = dir.path().join(name);
            std::fs::create_dir(&scope).unwrap();
            std::fs::write(scope.join("memory.current"), used.to_string()).unwrap();
            std::fs::write(scope.join("memory.stat"), "file 0\n").unwrap();
            scope
        };
        let measured = write("run-example.scope", 25 * gib);
        write("run-sibling.scope", gib);

        assert_eq!(Gauge::new(Some(measured)).read().unwrap(), 26 * gib);
    }

    /// A process table whose proportional reads are counted
    #[derive(Default)]
    struct FakeProcs {
        children: RefCell<HashMap<u32, Vec<u32>>>,
        resident: RefCell<HashMap<u32, u64>>,
        proportional: RefCell<HashMap<u32, u64>>,
        walks: RefCell<u32>,
    }

    impl FakeProcs {
        fn set(&self, pid: u32, resident: u64, proportional: u64) {
            self.resident.borrow_mut().insert(pid, resident);
            self.proportional.borrow_mut().insert(pid, proportional);
        }
    }

    impl ProcRead for &FakeProcs {
        fn children(&self, pid: u32) -> Vec<u32> {
            self.children
                .borrow()
                .get(&pid)
                .cloned()
                .unwrap_or_default()
        }
        fn resident(&self, pid: u32) -> Option<u64> {
            self.resident.borrow().get(&pid).copied()
        }
        fn proportional(&self, pid: u32) -> Option<u64> {
            *self.walks.borrow_mut() += 1;
            self.proportional.borrow().get(&pid).copied()
        }
    }

    #[test]
    fn a_steady_tree_is_walked_once_and_a_reused_reading_never_overcounts() {
        let gib = 1u64 << 30;
        let procs = FakeProcs::default();
        procs.set(10, 8 * gib, 6 * gib);
        let mut residence = Residence::with(&procs);
        assert_eq!(residence.tree(10), 6 * gib);
        assert_eq!(residence.tree(10), 6 * gib);
        assert_eq!(*procs.walks.borrow(), 1);

        // growth under the drift is not credited until the next walk
        procs.set(10, 8 * gib + 100 * (1 << 20), 7 * gib);
        assert_eq!(residence.tree(10), 6 * gib);
        // what it gave back is debited at once
        procs.set(10, 8 * gib - 200 * (1 << 20), 7 * gib);
        assert_eq!(residence.tree(10), 6 * gib - 200 * (1 << 20));
        assert_eq!(*procs.walks.borrow(), 1);

        // a drift past a sixteenth of the count takes a new reading
        procs.set(10, 10 * gib, 7 * gib);
        assert_eq!(residence.tree(10), 7 * gib);
        assert_eq!(*procs.walks.borrow(), 2);
    }

    #[test]
    fn a_fork_reads_the_whole_tree_again() {
        let gib = 1u64 << 30;
        let procs = FakeProcs::default();
        procs.set(10, 4 * gib, 4 * gib);
        let mut residence = Residence::with(&procs);
        assert_eq!(residence.tree(10), 4 * gib);

        // the child shares its parent's pages, so each now holds half
        procs.children.borrow_mut().insert(10, vec![11]);
        procs.set(10, 4 * gib, 2 * gib);
        procs.set(11, 4 * gib, 2 * gib);
        assert_eq!(residence.tree(10), 4 * gib);
        assert_eq!(*procs.walks.borrow(), 3);

        // the child exits: the parent's pages are its own again
        procs.children.borrow_mut().remove(&10);
        procs.resident.borrow_mut().remove(&11);
        procs.set(10, 4 * gib, 4 * gib);
        assert_eq!(residence.tree(10), 4 * gib);
        assert_eq!(*procs.walks.borrow(), 4);
    }

    #[test]
    fn readings_of_ended_claims_are_dropped() {
        let procs = FakeProcs::default();
        procs.set(10, 1 << 30, 1 << 30);
        let mut residence = Residence::with(&procs);
        residence.tree(10);
        residence.retain(&[Claim {
            owner: ClaimOwner::Job(crate::queue::JobId::new()),
            peak: gib(1.0),
            root: Some(20),
        }]);
        assert!(residence.readings.is_empty());
        assert!(residence.trees.is_empty());
    }
}
