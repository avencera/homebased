//! The GPU lease guard loop on the queue's machine
//!
//! Each tick reads the GPU runs from the store, probes NVML's compute
//! processes once with `nvidia-smi --query-compute-apps`, and matches them
//! against each run's marked processes, child process group, and parent
//! ancestry. A run idle past the threshold trips: the store records the trip
//! with its stop, the queue actor enacts the stop, and the event that ends the
//! attempt carries the trip to the job's thread.
//! Linux and NVIDIA only; see [`crate::queue::lease_guard`] for the rules

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use chrono::Utc;
use nix::unistd::Pid;
use ractor::ActorRef;
use tracing::{info, warn};

use super::actors::store::StoreChanges;
use super::actors::{StoreMsg, call};
use crate::cleanup::{
    ProcessIdentity, ProcessSource, Read, SystemProcesses, marked_pids_in_subset_with,
    marked_tasks_present_with,
};
use crate::domain::TaskId;
use crate::error::AppError;
use crate::machine::MachineId;
use crate::queue::gpu::GpuUuid;
use crate::queue::gpu_idle::nvidia_smi;
use crate::queue::lease_guard::{
    IdleClocks, LeaseGuardConfig, LeaseIdleTrip, Observation, TripAction, yield_overdue,
};
use crate::queue::{ActiveRun, RunPhase, StopCause};

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn run(store: ActorRef<StoreMsg>, machine: MachineId, config: LeaseGuardConfig) {
    if !config.enabled || !cfg!(target_os = "linux") {
        return;
    }
    let changes = StoreChanges::subscribe(&store).await;
    let mut clocks = IdleClocks::default();
    let mut probe_failed = false;
    loop {
        match tick(&store, machine, &config, &mut clocks, &mut probe_failed).await {
            Ok(true) => tokio::time::sleep(config.interval).await,
            // no active GPU leases: sleep on store commits instead of waking every 5s
            Ok(false) => changes.changed_or(None).await,
            Err(error) => {
                warn!("GPU lease guard: {error}");
                tokio::time::sleep(config.interval).await;
            }
        }
    }
}

async fn tick(
    store: &ActorRef<StoreMsg>,
    machine: MachineId,
    config: &LeaseGuardConfig,
    clocks: &mut IdleClocks,
    probe_failed: &mut bool,
) -> Result<bool, AppError> {
    let targets = call(store, |reply| StoreMsg::LeaseGuardTargets {
        machine,
        reply,
    })
    .await?;
    clocks.retain(&targets.iter().map(|target| target.run.task).collect());
    if targets.is_empty() {
        return Ok(false);
    }
    let now = Utc::now();

    // a yield the guard asked for and the run ignored becomes a cancel
    for target in &targets {
        let (
            Some(trip),
            RunPhase::Stopping {
                cause: StopCause::Yield,
                ..
            },
        ) = (&target.trip, &target.run.phase)
        else {
            continue;
        };
        if trip.action == TripAction::Yield
            && trip.escalated_at.is_none()
            && yield_overdue(trip.tripped_at, now, config.yield_grace)
        {
            let task = target.run.task;
            let escalated = call(store, |reply| StoreMsg::LeaseGuardEscalate {
                task,
                now,
                reply,
            })
            .await?;
            if let Some((run, trip)) = escalated {
                log_trip(&run, &trip);
            }
        }
    }

    let active: Vec<_> = targets
        .into_iter()
        .filter(|target| target.trip.is_none())
        .collect();
    if active.is_empty() {
        return Ok(true);
    }

    let apps = match nvidia_smi::compute_apps(PROBE_TIMEOUT).await {
        Ok(apps) => {
            *probe_failed = false;
            Some(apps)
        }
        Err(error) => {
            if !*probe_failed {
                warn!("GPU lease guard: {error}; no run trips while probes fail");
            }
            *probe_failed = true;
            None
        }
    };

    let observations = match apps {
        None => active
            .iter()
            .map(|target| (target.run.task, Observation::Unknown))
            .collect(),
        Some(apps) => {
            let observe: Vec<ObserveTarget> = active
                .iter()
                .map(|target| ObserveTarget {
                    task: target.run.task,
                    gpu_uuid: target.gpu_uuid.clone(),
                    child: target.child,
                })
                .collect();
            tokio::task::spawn_blocking(move || observe_targets(&apps, &observe))
                .await
                .unwrap_or_default()
        }
    };

    for target in active {
        let task = target.run.task;
        let seen = observations
            .get(&task)
            .copied()
            .unwrap_or(Observation::Unknown);
        let Some(idle_since) = clocks.observe(task, seen, now, config.idle_after) else {
            continue;
        };
        clocks.forget(task);
        let gpu_uuid = target.gpu_uuid.clone();
        let idle_after = config.idle_after;
        let tripped = call(store, |reply| StoreMsg::LeaseGuardTrip {
            task,
            gpu_uuid,
            idle_since,
            idle_after,
            now,
            reply,
        })
        .await?;
        if let Some((run, trip)) = tripped {
            log_trip(&run, &trip);
        }
    }
    Ok(true)
}

#[derive(Debug, Clone)]
struct ObserveTarget {
    task: TaskId,
    gpu_uuid: GpuUuid,
    child: Option<ProcessIdentity>,
}

/// Observe all active GPU targets by inspecting CUDA-holding PIDs first and
/// falling back to at most one host-wide `/proc` pass for any remaining targets
fn observe_targets(
    apps: &HashMap<GpuUuid, HashSet<i32>>,
    targets: &[ObserveTarget],
) -> HashMap<TaskId, Observation> {
    let Ok(mut source) = SystemProcesses::new() else {
        return targets
            .iter()
            .map(|target| (target.task, Observation::Unknown))
            .collect();
    };
    observe_targets_with(&mut source, apps, targets)
}

fn observe_targets_with<S: ProcessSource>(
    source: &mut S,
    apps: &HashMap<GpuUuid, HashSet<i32>>,
    targets: &[ObserveTarget],
) -> HashMap<TaskId, Observation> {
    let mut observations = HashMap::with_capacity(targets.len());
    if targets.is_empty() {
        return observations;
    }

    let mut live_children: HashMap<TaskId, ProcessIdentity> = HashMap::new();
    let mut live_pgids: HashMap<TaskId, Pid> = HashMap::new();
    for target in targets {
        let Some(child) = target.child else {
            continue;
        };
        if let Read::Found(info) = source.info(child.pid)
            && info.start == child.start
        {
            live_children.insert(target.task, child);
            if info.pgid == child.pid {
                live_pgids.insert(target.task, child.pid);
            }
        }
    }

    let watched: HashSet<TaskId> = targets.iter().map(|target| target.task).collect();
    let cuda_pids: HashSet<i32> = targets
        .iter()
        .filter_map(|target| apps.get(&target.gpu_uuid))
        .flatten()
        .copied()
        .collect();

    // fast path: check only the few PIDs that actually hold a CUDA context
    let subset_hits = marked_pids_in_subset_with(source, &cuda_pids, &watched);
    let mut need_liveness = HashSet::new();
    for target in targets {
        let marked_holds = subset_hits.get(&target.task).is_some_and(|pids| {
            apps.get(&target.gpu_uuid)
                .is_some_and(|holders| !holders.is_disjoint(pids))
        });
        let live_child = live_children.get(&target.task).copied();
        let live_pgid = live_pgids.get(&target.task).copied();
        let tree_holds = !marked_holds
            && apps.get(&target.gpu_uuid).is_some_and(|holders| {
                holders.iter().any(|&raw_pid| {
                    raw_pid > 0
                        && cuda_pid_belongs_to_target(
                            source,
                            Pid::from_raw(raw_pid),
                            target.task,
                            live_child,
                            live_pgid,
                        )
                })
            });
        if marked_holds || tree_holds {
            observations.insert(target.task, Observation::Holds);
        } else if live_child.is_some() {
            observations.insert(target.task, Observation::Missing);
        } else {
            need_liveness.insert(target.task);
        }
    }

    // fallback: at most one pass over the process table for all idle targets
    // whose root child is not yet confirmed live
    if !need_liveness.is_empty() {
        let present = marked_tasks_present_with(source, &need_liveness).ok();
        for task in need_liveness {
            let observation = match &present {
                Some(live) if live.contains(&task) => Observation::Missing,
                _ => Observation::Unknown,
            };
            observations.insert(task, observation);
        }
    }

    observations
}

/// Whether a CUDA-holding PID belongs to `target` by root identity, process
/// group, or parent-process ancestry, even if it overwrote or cleared its
/// `/proc/<pid>/environ` (for example via `setproctitle` or `env -i`)
fn cuda_pid_belongs_to_target<S: ProcessSource>(
    source: &mut S,
    pid: Pid,
    task: TaskId,
    live_child: Option<ProcessIdentity>,
    live_pgid: Option<Pid>,
) -> bool {
    let Read::Found(info) = source.info(pid) else {
        return false;
    };
    if live_child.is_some_and(|child| pid == child.pid && info.start == child.start) {
        return true;
    }
    if live_pgid.is_some_and(|pgid| info.pgid == pgid) {
        return true;
    }
    let marker = task.to_string().into_bytes();
    let mut visited = HashSet::from([pid]);
    let mut ancestor = info.ppid;
    let mut child_start = info.start;
    while ancestor.as_raw() > 1 && visited.insert(ancestor) {
        let Read::Found(parent_info) = source.info(ancestor) else {
            break;
        };
        if parent_info.start.as_raw() > child_start.as_raw() {
            break;
        }
        if live_child.is_some_and(|child| ancestor == child.pid && parent_info.start == child.start)
        {
            return true;
        }
        if live_pgid.is_some_and(|pgid| parent_info.pgid == pgid) {
            return true;
        }
        if let Read::Found(env) = source.environment(ancestor)
            && env.carries(&marker)
        {
            return true;
        }
        child_start = parent_info.start;
        ancestor = parent_info.ppid;
    }
    false
}

/// Log the trip on the queue machine
fn log_trip(run: &ActiveRun, trip: &LeaseIdleTrip) {
    let reason = trip.reason();
    info!(job = %run.job, task = %run.task, action = trip.action.as_str(), "{reason}");
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::io;

    use nix::errno::Errno;
    use nix::sys::signal::Signal;
    use nix::unistd::Pid;

    use super::{ObserveTarget, observe_targets_with};
    use crate::cleanup::{
        Environment, ProcessIdentity, ProcessInfo, ProcessName, ProcessSource, ProcessStartTime,
        Read,
    };
    use crate::domain::TaskId;
    use crate::queue::gpu::GpuUuid;
    use crate::queue::lease_guard::Observation;

    struct FakeProc {
        env: Environment,
        info: ProcessInfo,
    }

    struct FakeProcesses {
        procs: BTreeMap<Pid, FakeProc>,
        list_calls: usize,
        env_reads: Vec<Pid>,
    }

    impl FakeProcesses {
        fn new() -> Self {
            Self {
                procs: BTreeMap::new(),
                list_calls: 0,
                env_reads: Vec::new(),
            }
        }

        fn add(&mut self, pid: i32, task: Option<TaskId>) {
            self.add_with(pid, 1, pid, 100, task);
        }

        fn add_with(&mut self, pid: i32, ppid: i32, pgid: i32, start: u64, task: Option<TaskId>) {
            let block = match task {
                Some(id) => format!("HOMEBASED_TASK_ID={id}\0").into_bytes(),
                None => b"PATH=/usr/bin\0".to_vec(),
            };
            self.procs.insert(
                Pid::from_raw(pid),
                FakeProc {
                    env: Environment::from_block(block),
                    info: ProcessInfo {
                        start: ProcessStartTime::from_raw(start),
                        ppid: Pid::from_raw(ppid),
                        pgid: Pid::from_raw(pgid),
                        uid: 1000,
                        name: ProcessName::new(b"worker"),
                    },
                },
            );
        }

        fn add_wiped_env(&mut self, pid: i32, ppid: i32, pgid: i32, start: u64) {
            self.procs.insert(
                Pid::from_raw(pid),
                FakeProc {
                    env: Environment::from_block(vec![0; 64]),
                    info: ProcessInfo {
                        start: ProcessStartTime::from_raw(start),
                        ppid: Pid::from_raw(ppid),
                        pgid: Pid::from_raw(pgid),
                        uid: 1000,
                        name: ProcessName::new(b"VLLM::EngineCore"),
                    },
                },
            );
        }
    }

    impl ProcessSource for FakeProcesses {
        type Handle = Pid;

        fn list(&mut self) -> io::Result<Vec<Pid>> {
            self.list_calls += 1;
            Ok(self.procs.keys().copied().collect())
        }

        fn info(&mut self, pid: Pid) -> Read<ProcessInfo> {
            match self.procs.get(&pid) {
                Some(proc) => Read::Found(proc.info),
                None => Read::Gone,
            }
        }

        fn environment(&mut self, pid: Pid) -> Read<Environment> {
            self.env_reads.push(pid);
            match self.procs.get(&pid) {
                Some(proc) => Read::Found(proc.env.clone()),
                None => Read::Gone,
            }
        }

        fn pin(&mut self, pid: Pid) -> Read<Self::Handle> {
            Read::Found(pid)
        }

        fn send(&mut self, _handle: &Self::Handle, _signal: Signal) -> Result<(), Errno> {
            Ok(())
        }

        fn send_group(&mut self, _pgid: Pid, _signal: Signal) -> Result<(), Errno> {
            Ok(())
        }
    }

    fn target(task: TaskId, gpu_uuid: GpuUuid, child: Option<(i32, u64)>) -> ObserveTarget {
        ObserveTarget {
            task,
            gpu_uuid,
            child: child.map(|(pid, start)| ProcessIdentity {
                pid: Pid::from_raw(pid),
                start: ProcessStartTime::from_raw(start),
            }),
        }
    }

    #[test]
    fn active_cuda_targets_skip_full_proc_scan() {
        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let gpu1 = GpuUuid::parse("GPU-22222222-2222-3333-4444-555555555555").unwrap();
        let task0 = TaskId::new();
        let task1 = TaskId::new();

        let mut source = FakeProcesses::new();
        source.add(10, Some(task0));
        source.add(20, Some(task1));
        for bystander in 100..150 {
            source.add(bystander, None);
        }

        let apps = HashMap::from([
            (gpu0.clone(), HashSet::from([10])),
            (gpu1.clone(), HashSet::from([20])),
        ]);
        let targets = vec![target(task0, gpu0, None), target(task1, gpu1, None)];

        let observations = observe_targets_with(&mut source, &apps, &targets);
        assert_eq!(observations.get(&task0), Some(&Observation::Holds));
        assert_eq!(observations.get(&task1), Some(&Observation::Holds));
        assert_eq!(
            source.list_calls, 0,
            "must not scan the full process table when all targets hold CUDA contexts"
        );
        assert_eq!(source.env_reads.len(), 2);
    }

    #[test]
    fn multiple_idle_targets_share_a_single_proc_scan() {
        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let gpu1 = GpuUuid::parse("GPU-22222222-2222-3333-4444-555555555555").unwrap();
        let gpu2 = GpuUuid::parse("GPU-33333333-2222-3333-4444-555555555555").unwrap();
        let gpu3 = GpuUuid::parse("GPU-44444444-2222-3333-4444-555555555555").unwrap();
        let holding = TaskId::new();
        let idle_a = TaskId::new();
        let idle_b = TaskId::new();
        let vanished = TaskId::new();

        let mut source = FakeProcesses::new();
        source.add(10, Some(holding));
        source.add(20, Some(idle_a));
        source.add(30, Some(idle_b));
        source.add(40, None);

        let apps = HashMap::from([(gpu0.clone(), HashSet::from([10]))]);
        let targets = vec![
            target(holding, gpu0, None),
            target(idle_a, gpu1, None),
            target(idle_b, gpu2, None),
            target(vanished, gpu3, None),
        ];

        let observations = observe_targets_with(&mut source, &apps, &targets);
        assert_eq!(observations.get(&holding), Some(&Observation::Holds));
        assert_eq!(observations.get(&idle_a), Some(&Observation::Missing));
        assert_eq!(observations.get(&idle_b), Some(&Observation::Missing));
        assert_eq!(observations.get(&vanished), Some(&Observation::Unknown));
        assert_eq!(
            source.list_calls, 1,
            "idle targets must share at most one full process table scan per tick"
        );
    }

    #[test]
    fn wiped_env_cuda_child_in_process_group_counts_as_holding() {
        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let task = TaskId::new();

        let mut source = FakeProcesses::new();
        // shell wrapper (root child, pgid 10) -> vLLM APIServer (11) -> EngineCore (12)
        // both APIServer and EngineCore wiped /proc/<pid>/environ via setproctitle
        source.add_with(10, 1, 10, 100, Some(task));
        source.add_wiped_env(11, 10, 10, 110);
        source.add_wiped_env(12, 11, 10, 120);

        let apps = HashMap::from([(gpu0.clone(), HashSet::from([12]))]);
        let targets = vec![target(task, gpu0, Some((10, 100)))];

        let observations = observe_targets_with(&mut source, &apps, &targets);
        assert_eq!(observations.get(&task), Some(&Observation::Holds));
        assert_eq!(source.list_calls, 0);
    }

    #[test]
    fn wiped_env_setsid_descendant_counts_via_parent_ancestry() {
        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let task = TaskId::new();

        let mut source = FakeProcesses::new();
        // root child (10) -> intermediate (11, new pgid 11, wiped env) -> worker (12, pgid 11, wiped env)
        source.add_with(10, 1, 10, 100, Some(task));
        source.add_wiped_env(11, 10, 11, 110);
        source.add_wiped_env(12, 11, 11, 120);

        let apps = HashMap::from([(gpu0.clone(), HashSet::from([12]))]);
        let targets = vec![target(task, gpu0, Some((10, 100)))];

        let observations = observe_targets_with(&mut source, &apps, &targets);
        assert_eq!(observations.get(&task), Some(&Observation::Holds));
        assert_eq!(source.list_calls, 0);
    }

    #[test]
    fn wiped_env_root_child_holding_cuda_counts_as_holding() {
        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let task = TaskId::new();

        let mut source = FakeProcesses::new();
        source.add_wiped_env(10, 1, 10, 100);

        let apps = HashMap::from([(gpu0.clone(), HashSet::from([10]))]);
        let targets = vec![target(task, gpu0, Some((10, 100)))];

        let observations = observe_targets_with(&mut source, &apps, &targets);
        assert_eq!(observations.get(&task), Some(&Observation::Holds));
        assert_eq!(source.list_calls, 0);
    }

    #[test]
    fn unrelated_cuda_process_and_reused_child_pid_do_not_falsely_match() {
        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let gpu1 = GpuUuid::parse("GPU-22222222-2222-3333-4444-555555555555").unwrap();
        let live_idle = TaskId::new();
        let stale_child = TaskId::new();

        let mut source = FakeProcesses::new();
        // live_idle's root child is alive (10), while an unrelated process (99) uses gpu0
        source.add_with(10, 1, 10, 100, Some(live_idle));
        source.add_with(99, 1, 99, 105, None);

        // stale_child recorded (20, start 100), but PID 20 was reused at start 500
        source.add_with(20, 1, 20, 500, None);
        source.add_with(21, 20, 20, 510, None);

        let apps = HashMap::from([
            (gpu0.clone(), HashSet::from([99])),
            (gpu1.clone(), HashSet::from([21])),
        ]);
        let targets = vec![
            target(live_idle, gpu0, Some((10, 100))),
            target(stale_child, gpu1, Some((20, 100))),
        ];

        let observations = observe_targets_with(&mut source, &apps, &targets);
        assert_eq!(observations.get(&live_idle), Some(&Observation::Missing));
        assert_eq!(observations.get(&stale_child), Some(&Observation::Unknown));
    }

    #[test]
    fn parent_pid_reuse_stops_ancestry_walk() {
        let gpu0 = GpuUuid::parse("GPU-11111111-2222-3333-4444-555555555555").unwrap();
        let task = TaskId::new();

        let mut source = FakeProcesses::new();
        // PID 10 started AFTER PID 50, so PID 10 cannot be PID 50's real parent
        source.add_with(10, 1, 10, 500, Some(task));
        source.add_with(50, 10, 50, 100, None);

        let apps = HashMap::from([(gpu0.clone(), HashSet::from([50]))]);
        let targets = vec![target(task, gpu0, Some((10, 500)))];

        let observations = observe_targets_with(&mut source, &apps, &targets);
        assert_eq!(observations.get(&task), Some(&Observation::Missing));
    }
}
