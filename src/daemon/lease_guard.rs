//! The GPU lease guard loop on the queue's machine
//!
//! Each tick reads the GPU runs from the store, probes NVML's compute
//! processes once with `nvidia-smi --query-compute-apps`, and matches them
//! against each run's marked processes. A run idle past the threshold
//! trips: the store records the trip with its stop, the queue actor enacts
//! the stop, the event that ends the attempt carries the trip to the job's
//! thread, and the queue owner gets an ntfy notice when one is configured.
//! Linux and NVIDIA only; see [`crate::queue::lease_guard`] for the rules

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use ractor::ActorRef;
use tracing::{info, warn};

use super::actors::store::StoreChanges;
use super::actors::{StoreMsg, call};
use crate::cleanup::{
    ProcessSource, SystemProcesses, marked_pids_in_subset_with, marked_tasks_present_with,
};
use crate::domain::TaskId;
use crate::error::AppError;
use crate::machine::MachineId;
use crate::notify::{Notice, NoticePriority, Notifier};
use crate::queue::gpu::GpuUuid;
use crate::queue::gpu_idle::nvidia_smi;
use crate::queue::lease_guard::{
    IdleClocks, LeaseGuardConfig, LeaseIdleTrip, Observation, TripAction, yield_overdue,
};
use crate::queue::{ActiveRun, RunPhase, StopCause};

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn run(
    store: ActorRef<StoreMsg>,
    machine: MachineId,
    config: LeaseGuardConfig,
    notifier: Option<Arc<Notifier>>,
) {
    if !config.enabled || !cfg!(target_os = "linux") {
        return;
    }
    let changes = StoreChanges::subscribe(&store).await;
    let mut clocks = IdleClocks::default();
    let mut probe_failed = false;
    loop {
        match tick(
            &store,
            machine,
            &config,
            &notifier,
            &mut clocks,
            &mut probe_failed,
        )
        .await
        {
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
    notifier: &Option<Arc<Notifier>>,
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
                announce(notifier, &run, &trip);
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
            let pairs: Vec<(TaskId, GpuUuid)> = active
                .iter()
                .map(|target| (target.run.task, target.gpu_uuid.clone()))
                .collect();
            tokio::task::spawn_blocking(move || observe_targets(&apps, &pairs))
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
            announce(notifier, &run, &trip);
        }
    }
    Ok(true)
}

/// Observe all active GPU targets by inspecting CUDA-holding PIDs first and
/// falling back to at most one host-wide `/proc` pass for any remaining targets
fn observe_targets(
    apps: &HashMap<GpuUuid, HashSet<i32>>,
    targets: &[(TaskId, GpuUuid)],
) -> HashMap<TaskId, Observation> {
    let Ok(mut source) = SystemProcesses::new() else {
        return targets
            .iter()
            .map(|(task, _)| (*task, Observation::Unknown))
            .collect();
    };
    observe_targets_with(&mut source, apps, targets)
}

fn observe_targets_with<S: ProcessSource>(
    source: &mut S,
    apps: &HashMap<GpuUuid, HashSet<i32>>,
    targets: &[(TaskId, GpuUuid)],
) -> HashMap<TaskId, Observation> {
    let mut observations = HashMap::with_capacity(targets.len());
    if targets.is_empty() {
        return observations;
    }

    let watched: HashSet<TaskId> = targets.iter().map(|(task, _)| *task).collect();
    let cuda_pids: HashSet<i32> = targets
        .iter()
        .filter_map(|(_, gpu)| apps.get(gpu))
        .flatten()
        .copied()
        .collect();

    // fast path: check only the few PIDs that actually hold a CUDA context
    let subset_hits = marked_pids_in_subset_with(source, &cuda_pids, &watched);
    let mut need_liveness = HashSet::new();
    for (task, gpu) in targets {
        let holds = subset_hits.get(task).is_some_and(|pids| {
            apps.get(gpu)
                .is_some_and(|holders| !holders.is_disjoint(pids))
        });
        if holds {
            observations.insert(*task, Observation::Holds);
        } else {
            need_liveness.insert(*task);
        }
    }

    // fallback: at most one pass over the process table for all idle targets combined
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

/// Log the trip and tell the queue owner through ntfy
fn announce(notifier: &Option<Arc<Notifier>>, run: &ActiveRun, trip: &LeaseIdleTrip) {
    let reason = trip.reason();
    info!(job = %run.job, task = %run.task, action = trip.action.as_str(), "{reason}");
    let Some(notifier) = notifier.clone() else {
        return;
    };
    let notice = Notice {
        title: format!("GPU lease released: job {}", run.job),
        message: reason,
        tags: vec!["warning".into()],
        priority: NoticePriority::High,
    };
    tokio::task::spawn_blocking(move || {
        if let Err(error) = notifier.send(&notice) {
            warn!("GPU lease guard notice: {error}");
        }
    });
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::io;

    use nix::errno::Errno;
    use nix::sys::signal::Signal;
    use nix::unistd::Pid;

    use super::observe_targets_with;
    use crate::cleanup::{
        Environment, ProcessInfo, ProcessName, ProcessSource, ProcessStartTime, Read,
    };
    use crate::domain::TaskId;
    use crate::queue::gpu::GpuUuid;
    use crate::queue::lease_guard::Observation;

    struct FakeProcesses {
        procs: BTreeMap<Pid, Environment>,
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
            let block = match task {
                Some(id) => format!("HOMEBASED_TASK_ID={id}\0").into_bytes(),
                None => b"PATH=/usr/bin\0".to_vec(),
            };
            self.procs
                .insert(Pid::from_raw(pid), Environment::from_block(block));
        }
    }

    impl ProcessSource for FakeProcesses {
        type Handle = Pid;

        fn list(&mut self) -> io::Result<Vec<Pid>> {
            self.list_calls += 1;
            Ok(self.procs.keys().copied().collect())
        }

        fn info(&mut self, pid: Pid) -> Read<ProcessInfo> {
            if self.procs.contains_key(&pid) {
                Read::Found(ProcessInfo {
                    start: ProcessStartTime::from_raw(100),
                    ppid: Pid::from_raw(1),
                    pgid: pid,
                    uid: 1000,
                    name: ProcessName::new(b"worker"),
                })
            } else {
                Read::Gone
            }
        }

        fn environment(&mut self, pid: Pid) -> Read<Environment> {
            self.env_reads.push(pid);
            match self.procs.get(&pid) {
                Some(env) => Read::Found(env.clone()),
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
        let targets = vec![(task0, gpu0), (task1, gpu1)];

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
            (holding, gpu0),
            (idle_a, gpu1),
            (idle_b, gpu2),
            (vanished, gpu3),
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
}
