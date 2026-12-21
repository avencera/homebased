use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};

use super::{
    Blocker, JobView, Launch, NoticeThresholds, Preempt, QueuedState, ResourceView, Snapshot,
    StoredEpisode, decide, manual_preempt,
};
use crate::cleanup::CleanupFailure as ProcessCleanupFailure;
use crate::domain::TaskId;
use crate::memory::{MemPeak, MemoryHold, Room};
use crate::queue::{
    ActiveRun, AttentionId, CleanupFailure, HOLD_AFTER, JobId, PreemptMode, PreemptRefusal,
    Preemption, Priority, ResourceId, ResourceName, RunNumber, RunPhase, StepIndex, StopCause,
    Target,
};

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 10, 3, 12, 0, 0).unwrap()
}

fn at(seconds: i64) -> DateTime<Utc> {
    t0() + chrono::Duration::seconds(seconds)
}

const YIELD: Preemption = Preemption::new(PreemptMode::Yield);
const RESTART: Preemption = Preemption::new(PreemptMode::Restart);
/// Keeps its resource once its run is `HOLD_AFTER` old
const HELD: Preemption = Preemption::new(PreemptMode::Restart).held();

/// A start long enough before `t0` that a `HELD` run keeps its resource
fn past_hold() -> DateTime<Utc> {
    t0() - chrono::Duration::from_std(HOLD_AFTER).unwrap()
}

/// A test machine: resources by name and jobs in serving order
struct Machine {
    resources: Vec<ResourceView>,
    queue: Vec<JobView>,
    episode: Option<StoredEpisode>,
}

impl Machine {
    fn new(names: &[&str]) -> Self {
        Self {
            resources: names
                .iter()
                .map(|name| ResourceView {
                    id: ResourceId::new(),
                    name: ResourceName::parse(name).unwrap(),
                    run: None,
                })
                .collect(),
            queue: Vec::new(),
            episode: None,
        }
    }

    fn resource(&self, name: &str) -> ResourceId {
        self.resources
            .iter()
            .find(|resource| resource.name.as_str() == name)
            .unwrap()
            .id
    }

    /// Queue a job at the back of the serving order
    fn queued(&mut self, priority: Priority, target: Target, preempt: Preemption) -> JobId {
        let id = JobId::new();
        self.queue.push(JobView {
            id,
            priority,
            target,
            preempt,
            state: QueuedState::Queued,
            mem_peak: None,
            hold_room: false,
        });
        id
    }

    /// An active job whose run on `resource` is in `phase`
    fn running(
        &mut self,
        resource: &str,
        priority: Priority,
        preempt: Preemption,
        phase: RunPhase,
    ) -> (JobId, TaskId) {
        let resource = self.resource(resource);
        let job = JobId::new();
        let task = TaskId::new();
        self.queue.push(JobView {
            id: job,
            priority,
            target: Target::Any,
            preempt,
            state: QueuedState::Active(resource),
            mem_peak: None,
            hold_room: false,
        });
        self.set_run(resource, job, task, phase);
        (job, task)
    }

    fn set_hold_room(&mut self, job: JobId) {
        let view = self.queue.iter_mut().find(|view| view.id == job).unwrap();
        view.hold_room = true;
    }

    fn set_peak(&mut self, job: JobId, gib: Option<f64>) {
        let view = self.queue.iter_mut().find(|view| view.id == job).unwrap();
        view.mem_peak = gib.map(|gib| MemPeak::from_gib(gib).unwrap());
    }

    fn set_run(&mut self, resource: ResourceId, job: JobId, task: TaskId, phase: RunPhase) {
        let view = self
            .resources
            .iter_mut()
            .find(|view| view.id == resource)
            .unwrap();
        view.run = Some(ActiveRun {
            resource,
            job,
            task,
            run_number: RunNumber::FIRST,
            step: StepIndex::FIRST,
            resume: false,
            phase,
        });
    }

    fn snapshot(&self, now: DateTime<Utc>) -> Snapshot {
        // the store hands the queue over in serving order
        let mut queue = self.queue.clone();
        queue.sort_by_key(|job| std::cmp::Reverse(job.priority));
        Snapshot {
            now,
            resources: self.resources.clone(),
            queue,
            episode: self.episode,
            thresholds: NoticeThresholds::default(),
            memory: None,
        }
    }
}

fn executing(started_at: DateTime<Utc>) -> RunPhase {
    RunPhase::Executing { started_at }
}

#[test]
fn two_resources_run_two_jobs() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let first = machine.queued(Priority::Medium, Target::Any, YIELD);
    let second = machine.queued(Priority::Medium, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(t0()));
    assert_eq!(
        decisions.launches,
        vec![
            Launch {
                job: first,
                resource: machine.resource("gpu0")
            },
            Launch {
                job: second,
                resource: machine.resource("gpu1")
            },
        ]
    );
    assert_eq!(decisions.preemption, None);
    assert_eq!(decisions.blocked, None);
}

#[test]
fn an_any_job_takes_the_free_resource_with_the_lowest_name() {
    let mut machine = Machine::new(&["gpu2", "gpu0", "gpu1"]);
    machine.running("gpu0", Priority::Low, HELD, executing(t0()));
    let job = machine.queued(Priority::Low, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(t0()));
    assert_eq!(
        decisions.launches,
        vec![Launch {
            job,
            resource: machine.resource("gpu1")
        }]
    );
}

#[test]
fn a_pinned_job_waits_while_an_any_job_behind_it_starts_elsewhere() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    let pinned = machine.queued(
        Priority::Medium,
        Target::Pinned(machine.resource("gpu0")),
        YIELD,
    );
    let any = machine.queued(Priority::Medium, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(at(60)));
    assert_eq!(
        decisions.launches,
        vec![Launch {
            job: any,
            resource: machine.resource("gpu1")
        }]
    );
    let blocked = decisions.blocked.unwrap();
    assert_eq!(blocked.job, pinned);
    assert_eq!(
        blocked.blockers.len(),
        1,
        "only its pinned resource blocks it"
    );
}

#[test]
fn no_launch_on_a_resource_that_is_cleaning_or_in_attention() {
    let mut machine = Machine::new(&["gpu0", "gpu1", "gpu2"]);
    let (_, _) = machine.running(
        "gpu0",
        Priority::Low,
        YIELD,
        RunPhase::Cleaning { attempt: 1 },
    );
    let attention = AttentionId::new();
    machine.running(
        "gpu1",
        Priority::Low,
        YIELD,
        RunPhase::Attention {
            id: attention,
            failure: CleanupFailure::Processes {
                failure: ProcessCleanupFailure::EnumerationFailed {
                    message: "denied".into(),
                },
            },
        },
    );
    let first = machine.queued(Priority::High, Target::Any, YIELD);
    let second = machine.queued(Priority::High, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(t0()));
    assert_eq!(
        decisions.launches,
        vec![Launch {
            job: first,
            resource: machine.resource("gpu2")
        }]
    );
    let blocked = decisions.blocked.unwrap();
    assert_eq!(blocked.job, second);
    assert!(blocked.blockers.contains(&Blocker::Attention {
        resource: machine.resource("gpu1"),
        attention,
    }));
    // neither a cleaning run nor an attention is a preemption victim
    assert_eq!(decisions.preemption, None);
    assert_eq!(blocked.threshold, Duration::from_secs(30 * 60));
}

#[test]
fn a_job_waits_for_its_own_previous_run_to_be_cleaned_up() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let job = machine.queued(Priority::High, Target::Any, YIELD);
    machine.set_run(
        machine.resource("gpu0"),
        job,
        TaskId::new(),
        RunPhase::Cleaning { attempt: 1 },
    );
    let behind = machine.queued(Priority::Low, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(t0()));
    assert_eq!(
        decisions.launches,
        vec![Launch {
            job: behind,
            resource: machine.resource("gpu1")
        }]
    );
    assert_eq!(decisions.blocked, None);
}

#[test]
fn victims_go_lowest_level_then_cheapest_stop_then_most_recent_start() {
    struct Case {
        name: &'static str,
        runs: Vec<(&'static str, Priority, Preemption, DateTime<Utc>)>,
        victim: &'static str,
        cause: StopCause,
    }
    let now = at(3600);
    let cases = [
        Case {
            name: "lowest level first",
            runs: vec![
                ("gpu0", Priority::Medium, RESTART, at(0)),
                ("gpu1", Priority::Low, YIELD, at(0)),
            ],
            victim: "gpu1",
            cause: StopCause::Yield,
        },
        Case {
            name: "restart mode before yield at one level",
            runs: vec![
                ("gpu0", Priority::Low, YIELD, at(3000)),
                ("gpu1", Priority::Low, RESTART, at(0)),
            ],
            victim: "gpu1",
            cause: StopCause::Restart,
        },
        Case {
            name: "a held run younger than the hold restarts before yield",
            runs: vec![
                ("gpu0", Priority::Low, YIELD, at(3500)),
                ("gpu1", Priority::Low, HELD, at(3300)),
            ],
            victim: "gpu1",
            cause: StopCause::Restart,
        },
        Case {
            name: "most recent start among equals",
            runs: vec![
                ("gpu0", Priority::Low, YIELD, at(100)),
                ("gpu1", Priority::Low, YIELD, at(200)),
                ("gpu2", Priority::Low, YIELD, at(50)),
            ],
            victim: "gpu1",
            cause: StopCause::Yield,
        },
        Case {
            name: "a held run past the hold is never chosen",
            runs: vec![
                ("gpu0", Priority::Low, HELD, at(0)),
                ("gpu1", Priority::Medium, YIELD, at(0)),
            ],
            victim: "gpu1",
            cause: StopCause::Yield,
        },
    ];
    for case in cases {
        let names: Vec<&str> = case.runs.iter().map(|run| run.0).collect();
        let mut machine = Machine::new(&names);
        for (resource, priority, preempt, started) in &case.runs {
            machine.running(resource, *priority, *preempt, executing(*started));
        }
        machine.queued(Priority::High, Target::Any, YIELD);
        let decisions = decide(&machine.snapshot(now));
        let preempt = decisions
            .preemption
            .unwrap_or_else(|| panic!("{}: no victim", case.name));
        assert_eq!(
            preempt.resource,
            machine.resource(case.victim),
            "{}",
            case.name
        );
        assert_eq!(preempt.cause, case.cause, "{}", case.name);
    }
}

#[test]
fn equal_levels_never_preempt_and_held_runs_past_the_hold_are_left_alone() {
    let mut machine = Machine::new(&["gpu0"]);
    machine.running("gpu0", Priority::High, RESTART, executing(t0()));
    machine.queued(Priority::High, Target::Any, YIELD);
    assert_eq!(decide(&machine.snapshot(at(10))).preemption, None);

    let mut machine = Machine::new(&["gpu0"]);
    machine.running("gpu0", Priority::Low, HELD, executing(past_hold()));
    machine.queued(Priority::High, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(at(10)));
    assert_eq!(decisions.preemption, None);
    assert_eq!(
        decisions.blocked.unwrap().threshold,
        Duration::from_secs(30 * 60),
        "behind a held run the longer threshold applies"
    );
}

#[test]
fn a_manual_preempt_restarts_a_held_run_only_for_higher_waiting_work() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let (fiber, task) = machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    machine.running("gpu1", Priority::Low, HELD, executing(t0()));
    let now = at(3600);

    // nothing higher waits, so the job would only win its resource back
    let refused = Err(PreemptRefusal::NothingWaiting {
        level: Priority::Medium,
    });
    assert_eq!(manual_preempt(&machine.snapshot(now), fiber), refused);
    machine.queued(Priority::Medium, Target::Any, YIELD);
    assert_eq!(manual_preempt(&machine.snapshot(now), fiber), refused);
    let gpu1 = machine.resource("gpu1");
    machine.queued(Priority::High, Target::Pinned(gpu1), YIELD);
    assert_eq!(
        manual_preempt(&machine.snapshot(now), fiber),
        refused,
        "a high job pinned elsewhere cannot use the freed resource"
    );

    let urgent = machine.queued(Priority::High, Target::Any, YIELD);
    let snapshot = machine.snapshot(now);
    assert_eq!(
        decide(&snapshot).preemption,
        None,
        "a held run past the hold is never preempted automatically"
    );
    assert_eq!(
        manual_preempt(&snapshot, fiber),
        Ok(Preempt {
            resource: machine.resource("gpu0"),
            job: fiber,
            task,
            cause: StopCause::Restart,
        })
    );
    assert_eq!(
        manual_preempt(&snapshot, urgent),
        Err(PreemptRefusal::NotRunning)
    );
    assert_eq!(
        manual_preempt(&snapshot, JobId::new()),
        Err(PreemptRefusal::Ci),
        "a job outside the GPU pool is a CI job"
    );

    let gpu0 = machine.resource("gpu0");
    machine.set_run(gpu0, fiber, task, RunPhase::Launching { reserved_at: t0() });
    assert_eq!(
        manual_preempt(&machine.snapshot(now), fiber),
        Err(PreemptRefusal::Launching)
    );
    let stopping = RunPhase::Stopping {
        started_at: Some(t0()),
        cause: StopCause::UserCancel,
        requested_at: at(60),
    };
    machine.set_run(gpu0, fiber, task, stopping);
    assert_eq!(
        manual_preempt(&machine.snapshot(now), fiber),
        Err(PreemptRefusal::Cancelling)
    );

    // an automatic yield that committed first is joined as a yield
    let yielding = RunPhase::Stopping {
        started_at: Some(t0()),
        cause: StopCause::Yield,
        requested_at: at(60),
    };
    machine.set_run(gpu0, fiber, task, yielding);
    assert_eq!(
        manual_preempt(&machine.snapshot(now), fiber).map(|stop| stop.cause),
        Ok(StopCause::Yield)
    );
}

#[test]
fn a_job_preempts_only_when_its_memory_peak_fits_once_the_victim_stops() {
    const GIB: u64 = 1 << 30;
    let mut machine = Machine::new(&["gpu0"]);
    let (victim, task) = machine.running("gpu0", Priority::Low, RESTART, executing(t0()));
    let urgent = machine.queued(Priority::High, Target::Any, YIELD);
    machine.set_peak(victim, Some(8.0));
    machine.set_peak(urgent, Some(20.0));
    let with_free = |machine: &Machine, free_gib: u64| Snapshot {
        memory: Some(Room::new(40 * GIB, (40 - free_gib) * GIB, 0)),
        ..machine.snapshot(at(60))
    };
    let stop = Preempt {
        resource: machine.resource("gpu0"),
        job: victim,
        task,
        cause: StopCause::Restart,
    };

    // 10 GiB free plus the victim's 8 leaves the 20 GiB job waiting with the GPU idle
    let short = with_free(&machine, 10);
    assert_eq!(decide(&short).preemption, None);
    assert_eq!(
        manual_preempt(&short, victim),
        Err(PreemptRefusal::NoMemory {
            job: urgent,
            peak: MemPeak::from_gib(20.0).unwrap(),
        })
    );

    let enough = with_free(&machine, 12);
    assert_eq!(decide(&enough).preemption, Some(stop));
    assert_eq!(manual_preempt(&enough, victim), Ok(stop));

    // a victim without a peak frees an unknown amount, so it counts nothing
    machine.set_peak(victim, None);
    let unknown = with_free(&machine, 12);
    assert_eq!(decide(&unknown).preemption, None);
    assert!(matches!(
        manual_preempt(&unknown, victim),
        Err(PreemptRefusal::NoMemory { .. })
    ));
    assert_eq!(decide(&with_free(&machine, 20)).preemption, Some(stop));

    // a store snapshot that read no memory refuses for a job with a peak
    assert!(matches!(
        manual_preempt(&machine.snapshot(at(60)), victim),
        Err(PreemptRefusal::NoMemory { .. })
    ));
}

#[test]
fn a_job_behind_that_waits_for_memory_holds_back_no_preemption() {
    const GIB: u64 = 1 << 30;
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let gpu0 = machine.resource("gpu0");
    let (victim, task) = machine.running("gpu0", Priority::Low, RESTART, executing(t0()));
    let urgent = machine.queued(Priority::High, Target::Pinned(gpu0), YIELD);
    let later = machine.queued(Priority::Low, Target::Any, YIELD);
    machine.set_peak(victim, Some(8.0));
    machine.set_peak(urgent, Some(12.0));
    let with_free = |machine: &Machine, free_gib: u64| Snapshot {
        memory: Some(Room::new(40 * GIB, (40 - free_gib) * GIB, 0)),
        ..machine.snapshot(at(60))
    };

    // the 30 GiB job waits for memory on gpu1, and the 12 GiB job still fits
    // in 10 GiB free plus the victim's 8
    machine.set_peak(later, Some(30.0));
    let decisions = decide(&with_free(&machine, 10));
    assert!(decisions.memory_waits.contains_key(&later));
    assert_eq!(
        decisions.preemption,
        Some(Preempt {
            resource: gpu0,
            job: victim,
            task,
            cause: StopCause::Restart,
        })
    );

    // a 7 GiB job that launches on gpu1 does take the room
    machine.set_peak(later, Some(7.0));
    let decisions = decide(&with_free(&machine, 10));
    assert_eq!(
        decisions.launches,
        vec![Launch {
            job: later,
            resource: machine.resource("gpu1")
        }]
    );
    assert_eq!(decisions.preemption, None);
}

fn hold(peak: f64, held_gib: u64, behind: &[JobId]) -> MemoryHold {
    MemoryHold {
        peak: MemPeak::from_gib(peak).unwrap(),
        held: held_gib << 30,
        behind: behind.to_vec(),
    }
}

#[test]
fn a_pinned_hold_leaves_the_other_gpu_free_but_its_launch_can_prevent_a_stop() {
    const GIB: u64 = 1 << 30;
    let mut machine = Machine::new(&["gpu1", "gpu0"]);
    let gpu0 = machine.resource("gpu0");
    let (victim, task) = machine.running("gpu0", Priority::Low, HELD, executing(t0()));
    let pinned = machine.queued(Priority::Medium, Target::Pinned(gpu0), YIELD);
    let later = machine.queued(Priority::Medium, Target::Any, RESTART);
    machine.set_peak(victim, Some(1.0));
    machine.set_peak(pinned, Some(3.0));
    machine.set_hold_room(pinned);
    machine.set_peak(later, Some(1.0));
    let pass = |used: u64, now| {
        decide(&Snapshot {
            memory: Some(Room::new(4 * GIB, used * GIB, GIB)),
            ..machine.snapshot(now)
        })
    };

    // the hold protects room from tasks, but the other GPU can use it
    let tight = pass(1, t0());
    assert_eq!(tight.memory_holds[&pinned], hold(3.0, 2, &[victim]));
    assert_eq!(
        tight.launches,
        [Launch {
            job: later,
            resource: machine.resource("gpu1")
        }]
    );
    assert_eq!(tight.preemption, None);
    // exactly enough after the other launch and the victim's stop
    let fit = pass(0, t0());
    assert_eq!(
        fit.preemption,
        Some(Preempt {
            job: victim,
            resource: gpu0,
            task,
            cause: StopCause::Restart,
        })
    );
    let held = pass(0, at(i64::try_from(HOLD_AFTER.as_secs()).unwrap()));
    assert_eq!(held.preemption, None);
    assert_eq!(held.memory_holds, fit.memory_holds);
}

#[test]
fn the_job_next_for_a_busy_gpu_holds_what_the_run_ahead_will_not_free() {
    // the 11-20 Vesuvius shape: a 28 GiB trace queued behind a 4 GiB predict
    let mut machine = Machine::new(&["gpu0"]);
    let (predict, _) = machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    let trace = machine.queued(Priority::Medium, Target::Any, YIELD);
    let next = machine.queued(Priority::Medium, Target::Any, YIELD);
    machine.set_peak(predict, Some(4.0));
    machine.set_peak(trace, Some(28.0));
    machine.set_peak(next, Some(30.0));

    // without hold_room a job keeps no room while its GPU is busy
    assert!(decide(&machine.snapshot(t0())).memory_holds.is_empty());

    // with it, the trace holds all but the predict's 4 GiB; the job behind
    // the trace waits for it anyway, so holds nothing
    machine.set_hold_room(trace);
    machine.set_hold_room(next);
    let decisions = decide(&machine.snapshot(t0()));
    assert_eq!(
        decisions.memory_holds.into_iter().collect::<Vec<_>>(),
        [(trace, hold(28.0, 24, &[predict]))]
    );

    // a run without a peak frees an unknown amount, so the whole peak is held
    machine.set_peak(predict, None);
    let holds = decide(&machine.snapshot(t0())).memory_holds;
    assert_eq!(holds.get(&trace), Some(&hold(28.0, 28, &[])));

    // a run that frees at least the peak leaves nothing to hold until it ends
    machine.set_peak(predict, Some(28.0));
    let holds = decide(&machine.snapshot(t0())).memory_holds;
    assert_eq!(holds.get(&trace), Some(&hold(28.0, 0, &[predict])));

    // a run cleaning up after a preemption already gave its memory back,
    // though its job is still queued, so the whole peak is held
    let gpu0 = machine.resource("gpu0");
    let task = machine.resources[0].run.as_ref().unwrap().task;
    machine
        .queue
        .iter_mut()
        .find(|view| view.id == predict)
        .unwrap()
        .state = QueuedState::Queued;
    machine.set_run(gpu0, predict, task, RunPhase::Cleaning { attempt: 1 });
    let holds = decide(&machine.snapshot(t0())).memory_holds;
    assert_eq!(holds.get(&trace), Some(&hold(28.0, 28, &[])));
}

#[test]
fn a_job_holds_for_the_busy_resources_it_is_next_for() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let gpu0 = machine.resource("gpu0");
    let (first, _) = machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    let (second, _) = machine.running("gpu1", Priority::Medium, HELD, executing(t0()));
    let pinned = machine.queued(Priority::Medium, Target::Pinned(gpu0), YIELD);
    let any = machine.queued(Priority::Medium, Target::Any, YIELD);
    machine.set_peak(first, Some(2.0));
    machine.set_peak(second, Some(6.0));
    machine.set_peak(pinned, Some(10.0));
    machine.set_peak(any, Some(20.0));
    machine.set_hold_room(pinned);
    machine.set_hold_room(any);

    // the pinned job is next for gpu0 and the any job for gpu1, which it
    // takes when gpu1 frees first, so each holds behind its own resource
    let holds = decide(&machine.snapshot(t0())).memory_holds;
    assert_eq!(holds.get(&pinned), Some(&hold(10.0, 8, &[first])));
    assert_eq!(holds.get(&any), Some(&hold(20.0, 14, &[second])));
}

#[test]
fn an_any_job_waiting_for_several_busy_gpus_watches_every_job_ahead() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let (small, _) = machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    let (large, _) = machine.running("gpu1", Priority::Medium, HELD, executing(t0()));
    let job = machine.queued(Priority::Medium, Target::Any, YIELD);
    machine.set_peak(small, Some(2.0));
    machine.set_peak(large, Some(4.0));
    machine.set_peak(job, Some(6.0));
    machine.set_hold_room(job);

    // either run may end first, so only the smaller one's 2 GiB comes off,
    // and the larger one ending first must not leave the hold at 4 GiB
    let holds = decide(&machine.snapshot(t0())).memory_holds;
    let held = holds.get(&job).unwrap();
    assert_eq!(held, &hold(6.0, 4, &[small, large]));
    assert_eq!(held.bytes(|ahead| ahead != large), 6 << 30);
    assert_eq!(held.bytes(|_| true), 4 << 30);
}

#[test]
fn a_job_with_no_resource_it_may_use_holds_nothing() {
    let mut machine = Machine::new(&[]);
    let job = machine.queued(Priority::Medium, Target::Any, YIELD);
    machine.set_peak(job, Some(8.0));
    machine.set_hold_room(job);
    assert!(decide(&machine.snapshot(t0())).memory_holds.is_empty());
}

#[test]
fn a_job_behind_a_launch_this_pass_holds_what_that_launch_will_not_free() {
    const GIB: u64 = 1 << 30;
    let mut machine = Machine::new(&["gpu0"]);
    let gpu0 = machine.resource("gpu0");
    let predict = machine.queued(Priority::Medium, Target::Any, YIELD);
    let trace = machine.queued(Priority::Medium, Target::Pinned(gpu0), YIELD);
    machine.set_peak(predict, Some(4.0));
    machine.set_peak(trace, Some(28.0));
    machine.set_hold_room(trace);
    let snapshot = Snapshot {
        memory: Some(Room::new(40 * GIB, 0, 0)),
        ..machine.snapshot(t0())
    };

    let decisions = decide(&snapshot);
    assert_eq!(
        decisions.launches,
        [Launch {
            job: predict,
            resource: gpu0
        }]
    );
    assert_eq!(
        decisions.memory_holds.get(&trace),
        Some(&hold(28.0, 24, &[predict]))
    );
}

#[test]
fn a_manual_preempt_stops_one_run_at_a_time() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let (first, first_task) = machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    let (second, _) = machine.running("gpu1", Priority::Medium, HELD, executing(t0()));
    machine.queued(Priority::High, Target::Any, YIELD);
    let gpu0 = machine.resource("gpu0");
    machine.set_run(
        gpu0,
        first,
        first_task,
        RunPhase::Stopping {
            started_at: Some(t0()),
            cause: StopCause::Restart,
            requested_at: at(60),
        },
    );

    // the one high job only needs the resource the first stop frees
    let snapshot = machine.snapshot(at(120));
    assert_eq!(
        manual_preempt(&snapshot, second),
        Err(PreemptRefusal::PreemptionPending)
    );
    assert_eq!(
        manual_preempt(&snapshot, first).map(|stop| stop.cause),
        Ok(StopCause::Restart),
        "the stopping run itself is still joined"
    );
}

#[test]
fn a_manual_preempt_waits_for_higher_work_that_can_start() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let (fiber, _) = machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    let urgent = machine.queued(Priority::High, Target::Any, YIELD);
    let gpu1 = machine.resource("gpu1");
    machine.set_run(
        gpu1,
        urgent,
        TaskId::new(),
        RunPhase::Cleaning { attempt: 1 },
    );

    // the high job still cleans up its earlier run, so it could not take gpu0
    assert_eq!(
        manual_preempt(&machine.snapshot(at(60)), fiber),
        Err(PreemptRefusal::NothingWaiting {
            level: Priority::Medium
        })
    );
}

#[test]
fn hold_decisions_before_at_and_after_the_bound() {
    let bound = i64::try_from(HOLD_AFTER.as_secs()).unwrap();
    for (preempt, age, expected) in [
        (HELD, bound - 1, Some(StopCause::Restart)),
        (HELD, bound, None),
        (HELD, bound + 1, None),
        (YIELD.held(), bound - 1, Some(StopCause::Yield)),
        (YIELD.held(), bound, None),
        (RESTART, bound * 10, Some(StopCause::Restart)),
        (YIELD, bound * 10, Some(StopCause::Yield)),
        // `wait` from an earlier release stops like restart at any age
        (
            Preemption::new(PreemptMode::Wait),
            bound * 10,
            Some(StopCause::Restart),
        ),
    ] {
        let mut machine = Machine::new(&["gpu0"]);
        let (job, task) = machine.running("gpu0", Priority::Low, preempt, executing(t0()));
        machine.queued(Priority::Medium, Target::Any, YIELD);
        let decisions = decide(&machine.snapshot(at(age)));
        let expected = expected.map(|cause| Preempt {
            resource: machine.resource("gpu0"),
            job,
            task,
            cause,
        });
        assert_eq!(decisions.preemption, expected, "{preempt:?} at age {age}s");
    }
}

#[test]
fn at_most_one_preemption_is_in_flight_for_the_head() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    machine.running(
        "gpu0",
        Priority::Low,
        YIELD,
        RunPhase::Stopping {
            started_at: Some(t0()),
            cause: StopCause::Yield,
            requested_at: at(60),
        },
    );
    machine.running("gpu1", Priority::Low, RESTART, executing(t0()));
    machine.queued(Priority::High, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(at(120)));
    assert_eq!(decisions.preemption, None);
    let blocked = decisions.blocked.unwrap();
    assert_eq!(
        blocked.threshold,
        Duration::from_secs(15 * 60),
        "a run was asked to yield"
    );
}

#[test]
fn preemption_looks_only_at_the_heads_allowed_resources() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    machine.running("gpu0", Priority::Medium, HELD, executing(past_hold()));
    machine.running("gpu1", Priority::Low, RESTART, executing(t0()));
    let head = machine.queued(
        Priority::High,
        Target::Pinned(machine.resource("gpu0")),
        YIELD,
    );
    let decisions = decide(&machine.snapshot(at(60)));
    assert_eq!(
        decisions.preemption, None,
        "gpu1 is not the head's resource"
    );
    assert_eq!(decisions.blocked.unwrap().job, head);
}

#[test]
fn preemption_serves_the_first_queued_job_with_an_eligible_victim() {
    struct Case {
        name: &'static str,
        head_run: Preemption,
        other_run: Preemption,
        other_priority: Priority,
        stopping: Option<StopCause>,
        any_target: bool,
        victim: Option<(&'static str, StopCause)>,
    }
    let cases = [
        Case {
            name: "pinned held head does not block a later any job's restart",
            head_run: HELD,
            other_run: RESTART,
            other_priority: Priority::Low,
            stopping: None,
            any_target: true,
            victim: Some(("gpu1", StopCause::Restart)),
        },
        Case {
            name: "pinned held head does not block a later any job's yield",
            head_run: HELD,
            other_run: YIELD,
            other_priority: Priority::Low,
            stopping: None,
            any_target: true,
            victim: Some(("gpu1", StopCause::Yield)),
        },
        Case {
            name: "head wins even when the later job has a cheaper lower level victim",
            head_run: YIELD,
            other_run: RESTART,
            other_priority: Priority::Low,
            stopping: None,
            any_target: true,
            victim: Some(("gpu0", StopCause::Yield)),
        },
        Case {
            name: "equal levels never preempt",
            head_run: HELD,
            other_run: RESTART,
            other_priority: Priority::High,
            stopping: None,
            any_target: true,
            victim: None,
        },
        Case {
            name: "yield in flight outside queued targets blocks another preemption",
            head_run: YIELD,
            other_run: RESTART,
            other_priority: Priority::Low,
            stopping: Some(StopCause::Yield),
            any_target: false,
            victim: None,
        },
        Case {
            name: "restart in flight outside queued targets blocks another preemption",
            head_run: YIELD,
            other_run: RESTART,
            other_priority: Priority::Low,
            stopping: Some(StopCause::Restart),
            any_target: false,
            victim: None,
        },
        Case {
            name: "user cancellation is not a preemption in flight",
            head_run: YIELD,
            other_run: RESTART,
            other_priority: Priority::Low,
            stopping: Some(StopCause::UserCancel),
            any_target: false,
            victim: Some(("gpu0", StopCause::Yield)),
        },
    ];
    for case in cases {
        let mut machine = Machine::new(&["gpu0", "gpu1", "gpu2"]);
        let head_started = executing(past_hold());
        machine.running("gpu0", Priority::Medium, case.head_run, head_started);
        machine.running("gpu1", case.other_priority, case.other_run, executing(t0()));
        let phase = case
            .stopping
            .map_or(executing(past_hold()), |cause| RunPhase::Stopping {
                started_at: Some(t0()),
                cause,
                requested_at: at(30),
            });
        machine.running("gpu2", Priority::Low, HELD, phase);
        let head = machine.queued(
            Priority::High,
            Target::Pinned(machine.resource("gpu0")),
            YIELD,
        );
        let target = if case.any_target {
            Target::Any
        } else {
            Target::Pinned(machine.resource("gpu1"))
        };
        machine.queued(Priority::High, target, YIELD);

        let decisions = decide(&machine.snapshot(at(60)));
        assert!(decisions.launches.is_empty(), "{}", case.name);
        let expected = case.victim.map(|(name, cause)| {
            let resource = machine.resource(name);
            let run = machine
                .resources
                .iter()
                .find(|view| view.id == resource)
                .unwrap()
                .run
                .as_ref()
                .unwrap();
            Preempt {
                resource,
                job: run.job,
                task: run.task,
                cause,
            }
        });
        assert_eq!(decisions.preemption, expected, "{}", case.name);
        let blocked = decisions.blocked.unwrap();
        assert_eq!(blocked.job, head, "{}", case.name);
        let threshold = if case.victim == Some(("gpu0", StopCause::Yield)) {
            Duration::from_secs(15 * 60)
        } else {
            Duration::from_secs(30 * 60)
        };
        assert_eq!(blocked.threshold, threshold, "{}", case.name);
    }
}

#[test]
fn blocked_notice_timing_follows_the_stored_episode() {
    let mut machine = Machine::new(&["gpu0"]);
    machine.running("gpu0", Priority::Low, HELD, executing(past_hold()));
    let head = machine.queued(Priority::High, Target::Any, YIELD);

    // a new head starts an episode now
    let first = decide(&machine.snapshot(at(10))).blocked.unwrap();
    assert!(first.new_episode);
    assert_eq!(first.blocked_since, at(10));
    assert_eq!(first.due_at, at(10 + 30 * 60));
    assert!(!first.send_now);

    // the stored episode keeps its start across decisions and restarts
    machine.episode = Some(StoredEpisode {
        id: 1,
        job: head,
        blocked_since: at(10),
        notified: false,
    });
    let before = decide(&machine.snapshot(at(10 + 30 * 60 - 1)))
        .blocked
        .unwrap();
    assert!(!before.new_episode);
    assert!(!before.send_now);
    let due = decide(&machine.snapshot(at(10 + 30 * 60))).blocked.unwrap();
    assert!(due.send_now);

    // one notice per episode
    machine.episode = Some(StoredEpisode {
        id: 1,
        job: head,
        blocked_since: at(10),
        notified: true,
    });
    assert!(
        !decide(&machine.snapshot(at(10 + 60 * 60)))
            .blocked
            .unwrap()
            .send_now
    );

    // a different stored head means a new episode for this one
    machine.episode = Some(StoredEpisode {
        id: 1,
        job: JobId::new(),
        blocked_since: at(0),
        notified: true,
    });
    let fresh = decide(&machine.snapshot(at(100))).blocked.unwrap();
    assert!(fresh.new_episode);
    assert_eq!(fresh.blocked_since, at(100));
}

#[test]
fn waiting_behind_an_equal_or_higher_run_never_falls_due() {
    let mut machine = Machine::new(&["gpu0", "gpu1"]);
    let (running, task) = machine.running("gpu0", Priority::Medium, HELD, executing(t0()));
    machine.set_run(
        machine.resource("gpu1"),
        JobId::new(),
        TaskId::new(),
        RunPhase::Cleaning { attempt: 1 },
    );
    let head = machine.queued(Priority::Medium, Target::Any, YIELD);
    machine.episode = Some(StoredEpisode {
        id: 1,
        job: head,
        blocked_since: at(0),
        notified: false,
    });
    let waiting = decide(&machine.snapshot(at(24 * 60 * 60))).blocked.unwrap();
    assert_eq!(waiting.job, head);
    assert_eq!(waiting.due_at, DateTime::<Utc>::MAX_UTC);
    assert!(!waiting.send_now);

    // the same episode falls due once a person must step in
    machine.set_run(
        machine.resource("gpu0"),
        running,
        task,
        RunPhase::Attention {
            id: AttentionId::new(),
            failure: CleanupFailure::Processes {
                failure: ProcessCleanupFailure::EnumerationFailed {
                    message: "denied".into(),
                },
            },
        },
    );
    let stuck = decide(&machine.snapshot(at(24 * 60 * 60))).blocked.unwrap();
    assert_eq!(stuck.due_at, at(30 * 60));
    assert!(stuck.send_now);
}

#[test]
fn a_new_yield_request_shortens_the_threshold() {
    let mut machine = Machine::new(&["gpu0"]);
    machine.running("gpu0", Priority::Low, YIELD, executing(t0()));
    machine.queued(Priority::High, Target::Any, YIELD);
    let decisions = decide(&machine.snapshot(at(60)));
    assert_eq!(decisions.preemption.unwrap().cause, StopCause::Yield);
    assert_eq!(
        decisions.blocked.unwrap().threshold,
        Duration::from_secs(15 * 60)
    );
}
