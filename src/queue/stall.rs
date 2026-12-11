//! GPU stall alerts: a GPU with no run while queued jobs could use it
//!
//! The queue actor observes each GPU on every pass. A GPU that stays without
//! a run while a queued job may use it, for `after`, sends one message to the
//! configured orchestrator thread through homebased's direct messages, never
//! a push notification, and then at most one per `cooldown` while it stays
//! stalled. A stall that clears and comes back within the cooldown sends
//! nothing new. Nothing here performs I/O

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Serialize, Serializer};

use super::schedule::Snapshot;
use super::{JobId, Priority, ResourceId, ResourceName};
use crate::machine::{MachineId, MachineName};
use crate::memory::{MemPeak, MemoryWait};
use crate::message::MESSAGE_REFERENCE_MAX_BYTES;

/// Default for how long a GPU may stall before the first alert
pub const DEFAULT_AFTER: Duration = Duration::from_secs(5 * 60);
/// Default for the least time between two alerts about one GPU
pub const DEFAULT_COOLDOWN: Duration = Duration::from_secs(30 * 60);

/// The Fleet machine a stall alert goes to, as `message send --machine`
/// takes it
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlertMachine {
    /// A stable machine UUID
    Id(MachineId),
    /// A machine name
    Name(MachineName),
}

impl AlertMachine {
    /// Parse a machine UUID, or else a machine name, ignoring surrounding space
    ///
    /// # Errors
    ///
    /// Returns why `raw` is no machine name, such as being blank
    pub fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        if let Ok(id) = raw.parse::<MachineId>() {
            return Ok(Self::Id(id));
        }
        MachineName::parse(raw)
            .map(Self::Name)
            .map_err(|error| error.to_string())
    }
}

impl fmt::Display for AlertMachine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(id) => id.fmt(f),
            Self::Name(name) => name.fmt(f),
        }
    }
}

impl Serialize for AlertMachine {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// The thread a stall alert goes to, as `message send --thread` takes it:
/// trimmed, not blank, and no longer than a message reference may be
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct AlertThread(String);

impl AlertThread {
    /// Parse a thread reference
    ///
    /// # Errors
    ///
    /// Returns why `raw` cannot name a thread
    pub fn parse(raw: &str) -> Result<Self, String> {
        let reference = raw.trim();
        if reference.is_empty() {
            return Err("must not be empty".into());
        }
        if reference.len() > MESSAGE_REFERENCE_MAX_BYTES {
            return Err(format!("is over {MESSAGE_REFERENCE_MAX_BYTES} bytes"));
        }
        Ok(Self(reference.to_owned()))
    }

    /// The reference, trimmed
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AlertThread {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where and when stall alerts go, from `[resource.gpu_stall]`
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GpuStallConfig {
    /// Fleet machine of the thread; this machine when `None`
    pub machine: Option<AlertMachine>,
    /// The thread its alerts go to
    pub thread: AlertThread,
    /// How long a GPU stalls before the first alert
    pub after: Duration,
    /// Least time between two alerts about one GPU
    pub cooldown: Duration,
}

/// One GPU's stall as of the last pass
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Episode {
    /// It runs something, or nothing queued may use it
    #[default]
    Clear,
    /// No run while a queued job may use it, since this time
    Stalled {
        /// When the pass first saw it stalled
        since: DateTime<Utc>,
    },
}

/// Stall tracking of one GPU across passes
///
/// The episode and the last alert are separate facts: the cooldown spans
/// episodes, so a GPU that flaps between a failing run and a stall alerts at
/// most once per cooldown
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StallWatch {
    episode: Episode,
    last_alert: Option<DateTime<Utc>>,
}

/// An alert that falls due now
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StallDue {
    /// How long the GPU has been stalled
    pub stalled_for: Duration,
}

impl StallWatch {
    /// Record one pass's view of the GPU and say whether an alert is due
    ///
    /// The caller sends the alert it is given; a failed send is not retried
    /// before the cooldown, so a broken target cannot flood the log
    pub fn observe(
        &mut self,
        stalled: bool,
        now: DateTime<Utc>,
        config: &GpuStallConfig,
    ) -> Option<StallDue> {
        let since = match (stalled, self.episode) {
            (false, _) => {
                self.episode = Episode::Clear;
                return None;
            }
            (true, Episode::Clear) => {
                self.episode = Episode::Stalled { since: now };
                now
            }
            (true, Episode::Stalled { since }) => since,
        };
        let stalled_for = (now - since).to_std().unwrap_or(Duration::ZERO);
        let cooled = self.last_alert.is_none_or(|last| {
            (now - last)
                .to_std()
                .is_ok_and(|elapsed| elapsed >= config.cooldown)
        });
        if stalled_for < config.after || !cooled {
            return None;
        }
        self.last_alert = Some(now);
        Some(StallDue { stalled_for })
    }
}

/// A GPU with no run and the queued jobs that may use it, in serving order
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdleGpu {
    /// The GPU's resource
    pub resource: ResourceId,
    /// Its name
    pub name: ResourceName,
    /// Queued jobs that may use it, first in line first; empty when nothing waits
    pub waiting: Vec<JobId>,
}

impl IdleGpu {
    /// Whether this GPU counts as stalled: no run, and work waits for it
    #[must_use]
    pub fn stalled(&self) -> bool {
        !self.waiting.is_empty()
    }
}

/// Every GPU of `snapshot` without a run, with the queued jobs that may use it
///
/// A run in any phase, cleanup and `Attention` included, holds its GPU, so
/// those are not idle; the blocked-head notice covers them
#[must_use]
pub fn idle_gpus(snapshot: &Snapshot) -> Vec<IdleGpu> {
    snapshot
        .resources
        .iter()
        .filter(|resource| resource.run.is_none())
        .map(|resource| IdleGpu {
            resource: resource.id,
            name: resource.name.clone(),
            waiting: snapshot
                .queue
                .iter()
                .filter(|job| job.state == super::schedule::QueuedState::Queued)
                .filter(|job| job.target.allows(resource.id))
                .map(|job| job.id)
                .collect(),
        })
        .collect()
}

/// What an alert says about the first job in line for a stalled GPU
#[derive(Debug, Clone, Copy)]
pub struct StalledHead<'a> {
    /// The job
    pub job: JobId,
    /// Its name
    pub name: &'a str,
    /// Its level
    pub priority: Priority,
    /// Its declared peak, when it has one
    pub mem_peak: Option<MemPeak>,
    /// Why the memory gate keeps it waiting, when it does
    pub memory_wait: Option<&'a MemoryWait>,
}

/// Longest job name an alert quotes
const NAME_LIMIT: usize = 160;

/// The alert text for `gpu` on `machine`, which has stalled for `due`
#[must_use]
pub fn alert_body(
    machine: &str,
    gpu: &IdleGpu,
    due: StallDue,
    head: &StalledHead<'_>,
    cooldown: Duration,
) -> String {
    let minutes = |duration: Duration| format!("{}m", duration.as_secs().div_ceil(60));
    let waiting = gpu.waiting.len();
    let jobs = if waiting == 1 { "job" } else { "jobs" };
    let mut name: String = head.name.chars().take(NAME_LIMIT).collect();
    if name.len() < head.name.len() {
        name.push('…');
    }
    let peak = head
        .mem_peak
        .map_or_else(String::new, |peak| format!(", mem_peak {peak}"));
    let why = head.memory_wait.map_or_else(
        || {
            "the memory gate is not holding it; look for a failing launch, a cleanup, or \
             a target that never frees"
                .to_owned()
        },
        |wait| {
            let mut why = wait.to_string();
            if let (MemoryWait::Room { bar, .. }, Some(peak)) = (wait, head.mem_peak)
                && peak.bytes() >= *bar
            {
                why.push_str(
                    "; its peak is the whole bar, so it starts only when nothing else uses \
                     memory: lower mem_peak or raise the bar",
                );
            }
            why
        },
    );
    format!(
        "GPU stall on {machine}: {gpu_name} has had no run for {stalled} while {waiting} \
         queued {jobs} could use it.\n\
         First in line: job {job} \"{name}\" ({priority}{peak}).\n\
         Why: {why}.\n\
         Check: homebased resource job show {job} --machine {machine}; homebased queue \
         --machine {machine}.\n\
         Sent to this thread by [resource.gpu_stall], at most every {cooldown} while the GPU \
         stays stalled.",
        gpu_name = gpu.name,
        stalled = minutes(due.stalled_for),
        job = head.job,
        priority = head.priority,
        cooldown = minutes(cooldown),
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::{DateTime, TimeZone, Utc};

    use super::{
        AlertMachine, AlertThread, GpuStallConfig, IdleGpu, StallDue, StallWatch, StalledHead,
        alert_body,
    };
    use crate::memory::{MemPeak, MemoryWait};
    use crate::queue::{JobId, Priority, ResourceId};

    #[test]
    fn alert_targets_ignore_surrounding_space_and_refuse_blanks() {
        let id = "01a24852-decd-721b-931f-461ec6441c15";
        assert_eq!(AlertMachine::parse(" forge "), AlertMachine::parse("forge"));
        assert!(matches!(
            AlertMachine::parse(" forge "),
            Ok(AlertMachine::Name(_))
        ));
        assert_eq!(
            AlertMachine::parse(&format!(" {id} ")).unwrap(),
            AlertMachine::Id(id.parse().unwrap())
        );
        assert!(AlertMachine::parse("  ").is_err());
        assert_eq!(
            AlertThread::parse(" thread_root ").unwrap().as_str(),
            "thread_root"
        );
        assert!(AlertThread::parse("  ").is_err());
    }

    #[test]
    fn the_alert_names_the_gpu_the_head_job_and_why_it_waits() {
        let job = JobId::new();
        let gpu = IdleGpu {
            resource: ResourceId::new(),
            name: "gpu0".parse().unwrap(),
            waiting: vec![job, JobId::new(), JobId::new()],
        };
        let wait = MemoryWait::Room {
            peak: MemPeak::parse("40").unwrap(),
            free: 33 << 30,
            bar: 40 << 30,
        };
        let body = alert_body(
            "forge",
            &gpu,
            StallDue {
                stalled_for: Duration::from_secs(7 * 60),
            },
            &StalledHead {
                job,
                name: "qwen4 audit",
                priority: Priority::Medium,
                mem_peak: MemPeak::parse("40").ok(),
                memory_wait: Some(&wait),
            },
            Duration::from_secs(30 * 60),
        );
        assert!(
            body.starts_with(
                "GPU stall on forge: gpu0 has had no run for 7m while 3 queued jobs could use it."
            ),
            "{body}"
        );
        assert!(
            body.contains(&format!(
                "First in line: job {job} \"qwen4 audit\" (medium, mem_peak 40.0G)."
            )),
            "{body}"
        );
        assert!(
            body.contains("waiting for memory: peak 40.0G, 33.0G free under the 40.0G bar"),
            "{body}"
        );
        assert!(body.contains("its peak is the whole bar"), "{body}");
        assert!(body.contains("at most every 30m"), "{body}");
        assert!(body.len() < crate::message::MESSAGE_BODY_MAX_BYTES);
    }

    fn config() -> GpuStallConfig {
        GpuStallConfig {
            machine: None,
            thread: AlertThread::parse("thread_root").unwrap(),
            after: Duration::from_secs(5 * 60),
            cooldown: Duration::from_secs(30 * 60),
        }
    }

    fn at(minutes: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 10, 18, 48, 0).unwrap() + chrono::Duration::minutes(minutes)
    }

    fn due(minutes: u64) -> Option<StallDue> {
        Some(StallDue {
            stalled_for: Duration::from_secs(minutes * 60),
        })
    }

    #[test]
    fn a_stall_alerts_after_its_threshold_then_once_per_cooldown() {
        let config = config();
        let mut watch = StallWatch::default();
        assert_eq!(watch.observe(true, at(0), &config), None);
        assert_eq!(watch.observe(true, at(4), &config), None);
        assert_eq!(watch.observe(true, at(5), &config), due(5));
        // still stalled: quiet until the cooldown passes
        assert_eq!(watch.observe(true, at(20), &config), None);
        assert_eq!(watch.observe(true, at(34), &config), None);
        assert_eq!(watch.observe(true, at(35), &config), due(35));
    }

    #[test]
    fn a_cleared_stall_starts_over_but_the_cooldown_spans_episodes() {
        let config = config();
        let mut watch = StallWatch::default();
        watch.observe(true, at(0), &config);
        assert_eq!(watch.observe(true, at(6), &config), due(6));
        // a run started, failed, and the GPU stalled again
        assert_eq!(watch.observe(false, at(7), &config), None);
        assert_eq!(watch.observe(true, at(8), &config), None);
        // past `after` again, but inside the cooldown of the first alert
        assert_eq!(watch.observe(true, at(20), &config), None);
        assert_eq!(watch.observe(true, at(36), &config), due(28));
        // a GPU that never stalls never alerts
        let mut busy = StallWatch::default();
        for minute in 0..120 {
            assert_eq!(busy.observe(false, at(minute), &config), None);
        }
    }
}
