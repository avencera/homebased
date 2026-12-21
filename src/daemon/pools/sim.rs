//! Deterministic simulation of the pool coordinator against cloudlease
//!
//! The real reconcile loop runs over the real store actor on a paused
//! current-thread runtime, against an in-memory cloudlease. Each seed draws
//! its own fault rates. On the way the cloudlease loses calls and their
//! answers, refuses for capacity, fails creates at once or after a slow
//! provisioning, lets the heartbeat of a machine that never joins lapse, and
//! ends the run at its deadline; machines that do boot join through the
//! real join route with the token their boot data carries. A seeded driver
//! submits CI jobs of the pool's class, places ready ones on joined
//! machines, lets idle machines release themselves, loses the run or ends it
//! from outside, releases the pool, and restarts the coordinator wherever
//! its pass was. Each create of a new
//! machine checks:
//!
//! - the run has fewer live leases than the pool's `--max`
//! - fewer than [`MAX_CREATE_FAILURES`] failed creates were reported in a
//!   row since the last one the provider took
//! - the pool waited its create backoff since the last failure it was told of
//! - the pool's deadline has not passed
//!
//! A create sent again for the same slot carries the body of the first, and
//! a machine that boots from it is never refused for its token. After every
//! step a released pool has no open run, and a pool past its deadline is
//! not open. Then faults stop, the pool is
//! released, and every lease must end, the run with them, and no job of the
//! pool may still wait for a machine
//!
//! Fixed scenarios on the same harness replace the wall-clock subprocess
//! tests of the same names in `tests/fleet/pools.rs`

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::Extension;
use axum::Json;
use axum::extract::{Path, State};
use chrono::{DateTime, TimeZone, Utc};
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    CREATE_BACKOFF_PASSES, Cloudlease, CreateBody, admit_pool_job, end_if_closed, join,
    reconcile_forever, release,
};
use crate::clock::Clock;
use crate::config::{IrohConfig, MemoryConfig, PoolsConfig};
use crate::daemon::actors::memory::{MemoryLimits, MemoryMsg};
use crate::daemon::actors::store::StoreArgs;
use crate::daemon::actors::{StoreActor, StoreMsg, SupervisorMsg, WaiterRegistry};
use crate::daemon::fleet_link::{FleetLink, LinkPeer};
use crate::daemon::{AppState, DaemonLocks, message_receiver, retention, standing, temporary};
use crate::domain::{API_VERSION, TaskEnv};
use crate::files::StreamSlots;
use crate::fleet::FleetState;
use crate::fleet::directory::LocalMachine;
use crate::fleet::iroh::LinkRelays;
use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
use crate::home::Home;
use crate::machine::{LocalIdentity, MachineId, MachineName};
use crate::pool::boot::{BootPayload, CONFIG_FILE, MachineInstall};
use crate::pool::cloudlease::{
    AwsSpot, CloudleaseError, Lease, LeaseRelease, LeaseState, ReleaseBy, Run, RunState,
};
use crate::pool::{
    JoinRequest, JoinToken, LeaseId, MAX_CREATE_FAILURES, MachineState, Pool, PoolEnd, PoolMachine,
    PoolName, PoolSettings, PoolState, PoolView, ReleaseReason, RunId, SlotId,
};
use crate::power::Presence;
use crate::queue::JobId;
use crate::queue::delivery::{HeldJobEnding, JobRoute, JobSubmission};
use crate::queue::spec::JobSpec;
use crate::retention::RetentionConfig;
use crate::store::Store;
use crate::submission::{CallbackContext, CallbackExecutable};
use crate::test_support::sim::{Rng, run_seeds, scratch_dir, seeds};

const TEST: &str = "daemon::pools::sim::pool_coordinator_simulation";
const STEPS: usize = 160;
const RECONCILE: Duration = Duration::from_secs(5);
/// Longest the drain may take: every lease's release, after the run's
const DRAIN_LIMIT: Duration = Duration::from_secs(60 * 60);
/// How late past the deadline a create that a pass started before it may land
const DEADLINE_SLACK: chrono::TimeDelta = chrono::TimeDelta::minutes(1);
const POOL: &str = "simpool";

fn lock(cloud: &Shared) -> MutexGuard<'_, Cloud> {
    cloud
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn unavailable(message: &str) -> CloudleaseError {
    CloudleaseError::Unavailable {
        message: message.into(),
    }
}

fn refused(status: u16, code: &str) -> CloudleaseError {
    CloudleaseError::Refused {
        status,
        code: code.into(),
        message: format!("simulated {code}"),
    }
}

fn pool_name() -> PoolName {
    POOL.parse()
        .unwrap_or_else(|_| unreachable!("a valid class"))
}

/// What cloudlease does to calls and machines
#[derive(Debug, Clone, Copy)]
struct Weather {
    /// Percent of calls that never reach cloudlease
    lost_calls: u64,
    /// Percent of calls cloudlease takes whose answer is lost
    lost_answers: u64,
    /// Percent of creates refused as `run_full`
    full: u64,
    /// Percent of creates the provider fails
    provider_fails: u64,
    /// Percent of creates that stay provisioning a while
    slow: u64,
    /// Percent of machines that never join
    never_join: u64,
    /// The next creates that fail, whatever the rolls say
    fail_creates: u32,
    /// The next creates that stay provisioning and whose answer is lost
    slow_creates: u32,
    /// Whether machines boot and join at all
    joins: bool,
    /// Whether every run release fails before it reaches cloudlease
    run_releases_fail: bool,
    /// Time a new machine has to join before its heartbeat lapses
    boot_grace: chrono::TimeDelta,
}

impl Weather {
    const CALM: Self = Self {
        lost_calls: 0,
        lost_answers: 0,
        full: 0,
        provider_fails: 0,
        slow: 0,
        never_join: 0,
        fail_creates: 0,
        slow_creates: 0,
        joins: true,
        run_releases_fail: false,
        boot_grace: chrono::TimeDelta::minutes(3),
    };

    /// A seed's own storm: each seed draws how often each fault strikes,
    /// so some seeds lose most calls and others fail most creates
    fn stormy(rng: &mut Rng) -> Self {
        Self {
            lost_calls: rng.range(0..25),
            lost_answers: rng.range(0..20),
            full: rng.range(0..10),
            provider_fails: rng.range(0..35),
            slow: rng.range(0..35),
            never_join: rng.range(0..25),
            ..Self::CALM
        }
    }
}

/// One lease and the machine behind it
struct SimLease {
    lease: Lease,
    /// The body of the create that made it
    boot: BootPayload,
    /// The join token its boot data carries
    token: Option<JoinToken>,
    /// Until when the provider works on it, and whether it then fails
    provisioning: Option<(DateTime<Utc>, bool)>,
    /// When a release confirms the machine gone
    gone_due: Option<DateTime<Utc>>,
    /// When the machine next tries to join; `None` if it never does
    join_at: Option<DateTime<Utc>>,
    joined: bool,
    machine: MachineId,
    endpoint: iroh::EndpointId,
    /// Whether the coordinator got the answer of a create for it
    answered: bool,
    /// Whether the coordinator was told the provider failed it
    seen_failed: bool,
    /// Whether the coordinator saw it running without a create answer
    seen_running: bool,
}

/// The pool's run
struct SimRun {
    id: RunId,
    request: Uuid,
    max: u32,
    deadline: DateTime<Utc>,
    state: RunState,
    created_at: DateTime<Utc>,
    /// cloudlease lost it, as after its database was restored
    forgotten: bool,
}

/// The in-memory cloudlease and everything the checks need
struct Cloud {
    rng: Rng,
    clock: Clock,
    weather: Weather,
    run: Option<SimRun>,
    leases: Vec<SimLease>,
    next: u64,
    backoff: chrono::TimeDelta,
    /// Failed creates the coordinator was told of since the last success
    in_row: u32,
    /// When the coordinator was last told of a failed create
    failure_seen_at: Option<DateTime<Utc>>,
    violations: Vec<String>,
    trace: Vec<String>,
    /// How cloudlease prices the run's leases as AWS Spot; `None` for a
    /// provider, or a cloudlease, that reports no spend
    spot: Option<SpotPricing>,
}

/// How the simulated cloudlease prices AWS Spot leases
#[derive(Debug, Clone, Copy)]
struct SpotPricing {
    /// Whether AWS price history answers; without it no lease has an actual cost
    priced: bool,
    /// How long after a lease is gone cloudlease finalizes its cost
    finalize_after: chrono::TimeDelta,
}

const MICROS_PER_HOUR: i64 = 3600;
const CEILING_MICROS: i64 = 1_000_000;
const SPOT_MICROS: i64 = 400_000;
const OVERHEAD_MICROS: i64 = 10_000;

/// cloudlease's decimal dollar text of `micros` millionths of a dollar
fn usd(micros: i64) -> String {
    format!("{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

type Shared = Arc<Mutex<Cloud>>;

/// What happens to one call on the way
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    NotReached,
    AnswerLost,
    Answered,
}

impl Cloud {
    fn violate(&mut self, message: String) {
        self.trace.push(format!("VIOLATION {message}"));
        self.violations.push(message);
    }

    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    fn roll(&mut self, percent: u64) -> bool {
        percent > 0 && self.rng.below(100) < percent
    }

    fn fate(&mut self) -> Fate {
        if self.roll(self.weather.lost_calls) {
            Fate::NotReached
        } else if self.roll(self.weather.lost_answers) {
            Fate::AnswerLost
        } else {
            Fate::Answered
        }
    }

    fn latency(&mut self) -> Duration {
        Duration::from_millis(self.rng.below(1500))
    }

    fn release(&mut self, index: usize, reason: &str, by: ReleaseBy) {
        let now = self.now();
        let due = now + chrono::TimeDelta::seconds(self.rng.range(2..20) as i64);
        let lease = &mut self.leases[index];
        if matches!(
            lease.lease.state,
            LeaseState::Releasing | LeaseState::Released
        ) {
            return;
        }
        lease.provisioning = None;
        lease.lease.state = LeaseState::Releasing;
        lease.lease.release = Some(LeaseRelease {
            reason: reason.into(),
            by,
            at: now,
        });
        lease.gone_due = Some(due);
        let name = lease.lease.hostname.clone();
        self.trace
            .push(format!("lease {name}: releasing, {reason}"));
    }

    /// Move every lease and the run to where time took them
    fn advance(&mut self) {
        let now = self.now();
        for index in 0..self.leases.len() {
            let lease = &mut self.leases[index];
            if let Some((until, fails)) = lease.provisioning {
                if now < until {
                    continue;
                }
                lease.provisioning = None;
                if fails {
                    self.release(index, "create_failed", ReleaseBy::Cloudlease);
                } else {
                    lease.lease.state = LeaseState::Running;
                }
                continue;
            }
            match lease.lease.state {
                LeaseState::Releasing if lease.gone_due.is_some_and(|due| now >= due) => {
                    lease.lease.state = LeaseState::Released;
                    lease.lease.gone_at = Some(now);
                }
                LeaseState::Running if now >= lease.lease.hard_deadline_at => {
                    self.release(index, "hard_deadline", ReleaseBy::Cloudlease);
                }
                LeaseState::Running if lease.joined => {
                    // a joined machine renews its lease
                    lease.lease.heartbeat_deadline_at = now + self.weather.boot_grace;
                }
                LeaseState::Running if now >= lease.lease.heartbeat_deadline_at => {
                    self.release(index, "heartbeat_lapsed", ReleaseBy::Cloudlease);
                }
                _ => {}
            }
        }
        let live = self.live();
        if let Some(run) = &mut self.run {
            // cloudlease ends a run at its deadline, as each lease's hard deadline
            if run.state == RunState::Open && now >= run.deadline {
                run.state = RunState::Releasing;
            }
            if run.state == RunState::Releasing && live == 0 {
                run.state = RunState::Released;
            }
        }
    }

    /// Leases cloudlease has not confirmed gone
    fn live(&self) -> usize {
        self.leases
            .iter()
            .filter(|lease| lease.lease.state != LeaseState::Released)
            .count()
    }

    /// Seconds a lease is billed for so far
    fn billed_secs(&self, lease: &Lease) -> i64 {
        (lease.gone_at.unwrap_or_else(|| self.now()) - lease.created_at)
            .num_seconds()
            .max(0)
    }

    /// Lease `index` as cloudlease reports it, with its Spot details
    fn lease_view(&self, index: usize) -> Lease {
        let mut lease = self.leases[index].lease.clone();
        let Some(pricing) = self.spot else {
            return lease;
        };
        let secs = self.billed_secs(&lease);
        let finalized = pricing.priced
            && lease
                .gone_at
                .is_some_and(|gone| self.now() >= gone + pricing.finalize_after);
        lease.spot = Some(AwsSpot {
            instance_type: "g6e.xlarge".into(),
            availability_zone: "us-east-1f".into(),
            spot_price_per_hour_usd: pricing.priced.then(|| usd(SPOT_MICROS)),
            overhead_per_hour_usd: usd(OVERHEAD_MICROS),
            actual_cost_usd: pricing
                .priced
                .then(|| usd((SPOT_MICROS + OVERHEAD_MICROS) * secs / MICROS_PER_HOUR)),
            finalized,
        });
        lease
    }

    fn run_view(&self, run: &SimRun) -> Run {
        let machines: Vec<Lease> = (0..self.leases.len())
            .map(|index| self.lease_view(index))
            .collect();
        let (accrued_usd, actual_cost_usd, actual_cost_final) = match self.spot {
            None => (None, None, None),
            Some(pricing) => {
                let secs: i64 = machines.iter().map(|lease| self.billed_secs(lease)).sum();
                let accrued = usd(CEILING_MICROS * secs / MICROS_PER_HOUR);
                let actual = pricing
                    .priced
                    .then(|| usd((SPOT_MICROS + OVERHEAD_MICROS) * secs / MICROS_PER_HOUR));
                let last = pricing.priced.then(|| {
                    run.state == RunState::Released
                        && machines
                            .iter()
                            .all(|lease| lease.spot.as_ref().is_some_and(|spot| spot.finalized))
                });
                (Some(accrued), actual, last)
            }
        };
        Run {
            accrued_usd,
            actual_cost_usd,
            actual_cost_final,
            run_id: run.id.clone(),
            name: POOL.into(),
            class: "do-c16"
                .parse()
                .unwrap_or_else(|_| unreachable!("a valid class")),
            max_machines: run.max,
            deadline_at: run.deadline,
            state: run.state,
            created_at: run.created_at,
            machines,
        }
    }

    fn open_run(&self, id: &RunId) -> Result<&SimRun, CloudleaseError> {
        self.run
            .as_ref()
            .filter(|run| &run.id == id && !run.forgotten)
            .ok_or_else(|| refused(404, "run_not_found"))
    }

    fn create_run(
        &mut self,
        request: Uuid,
        settings: &PoolSettings,
    ) -> Result<Run, CloudleaseError> {
        if let Some(run) = &self.run {
            if run.request != request || run.forgotten {
                return Err(refused(409, "request_conflict"));
            }
            return Ok(self.run_view(run));
        }
        let now = self.now();
        self.next += 1;
        let run = SimRun {
            id: RunId::new(format!("run-{}", self.next)),
            request,
            max: settings.max_machines,
            deadline: settings.deadline_at,
            state: RunState::Open,
            created_at: now,
            forgotten: false,
        };
        let view = self.run_view(&run);
        self.run = Some(run);
        Ok(view)
    }

    fn create_machine(
        &mut self,
        run: &RunId,
        slot: SlotId,
        name: &MachineName,
        boot: &BootPayload,
    ) -> Result<usize, CloudleaseError> {
        let (max, deadline, open) = {
            let run = self.open_run(run)?;
            (run.max, run.deadline, run.state == RunState::Open)
        };
        if let Some(index) = self
            .leases
            .iter()
            .position(|lease| lease.lease.request_id == slot.as_uuid())
        {
            if self.leases[index].boot != *boot {
                self.violate(format!(
                    "the create for {name} was sent again with another body"
                ));
            }
            return Ok(index);
        }
        if !open {
            return Err(refused(409, "run_ended"));
        }
        let now = self.now();
        let live = self.live();
        if live >= max as usize {
            self.violate(format!(
                "asked for {name} while the run has {live} live leases under --max {max}"
            ));
            return Err(refused(409, "run_full"));
        }
        if self.in_row >= MAX_CREATE_FAILURES {
            self.violate(format!(
                "asked for {name} after {} failed creates in a row",
                self.in_row
            ));
        }
        if self.in_row > 0
            && let Some(seen) = self.failure_seen_at
            && now < seen + self.backoff
        {
            self.violate(format!(
                "asked for {name} {}s after a failed create, inside the {}s backoff",
                (now - seen).num_seconds(),
                self.backoff.num_seconds()
            ));
        }
        if now >= deadline + DEADLINE_SLACK {
            self.violate(format!("asked for {name} after the pool's deadline"));
        }
        if self.roll(self.weather.full) {
            return Err(refused(409, "run_full"));
        }
        let forced_fail = self.weather.fail_creates > 0;
        self.weather.fail_creates = self.weather.fail_creates.saturating_sub(1);
        let forced_slow = self.weather.slow_creates > 0;
        self.weather.slow_creates = self.weather.slow_creates.saturating_sub(1);
        let fails = forced_fail || self.roll(self.weather.provider_fails);
        let slow = forced_slow || self.roll(self.weather.slow);
        let joins = self.weather.joins && !self.roll(self.weather.never_join);
        let grace = self.weather.boot_grace;
        // some machines join only after their grace, and lose their lease
        let join_after = self.rng.range(10..(grace.num_seconds() as u64 * 6 / 5));
        self.next += 1;
        let next = self.next;
        let token = machine_token(boot);
        let mut lease = SimLease {
            lease: Lease {
                lease_id: LeaseId::new(format!("lease-{next}")),
                run_id: run.clone(),
                request_id: slot.as_uuid(),
                hostname: name.to_string(),
                state: LeaseState::Running,
                created_at: now,
                hard_deadline_at: deadline,
                heartbeat_deadline_at: now + grace,
                release: None,
                gone_at: None,
                spot: None,
            },
            boot: boot.clone(),
            token,
            provisioning: None,
            gone_due: None,
            join_at: joins.then(|| now + chrono::TimeDelta::seconds(join_after as i64)),
            joined: false,
            machine: MachineId::from_uuid(Uuid::from_u128(
                0x0200_0000_0000_7000_8000_0000_0000_0000 + u128::from(next),
            )),
            endpoint: endpoint(next),
            answered: false,
            seen_failed: false,
            seen_running: false,
        };
        if slow {
            lease.lease.state = LeaseState::Provisioning;
            let until = now + chrono::TimeDelta::seconds(self.rng.range(5..60) as i64);
            lease.provisioning = Some((until, fails));
        }
        self.trace.push(format!(
            "lease {name}: created{}{}",
            if slow { ", slow" } else { "" },
            if fails { ", fails" } else { "" }
        ));
        self.leases.push(lease);
        let index = self.leases.len() - 1;
        if fails && !slow {
            self.release(index, "create_failed", ReleaseBy::Cloudlease);
        }
        Ok(index)
    }

    /// The coordinator got `answer` to a create for `index`
    fn answered_create(&mut self, index: usize, answer: &Lease) {
        let now = self.now();
        self.leases[index].answered = true;
        match answer.release_reason() {
            Some(ReleaseReason::CreateFailed) => self.saw_failure(index, now),
            Some(_) => {}
            None => self.in_row = 0,
        }
    }

    /// The coordinator read `run`: it learns of failed creates and of
    /// machines whose create answer it never got, as of when cloudlease
    /// answered, not as of when the answer arrived
    fn answered_run(&mut self, run: &Run) {
        let now = self.now();
        for seen in &run.machines {
            let Some(index) = self
                .leases
                .iter()
                .position(|lease| lease.lease.lease_id == seen.lease_id)
            else {
                continue;
            };
            if seen.release_reason() == Some(ReleaseReason::CreateFailed) {
                self.saw_failure(index, now);
            } else if seen.state == LeaseState::Running
                && !self.leases[index].answered
                && !self.leases[index].seen_running
            {
                self.leases[index].seen_running = true;
                self.in_row = 0;
            }
        }
    }

    fn saw_failure(&mut self, index: usize, now: DateTime<Utc>) {
        if std::mem::replace(&mut self.leases[index].seen_failed, true) {
            return;
        }
        self.in_row += 1;
        self.failure_seen_at = Some(now);
    }
}

/// The join token in a machine's boot data, as the machine reads it
fn machine_token(boot: &BootPayload) -> Option<JoinToken> {
    let file = boot.files.iter().find(|file| file.path == CONFIG_FILE)?;
    let config: toml::Value = toml::from_str(&file.content).ok()?;
    let token = config.get("temporary")?.get("join_token")?.as_str()?;
    Some(JoinToken::new(token.into()))
}

fn endpoint(n: u64) -> iroh::EndpointId {
    let mut bytes = [0_u8; 32];
    bytes[..8].copy_from_slice(&n.to_le_bytes());
    bytes[31] = 1;
    iroh::SecretKey::from_bytes(&bytes).public()
}

/// cloudlease as the coordinator reaches it: calls take time, some never
/// arrive, and some answers are lost on the way back
#[derive(Clone)]
struct SimCloud(Shared);

impl SimCloud {
    /// Send one call: `apply` runs in cloudlease if the call arrives, and
    /// `delivered` once its answer reaches the coordinator
    async fn call<T>(
        &self,
        apply: impl FnOnce(&mut Cloud) -> Result<T, CloudleaseError>,
        delivered: impl FnOnce(&mut Cloud, &T),
    ) -> Result<T, CloudleaseError> {
        let (fate, out, back) = {
            let mut cloud = lock(&self.0);
            (cloud.fate(), cloud.latency(), cloud.latency())
        };
        tokio::time::sleep(out).await;
        if fate == Fate::NotReached {
            tokio::time::sleep(back).await;
            return Err(unavailable("simulated call lost"));
        }
        let answer = {
            let mut cloud = lock(&self.0);
            cloud.advance();
            apply(&mut cloud)
        };
        tokio::time::sleep(back).await;
        if fate == Fate::AnswerLost {
            return Err(unavailable("simulated answer lost"));
        }
        if let Ok(answer) = &answer {
            delivered(&mut lock(&self.0), answer);
        }
        answer
    }
}

impl Cloudlease for SimCloud {
    async fn create_run(
        &self,
        request: Uuid,
        _: &PoolName,
        settings: &PoolSettings,
    ) -> Result<Run, CloudleaseError> {
        self.call(|cloud| cloud.create_run(request, settings), |_, _| {})
            .await
    }

    async fn run(&self, run: &RunId) -> Result<Run, CloudleaseError> {
        self.call(
            |cloud| {
                let found = cloud.open_run(run)?;
                Ok(cloud.run_view(found))
            },
            |cloud, answer| cloud.answered_run(answer),
        )
        .await
    }

    async fn release_run(&self, run: &RunId) -> Result<(), CloudleaseError> {
        if lock(&self.0).weather.run_releases_fail {
            return Err(unavailable("simulated run release lost"));
        }
        self.call(
            |cloud| {
                cloud.open_run(run)?;
                if let Some(run) = &mut cloud.run
                    && run.state == RunState::Open
                {
                    run.state = RunState::Releasing;
                }
                for index in 0..cloud.leases.len() {
                    cloud.release(index, "run_released", ReleaseBy::Client);
                }
                cloud.advance();
                Ok(())
            },
            |_, ()| {},
        )
        .await
    }

    async fn create_machine(
        &self,
        run: &RunId,
        slot: SlotId,
        name: &MachineName,
        boot: &BootPayload,
    ) -> Result<Lease, CloudleaseError> {
        // cloudlease answers busy while the provider works on a create, as
        // it does for a retry of that slot, so the coordinator never gets a
        // provisioning lease from a create; the answer is the lease as it was
        // when cloudlease answered, whatever it became on the way back
        let (_, lease) = self
            .call(
                |cloud| {
                    let index = cloud.create_machine(run, slot, name, boot)?;
                    Ok((index, cloud.lease_view(index)))
                },
                |cloud, (index, lease)| {
                    if lease.state != LeaseState::Provisioning {
                        cloud.answered_create(*index, lease);
                    }
                },
            )
            .await?;
        if lease.state == LeaseState::Provisioning {
            return Err(unavailable("simulated busy while provisioning"));
        }
        Ok(lease)
    }

    async fn release_lease(&self, lease: &LeaseId) -> Result<(), CloudleaseError> {
        self.call(
            |cloud| {
                let index = cloud
                    .leases
                    .iter()
                    .position(|found| &found.lease.lease_id == lease)
                    .ok_or_else(|| refused(404, "lease_not_found"))?;
                if cloud.leases[index].lease.state == LeaseState::Released {
                    return Err(refused(409, "lease_ended"));
                }
                cloud.release(index, "requested", ReleaseBy::Client);
                Ok(())
            },
            |_, ()| {},
        )
        .await
    }
}

/// An actor that takes every message and does nothing, for the parts of the
/// daemon the coordinator never calls
struct Sink<M>(PhantomData<fn() -> M>);

impl<M: ractor::Message> Actor for Sink<M> {
    type Msg = M;
    type State = ();
    type Arguments = ();

    async fn pre_start(&self, _: ActorRef<M>, (): ()) -> Result<(), ActorProcessingErr> {
        Ok(())
    }
}

async fn sink<M: ractor::Message>() -> Result<ActorRef<M>, String> {
    let (actor, _) = Actor::spawn(None, Sink::<M>(PhantomData), ())
        .await
        .map_err(text)?;
    Ok(actor)
}

/// The coordinator daemon's state, with only what the coordinator uses live
async fn coordinator(
    home: &Home,
    store: ActorRef<StoreMsg>,
    clock: Clock,
    link: FleetLink,
) -> Result<AppState, String> {
    let (_, shutdown) = watch::channel(false);
    Ok(AppState {
        home: home.clone(),
        store,
        supervisor: sink::<SupervisorMsg>().await?,
        web: None,
        content: None,
        content_https_port: None,
        stream_slots: StreamSlots::new(),
        machine: LocalMachine {
            identity: LocalIdentity::start(home).map_err(text)?,
            name: MachineName::parse("coordinator").map_err(text)?,
            protocol: SUPPORTED_PROTOCOLS,
        },
        fleet: FleetState::Disabled,
        presence: Presence::start(None),
        message_receiver: message_receiver::MessageReceiver::default(),
        locks: DaemonLocks::default(),
        clock,
        thread_titles: None,
        waiters: WaiterRegistry::spawn(None).await.map_err(text)?,
        shutdown,
        ci: Default::default(),
        memory: sink::<MemoryMsg>().await?,
        memory_limits: MemoryLimits::new(&MemoryConfig::default()),
        retention: retention::Retention::new(RetentionConfig::default()).0,
        pools: Some(PoolsConfig {
            cloudlease_url: "http://cloudlease.sim".into(),
            cloudlease_token_file: home.root().join("cloudlease-token"),
            machine_install: MachineInstall::release("0.0.0").map_err(text)?,
            reconcile_interval: RECONCILE,
        }),
        fleet_link: Some(link),
        temporary: temporary::Member::new(false),
        standing: standing::StandingServices::default(),
        _t3_state: crate::t3::T3State::install(&home.root().join("t3")),
    })
}

/// A held CI job of the pool's class that waits for a machine
fn held_job(index: usize, origin: MachineId) -> Result<JobRoute, String> {
    let spec = JobSpec::parse_value(&serde_json::json!({
        "api_version": 1,
        "thread": "77777777-7777-4777-8777-777777777777",
        "name": format!("simulated job {index}"),
        "cwd": "/tmp",
        "priority": "low",
        "preempt": { "mode": "wait" },
        "workload": { "type": "task", "command": ["/bin/true"] },
        "ci": { "class": POOL, "kill_after": "10m" }
    }))
    .map_err(text)?;
    let n = u128::try_from(index).map_err(text)?;
    Ok(JobRoute {
        job: JobId::from_uuid(Uuid::from_u128(
            0x0300_0000_0000_7000_8000_0000_0000_0000 + n,
        )),
        origin,
        authority: origin,
        thread: spec.thread,
        digest: spec.digest().map_err(text)?,
        spec,
        callback: CallbackContext {
            env: TaskEnv {
                path: "/bin".into(),
                home: "/tmp".into(),
            },
            cwd: "/tmp".into(),
            codex: CallbackExecutable::available("/bin/true".into()),
        },
        target: None,
        submission: JobSubmission::Held,
        after: None,
        owes_final_event: true,
        submitted_at: None,
        placement: None,
        rerun: None,
        cancel_requested: false,
    })
}

/// One simulated deployment: cloudlease, the coordinator, and its store
struct Harness {
    cloud: Shared,
    state: AppState,
    /// The driver's own database connection
    store: Store,
    store_actor: ActorRef<StoreMsg>,
    store_handle: JoinHandle<()>,
    coordinator: JoinHandle<()>,
    jobs: Vec<JobId>,
}

impl Harness {
    async fn start(
        rng: Rng,
        weather: Weather,
        max: u32,
        deadline: Duration,
        dir: &std::path::Path,
    ) -> Result<Self, String> {
        let epoch = Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .ok_or("epoch")?;
        let clock = Clock::following_tokio(epoch);
        let home = Home::resolve(Some(dir.join("state"))).map_err(text)?;
        home.ensure().map_err(text)?;
        let (store_actor, store_handle) = Actor::spawn(
            None,
            StoreActor,
            StoreArgs {
                path: home.db_path(),
                clock,
            },
        )
        .await
        .map_err(text)?;
        let link = FleetLink::start(
            &home,
            &IrohConfig {
                relays: LinkRelays::Disabled,
                port: 0,
                peers: BTreeSet::new(),
            },
            true,
        )
        .await
        .map_err(text)?;
        let state = coordinator(&home, store_actor.clone(), clock, link).await?;
        let store = Store::open(&home.db_path())
            .map_err(text)?
            .with_clock(clock);
        let body: CreateBody = serde_json::from_value(serde_json::json!({
            "api_version": API_VERSION,
            "name": POOL,
            "machine_class": "do-c16",
            "max_machines": max,
            "deadline": humantime::format_duration(deadline).to_string(),
        }))
        .map_err(text)?;
        let pool = body.into_pool(clock.now()).map_err(text)?;
        store.insert_pool(&pool).map_err(text)?;
        let backoff =
            chrono::TimeDelta::from_std(RECONCILE * CREATE_BACKOFF_PASSES).map_err(text)?;
        let cloud = Arc::new(Mutex::new(Cloud {
            rng,
            clock,
            weather,
            run: None,
            leases: Vec::new(),
            next: 0,
            backoff,
            in_row: 0,
            failure_seen_at: None,
            violations: Vec::new(),
            trace: Vec::new(),
            spot: None,
        }));
        let coordinator = spawn_coordinator(&state, &cloud);
        Ok(Self {
            cloud,
            state,
            store,
            store_actor,
            store_handle,
            coordinator,
            jobs: Vec::new(),
        })
    }

    /// Restart the coordinator's loop wherever its pass was
    async fn restart(&mut self) {
        self.coordinator.abort();
        let _ = (&mut self.coordinator).await;
        self.coordinator = spawn_coordinator(&self.state, &self.cloud);
    }

    /// Submit a CI job of the pool's class as the queue route does: the
    /// pool admits it or the submit is refused, and a pool that closed
    /// meanwhile ends it at once
    async fn add_job(&mut self) -> Result<bool, String> {
        let route = held_job(self.jobs.len(), self.state.machine.identity.machine)?;
        let ci = route.spec.ci.clone().ok_or("a CI job")?;
        // a refusal, such as a job no machine of the pool could finish
        if !admit_pool_job(&self.state, &ci).await.unwrap_or(false) {
            return Ok(false);
        }
        let _guard = self.state.locks.job_submissions.lock(route.job).await;
        let route = self.store.insert_job_route(&route).map_err(text)?;
        let job = route.job;
        end_if_closed(&self.state, route).await.map_err(text)?;
        self.jobs.push(job);
        Ok(true)
    }

    /// Place one ready job on a joined machine, as CI placement would
    fn place_job(&mut self) -> Result<(), String> {
        let machines = self.store.pool_machines(&pool_name()).map_err(text)?;
        let Some(machine) = machines.iter().find_map(|machine| match &machine.state {
            MachineState::Joined { joined, .. } => Some(joined.machine),
            _ => None,
        }) else {
            return Ok(());
        };
        let held = self.store.held_job_routes().map_err(text)?;
        if let Some(route) = held.first() {
            self.store
                .place_held_job(route.job, machine)
                .map_err(text)?;
        }
        Ok(())
    }

    async fn release_pool(&self) -> Result<(), String> {
        release(State(self.state.clone()), Path(pool_name()))
            .await
            .map(|_| ())
            .map_err(text)
    }

    /// Boot and join every machine whose time came, through the real route
    async fn join_machines(&self) -> Result<(), String> {
        let ready: Vec<(usize, JoinRequest, iroh::EndpointId)> = {
            let mut cloud = lock(&self.cloud);
            cloud.advance();
            let now = cloud.now();
            cloud
                .leases
                .iter()
                .enumerate()
                .filter(|(_, lease)| {
                    lease.lease.state == LeaseState::Running
                        && !lease.joined
                        && lease.join_at.is_some_and(|at| now >= at)
                })
                .filter_map(|(index, lease)| {
                    let token = lease.token.clone()?;
                    Some((
                        index,
                        JoinRequest {
                            api_version: API_VERSION,
                            pool: pool_name(),
                            slot: serde_json::from_value(serde_json::json!(lease.lease.request_id))
                                .ok()?,
                            machine: lease.machine,
                            lease: lease.lease.lease_id.clone(),
                            join_token: token,
                        },
                        lease.endpoint,
                    ))
                })
                .collect()
        };
        for (index, request, endpoint) in ready {
            let peer = LinkPeer {
                endpoint,
                grant: None,
            };
            let answer = join(State(self.state.clone()), Extension(peer), Json(request)).await;
            let mut cloud = lock(&self.cloud);
            let now = cloud.now();
            let name = cloud.leases[index].lease.hostname.clone();
            match answer {
                Ok(_) => {
                    cloud.leases[index].joined = true;
                    cloud.trace.push(format!("lease {name}: joined"));
                }
                Err(error) => {
                    let message = error.to_string();
                    if message.contains("does not match") {
                        cloud.violate(format!("{name} was refused its own boot data: {message}"));
                    }
                    // the machine tries again a little later
                    cloud.leases[index].join_at = Some(now + chrono::TimeDelta::seconds(5));
                }
            }
        }
        Ok(())
    }

    fn pool(&self) -> Result<Pool, String> {
        self.store
            .pool(&pool_name())
            .map_err(text)?
            .ok_or_else(|| "the pool is gone".to_owned())
    }

    /// The checks after every step
    fn check(&self) -> Result<(), String> {
        let pool = self.pool()?;
        let mut cloud = lock(&self.cloud);
        cloud.advance();
        let run_open = cloud
            .run
            .as_ref()
            .is_some_and(|run| !run.forgotten && run.state == RunState::Open);
        if matches!(pool.state, PoolState::Released { .. }) && run_open {
            cloud.violate("the pool is released while its run is still open".into());
        }
        // a pass reaches an open pool within one interval of its deadline
        let late = cloud.now() - pool.settings.deadline_at;
        if matches!(pool.state, PoolState::Open) && late >= DEADLINE_SLACK {
            cloud.violate(format!(
                "the pool is still open {}s past its deadline",
                late.num_seconds()
            ));
        }
        Ok(())
    }

    /// The checks once the pool was released and the drain ended
    fn check_end(&self) -> Result<(), String> {
        let pool = self.pool()?;
        let held = self.store.held_job_routes().map_err(text)?;
        let mut cloud = lock(&self.cloud);
        cloud.advance();
        if !matches!(pool.state, PoolState::Released { .. }) {
            cloud.violate(format!("the pool is still {}", pool.state.as_str()));
        }
        let live: Vec<String> = cloud
            .leases
            .iter()
            .filter(|lease| lease.lease.state != LeaseState::Released)
            .map(|lease| format!("{} {:?}", lease.lease.hostname, lease.lease.state))
            .collect();
        if !live.is_empty() {
            cloud.violate(format!("leases outlived the pool: {live:?}"));
        }
        if let Some(run) = &cloud.run
            && !run.forgotten
            && run.state != RunState::Released
        {
            let state = run.state;
            cloud.violate(format!("the run is still {state:?}"));
        }
        let waiting: Vec<JobId> = held
            .iter()
            .filter(|route| self.jobs.contains(&route.job))
            .map(|route| route.job)
            .collect();
        if !waiting.is_empty() {
            cloud.violate(format!("jobs still wait for a released pool: {waiting:?}"));
        }
        Ok(())
    }

    /// Run until `done` or `limit` passes, joining machines as they boot
    async fn drive(
        &self,
        limit: Duration,
        mut done: impl FnMut(&Self) -> Result<bool, String>,
    ) -> Result<bool, String> {
        let deadline = Instant::now() + limit;
        loop {
            self.join_machines().await?;
            self.check()?;
            if !lock(&self.cloud).violations.is_empty() {
                return Ok(false);
            }
            if done(self)? {
                return Ok(true);
            }
            if Instant::now() >= deadline {
                return Ok(false);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Whether the pool and every lease of it ended
    fn drained(&self) -> Result<bool, String> {
        let pool = self.pool()?;
        let mut cloud = lock(&self.cloud);
        cloud.advance();
        let run_done = cloud
            .run
            .as_ref()
            .is_none_or(|run| run.forgotten || run.state == RunState::Released);
        Ok(matches!(pool.state, PoolState::Released { .. }) && run_done && cloud.live() == 0)
    }

    /// The trace's tail and the violations, or `Ok` if there were none
    fn verdict(&self) -> Result<(), String> {
        let cloud = lock(&self.cloud);
        if cloud.violations.is_empty() {
            return Ok(());
        }
        let tail = cloud.trace.len().saturating_sub(40);
        Err(format!(
            "{}\nlast trace:\n{}",
            cloud.violations.join("\n"),
            cloud.trace[tail..].join("\n")
        ))
    }

    async fn stop(self) {
        self.coordinator.abort();
        let _ = self.coordinator.await;
        self.store_actor.stop(None);
        let _ = self.store_handle.await;
    }
}

fn spawn_coordinator(state: &AppState, cloud: &Shared) -> JoinHandle<()> {
    let state = state.clone();
    let cloud = SimCloud(Arc::clone(cloud));
    tokio::spawn(async move {
        let Some(config) = state.pools.clone() else {
            return;
        };
        reconcile_forever(&state, &config, &cloud).await;
    })
}

/// Run `body` on a paused current-thread runtime
fn simulate<T, F: std::future::Future<Output = Result<T, String>>>(body: F) -> Result<T, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .map_err(text)?
        .block_on(body)
}

/// One seeded run of the coordinator through faults, then a drain
async fn run_seed(seed: u64) -> Result<(), String> {
    run_traced(seed).await.map(|_| ())
}

/// One seeded run, with its trace when no check failed
async fn run_traced(seed: u64) -> Result<Vec<String>, String> {
    let dir = scratch_dir()?;
    let mut rng = Rng::new(seed);
    let max = u32::try_from(rng.range(1..4)).map_err(text)?;
    // some seeds reach their deadline while machines run
    let deadline = Duration::from_secs(rng.range(15..60) * 60);
    let weather = Weather::stormy(&mut rng);
    // quiet seeds submit few jobs, so their machines idle out and the pool
    // often has none
    let jobs = rng.range(20..400);
    let mut harness = Harness::start(rng, weather, max, deadline, dir.path()).await?;
    let mut lost_run = false;
    let mut ended_run = false;
    let mut released = false;
    for step in 0..STEPS {
        let (pause, roll) = {
            let mut cloud = lock(&harness.cloud);
            (cloud.rng.range(1..20), cloud.rng.below(1000))
        };
        tokio::time::sleep(Duration::from_secs(pause)).await;
        match roll {
            0..25 => {
                lock(&harness.cloud)
                    .trace
                    .push(format!("step {step}: coordinator restart"));
                harness.restart().await;
            }
            25..29 if !lost_run => {
                lost_run = true;
                let mut cloud = lock(&harness.cloud);
                cloud
                    .trace
                    .push(format!("step {step}: cloudlease loses the run"));
                if let Some(run) = &mut cloud.run {
                    run.forgotten = true;
                }
            }
            29..35 if !ended_run => {
                ended_run = true;
                let mut cloud = lock(&harness.cloud);
                cloud
                    .trace
                    .push(format!("step {step}: the run's spend cap ends it"));
                if let Some(run) = &mut cloud.run {
                    run.state = RunState::Releasing;
                }
                for index in 0..cloud.leases.len() {
                    cloud.release(index, "spend_cap", ReleaseBy::Cloudlease);
                }
            }
            35..40 if !released => {
                released = true;
                lock(&harness.cloud)
                    .trace
                    .push(format!("step {step}: pool release"));
                harness.release_pool().await?;
            }
            40..1000 if roll - 40 < jobs => {
                let admitted = harness.add_job().await?;
                lock(&harness.cloud).trace.push(format!(
                    "step {step}: job {}",
                    if admitted { "admitted" } else { "refused" }
                ));
            }
            _ if roll % 5 == 0 => harness.place_job()?,
            _ if roll % 7 == 0 => {
                // a joined machine with nothing to do releases itself
                let mut cloud = lock(&harness.cloud);
                let idle: Vec<usize> = (0..cloud.leases.len())
                    .filter(|index| {
                        let lease = &cloud.leases[*index];
                        lease.joined && lease.lease.state == LeaseState::Running
                    })
                    .collect();
                if let Some(&index) = cloud.rng.pick(&idle) {
                    cloud.release(index, "idle", ReleaseBy::Machine);
                }
            }
            _ => {}
        }
        harness.join_machines().await?;
        harness.check()?;
        if !lock(&harness.cloud).violations.is_empty() {
            break;
        }
    }
    {
        let mut cloud = lock(&harness.cloud);
        cloud.weather = Weather {
            boot_grace: cloud.weather.boot_grace,
            ..Weather::CALM
        };
    }
    if !released {
        harness.release_pool().await?;
    }
    harness.drive(DRAIN_LIMIT, Harness::drained).await?;
    harness.check_end()?;
    let verdict = harness.verdict();
    let trace = lock(&harness.cloud).trace.clone();
    harness.stop().await;
    verdict.map(|()| trace)
}

#[test]
fn pool_coordinator_simulation() {
    run_seeds(TEST, &seeds(0..48), run_seed);
}

/// A trace with each machine named by the order it first appears, since
/// slots, and the names made from them, are random
fn normalized(trace: &[String]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    trace
        .iter()
        .map(|line| {
            line.split(' ')
                .map(|word| {
                    let Some(tail) = word.strip_prefix("simpool-") else {
                        return word.to_owned();
                    };
                    let tail = tail.trim_end_matches(':').to_owned();
                    let index = names
                        .iter()
                        .position(|name| *name == tail)
                        .unwrap_or_else(|| {
                            names.push(tail);
                            names.len() - 1
                        });
                    format!(
                        "machine#{index}{}",
                        if word.ends_with(':') { ":" } else { "" }
                    )
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

#[test]
fn a_seed_replays_the_same_steps() {
    let run = || {
        simulate(async {
            let trace = run_traced(3).await?;
            assert!(trace.len() > 50, "too short a trace to compare: {trace:?}");
            Ok(normalized(&trace))
        })
        .unwrap()
    };
    assert_eq!(run(), run());
}

/// One fixed scenario: no seeded faults, only `weather`'s fixed ones
async fn scenario(weather: Weather, max: u32, dir: &std::path::Path) -> Result<Harness, String> {
    Harness::start(Rng::new(0), weather, max, Duration::from_secs(60 * 60), dir).await
}

#[test]
fn a_released_pool_keeps_its_run_until_cloudlease_takes_the_release() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        let harness = scenario(Weather::CALM, 1, dir.path()).await?;
        let created = harness
            .drive(Duration::from_secs(60), |harness| {
                Ok(lock(&harness.cloud).run.is_some())
            })
            .await?;
        assert!(created, "the pool never created its run");

        // the pool has no machine, so only the run's release holds it
        lock(&harness.cloud).weather.run_releases_fail = true;
        harness.release_pool().await?;
        harness
            .drive(Duration::from_secs(2 * 60), |_| Ok(false))
            .await?;
        harness.verdict()?;
        let pool = harness.pool()?;
        assert!(
            matches!(pool.state, PoolState::Releasing { .. }),
            "{:?}",
            pool.state
        );

        lock(&harness.cloud).weather.run_releases_fail = false;
        let drained = harness
            .drive(Duration::from_secs(2 * 60), Harness::drained)
            .await?;
        harness.verdict()?;
        assert!(
            drained,
            "the pool never released: {:?}",
            harness.pool()?.state
        );
        // a cloudlease that reports no spend leaves the pool without a cost
        assert_eq!(harness.pool()?.cost, None);
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_pool_ends_at_its_deadline_while_cloudlease_is_unreachable() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        let deadline = Duration::from_secs(20 * 60);
        let harness = Harness::start(Rng::new(0), Weather::CALM, 1, deadline, dir.path()).await?;
        harness
            .drive(Duration::from_secs(19 * 60), |_| Ok(false))
            .await?;
        assert!(matches!(harness.pool()?.state, PoolState::Open));

        // no call reaches cloudlease, so its own end of the run cannot help
        lock(&harness.cloud).weather.lost_calls = 100;
        harness
            .drive(Duration::from_secs(3 * 60), |_| Ok(false))
            .await?;
        harness.verdict()?;
        let pool = harness.pool()?;
        assert!(
            matches!(
                &pool.state,
                PoolState::Releasing {
                    end: PoolEnd::Deadline
                }
            ),
            "{:?}",
            pool.state
        );
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

fn pool_end(pool: &Pool) -> Option<&PoolEnd> {
    match &pool.state {
        PoolState::Released { end, .. } => Some(end),
        _ => None,
    }
}

fn job_code(route: &JobRoute) -> Option<&str> {
    match &route.submission {
        JobSubmission::Ended {
            ending: HeldJobEnding::Refused { code, .. },
        } => Some(code),
        _ => None,
    }
}

#[test]
fn a_pool_stops_asking_after_machines_the_provider_cannot_create() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        let weather = Weather {
            fail_creates: 10,
            ..Weather::CALM
        };
        let mut harness = scenario(weather, 2, dir.path()).await?;
        assert!(harness.add_job().await?);
        let ended = harness
            .drive(Duration::from_secs(10 * 60), |harness| {
                Ok(pool_end(&harness.pool()?).is_some())
            })
            .await?;
        harness.verdict()?;
        assert!(ended, "the pool never stopped: {:?}", harness.pool()?.state);
        let pool = harness.pool()?;
        assert!(
            matches!(pool_end(&pool), Some(PoolEnd::CreateFailed { failures: 3 })),
            "{:?}",
            pool.state
        );
        let created: Vec<DateTime<Utc>> = {
            let cloud = lock(&harness.cloud);
            cloud
                .leases
                .iter()
                .map(|lease| lease.lease.created_at)
                .collect()
        };
        assert_eq!(created.len(), 3, "{created:?}");
        let backoff =
            chrono::TimeDelta::from_std(RECONCILE * CREATE_BACKOFF_PASSES).map_err(text)?;
        assert!(
            created.windows(2).all(|pair| pair[1] - pair[0] >= backoff),
            "creates did not back off: {created:?}"
        );
        for machine in harness.store.pool_machines(&pool_name()).map_err(text)? {
            assert!(
                matches!(
                    &machine.state,
                    MachineState::Released {
                        reason: ReleaseReason::CreateFailed,
                        ..
                    }
                ),
                "{machine:?}"
            );
        }
        let route = harness
            .store
            .job_route(harness.jobs[0])
            .map_err(text)?
            .ok_or("no job")?;
        assert_eq!(
            job_code(&route),
            Some("create_failed"),
            "{:?}",
            route.submission
        );
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

#[test]
fn creates_whose_answers_were_lost_still_count_as_failed_in_a_row() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        // each create's answer is lost, and the lease shows provisioning for
        // a few passes before the provider fails it
        let weather = Weather {
            fail_creates: 10,
            slow_creates: 10,
            ..Weather::CALM
        };
        let mut harness = scenario(weather, 1, dir.path()).await?;
        assert!(harness.add_job().await?);
        let ended = harness
            .drive(Duration::from_secs(15 * 60), |harness| {
                Ok(pool_end(&harness.pool()?).is_some())
            })
            .await?;
        harness.verdict()?;
        assert!(ended, "the pool never stopped: {:?}", harness.pool()?.state);
        let pool = harness.pool()?;
        assert!(
            matches!(pool_end(&pool), Some(PoolEnd::CreateFailed { failures: 3 })),
            "{:?}",
            pool.state
        );
        assert_eq!(lock(&harness.cloud).leases.len(), 3);
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_pool_whose_run_cloudlease_lost_ends_and_fails_its_waiting_jobs() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        let weather = Weather {
            joins: false,
            ..Weather::CALM
        };
        let mut harness = scenario(weather, 1, dir.path()).await?;
        // the coordinator asks for a machine, which never boots here
        assert!(harness.add_job().await?);
        let asked = harness
            .drive(Duration::from_secs(60), |harness| {
                Ok(!lock(&harness.cloud).leases.is_empty())
            })
            .await?;
        assert!(asked, "no machine was asked for");

        if let Some(run) = &mut lock(&harness.cloud).run {
            run.forgotten = true;
        }
        let ended = harness
            .drive(Duration::from_secs(60), |harness| {
                Ok(pool_end(&harness.pool()?).is_some())
            })
            .await?;
        harness.verdict()?;
        let pool = harness.pool()?;
        assert!(ended, "the pool never ended: {:?}", pool.state);
        assert!(
            matches!(pool_end(&pool), Some(PoolEnd::Refused { code, .. }) if code == "run_not_found"),
            "{:?}",
            pool.state
        );
        let route = harness.store.job_route(harness.jobs[0]).map_err(text)?.ok_or("no job")?;
        assert_eq!(job_code(&route), Some("run_not_found"), "{:?}", route.submission);
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

#[test]
fn one_endpoint_cannot_join_two_slots_or_regain_access_after_a_failed_release() {
    use super::Pass;
    use rusqlite::Connection;

    let dir = scratch_dir().unwrap();
    simulate(async {
        let mut harness = scenario(
            Weather {
                joins: false,
                ..Weather::CALM
            },
            2,
            dir.path(),
        )
        .await?;
        for _ in 0..=harness.pool()?.settings.slots.get() {
            assert!(harness.add_job().await?);
        }
        assert!(
            harness
                .drive(Duration::from_secs(60), |h| {
                    let machines = h.store.pool_machines(&pool_name()).map_err(text)?;
                    Ok(machines
                        .iter()
                        .filter(|m| matches!(m.state, MachineState::Booting { .. }))
                        .count()
                        == 2)
                })
                .await?
        );
        harness.coordinator.abort();
        let state = &harness.state;
        let link = state.fleet_link.as_ref().ok_or("missing link")?;
        let request = |index: usize| -> Result<JoinRequest, String> {
            let cloud = lock(&harness.cloud);
            let lease = &cloud.leases[index];
            Ok(JoinRequest {
                api_version: API_VERSION,
                pool: pool_name(),
                slot: serde_json::from_value(serde_json::json!(lease.lease.request_id))
                    .map_err(text)?,
                machine: lease.machine,
                lease: lease.lease.lease_id.clone(),
                join_token: lease.token.clone().ok_or("missing token")?,
            })
        };
        let a = request(0)?;
        let b = request(1)?;
        assert_ne!(a.machine, b.machine);
        let peer = LinkPeer {
            endpoint: endpoint(1),
            grant: None,
        };
        let enroll = |request: &JoinRequest| {
            join(State(state.clone()), Extension(peer), Json(request.clone()))
        };
        let (first, second) = tokio::join!(enroll(&a), enroll(&b));
        let (winner, other) = match (first, second) {
            (Ok(_), Err(_)) => (a, b),
            (Err(_), Ok(_)) => (b, a),
            _ => return Err("exactly one slot must own the endpoint".into()),
        };
        let saved = || {
            harness
                .store
                .pool_machine(winner.slot)
                .map_err(text)?
                .ok_or_else(|| "missing machine".to_string())
        };
        let machine = saved()?;
        let joined = machine.state.joined().ok_or("not joined")?.clone();
        assert!(link.allows_member(&joined));
        assert!(enroll(&winner).await.is_ok());
        assert!(matches!(
            harness
                .store
                .pool_machine(other.slot)
                .map_err(text)?
                .unwrap()
                .state,
            MachineState::Booting { .. }
        ));

        // the revoke succeeds, but the database still reports a joined machine
        let db = Connection::open(state.home.db_path()).map_err(text)?;
        db.execute_batch(
            "CREATE TRIGGER fail_release BEFORE UPDATE ON pool_machines
            WHEN NEW.state = 'released' BEGIN SELECT RAISE(ABORT, 'release failed'); END;",
        )
        .map_err(text)?;
        let cloud = SimCloud(Arc::clone(&harness.cloud));
        let pass = Pass {
            state,
            cloudlease: &cloud,
            config: state.pools.as_ref().unwrap(),
        };
        let error = pass
            .finish(
                &harness.pool()?,
                machine,
                ReleaseReason::Requested,
                state.clock.now(),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("release failed"), "{error}");
        assert!(matches!(saved()?.state, MachineState::Joined { .. }));
        assert!(!link.allows_member(&joined));
        assert!(enroll(&winner).await.is_err());
        assert!(enroll(&other).await.is_err());
        assert!(!link.allows_member(&joined));
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

#[test]
fn join_saved_after_the_caller_leaves_keeps_its_address_and_pool_access() {
    use crate::config::Config;
    use crate::daemon::fleet_api::LinkDetail;
    use crate::daemon::fleet_link::Grant;
    use crate::fleet::roster::{Roster, RosterState};
    use crate::pool::JoinedMachine;
    use iroh::SecretKey;
    use tokio::sync::oneshot;

    let dir = scratch_dir().unwrap();
    simulate(async {
        let mut harness = scenario(
            Weather {
                joins: false,
                ..Weather::CALM
            },
            1,
            dir.path(),
        )
        .await?;
        assert!(harness.add_job().await?);
        assert!(
            harness
                .drive(Duration::from_secs(60), |h| {
                    Ok(h.store
                        .pool_machines(&pool_name())
                        .map_err(text)?
                        .iter()
                        .any(|m| matches!(m.state, MachineState::Booting { .. })))
                })
                .await?
        );
        let mut machine = harness
            .store
            .pool_machines(&pool_name())
            .map_err(text)?
            .remove(0);
        let MachineState::Booting { lease } = machine.state else {
            return Err("machine did not boot".into());
        };
        let state = &harness.state;
        let link = state.fleet_link.as_ref().ok_or("missing link")?;
        let config = Config::parse("[fleet]\nenabled=true\n[fleet.iroh]\nrelays='disabled'\n")
            .map_err(text)?;
        link.allow_fleet(
            &state.home,
            state.machine.identity.machine,
            config.fleet_settings().ok_or("fleet disabled")?,
            BTreeSet::new(),
        )
        .await
        .map_err(text)?;
        let endpoint = SecretKey::generate().public();
        let id = MachineId::new();
        let admission = link.admit_member(state, endpoint, id).await.map_err(text)?;
        let joined = JoinedMachine {
            machine: id,
            endpoint,
            address: admission.address().clone(),
            joined_at: state.clock.now(),
            setup: None,
        };
        machine.state = MachineState::Joined {
            lease,
            joined: joined.clone(),
        };
        let slot = machine.slot;
        let (reply, caller) = oneshot::channel();
        state
            .store
            .cast(StoreMsg::JoinPoolMachine {
                machine: Box::new(machine),
                admission: Box::new(admission),
                reply: reply.into(),
            })
            .map_err(text)?;
        drop(caller);
        let permanent = SecretKey::generate().public();
        let active = RosterState::Active { relay_url: None };
        link.edit_roster(state, permanent, active.clone())
            .await
            .map_err(text)?;
        let mut remote = Roster::default();
        remote
            .edit(permanent, MachineId::new(), endpoint, active)
            .map_err(text)?;
        assert!(
            link.merge_roster(state, permanent, remote)
                .await
                .map_err(text)?
                .removed(endpoint)
        );
        let saved = harness
            .store
            .pool_machine(slot)
            .map_err(text)?
            .ok_or("machine missing")?;
        assert_eq!(saved.state.joined(), Some(&joined));
        assert!(link.peers(LinkDetail::Basic).iter().any(
            |peer| peer.endpoint == endpoint && peer.grant == Grant::PoolMember { machine: id }
        ));
        assert_eq!(
            link.restore_pool_member(&joined).await.map_err(text)?,
            joined.address
        );
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_machine_that_never_joins_frees_its_slot_when_its_boot_grace_ends() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        let weather = Weather {
            joins: false,
            boot_grace: chrono::TimeDelta::minutes(2),
            ..Weather::CALM
        };
        let mut harness = scenario(weather, 1, dir.path()).await?;
        assert!(harness.add_job().await?);
        // no machine boots here, so cloudlease lets the first lease's
        // heartbeat lapse at the end of its grace, and the job that still
        // waits gets a second machine under --max 1
        let replaced = harness
            .drive(Duration::from_secs(10 * 60), |harness| {
                Ok(lock(&harness.cloud).leases.len() == 2)
            })
            .await?;
        harness.verdict()?;
        assert!(replaced, "no second machine was asked for");
        let first = lock(&harness.cloud).leases[0].lease.clone();
        assert_eq!(
            first
                .release
                .as_ref()
                .map(|release| (release.reason.as_str(), release.by)),
            Some(("heartbeat_lapsed", ReleaseBy::Cloudlease)),
            "{first:?}"
        );
        let machines = harness.store.pool_machines(&pool_name()).map_err(text)?;
        let machine = machines
            .iter()
            .find(|machine| machine.name.to_string() == first.hostname)
            .ok_or("the first machine is gone")?;
        assert!(
            matches!(
                &machine.state,
                MachineState::Released {
                    reason: ReleaseReason::HeartbeatLapsed,
                    ..
                }
            ),
            "{machine:?}"
        );
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

/// Run a pool with one AWS Spot machine priced as `pricing` until the
/// machine joined, check its live cost, then release the pool and drive
/// `settle` past the drain
async fn spot_pool(
    pricing: SpotPricing,
    settle: Duration,
    dir: &std::path::Path,
) -> Result<(Harness, Pool, Vec<PoolMachine>), String> {
    let mut harness = scenario(Weather::CALM, 1, dir).await?;
    lock(&harness.cloud).spot = Some(pricing);
    assert!(harness.add_job().await?);
    let joined = harness
        .drive(Duration::from_secs(10 * 60), |harness| {
            let machines = harness.store.pool_machines(&pool_name()).map_err(text)?;
            Ok(machines
                .iter()
                .any(|machine| matches!(machine.state, MachineState::Joined { .. })))
        })
        .await?;
    harness.verdict()?;
    assert!(joined, "no machine joined");
    // a pass after the join reads the run with the machine running
    harness
        .drive(Duration::from_secs(60), |_| Ok(false))
        .await?;
    let live = harness.pool()?;
    let cost = live.cost.as_ref().ok_or("no live cost")?;
    assert_ne!(cost.accrued_usd, "0.000000", "{cost:?}");
    assert_eq!(cost.actual_cost_usd.is_some(), pricing.priced, "{cost:?}");
    assert_eq!(cost.actual_cost_final, pricing.priced.then_some(false));
    let machines = harness.store.pool_machines(&pool_name()).map_err(text)?;
    let joined = machines
        .iter()
        .find(|machine| matches!(machine.state, MachineState::Joined { .. }))
        .ok_or("the joined machine is gone")?;
    let spot = joined.spot.as_ref().ok_or("no live spot details")?;
    assert_eq!(spot.instance_type, "g6e.xlarge");
    assert_eq!(spot.availability_zone, "us-east-1f");
    assert_eq!(spot.actual_cost_usd.is_some(), pricing.priced, "{spot:?}");
    assert!(!spot.finalized, "{spot:?}");

    harness.release_pool().await?;
    let drained = harness
        .drive(Duration::from_secs(5 * 60), Harness::drained)
        .await?;
    harness.verdict()?;
    assert!(
        drained,
        "the pool never released: {:?}",
        harness.pool()?.state
    );
    harness.drive(settle, |_| Ok(false)).await?;
    let pool = harness.pool()?;
    let machines = harness.store.pool_machines(&pool_name()).map_err(text)?;
    Ok((harness, pool, machines))
}

#[test]
fn a_released_pool_keeps_the_final_aws_spot_cost_priced_after_its_release() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        let pricing = SpotPricing {
            priced: true,
            finalize_after: chrono::TimeDelta::minutes(3),
        };
        let (harness, pool, machines) =
            spot_pool(pricing, Duration::from_secs(5 * 60), dir.path()).await?;
        assert!(matches!(pool.state, PoolState::Released { .. }));
        // cloudlease finalized each lease's cost minutes after the pool
        // released, and every machine record took its lease's
        let (leases, run) = {
            let cloud = lock(&harness.cloud);
            let run = cloud.run.as_ref().map(|run| cloud.run_view(run));
            let leases: Vec<Lease> = (0..cloud.leases.len())
                .map(|index| cloud.lease_view(index))
                .collect();
            (leases, run.ok_or("no run")?)
        };
        assert_eq!(leases.len(), machines.len());
        for machine in &machines {
            let lease = leases
                .iter()
                .find(|lease| lease.request_id == machine.slot.as_uuid())
                .ok_or("a machine has no lease")?;
            assert!(matches!(machine.state, MachineState::Released { .. }));
            let spot = lease.spot.as_ref().ok_or("cloudlease has no spot")?;
            assert!(spot.finalized);
            assert_eq!(machine.spot.as_ref(), Some(spot));
        }
        let cost = pool.cost.as_ref().ok_or("no cost")?;
        assert_eq!(cost.actual_cost_final, Some(true));
        assert_eq!(cost.actual_cost_usd, run.actual_cost_usd);
        assert_eq!(Some(&cost.accrued_usd), run.accrued_usd.as_ref());

        // `pool show` gives both, with the ceiling spend beside the actual
        let view = serde_json::to_value(PoolView {
            pool: pool.clone(),
            machines: machines.clone(),
        })
        .map_err(text)?;
        assert_eq!(view["cost"]["actual_cost_final"], true);
        assert_eq!(view["cost"]["accrued_usd"], cost.accrued_usd.as_str());
        assert_eq!(
            view["machines"][0]["spot"]["availability_zone"],
            "us-east-1f"
        );
        assert_eq!(view["machines"][0]["spot"]["finalized"], true);
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_pool_releases_without_an_actual_cost_when_aws_prices_are_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    simulate(async {
        let pricing = SpotPricing {
            priced: false,
            finalize_after: chrono::TimeDelta::minutes(3),
        };
        let (harness, pool, machines) =
            spot_pool(pricing, Duration::from_secs(60), dir.path()).await?;
        assert!(matches!(pool.state, PoolState::Released { .. }));
        let cost = pool.cost.as_ref().ok_or("no cost")?;
        assert_eq!(cost.actual_cost_usd, None);
        assert_eq!(cost.actual_cost_final, None);
        for machine in &machines {
            let spot = machine.spot.as_ref().ok_or("no spot details")?;
            assert_eq!(spot.actual_cost_usd, None);
            assert_eq!(spot.spot_price_per_hour_usd, None);
            assert!(!spot.finalized);
            assert!(matches!(machine.state, MachineState::Released { .. }));
        }

        // the settle window is bounded: an hour later nothing reads the run
        // for this pool's cost any more
        let later = pool.cost_settling(
            &machines,
            harness.state.clock.now() + chrono::TimeDelta::hours(2),
        );
        assert!(!later);
        harness.stop().await;
        Ok(())
    })
    .unwrap();
}
