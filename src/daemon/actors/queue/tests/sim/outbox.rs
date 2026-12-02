//! Job events from the authority's outbox to a remote origin's inbox
//!
//! The simulated jobs come from a second machine, so every event the queue
//! commits leaves through `deliver_authority_with`, the authority's real
//! delivery loop, over a transport that delays, loses, and duplicates
//! requests and responses and replays old ones late. The origin settles its
//! inbox the way its thread delivery does, sometimes dying between waking the
//! thread and settling the event, after which it reopens its database. A
//! daemon restart aborts every delivery in flight. The checks:
//!
//! - the authority's outbox only grows: no event it held disappears or changes
//! - the origin's inbox holds exactly the authority's events, dense from 1
//! - the authority never acknowledges an event the origin has not accepted
//! - the origin settles each event once and never offers a settled one again
//! - after the drain every event is accepted, acknowledged, and settled

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use uuid::Uuid;

use super::{Shared, Sim, World, lock, text};
use crate::clock::Clock;
use crate::daemon::event_sender::jobs::{OfferJobEvent, deliver_authority_with};
use crate::domain::TaskEnv;
use crate::error::AppError;
use crate::events::EventAcceptance;
use crate::home::Home;
use crate::machine::MachineId;
use crate::queue::delivery::{JobRoute, JobSubmission, RoutedJobEvent};
use crate::queue::spec::JobSpec;
use crate::queue::{JobEvent, JobId};
use crate::store::Store;
use crate::submission::{CallbackContext, CallbackExecutable};

/// In every hundred transport rolls: requests lost before the origin
const REQUEST_LOST: u64 = 8;
/// ... then requests the origin receives twice
const DUPLICATED: u64 = 14;
/// ... then answers lost on the way back
const RESPONSE_LOST: u64 = 24;

/// The machine that submitted every simulated job and receives its events
pub(super) struct Origin {
    pub(super) machine: MachineId,
    /// The origin daemon's database
    store: Store,
    /// Where it lives and the clock it reads, to reopen it after a death
    path: PathBuf,
    clock: Clock,
    /// Every event each job's outbox held at an earlier check, by job index
    outbox: BTreeMap<usize, Vec<JobEvent>>,
    /// Envelopes that reached the origin, which the network may replay late
    sent: Vec<RoutedJobEvent>,
    /// Events the origin settled, by job index and sequence
    settled: BTreeSet<(usize, u64)>,
    /// Jobs whose outbox has a delivery in flight
    pub(super) delivering: Vec<JobId>,
}

impl Origin {
    pub(super) fn open(dir: &Path, clock: Clock) -> Result<Self, String> {
        let path = dir.join("origin.db");
        let store = Store::open(&path).map_err(text)?.with_clock(clock);
        Ok(Self {
            // fixed, so traces do not depend on a random id
            machine: MachineId::from_uuid(Uuid::from_u128(
                0x0123_4567_89ab_4cde_8f01_2345_6789_abcd,
            )),
            store,
            path,
            clock,
            outbox: BTreeMap::new(),
            sent: Vec::new(),
            settled: BTreeSet::new(),
            delivering: Vec::new(),
        })
    }

    /// Save the origin's route for a job it is about to submit, as `submit`
    /// does before sending
    pub(super) fn route(
        &self,
        job: JobId,
        authority: MachineId,
        spec: &JobSpec,
        env: TaskEnv,
        home: &Home,
    ) -> Result<(), String> {
        let route = JobRoute {
            job,
            origin: self.machine,
            authority,
            thread: spec.thread,
            digest: spec.digest().map_err(text)?,
            spec: spec.clone(),
            callback: CallbackContext {
                env,
                cwd: home.root().to_path_buf(),
                codex: CallbackExecutable::Unavailable {
                    reason: "simulation".into(),
                },
            },
            target: None,
            submission: JobSubmission::Unknown,
            after: None,
            owes_final_event: false,
            submitted_at: None,
            placement: None,
            rerun: None,
            cancel_requested: false,
        };
        self.store.insert_job_route(&route).map_err(text)?;
        Ok(())
    }

    /// Start the origin daemon again on the database it left behind
    fn reopen(&mut self) -> Result<(), String> {
        self.store = Store::open(&self.path)
            .map_err(text)?
            .with_clock(self.clock);
        Ok(())
    }
}

impl Sim {
    /// Start a delivery for each job with an unacknowledged event, one per
    /// job like the event sender, and let the network replay an old request
    pub(super) async fn pump_outbox(&mut self, faults: bool) -> Result<(), String> {
        let Some(daemon) = self.daemon.as_mut() else {
            return Ok(());
        };
        let pending = {
            let world = lock(&self.world);
            world.store.pending_job_outbox().map_err(text)?
        };
        for event in pending {
            let job = event.event.job;
            {
                let mut world = lock(&self.world);
                if world.origin.delivering.contains(&job) {
                    continue;
                }
                world.origin.delivering.push(job);
            }
            let store = daemon.store.clone();
            let world = std::sync::Arc::clone(&self.world);
            daemon.deliveries.push(tokio::spawn(async move {
                let network = Network {
                    world: std::sync::Arc::clone(&world),
                    faults,
                };
                let result = deliver_authority_with(&store, event, &network).await;
                let mut world = lock(&world);
                world.origin.delivering.retain(|other| *other != job);
                let index = world.job_index(job);
                match result {
                    Ok(()) => {}
                    // the origin's answer named a sequence the authority never sent
                    Err(AppError::Usage { message }) => {
                        world.violate(format!("delivery of job#{index}: {message}"));
                    }
                    Err(_) => world.note(format!("delivery of job#{index} deferred")),
                }
            }));
        }
        let mut world = lock(&self.world);
        if faults && world.rng.chance(10) {
            replay(&mut world);
        }
        Ok(())
    }

    /// Wake threads for the origin's earliest unsettled events and settle
    /// them, sometimes dying in between, which delivers the event again later
    pub(super) fn settle_inbox(&mut self, faults: bool) -> Result<(), String> {
        let mut world = lock(&self.world);
        let pending = world.origin.store.pending_job_inbox().map_err(text)?;
        for (route, envelope) in pending {
            let index = world.job_index(route.job);
            let seq = envelope.event.seq;
            if world.origin.settled.contains(&(index, seq)) {
                world.violate(format!(
                    "the origin offered job#{index} event {seq} again after settling it"
                ));
                continue;
            }
            if faults && !world.rng.chance(60) {
                continue;
            }
            if faults && world.rng.chance(10) {
                // the thread saw the event, so it sees it again after the
                // restart: waking a thread is at least once
                world.note(format!(
                    "origin woke the thread for job#{index} event {seq} and died before settling"
                ));
                world.origin.reopen()?;
                break;
            }
            if let Err(error) = world.origin.store.settle_job_event(route.job, seq) {
                world.violate(format!("settling job#{index} event {seq}: {error}"));
                continue;
            }
            world.origin.settled.insert((index, seq));
            world.note(format!("origin settled job#{index} event {seq}"));
        }
        Ok(())
    }

    /// Whether every event reached the origin and was settled there
    pub(super) fn delivered(&self) -> Result<bool, String> {
        let world = lock(&self.world);
        Ok(world.origin.delivering.is_empty()
            && world.store.pending_job_outbox().map_err(text)?.is_empty()
            && world
                .origin
                .store
                .pending_job_inbox()
                .map_err(text)?
                .is_empty())
    }

    /// Compare each job's outbox, the origin's inbox, and its settlement;
    /// `complete` also requires that every event made it all the way
    pub(super) fn check_outbox(&mut self, complete: bool) -> Result<(), String> {
        let mut world = lock(&self.world);
        let jobs = world.jobs.clone();
        for (index, job) in jobs.into_iter().enumerate() {
            let events = world.store.job_events(job).map_err(text)?;
            let earlier = world.origin.outbox.insert(index, events.clone());
            if let Some(earlier) = earlier
                && !events.starts_with(&earlier)
            {
                world.violate(format!(
                    "job#{index} outbox held {} events, now {} that do not extend them",
                    earlier.len(),
                    events.len()
                ));
            }
            let acknowledged = world.store.job_acknowledged_seq(job)?;
            let cursors = world
                .origin
                .store
                .job_route_cursors(job)
                .map_err(text)?
                .ok_or("a submitted job has no origin route")?;
            let inbox = world.origin.store.job_inbox_events(job)?;
            let seqs: Vec<u64> = inbox.iter().map(|event| event.seq).collect();
            if seqs != (1..=cursors.accepted).collect::<Vec<_>>() {
                world.violate(format!(
                    "job#{index} origin inbox holds {seqs:?} with {} accepted",
                    cursors.accepted
                ));
            }
            for event in &inbox {
                let authority = usize::try_from(event.seq - 1)
                    .ok()
                    .and_then(|at| events.get(at));
                if authority != Some(event) {
                    world.violate(format!(
                        "job#{index} origin event {} differs from the authority's",
                        event.seq
                    ));
                }
            }
            if acknowledged > cursors.accepted {
                world.violate(format!(
                    "job#{index} acknowledged through {acknowledged} but the origin accepted {}",
                    cursors.accepted
                ));
            }
            let settled: Vec<u64> = world
                .origin
                .settled
                .iter()
                .filter(|(job, _)| *job == index)
                .map(|(_, seq)| *seq)
                .collect();
            if settled != (1..=cursors.settled).collect::<Vec<_>>() {
                world.violate(format!(
                    "job#{index} settled {settled:?} but its cursor is {}",
                    cursors.settled
                ));
            }
            let total = events.len() as u64;
            if complete
                && (acknowledged, cursors.accepted, cursors.settled) != (total, total, total)
            {
                world.violate(format!(
                    "job#{index} has {total} events, {acknowledged} acknowledged, {} accepted, \
                     {} settled",
                    cursors.accepted, cursors.settled
                ));
            }
        }
        Ok(())
    }
}

/// The network between the two machines
struct Network {
    world: Shared,
    /// Whether it delays, loses, and duplicates; off for the drain
    faults: bool,
}

impl OfferJobEvent for Network {
    async fn offer(&self, event: &RoutedJobEvent) -> Result<EventAcceptance, AppError> {
        offer(&self.world, event, self.faults).await
    }
}

/// Carry one event to the origin: after a delay the request may be lost,
/// reach the origin twice, or have its answer lost on the way back
async fn offer(
    world: &Shared,
    event: &RoutedJobEvent,
    faults: bool,
) -> Result<EventAcceptance, AppError> {
    let lost = || AppError::MachineUnavailable {
        machine: event.origin,
        message: "simulated network loss".into(),
    };
    let (out, back, roll) = {
        let mut world = lock(world);
        let roll = if faults { world.rng.below(100) } else { 100 };
        (world.rng.range(0..300), world.rng.range(0..300), roll)
    };
    tokio::time::sleep(Duration::from_millis(out)).await;
    let answer = {
        let mut world = lock(world);
        let index = world.job_index(event.event.job);
        let seq = event.event.seq;
        if roll < REQUEST_LOST {
            world.note(format!("outbox job#{index} event {seq}: request lost"));
            return Err(lost());
        }
        let answer = match world.origin.store.accept_job_event(event) {
            Ok(answer) => answer,
            Err(error) => {
                world.violate(format!(
                    "the origin refused job#{index} event {seq}: {error}"
                ));
                return Err(error);
            }
        };
        world.origin.sent.push(event.clone());
        if roll < DUPLICATED {
            let again = world.origin.store.accept_job_event(event);
            if again.as_ref().ok() != Some(&answer) {
                world.violate(format!(
                    "job#{index} event {seq} answered {answer:?}, then {again:?} when duplicated"
                ));
            }
        }
        let fate = if (DUPLICATED..RESPONSE_LOST).contains(&roll) {
            "answer lost"
        } else {
            "answered"
        };
        world.note(format!(
            "outbox job#{index} event {seq}: {answer:?}, {fate}"
        ));
        answer
    };
    tokio::time::sleep(Duration::from_millis(back)).await;
    if (DUPLICATED..RESPONSE_LOST).contains(&roll) {
        return Err(lost());
    }
    Ok(answer)
}

/// Deliver an old request again, as a slow network might; the origin must
/// answer it from what it stored without changing anything
fn replay(world: &mut World) {
    let Some(envelope) = world.rng.pick(&world.origin.sent).cloned() else {
        return;
    };
    let index = world.job_index(envelope.event.job);
    let seq = envelope.event.seq;
    match world.origin.store.accept_job_event(&envelope) {
        Ok(answer) => world.note(format!("replayed job#{index} event {seq}: {answer:?}")),
        Err(error) => world.violate(format!(
            "the origin refused a replay of job#{index} event {seq}: {error}"
        )),
    }
}
