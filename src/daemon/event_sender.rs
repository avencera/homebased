//! Ordered executor outbox delivery and recovery

pub(crate) mod jobs;
pub(crate) mod peers;
mod scan;
pub(crate) mod services;
pub(crate) mod watches;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::num::NonZeroU64;
use std::time::Duration;

use axum::http::StatusCode;
use ractor::ActorRef;
use serde::Deserialize;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
use tracing::{info, warn};

use self::peers::{Destination, FleetPeers, Peers};
use self::scan::{Attempt, Budget, Limits, Outbox, Unsettled};
use crate::clock::Clock;
use crate::daemon::actors::store::StoreChanges;
use crate::daemon::actors::{StoreMsg, SupervisorMsg, call};
use crate::daemon::cluster::{EventBody, ReceiveEvent};
use crate::domain::{API_VERSION, TaskId};
use crate::error::AppError;
use crate::events::{DeliveryGroup, EventAcceptance, TaskEvent};
use crate::fleet::FleetState;
use crate::fleet::http::ClusterResponse;
use crate::machine::MachineId;

const MAX_TASKS: usize = 8;
const MAX_EVENTS_PER_CYCLE: usize = 32;
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const EVENT_CLEANUP_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);
const EVENT_CLEANUP_CATCHUP_PAUSE: Duration = Duration::from_secs(2);
const EVENT_CLEANUP_MAX_BACKOFF: Duration = Duration::from_secs(15 * 60);

/// Origin route for the cluster event path
pub(crate) const EVENTS_PATH: &str = "/v1/cluster/events";

/// Sends each task's outbox to its origin: this daemon's own inbox for a
/// local origin, and through `peers` for a remote one
#[derive(Clone)]
pub(crate) struct Sender<P> {
    group: DeliveryGroup,
    store: ActorRef<StoreMsg>,
    supervisor: ActorRef<SupervisorMsg>,
    local: MachineId,
    /// `None` while Fleet is disabled
    peers: Option<P>,
}

/// Exponential retry schedule for one key, shared by daemon loops that resend saved work
#[derive(Debug, Clone, Copy)]
pub(super) struct Retry {
    failures: u32,
    next: Instant,
}

impl Retry {
    pub(super) fn after_failure(previous: Option<Self>, now: Instant) -> Self {
        let failures = previous.map_or(0, |retry| retry.failures).saturating_add(1);
        Self {
            failures,
            next: now + backoff(failures),
        }
    }

    pub(super) fn ready(self, now: Instant) -> bool {
        self.next <= now
    }

    /// When this key may be tried again, while that is still after `now`
    ///
    /// A loop sleeps until the earliest of these, so a deadline that already
    /// passed, kept by a key that made no new attempt, must not end its
    /// sleep at once
    pub(super) fn waiting_until(self, now: Instant) -> Option<Instant> {
        (!self.ready(now)).then_some(self.next)
    }
}

/// The earlier of two optional wake times
pub(super) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// In-flight delivery tasks keyed by `K` alongside their `JoinSet`, ensuring
/// both normal completion and `JoinError` (panic or abort) always clear `K`
/// from `active`
pub(super) struct ActiveWorkers<K, O> {
    active: HashSet<K>,
    by_task: HashMap<tokio::task::Id, K>,
    workers: JoinSet<O>,
}

impl<K, O> Default for ActiveWorkers<K, O> {
    fn default() -> Self {
        Self {
            active: HashSet::new(),
            by_task: HashMap::new(),
            workers: JoinSet::new(),
        }
    }
}

impl<K, O> ActiveWorkers<K, O>
where
    K: Eq + std::hash::Hash + Copy,
    O: Send + 'static,
{
    pub(super) fn len(&self) -> usize {
        self.active.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.workers.is_empty()
    }

    pub(super) fn contains(&self, key: &K) -> bool {
        self.active.contains(key)
    }

    pub(super) fn spawn(
        &mut self,
        key: K,
        future: impl std::future::Future<Output = O> + Send + 'static,
    ) -> bool {
        if !self.active.insert(key) {
            return false;
        }
        let handle = self.workers.spawn(future);
        self.by_task.insert(handle.id(), key);
        true
    }

    pub(super) async fn join_next(&mut self) -> Option<(K, Result<O, JoinError>)> {
        let joined = self.workers.join_next_with_id().await?;
        match joined {
            Ok((id, output)) => {
                let key = self.by_task.remove(&id)?;
                self.active.remove(&key);
                Some((key, Ok(output)))
            }
            Err(error) => {
                let key = self.by_task.remove(&error.id())?;
                self.active.remove(&key);
                Some((key, Err(error)))
            }
        }
    }
}

/// How one delivery of a task's outbox ended
#[derive(Debug)]
enum Delivered {
    /// Events went out, or none was pending
    Progress,
    /// The origin could not take the next event now
    Retry(String),
    /// The verified origin has no route for the task, so nothing more is sent
    Orphaned,
}

#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Deserialize)]
struct ErrorDetail {
    code: String,
    input: serde_json::Value,
}

/// Resume pending events at startup, and scan again after each store change,
/// each finished delivery, and each retry time; compact old settled payloads
/// alongside
pub(crate) async fn run(
    store: ActorRef<StoreMsg>,
    supervisor: ActorRef<SupervisorMsg>,
    local: MachineId,
    fleet: FleetState,
    clock: Clock,
) {
    let changes = StoreChanges::subscribe(&store).await;
    let sender = Sender {
        group: DeliveryGroup::Remote,
        store: store.clone(),
        supervisor,
        local,
        peers: fleet.handle().cloned().map(FleetPeers::new),
    };
    // remote discovery can occupy every network worker while local results are ready
    let local_sender = Sender {
        group: DeliveryGroup::Local,
        ..sender.clone()
    };
    let local_changes = StoreChanges::subscribe(&store).await;
    tokio::join!(
        scan::run(sender, changes, clock, Limits::unbudgeted(MAX_TASKS)),
        scan::run(
            local_sender,
            local_changes,
            clock,
            Limits::unbudgeted(MAX_TASKS)
        ),
        clean_up_events(&store),
    );
}

/// Compact old settled event payloads in batches, forever
async fn clean_up_events(store: &ActorRef<StoreMsg>) {
    let mut failures = 0;
    let mut cleanup_at = Instant::now();
    loop {
        tokio::time::sleep_until(cleanup_at).await;
        schedule_event_cleanup(store, &mut cleanup_at, &mut failures).await;
    }
}

async fn schedule_event_cleanup(
    store: &ActorRef<StoreMsg>,
    cleanup_at: &mut Instant,
    failures: &mut u32,
) {
    match call(store, |reply| StoreMsg::CompactOldEventPayloads { reply }).await {
        Ok(batch) => {
            *failures = 0;
            if batch.compacted > 0 {
                info!(
                    compacted = batch.compacted,
                    "compacted old settled task event payloads"
                );
            }
            let pause = if batch.has_more {
                EVENT_CLEANUP_CATCHUP_PAUSE
            } else {
                EVENT_CLEANUP_INTERVAL
            };
            *cleanup_at = Instant::now() + pause;
        }
        Err(error) => {
            *failures = failures.saturating_add(1);
            let delay = event_cleanup_backoff(*failures);
            warn!(%error, ?delay, "event payload cleanup deferred");
            *cleanup_at = Instant::now() + delay;
        }
    }
}

fn event_cleanup_backoff(failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(8);
    Duration::from_secs(5_u64 << shift).min(EVENT_CLEANUP_MAX_BACKOFF)
}

fn backoff(failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(6);
    Duration::from_secs(1_u64 << shift).min(MAX_BACKOFF)
}

impl<P: Peers> Outbox for Sender<P> {
    type Key = TaskId;
    type Item = ();

    const NAME: &'static str = "outbound event";

    async fn pending(&self) -> Result<Vec<(TaskId, ())>, AppError> {
        let tasks = call(&self.store, |reply| StoreMsg::PendingOutboundTasks {
            local: self.local,
            group: self.group,
            reply,
        })
        .await?;
        Ok(tasks.into_iter().map(|task| (task, ())).collect())
    }

    fn position((): &()) -> u64 {
        // a delivery reads the task's first pending event itself
        0
    }

    fn send(
        &self,
        task: TaskId,
        (): (),
        _: Budget,
    ) -> impl Future<Output = Attempt> + Send + 'static {
        let sender = self.clone();
        async move {
            match sender.deliver(task).await {
                Ok(Delivered::Progress | Delivered::Orphaned) => Ok(()),
                Ok(Delivered::Retry(message)) => Err(Unsettled::Later(message)),
                Err(error) => Err(error.into()),
            }
        }
    }
}

impl<P: Peers> Sender<P> {
    /// Send the task's pending events in order, up to [`MAX_EVENTS_PER_CYCLE`]
    async fn deliver(&self, task: TaskId) -> Result<Delivered, AppError> {
        let Some(first_pending) = call(&self.store, |reply| StoreMsg::FirstPendingOutbound {
            id: task,
            reply,
        })
        .await?
        else {
            return Ok(Delivered::Progress);
        };
        let origin = first_pending.event.origin_machine;
        let destination = if origin == self.local {
            None
        } else {
            let Some(peers) = &self.peers else {
                return Ok(Delivered::Retry(
                    "fleet is disabled for remote origin".into(),
                ));
            };
            if !peers.identity_consistent().await {
                return Ok(Delivered::Retry(
                    "local machine identity is duplicated".into(),
                ));
            }
            let destination = peers.connect(origin).await?;
            Some((peers, destination))
        };
        let mut seq = first_pending.event.seq;
        let mut requested = HashSet::new();
        let mut sent = 0;
        while sent < MAX_EVENTS_PER_CYCLE {
            let row = call(&self.store, |reply| StoreMsg::OutboundEventAtOrAfter {
                id: task,
                seq,
                reply,
            })
            .await?;
            let Some(row) = row else {
                return Ok(Delivered::Progress);
            };
            if row.event.seq != seq {
                return Ok(Delivered::Retry(format!(
                    "outbox sequence {seq} is missing"
                )));
            }
            let response = match &destination {
                None => {
                    let result = call(&self.store, |reply| StoreMsg::AcceptInboundEvent {
                        event: Box::new(row.event.clone()),
                        reply,
                    })
                    .await?;
                    if matches!(result, EventAcceptance::Acknowledged { .. }) {
                        self.supervisor
                            .cast(SupervisorMsg::DispatchInbox { id: task })?;
                    }
                    result
                }
                Some((peers, destination)) => {
                    match send_remote(*peers, destination, &row.event).await {
                        RemoteResult::Accepted(result) => result,
                        RemoteResult::Orphaned => {
                            call(&self.store, |reply| StoreMsg::OrphanOutboundRoute {
                                id: task,
                                reply,
                            })
                            .await?;
                            return Ok(Delivered::Orphaned);
                        }
                        RemoteResult::Retry(message) => return Ok(Delivered::Retry(message)),
                    }
                }
            };
            match response {
                EventAcceptance::Acknowledged { seq: ack } if ack == seq.get() => {
                    call(&self.store, |reply| StoreMsg::AcknowledgeOutbound {
                        id: task,
                        seq,
                        reply,
                    })
                    .await?;
                    sent += 1;
                    let Some(next) = seq.get().checked_add(1).and_then(NonZeroU64::new) else {
                        return Ok(Delivered::Progress);
                    };
                    seq = next;
                }
                EventAcceptance::Expected { seq: expected }
                    if expected > 0 && expected <= seq.get() =>
                {
                    if !requested.insert(expected) {
                        return Ok(Delivered::Retry(
                            "origin repeated the same sequence gap".into(),
                        ));
                    }
                    let Some(next) = NonZeroU64::new(expected) else {
                        return Ok(Delivered::Retry("origin requested zero sequence".into()));
                    };
                    seq = next;
                }
                _ => {
                    return Ok(Delivered::Retry(
                        "origin response did not match event sequence".into(),
                    ));
                }
            }
        }
        Ok(Delivered::Progress)
    }
}

enum RemoteResult {
    Accepted(EventAcceptance),
    Orphaned,
    Retry(String),
}

async fn send_remote(
    peers: &impl Peers,
    destination: &Destination,
    event: &TaskEvent,
) -> RemoteResult {
    let request = ReceiveEvent {
        api_version: API_VERSION,
        protocol_version: destination.protocol.0,
        destination_machine: event.origin_machine,
        event: event.clone(),
    };
    let response = match peers.post(destination, EVENTS_PATH, &request).await {
        Ok(response) => response,
        Err(err) => return RemoteResult::Retry(err.to_string()),
    };
    if response.status == StatusCode::OK {
        let body: EventBody = match serde_json::from_slice(&response.body) {
            Ok(body) => body,
            Err(err) => {
                return RemoteResult::Retry(format!("invalid origin acknowledgement: {err}"));
            }
        };
        if body.api_version != API_VERSION {
            return RemoteResult::Retry("origin API response differs".into());
        }
        if body.protocol_version != destination.protocol.0 {
            return RemoteResult::Retry("origin protocol response differs".into());
        }
        return RemoteResult::Accepted(body.result);
    }
    classify_error(peers, destination, event, response).await
}

async fn classify_error(
    peers: &impl Peers,
    destination: &Destination,
    event: &TaskEvent,
    response: ClusterResponse,
) -> RemoteResult {
    let error: ErrorBody = match serde_json::from_slice(&response.body) {
        Ok(error) => error,
        Err(_) => {
            return RemoteResult::Retry(format!("origin returned HTTP {}", response.status));
        }
    };
    if error.error.code == "machine_identity_mismatch" {
        peers.reprobe(destination).await;
        return RemoteResult::Retry("origin address changed identity".into());
    }
    if response.status == StatusCode::NOT_FOUND
        && error.error.code == "route_not_found"
        && error.error.input.get("task") == Some(&serde_json::json!(event.task))
    {
        // only the boot that was asked may say the route is gone; a restarted
        // origin is asked again
        if peers.boot_at(destination, event.origin_machine).await == Some(destination.boot) {
            return RemoteResult::Orphaned;
        }
        peers.reprobe(destination).await;
        return RemoteResult::Retry("origin identity changed during route check".into());
    }
    RemoteResult::Retry(format!(
        "origin returned {}: {}",
        response.status, error.error.code
    ))
}

#[cfg(test)]
mod tests {
    use super::{MAX_BACKOFF, Retry, backoff};
    use std::time::Duration;

    use tokio::time::Instant;

    #[tokio::test]
    async fn panicked_task_worker_clears_active_and_returns_key_for_retry() {
        let task = crate::domain::TaskId::new();
        let mut workers: super::ActiveWorkers<_, u8> = super::ActiveWorkers::default();
        assert!(workers.spawn(task, async { panic!("delivery panic") }));
        assert!(workers.contains(&task));
        assert_eq!(workers.len(), 1);

        let (returned, outcome) = workers.join_next().await.unwrap();
        assert_eq!(returned, task);
        assert!(outcome.unwrap_err().is_panic());
        assert!(!workers.contains(&task));
        assert_eq!(workers.len(), 0);
        // the task can be rescheduled immediately once its slot is freed
        assert!(workers.spawn(task, async { 7 }));
        let (returned, outcome) = workers.join_next().await.unwrap();
        assert_eq!(returned, task);
        assert_eq!(outcome.unwrap(), 7);
    }

    #[test]
    fn retry_delay_is_bounded() {
        assert_eq!(backoff(1), Duration::from_secs(1));
        assert_eq!(backoff(4), Duration::from_secs(8));
        assert_eq!(backoff(u32::MAX), MAX_BACKOFF);
        let now = Instant::now();
        let first = Retry::after_failure(None, now);
        assert!(!first.ready(now));
        assert!(first.ready(now + Duration::from_secs(1)));
        let second = Retry::after_failure(Some(first), now);
        assert!(!second.ready(now + Duration::from_secs(1)));
        assert!(second.ready(now + Duration::from_secs(2)));
    }
}
