//! Ordered job outbox and callback delivery using the existing Fleet and origin senders

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use futures_util::FutureExt;
use ractor::ActorRef;
use serde_json::Value;
use tokio::task::JoinSet;
use tracing::warn;

use super::{Retry, earliest};
use crate::callback::send_check::{SendCheck, SendFailure};
use crate::daemon::AppState;
use crate::daemon::actors::callback::{
    CallbackMsg, JobSend, deliver_job_event, job_event_line, resumption, sleep_hold,
    with_held_events,
};
use crate::daemon::actors::store::StoreChanges;
use crate::daemon::actors::waiter::JobHandoff;
use crate::daemon::actors::{StoreMsg, SupervisorMsg, WaiterRegistry, call};
use crate::daemon::queue_api::{ClusterJobEvent, forward};
use crate::domain::API_VERSION;
use crate::error::AppError;
use crate::events::{DeliveryOutcome, EventAcceptance};
use crate::fleet::http::ClusterClient;
use crate::home::Home;
use crate::queue::delivery::{JobRoute, RoutedJobEvent};
use crate::queue::{JobEvent, JobId};
use crate::store::queue::interface::QueueRequest;
use crate::task_wait::{EventClass, HoldTarget};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Stage {
    Authority,
    Origin,
}

type Key = (Stage, JobId);

/// Most job and stage senders running at once
const SLOTS: usize = 8;

type Worker = (Key, Result<(), AppError>);

/// Senders in flight, one per job and stage and at most [`SLOTS`]
#[derive(Default)]
struct Deliveries {
    active: HashSet<Key>,
    workers: JoinSet<Worker>,
}

impl Deliveries {
    fn has_free_slot(&self) -> bool {
        self.active.len() < SLOTS
    }
}

/// Scan committed events at startup, after each store change, and after
/// each finished sender, with one sender per job and stage
///
/// With every slot busy a store change cannot start a sender, so the loop
/// waits only for a sender to finish; the change's wake stays pending and
/// the scan after that finish reads it
pub(crate) async fn run(state: AppState) {
    let changes = StoreChanges::subscribe(&state.store).await;
    let mut deliveries = Deliveries::default();
    let mut retries: HashMap<Key, Retry> = HashMap::new();
    let mut next_retry = None;
    loop {
        tokio::select! {
            () = changes.changed_or(next_retry), if deliveries.has_free_slot() => {}
            result = deliveries.workers.join_next(), if !deliveries.workers.is_empty() => {
                if let Some(Ok((key, result))) = result {
                    deliveries.active.remove(&key);
                    record_delivery(&mut retries, key, result);
                }
            }
        }
        next_retry = match schedule(&state, &mut deliveries, &retries).await {
            Ok(next) => next,
            Err(error) => {
                warn!("job event scan: {error}");
                Some(Instant::now() + Duration::from_secs(1))
            }
        };
    }
}

/// Clear a finished sender's backoff, or extend it after a failure
fn record_delivery(retries: &mut HashMap<Key, Retry>, key: Key, result: Result<(), AppError>) {
    let Err(error) = result else {
        retries.remove(&key);
        return;
    };
    warn!(job = %key.1, stage = ?key.0, "job event delivery deferred: {error}");
    let retry = Retry::after_failure(retries.get(&key).copied(), Instant::now());
    retries.insert(key, retry);
}

/// Start a sender for each job and stage with a pending event, and return
/// the earliest time a backing-off one may be tried again
async fn schedule(
    state: &AppState,
    deliveries: &mut Deliveries,
    retries: &HashMap<Key, Retry>,
) -> Result<Option<Instant>, AppError> {
    let mut next_retry = None;
    for (stage, route, event) in pending(&state.store, deliveries).await? {
        let key = (stage, event.event.job);
        if !deliveries.has_free_slot() {
            break;
        }
        if deliveries.active.contains(&key) {
            continue;
        }
        if let Some(until) = retries
            .get(&key)
            .and_then(|retry| retry.waiting_until(Instant::now()))
        {
            next_retry = earliest(next_retry, Some(until));
            continue;
        }
        deliveries.active.insert(key);
        let state = state.clone();
        deliveries.workers.spawn(delivery_worker(key, async move {
            match route {
                Some(route) => deliver_origin(&state, route, event).await,
                None => deliver_authority(&state, event).await,
            }
        }));
    }
    Ok(next_retry)
}

type Pending = (Stage, Option<JobRoute>, RoutedJobEvent);

/// Read each job's next pending outbox and inbox event, or nothing without
/// reading the store when every slot is busy
///
/// A busy pass skips the retry times too, which the scan after the next
/// finished sender reads again
async fn pending(
    store: &ActorRef<StoreMsg>,
    deliveries: &Deliveries,
) -> Result<Vec<Pending>, AppError> {
    if !deliveries.has_free_slot() {
        return Ok(Vec::new());
    }
    let outbox = call(store, |reply| StoreMsg::PendingJobOutbox { reply }).await?;
    let inbox = call(store, |reply| StoreMsg::PendingJobInbox { reply }).await?;
    Ok(outbox
        .into_iter()
        .map(|event| (Stage::Authority, None, event))
        .chain(
            inbox
                .into_iter()
                .map(|(route, event)| (Stage::Origin, Some(route), event)),
        )
        .collect())
}

async fn deliver_authority(state: &AppState, event: RoutedJobEvent) -> Result<(), AppError> {
    deliver_authority_with(&state.store, event, &Fleet(state)).await
}

/// Carries a job event from its authority to its origin's inbox
pub(crate) trait OfferJobEvent {
    /// Offer `event` to its origin and return the origin's answer
    fn offer(
        &self,
        event: &RoutedJobEvent,
    ) -> impl std::future::Future<Output = Result<EventAcceptance, AppError>> + Send;
}

/// The daemon's own inbox for a local origin, and Fleet for a remote one
struct Fleet<'a>(&'a AppState);

impl OfferJobEvent for Fleet<'_> {
    async fn offer(&self, event: &RoutedJobEvent) -> Result<EventAcceptance, AppError> {
        let state = self.0;
        if event.origin == state.machine.identity.machine {
            call(&state.store, |reply| StoreMsg::AcceptJobEvent {
                event: Box::new(event.clone()),
                reply,
            })
            .await
        } else {
            send_to_origin(state, event).await
        }
    }
}

/// Offer a job's next unacknowledged event to its origin and acknowledge
/// each event the origin accepted, catching up on the later ones it holds
///
/// `origin` carries one event to the origin's inbox and returns its answer.
/// An origin behind the event names the sequence it expects, which is sent
/// first; an answer for any other sequence fails the delivery for a retry
pub(crate) async fn deliver_authority_with(
    store: &ActorRef<StoreMsg>,
    mut event: RoutedJobEvent,
    origin: &impl OfferJobEvent,
) -> Result<(), AppError> {
    let original = event.event.seq;
    let job = event.event.job;
    let mut requested = HashSet::new();
    for _ in 0..32 {
        match origin.offer(&event).await? {
            EventAcceptance::Acknowledged { seq } if seq == event.event.seq => {
                call(store, |reply| StoreMsg::AckJobEvent { job, seq, reply }).await?;
                if seq == original {
                    return Ok(());
                }
                event.event = stored_event(store, job, seq + 1).await?;
            }
            EventAcceptance::Expected { seq }
                if seq > 0 && seq <= event.event.seq && requested.insert(seq) =>
            {
                event.event = stored_event(store, job, seq).await?;
            }
            _ => {
                return Err(AppError::Usage {
                    message: "job event acknowledgement sequence differs".into(),
                });
            }
        }
    }
    Err(AppError::DaemonBusy)
}

/// Offer one event to a remote origin over Fleet and read its acceptance
async fn send_to_origin(
    state: &AppState,
    event: &RoutedJobEvent,
) -> Result<EventAcceptance, AppError> {
    #[derive(serde::Deserialize)]
    struct Ack {
        api_version: u32,
        protocol_version: u32,
        result: EventAcceptance,
    }

    let fleet = state
        .fleet
        .handle()
        .ok_or_else(|| AppError::MachineNotFound {
            machine: event.origin.to_string(),
        })?;
    let destination = fleet.connect_rediscovering(event.origin).await?;
    let body = ClusterJobEvent {
        api_version: API_VERSION,
        protocol_version: destination.protocol.0,
        destination_machine: event.origin,
        event: event.clone(),
    };
    let response = ClusterClient::default()
        .post_json(&destination.address, "/v1/cluster/job-events", &body)
        .await
        .map_err(|error| AppError::MachineUnavailable {
            machine: event.origin,
            message: error.to_string(),
        })?;
    if !response.status.is_success() {
        return Err(crate::client::map_error(response.status, &response.body));
    }
    let ack: Ack = serde_json::from_slice(&response.body)?;
    if ack.api_version != API_VERSION || ack.protocol_version != destination.protocol.0 {
        return Err(AppError::Usage {
            message: "job event acknowledgement version differs".into(),
        });
    }
    Ok(ack.result)
}

async fn stored_event(
    store: &ActorRef<StoreMsg>,
    job: JobId,
    seq: u64,
) -> Result<JobEvent, AppError> {
    call(store, |reply| StoreMsg::QueueEvents { job, reply })
        .await?
        .into_iter()
        .find(|event| event.seq == seq)
        .ok_or_else(|| AppError::Internal {
            message: format!("job {job} has no event {seq}"),
        })
}

async fn deliver_origin(
    state: &AppState,
    route: JobRoute,
    event: RoutedJobEvent,
) -> Result<(), AppError> {
    let before_send = if event.event.event.is_suppressible_notice() {
        // a later event that ends the run settles the notice here, so an
        // offline authority never holds a received final event behind it
        let job = route.job;
        let seq = event.event.seq;
        let overtaken = call(&state.store, |reply| StoreMsg::JobNoticeOvertaken {
            job,
            seq,
            reply,
        })
        .await?;
        // otherwise the authority owns the episode and the silence, including
        // when the origin was offline
        if overtaken || !notice_current(state, &route, event.event.seq).await? {
            return call(&state.store, |reply| StoreMsg::SuppressJobNotice {
                job: route.job,
                seq: event.event.seq,
                reply,
            })
            .await;
        }
        let state = state.clone();
        let route = route.clone();
        let seq = event.event.seq;
        let runtime = tokio::runtime::Handle::current();
        let check: SendCheck =
            Arc::new(
                move || match runtime.block_on(notice_current(&state, &route, seq)) {
                    Ok(true) => Ok(()),
                    Ok(false) => Err(SendFailure::Suppressed),
                    Err(error) => Err(SendFailure::Failed(error.to_string())),
                },
            );
        Some(check)
    } else {
        None
    };
    let callback = call(&state.supervisor, |reply| SupervisorMsg::GetCallback {
        reply,
    })
    .await?;
    let origin = JobOrigin {
        store: &state.store,
        home: &state.home,
        callback: &callback,
        waiters: &state.waiters,
    };
    let notice = event.event.event.is_suppressible_notice();
    let seq = event.event.seq;
    // an unanswered check leaves the notice to normal delivery, whose own
    // check settles it
    let route_ref = &route;
    let current = || async move {
        if notice {
            notice_current(state, route_ref, seq).await.ok()
        } else {
            Some(true)
        }
    };
    origin
        .deliver(&route, &event.event, before_send, current)
        .await
}

/// What delivering a job event to its origin thread uses besides the event
pub(crate) struct JobOrigin<'a> {
    /// Store holding the job's inbox and sleep holds
    pub(crate) store: &'a ActorRef<StoreMsg>,
    /// Home of the job's delivery evidence
    pub(crate) home: &'a Home,
    /// Callback actor that wakes threads
    pub(crate) callback: &'a ActorRef<CallbackMsg>,
    /// Connected `homebased wait` streams, which take events first
    pub(crate) waiters: &'a WaiterRegistry,
}

impl JobOrigin<'_> {
    /// Deliver one job event to its thread and settle it
    ///
    /// A connected wait stream prints it first. Otherwise an event the job's
    /// sleep hold keeps settles into it without waking the thread, and any
    /// other event wakes it, the final one listing the held events.
    /// `current` answers whether a blocked or GPU idle notice still stands
    pub(crate) async fn deliver<F>(
        &self,
        route: &JobRoute,
        event: &JobEvent,
        before_send: Option<SendCheck>,
        current: impl Fn() -> F,
    ) -> Result<(), AppError>
    where
        F: std::future::Future<Output = Option<bool>>,
    {
        let class = EventClass::job(event.event, event.gpu_idle.as_ref());
        let hold = sleep_hold(self.store, route.thread, HoldTarget::Job(route.job)).await?;
        let mut line = job_event_line(route, event)?;
        if let Some(held) = hold.as_ref().and_then(|hold| hold.listed_on_final())
            && class.is_final()
        {
            line = with_held_events(&line, held)?;
        }
        let notice = event.event.is_suppressible_notice();
        let seq = event.seq;
        // a connected `homebased wait` stream prints the line for the agent that
        // armed it; waking the thread as well would wake the agent twice
        match self
            .waiters
            .hand_off_job(route.thread, event, &line, current)
            .await
        {
            JobHandoff::Printed => {
                let _ = self.callback.cast(CallbackMsg::Delivered {
                    thread: route.thread,
                });
                let delivered = Some(DeliveryOutcome::Delivered);
                return settle_callback(self.store, route.job, seq, delivered).await;
            }
            JobHandoff::Obsolete if notice => {
                return settle_callback(self.store, route.job, seq, None).await;
            }
            JobHandoff::Obsolete | JobHandoff::Declined => {}
        }
        if hold.as_ref().is_some_and(|hold| hold.holds(class)) {
            // the sleeping thread reads it on the final event instead
            let job = route.job;
            return call(self.store, |reply| StoreMsg::HoldJobEvent {
                job,
                seq,
                reply,
            })
            .await;
        }
        let send = JobSend {
            before_send,
            resumption: resumption(self.store, route.thread).await?,
        };
        let outcome = deliver_job_event(self.home, route, line, event, self.callback, send).await?;
        settle_callback(self.store, route.job, seq, outcome).await
    }
}

/// Settle delivered or suppressed callbacks without removing numbered payloads
pub(crate) async fn settle_callback(
    store: &ActorRef<StoreMsg>,
    job: JobId,
    seq: u64,
    outcome: Option<DeliveryOutcome>,
) -> Result<(), AppError> {
    match outcome {
        Some(DeliveryOutcome::Delivered) => {
            call(store, |reply| StoreMsg::SettleJobEvent { job, seq, reply }).await
        }
        None => {
            call(store, |reply| StoreMsg::SuppressJobNotice {
                job,
                seq,
                reply,
            })
            .await
        }
        Some(
            DeliveryOutcome::Retryable(message)
            | DeliveryOutcome::Deferred(message)
            | DeliveryOutcome::Permanent(message),
        ) => Err(AppError::Internal { message }),
    }
}

async fn notice_current(state: &AppState, route: &JobRoute, seq: u64) -> Result<bool, AppError> {
    let value = forward(
        state,
        route.authority,
        QueueRequest::NoticeCurrent {
            job: route.job,
            seq,
        },
    )
    .await?;
    value
        .get("current")
        .and_then(Value::as_bool)
        .ok_or_else(|| AppError::Internal {
            message: "notice eligibility response has no boolean current field".into(),
        })
}

async fn delivery_worker(
    key: Key,
    delivery: impl std::future::Future<Output = Result<(), AppError>>,
) -> Worker {
    let result = std::panic::AssertUnwindSafe(delivery)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| {
            Err(AppError::Internal {
                message: "job delivery worker panicked".into(),
            })
        });
    (key, result)
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn panicked_job_worker_returns_its_key_for_retry() {
        let key = (super::Stage::Origin, crate::queue::JobId::new());
        let mut workers = tokio::task::JoinSet::new();
        workers.spawn(super::delivery_worker(key, async {
            panic!("delivery panic")
        }));
        let (returned, result) = workers.join_next().await.unwrap().unwrap();
        assert_eq!(returned, key);
        assert!(result.is_err());
    }

    /// Counts the store reads a scan makes and answers each with nothing
    struct CountingStore(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    impl ractor::Actor for CountingStore {
        type Msg = crate::daemon::actors::StoreMsg;
        type State = ();
        type Arguments = ();

        async fn pre_start(
            &self,
            _: ractor::ActorRef<Self::Msg>,
            (): (),
        ) -> Result<(), ractor::ActorProcessingErr> {
            Ok(())
        }

        async fn handle(
            &self,
            _: ractor::ActorRef<Self::Msg>,
            message: Self::Msg,
            (): &mut (),
        ) -> Result<(), ractor::ActorProcessingErr> {
            use crate::daemon::actors::StoreMsg;
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match message {
                StoreMsg::PendingJobOutbox { reply } => drop(reply.send(Ok(Vec::new()))),
                StoreMsg::PendingJobInbox { reply } => drop(reply.send(Ok(Vec::new()))),
                _ => {}
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn busy_slots_skip_the_store_scan() {
        let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (store, handle) = ractor::Actor::spawn(None, CountingStore(reads.clone()), ())
            .await
            .unwrap();
        let mut deliveries = super::Deliveries::default();

        super::pending(&store, &deliveries).await.unwrap();
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 2);

        for _ in 0..super::SLOTS {
            deliveries
                .active
                .insert((super::Stage::Authority, crate::queue::JobId::new()));
        }
        let pending = super::pending(&store, &deliveries).await.unwrap();
        assert!(pending.is_empty());
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 2);

        store.stop(None);
        handle.await.unwrap();
    }
}
