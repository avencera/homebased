//! `SERVICE_EXITED` delivery: one event per service that ended on its own
//!
//! The event goes to the owner like a task callback. It settles once
//! delivered, and a refused delivery settles as failed. A route that can no
//! longer run settles at once, and a retryable failure settles after
//! [`MAX_ATTEMPTS`]. An owner whose T3 thread is archived or deleted is not
//! woken: its event settles as suppressed. No `homebased wait` takes a
//! service id, so no connected wait prints it

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;

use chrono::{DateTime, Utc};
use tracing::warn;

use super::{ActiveWorkers, Retry, earliest};
use crate::daemon::AppState;
use crate::daemon::actors::callback::{deliver_service_event, resumption};
use crate::daemon::actors::store::StoreChanges;
use crate::daemon::actors::{StoreMsg, SupervisorMsg, call};
use crate::error::AppError;
use crate::events::{DeliveryOutcome, THREAD_WAIT_LIMIT};
use crate::service::{ServiceId, ServiceRecord, TAIL_LINES, exited_payload};

const MAX_SENDERS: usize = 8;
/// Retryable failures an event may have before it settles as failed, as for
/// a watch event
const MAX_ATTEMPTS: u32 = 3;

/// How an attempt that did not settle its event ended
#[derive(Debug)]
enum Unsettled {
    /// A failure that spends one of the event's attempts
    Retryable(String),
    /// The owner cannot take the event yet, or the daemon could not try
    Later(String),
}

impl From<AppError> for Unsettled {
    fn from(error: AppError) -> Self {
        Self::Later(error.to_string())
    }
}

/// What the sender remembers of each pending event, in memory only, so a
/// restart grants a fresh budget
#[derive(Default)]
struct Pending {
    retry: Option<Retry>,
    attempts: u32,
    deferred_since: Option<DateTime<Utc>>,
}

/// Send due service events for as long as the daemon runs
pub(crate) async fn run(state: AppState) {
    let mut pending: HashMap<ServiceId, Pending> = HashMap::new();
    let mut workers: ActiveWorkers<ServiceId, Result<(), Unsettled>> = ActiveWorkers::default();
    let changes = StoreChanges::subscribe(&state.store).await;
    let mut next_retry = None;
    loop {
        tokio::select! {
            () = changes.changed_or(next_retry) => {}
            result = workers.join_next(), if !workers.is_empty() => {
                if let Some((id, joined)) = result {
                    let outcome = match joined {
                        Ok(outcome) => outcome,
                        Err(error) => Err(Unsettled::Later(format!(
                            "service delivery worker exited abnormally: {error}"
                        ))),
                    };
                    record_attempt(&mut pending, id, outcome, state.clock.now());
                }
            }
        }
        next_retry = match schedule(&state, &pending, &mut workers).await {
            Ok(next) => next,
            Err(error) => {
                warn!("service event scan: {error}");
                Some(Instant::now() + Duration::from_secs(1))
            }
        };
    }
}

/// Forget a settled event, or count its failure and back it off
fn record_attempt(
    pending: &mut HashMap<ServiceId, Pending>,
    id: ServiceId,
    result: Result<(), Unsettled>,
    now: DateTime<Utc>,
) {
    let Err(unsettled) = result else {
        pending.remove(&id);
        return;
    };
    let entry = pending.entry(id).or_default();
    let error = match unsettled {
        Unsettled::Retryable(error) => {
            entry.attempts += 1;
            error
        }
        Unsettled::Later(error) => {
            entry.deferred_since.get_or_insert(now);
            error
        }
    };
    warn!(service = %id, "service event delivery deferred: {error}");
    entry.retry = Some(Retry::after_failure(entry.retry, Instant::now()));
}

/// Start a sender for each due event, and return the earliest time a
/// backing-off one may be tried again
async fn schedule(
    state: &AppState,
    pending: &HashMap<ServiceId, Pending>,
    workers: &mut ActiveWorkers<ServiceId, Result<(), Unsettled>>,
) -> Result<Option<Instant>, AppError> {
    let due = call(&state.store, |reply| StoreMsg::PendingServiceEvents {
        reply,
    })
    .await?;
    let mut next_retry = None;
    for record in due {
        if workers.len() >= MAX_SENDERS {
            break;
        }
        let id = record.service.id;
        let memory = pending.get(&id);
        if workers.contains(&id) {
            continue;
        }
        if let Some(until) = memory
            .and_then(|memory| memory.retry)
            .and_then(|retry| retry.waiting_until(Instant::now()))
        {
            next_retry = earliest(next_retry, Some(until));
            continue;
        }
        let last = memory.map_or(0, |memory| memory.attempts) + 1 >= MAX_ATTEMPTS;
        // an owner that never comes back would keep the event forever, so a
        // wait ends at the limit task callbacks have
        let waited_out = memory
            .and_then(|memory| memory.deferred_since)
            .is_some_and(|since| state.clock.now() - since >= THREAD_WAIT_LIMIT);
        let state = state.clone();
        workers.spawn(id, async move {
            deliver(&state, &record, last, waited_out).await
        });
    }
    Ok(next_retry)
}

/// Try the event once; with `last`, a retryable failure settles it as
/// failed, and with `waited_out`, so does a wait for the owner
async fn deliver(
    state: &AppState,
    record: &ServiceRecord,
    last: bool,
    waited_out: bool,
) -> Result<(), Unsettled> {
    let service = &record.service;
    let id = service.id;
    let settle = |delivery: &'static str| {
        call(&state.store, move |reply| StoreMsg::SettleServiceEvent {
            id,
            delivery: delivery.into(),
            reply,
        })
    };
    // a standing service never owes an event, so a due one is a bad row
    let Some(owned) = service.owned() else {
        return Ok(settle("failed").await?);
    };
    if owner_put_away(owned.owner_t3.clone()).await? {
        return Ok(settle("suppressed").await?);
    }
    let Some(ending) = &record.ending else {
        return Ok(settle("failed").await?);
    };

    let paths = state.home.service_paths(id);
    let tail = tokio::task::spawn_blocking(move || paths.read_output(Some(TAIL_LINES)))
        .await
        .map_err(|error| Unsettled::Later(format!("read service log join: {error}")))??;
    let tail = tail.map_or_else(Vec::new, |tail| crate::service::tail_lines(&tail.text));
    let payload = exited_payload(
        state.machine.identity.machine,
        owned.owner,
        record,
        ending,
        &tail,
    );
    let line = format!("HOMEBASED_EVENT {payload}");

    let callback = call(&state.supervisor, |reply| SupervisorMsg::GetCallback {
        reply,
    })
    .await?;
    let resumption = resumption(&state.store, owned.owner).await?;
    match deliver_service_event(&state.home, id, owned, line, &callback, resumption).await? {
        Some(DeliveryOutcome::Delivered) => Ok(settle("delivered").await?),
        None => Ok(settle("suppressed").await?),
        Some(DeliveryOutcome::Permanent(message)) => {
            warn!(service = %id, "service event cannot be delivered: {message}");
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Retryable(message)) if last => {
            warn!(service = %id, "service event not delivered after {MAX_ATTEMPTS} attempts: {message}");
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Retryable(message)) => Err(Unsettled::Retryable(message)),
        Some(DeliveryOutcome::Deferred(message)) if waited_out => {
            warn!(service = %id, "service event not delivered after waiting {} days for the owner: {message}", THREAD_WAIT_LIMIT.num_days());
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Deferred(message)) => Err(Unsettled::Later(message)),
    }
}

/// Whether the owner's T3 thread is archived or deleted, so waking it would
/// cost a turn nobody reads, and unarchive it
async fn owner_put_away(owner_t3: Option<String>) -> Result<bool, AppError> {
    let Some(thread) = owner_t3 else {
        return Ok(false);
    };
    let put_away = tokio::task::spawn_blocking(move || {
        crate::t3::thread_put_away(&crate::t3::T3Env::from_env(), &thread)
    })
    .await
    .map_err(|error| AppError::Internal {
        message: format!("T3 owner lookup join: {error}"),
    })?;
    Ok(put_away == Some(true))
}

#[cfg(test)]
mod tests {
    use super::super::ActiveWorkers;
    use super::Unsettled;
    use crate::service::ServiceId;

    #[tokio::test]
    async fn panicked_service_worker_clears_active_and_returns_id() {
        let id = ServiceId::new();
        let mut workers: ActiveWorkers<ServiceId, Result<(), Unsettled>> = ActiveWorkers::default();
        assert!(workers.spawn(id, async { panic!("service delivery panic") }));
        assert!(workers.contains(&id));

        let (returned, joined) = workers.join_next().await.unwrap();
        assert_eq!(returned, id);
        assert!(joined.unwrap_err().is_panic());
        assert!(!workers.contains(&id));
        assert_eq!(workers.len(), 0);
    }
}
