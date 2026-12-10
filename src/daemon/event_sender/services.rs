//! `SERVICE_EXITED` delivery: one event per service that ended on its own
//!
//! The event goes to the owner like a task callback. It settles once
//! delivered, and a refused delivery settles as failed. A route that can no
//! longer run settles at once, and a retryable failure settles after
//! [`MAX_ATTEMPTS`]. An owner whose T3 thread is archived or deleted is not
//! woken: its event settles as suppressed. No `homebased wait` takes a
//! service id, so no connected wait prints it

use std::future::Future;

use tracing::warn;

use super::scan::{self, Attempt, Budget, Limits, Outbox, Unsettled};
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

/// Each service's due `SERVICE_EXITED` event
#[derive(Clone)]
struct ServiceEvents(AppState);

impl Outbox for ServiceEvents {
    type Key = ServiceId;
    type Item = ServiceRecord;

    const NAME: &'static str = "service event";

    async fn pending(&self) -> Result<Vec<(ServiceId, ServiceRecord)>, AppError> {
        let due = call(&self.0.store, |reply| StoreMsg::PendingServiceEvents {
            reply,
        })
        .await?;
        Ok(due
            .into_iter()
            .map(|record| (record.service.id, record))
            .collect())
    }

    fn position(_: &ServiceRecord) -> u64 {
        // a service owes one event
        0
    }

    fn send(
        &self,
        _: ServiceId,
        record: ServiceRecord,
        budget: Budget,
    ) -> impl Future<Output = Attempt> + Send + 'static {
        let state = self.0.clone();
        async move { deliver(&state, &record, budget).await }
    }
}

/// Send due service events for as long as the daemon runs
pub(crate) async fn run(state: AppState) {
    let changes = StoreChanges::subscribe(&state.store).await;
    let clock = state.clock;
    // an owner that never comes back would keep the event forever, so a
    // wait ends at the limit task callbacks have
    let limits = Limits {
        slots: MAX_SENDERS,
        attempts: MAX_ATTEMPTS,
        wait: THREAD_WAIT_LIMIT,
    };
    scan::run(ServiceEvents(state), changes, clock, limits).await;
}

/// Try the event once; on its last attempt a retryable failure settles it
/// as failed, and once it waited out the limit, so does a wait for the owner
async fn deliver(state: &AppState, record: &ServiceRecord, budget: Budget) -> Attempt {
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
        Some(DeliveryOutcome::Retryable(message)) if budget.last => {
            warn!(service = %id, "service event not delivered after {MAX_ATTEMPTS} attempts: {message}");
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Retryable(message)) => Err(Unsettled::Spent(message)),
        Some(DeliveryOutcome::Deferred(message)) if budget.waited_out => {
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
