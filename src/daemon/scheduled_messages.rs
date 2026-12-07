//! Direct messages this daemon holds until a set time, and the loop that sends them
//!
//! A scheduled message lives on the sender's daemon. Once due, the loop claims
//! it and sends it through [`message_sender::send`] with [`Timing::Scheduled`],
//! the same path `homebased message send` takes, so its destination is looked
//! up then and a message to the sender's own thread is allowed. Attempts run
//! in a [`JoinSet`] that the loop owns, so stopping the loop stops them; the
//! next start puts any attempt left in flight back in line

use std::collections::HashMap;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use tokio::task::{Id as TaskJoinId, JoinSet};
use tokio::time::Instant;
use tracing::{info, warn};

use super::AppState;
use super::actors::store::{StoreChanges, instant_at};
use super::actors::{StoreMsg, call};
use super::message_sender::{self, Timing};
use crate::domain::API_VERSION;
use crate::error::AppError;
use crate::message::MessageId;
use crate::message::schedule::{
    AttemptOutcome, MAX_IN_FLIGHT, ScheduleMessageRequest, ScheduledMessage, ScheduledMessageList,
    ScheduledState,
};

/// How soon the loop looks again after a store call failed
const RETRY_AFTER: Duration = Duration::from_secs(1);

/// Safety margin before a claim's lease expires during which a late attempt
/// refrains from settling, far exceeding `StoreActor`'s 5s call timeout so a
/// settlement cannot race with a reclaimed attempt
const SETTLE_SAFETY_MARGIN: TimeDelta = TimeDelta::seconds(30);

/// Save a message to send at its time
///
/// The destination is looked up now too, so a wrong machine or thread fails
/// here rather than at the due time. A lookup that a retry could fix, such as
/// a machine that is asleep, does not stop the schedule; the due-time send
/// looks it up again
pub(super) async fn schedule(
    state: &AppState,
    request: ScheduleMessageRequest,
) -> Result<ScheduledMessage, AppError> {
    request.validate()?;
    if let Err(error) = message_sender::resolve_target(state, &request.request.target).await
        && !error.retryable()
    {
        return Err(error);
    }
    call(&state.store, |reply| StoreMsg::ScheduleMessage {
        request,
        now: Utc::now(),
        reply,
    })
    .await
}

/// Scheduled messages by due time
pub(super) async fn list(
    state: &AppState,
    include_closed: bool,
) -> Result<ScheduledMessageList, AppError> {
    let messages = call(&state.store, |reply| StoreMsg::ScheduledMessages {
        include_closed,
        reply,
    })
    .await?;
    Ok(ScheduledMessageList {
        api_version: API_VERSION,
        messages,
    })
}

/// Cancel a scheduled message that was not sent yet
pub(super) async fn cancel(state: &AppState, id: MessageId) -> Result<ScheduledMessage, AppError> {
    call(&state.store, |reply| StoreMsg::CancelScheduledMessage {
        id,
        now: Utc::now(),
        reply,
    })
    .await
}

/// Send each scheduled message once it is due, until the daemon stops
pub(super) async fn run(state: AppState) {
    match call(&state.store, |reply| {
        StoreMsg::RequeueInterruptedScheduledMessages {
            now: Utc::now(),
            reply,
        }
    })
    .await
    {
        Ok(0) => {}
        Ok(requeued) => info!(requeued, "requeued scheduled messages a stop interrupted"),
        Err(error) => warn!("requeue scheduled messages: {error}"),
    }
    let changes = StoreChanges::subscribe(&state.store).await;
    let mut attempts = JoinSet::new();
    let mut in_flight = InFlight::default();
    // the first wait returns at once, so a message that fell due while the
    // daemon was down goes out at start
    let mut next_due: Option<Instant> = None;
    loop {
        let saturated = attempts.len() >= MAX_IN_FLIGHT;
        tokio::select! {
            () = changes.changed_or(next_due), if !saturated => {}
            Some(joined) = attempts.join_next() => {
                in_flight.finish(joined);
                if !saturated {
                    continue;
                }
            }
        }
        // reap finished attempts before checking capacity so freed slots count immediately
        while let Some(joined) = attempts.try_join_next() {
            in_flight.finish(joined);
        }
        let available = MAX_IN_FLIGHT.saturating_sub(attempts.len());
        if available == 0 {
            continue;
        }
        next_due = Some(Instant::now() + RETRY_AFTER);
        let due = match call(&state.store, |reply| StoreMsg::ClaimDueScheduledMessages {
            now: Utc::now(),
            max_claims: available,
            reply,
        })
        .await
        {
            Ok(due) => due,
            Err(error) => {
                warn!("claim due scheduled messages: {error}");
                continue;
            }
        };
        for message in due {
            let id = message.id();
            if in_flight.contains(id) {
                // a previous attempt for this message is still running in this
                // process; skip spawning a duplicate so one blocked delivery
                // cannot multiply on lease expiry and exhaust every slot
                warn!(%id, "skipping duplicate scheduled message claim while prior attempt is still running");
                continue;
            }
            let handle = attempts.spawn(attempt(state.clone(), message));
            in_flight.insert(handle.id(), id);
        }
        // a settled attempt commits, so a retry it schedules wakes this loop
        // to read its new due time; an unsettled claim wakes at its lease expiry
        match call(&state.store, |reply| StoreMsg::NextScheduledMessageDue {
            reply,
        })
        .await
        {
            Ok(due) => next_due = due.map(|at| instant_at(at, Utc::now())),
            Err(error) => warn!("next scheduled message: {error}"),
        }
    }
}

/// Live in-process attempts tracked by tokio task id so a blocked message that
/// outlives its claim lease cannot spawn duplicate tasks and starve other sends
#[derive(Default)]
struct InFlight {
    by_task: HashMap<TaskJoinId, MessageId>,
}

impl InFlight {
    fn contains(&self, id: MessageId) -> bool {
        self.by_task.values().any(|&active| active == id)
    }

    fn insert(&mut self, task: TaskJoinId, id: MessageId) {
        self.by_task.insert(task, id);
    }

    fn finish(&mut self, joined: Result<(TaskJoinId, MessageId), tokio::task::JoinError>) {
        match joined {
            Ok((task, _)) => {
                self.by_task.remove(&task);
            }
            Err(error) => {
                self.by_task.remove(&error.id());
                warn!("scheduled message attempt panicked: {error}");
            }
        }
    }
}

async fn attempt(state: AppState, message: ScheduledMessage) -> (TaskJoinId, MessageId) {
    let task_id = tokio::task::id();
    let id = message.id();
    let claim_expires = message.state.claim_expires_at();
    // let `message_sender::send` finish under its own bounded remote/local
    // timeouts so a blocking local delivery worker is never detached while
    // the message returns to waiting and becomes cancellable
    let outcome = match message_sender::send(&state, message.request, Timing::Scheduled).await {
        Ok(response) => AttemptOutcome::Delivered(response),
        Err(error) => AttemptOutcome::Failed(error),
    };
    let now = Utc::now();
    // skip settling once close to or past lease expiry so a delayed attempt
    // cannot overwrite a newer reclaimed attempt
    if claim_expires.is_some_and(|expires| now + SETTLE_SAFETY_MARGIN >= expires) {
        warn!(%id, "scheduled message claim near or past expiry before settlement");
        return (task_id, id);
    }
    let settled = call(&state.store, |reply| StoreMsg::SettleScheduledMessage {
        id,
        outcome,
        now,
        reply,
    })
    .await;
    match settled {
        Ok(ScheduledMessage {
            state: ScheduledState::Delivered {
                destination_thread, ..
            },
            ..
        }) => info!(%id, thread = %destination_thread, "sent scheduled message"),
        Ok(ScheduledMessage {
            state:
                ScheduledState::Waiting {
                    next_attempt_at,
                    last_error: Some(error),
                    ..
                },
            ..
        }) => warn!(
            %id,
            retry_at = %next_attempt_at,
            "scheduled message attempt failed: {}",
            error.message
        ),
        Ok(ScheduledMessage {
            state: ScheduledState::Failed { error, .. },
            ..
        }) => warn!(%id, "scheduled message failed: {}", error.message),
        Ok(_) => {}
        Err(error) => warn!(%id, "settle scheduled message: {error}"),
    }
    (task_id, id)
}

#[cfg(test)]
mod tests {
    use tokio::task::JoinSet;

    use super::InFlight;
    use crate::message::MessageId;

    #[tokio::test]
    async fn in_flight_prevents_duplicate_spawns_and_cleans_up_on_exit_and_panic() {
        let mut attempts = JoinSet::new();
        let mut in_flight = InFlight::default();
        let blocked = MessageId::new();
        let panicking = MessageId::new();

        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let blocked_handle = attempts.spawn(async move {
            let task = tokio::task::id();
            let _ = release_rx.await;
            (task, blocked)
        });
        in_flight.insert(blocked_handle.id(), blocked);
        assert!(in_flight.contains(blocked));

        // a panicking attempt still cleans up its slot by task id
        let panic_handle = attempts.spawn(async move {
            let _ = panicking;
            panic!("simulated attempt panic");
        });
        in_flight.insert(panic_handle.id(), panicking);
        assert!(in_flight.contains(panicking));

        let joined = attempts.join_next().await.unwrap();
        in_flight.finish(joined);
        assert!(!in_flight.contains(panicking));
        assert!(in_flight.contains(blocked));

        let _ = release_tx.send(());
        let joined = attempts.join_next().await.unwrap();
        in_flight.finish(joined);
        assert!(!in_flight.contains(blocked));
    }
}
