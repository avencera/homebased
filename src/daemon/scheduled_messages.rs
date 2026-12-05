//! Direct messages this daemon holds until a set time, and the loop that sends them
//!
//! A scheduled message lives on the sender's daemon. Once due, the loop claims
//! it and sends it through [`message_sender::send`] with [`Timing::Scheduled`],
//! the same path `homebased message send` takes, so its destination is looked
//! up then and a message to the sender's own thread is allowed. Attempts run
//! in a [`JoinSet`] that the loop owns, so stopping the loop stops them; the
//! next start puts any attempt left in flight back in line

use std::time::Duration;

use chrono::Utc;
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use super::AppState;
use super::actors::{StoreMsg, call};
use super::message_sender::{self, Timing};
use crate::domain::API_VERSION;
use crate::error::AppError;
use crate::message::MessageId;
use crate::message::schedule::{
    AttemptOutcome, ScheduleMessageRequest, ScheduledMessage, ScheduledMessageList, ScheduledState,
};

/// How often the loop looks for due messages, which bounds how late one goes out
const POLL_INTERVAL: Duration = Duration::from_secs(1);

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
    let mut attempts = JoinSet::new();
    let mut tick = tokio::time::interval(POLL_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            Some(joined) = attempts.join_next() => {
                if let Err(error) = joined {
                    warn!("scheduled message attempt panicked: {error}");
                }
                continue;
            }
        }
        let due = match call(&state.store, |reply| StoreMsg::ClaimDueScheduledMessages {
            now: Utc::now(),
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
            attempts.spawn(attempt(state.clone(), message));
        }
    }
}

async fn attempt(state: AppState, message: ScheduledMessage) {
    let id = message.id();
    let outcome = match message_sender::send(&state, message.request, Timing::Scheduled).await {
        Ok(response) => AttemptOutcome::Delivered(response),
        Err(error) => AttemptOutcome::Failed(error),
    };
    let settled = call(&state.store, |reply| StoreMsg::SettleScheduledMessage {
        id,
        outcome,
        now: Utc::now(),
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
}
