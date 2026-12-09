//! Thread watch event delivery, in sequence per watch
//!
//! A connected `homebased wait` on the watch takes each event first; otherwise
//! it goes to the caller like a task callback. An event settles once it is
//! printed or delivered, and a refused delivery settles as failed so the
//! events after it still go out. A route that can no longer run, such as a
//! `codex queue` whose binary is gone, settles at once, and a retryable
//! failure settles after [`MAX_ATTEMPTS`]. An event that asks nothing of the
//! caller (see [`WatchEvent::wakes_caller`]), the caller's own compaction
//! while a delegate or task is still due to wake it, an event whose caller's
//! T3 thread is archived or deleted, and one whose watch ended as
//! `caller_gone` reach only a connected wait, and settle as suppressed otherwise

use std::future::Future;

use tracing::warn;

use super::scan::{self, Attempt, Budget, Limits, Outbox, Unsettled};
use crate::daemon::AppState;
use crate::daemon::actors::callback::{CallbackMsg, deliver_watch_event, resumption};
use crate::daemon::actors::store::StoreChanges;
use crate::daemon::actors::{StoreMsg, SupervisorMsg, call};
use crate::daemon::thread_api::{caller_t3_here, caller_wake_owed};
use crate::error::AppError;
use crate::events::{DeliveryOutcome, THREAD_WAIT_LIMIT};
use crate::thread_watch::{ThreadWatch, WatchEndReason, WatchEvent, WatchId};

const MAX_SENDERS: usize = 8;
/// Retryable failures one event may have before it settles as failed, as in
/// a task's inbox
const MAX_ATTEMPTS: u32 = 3;

/// Each watch's next unsettled event
#[derive(Clone)]
struct WatchEvents(AppState);

impl Outbox for WatchEvents {
    type Key = WatchId;
    type Item = (ThreadWatch, WatchEvent);

    const NAME: &'static str = "watch event";

    async fn pending(&self) -> Result<Vec<(WatchId, Self::Item)>, AppError> {
        let pending = call(&self.0.store, |reply| StoreMsg::PendingWatchEvents {
            reply,
        })
        .await?;
        Ok(pending
            .into_iter()
            .map(|(watch, event)| (watch.id, (watch, event)))
            .collect())
    }

    fn position((_, event): &Self::Item) -> u64 {
        event.seq
    }

    fn send(
        &self,
        _: WatchId,
        (watch, event): Self::Item,
        budget: Budget,
    ) -> impl Future<Output = Attempt> + Send + 'static {
        let state = self.0.clone();
        async move { deliver(&state, &watch, &event, budget).await }
    }
}

/// Send committed watch events for as long as the daemon runs
pub(crate) async fn run(state: AppState) {
    let changes = StoreChanges::subscribe(&state.store).await;
    let clock = state.clock;
    // a caller that never comes back would hold its watch's later events
    // forever, so a wait ends at the limit task callbacks have
    let limits = Limits {
        slots: MAX_SENDERS,
        attempts: MAX_ATTEMPTS,
        wait: THREAD_WAIT_LIMIT,
    };
    scan::run(WatchEvents(state), changes, clock, limits).await;
}

/// Whether delivering an event of `watch` would reach a caller that is put away
///
/// Waking such a caller costs a turn for news nobody reads, and unarchives an
/// archived T3 thread. Its T3 thread lives on this machine, so this reads it as
/// it is now, which covers events that were pending when it was archived or
/// deleted, whatever ended the watch. A watch the scan ended as `caller_gone`
/// counts too, since a caller done and quiet for an hour is still neither. The
/// events stay in the store, where `thread watches` reads them. A watch from
/// before `caller_t3` finds its caller by the session, since an ended watch is
/// never scanned again to learn it
async fn caller_put_away(state: &AppState, watch: &ThreadWatch) -> Result<bool, AppError> {
    let caller_t3 = match watch.caller_t3.clone() {
        Some(thread) => Some(thread),
        None => caller_t3_here(state, watch.caller).await,
    };
    if let Some(thread) = caller_t3 {
        let put_away = tokio::task::spawn_blocking(move || {
            crate::t3::thread_put_away(&crate::t3::T3Env::from_env(), &thread)
        })
        .await
        .map_err(|error| AppError::Internal {
            message: format!("T3 caller lookup join: {error}"),
        })?;
        if put_away == Some(true) {
            return Ok(true);
        }
    }

    let id = watch.id;
    let record = call(&state.store, |reply| StoreMsg::GetWatch { id, reply }).await?;
    Ok(record.is_some_and(|record| record.end_reason == Some(WatchEndReason::CallerGone)))
}

/// Try one event; on its last attempt a retryable failure settles it as
/// failed, and once it waited out the limit, so does a wait for the caller
async fn deliver(
    state: &AppState,
    watch: &ThreadWatch,
    event: &WatchEvent,
    budget: Budget,
) -> Attempt {
    let callback = call(&state.supervisor, |reply| SupervisorMsg::GetCallback {
        reply,
    })
    .await?;
    let settle = |delivery: &'static str| {
        call(&state.store, move |reply| StoreMsg::SettleWatchEvent {
            id: watch.id,
            seq: event.seq,
            delivery: delivery.into(),
            reply,
        })
    };
    // a connected wait prints the line for the agent; waking the thread too would wake it twice
    if state.waiters.hand_off_watch(watch.caller, event).await {
        let _ = callback.cast(CallbackMsg::Delivered {
            thread: watch.caller,
        });
        return Ok(settle("printed").await?);
    }
    if !event.wakes_caller(watch.caller_t3.as_deref()) || caller_put_away(state, watch).await? {
        return Ok(settle("suppressed").await?);
    }
    // a root that compacted while it waits on delegates or tasks resumes when
    // they report, so waking it now spends a turn to learn nothing
    if event.own_compaction(watch.caller_t3.as_deref())
        && caller_wake_owed(state, watch.caller, watch.caller_t3.clone()).await
    {
        return Ok(settle("suppressed").await?);
    }
    // the routes that run `codex queue` check the saved cwd and Codex binary
    // themselves and settle a missing one as permanent; a Claude or T3 route
    // needs neither, so no check runs before the route is chosen
    let resumption = resumption(&state.store, watch.caller).await?;
    match deliver_watch_event(&state.home, watch, event, &callback, resumption).await? {
        Some(DeliveryOutcome::Delivered) => Ok(settle("delivered").await?),
        None => Ok(settle("suppressed").await?),
        Some(DeliveryOutcome::Permanent(message)) => {
            warn!(watch = %watch.id, seq = event.seq, "watch event cannot be delivered: {message}");
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Retryable(message)) if budget.last => {
            warn!(watch = %watch.id, seq = event.seq, "watch event not delivered after {MAX_ATTEMPTS} attempts: {message}");
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Retryable(message)) => Err(Unsettled::Spent(message)),
        Some(DeliveryOutcome::Deferred(message)) if budget.waited_out => {
            warn!(watch = %watch.id, seq = event.seq, "watch event not delivered after waiting {} days for the caller: {message}", THREAD_WAIT_LIMIT.num_days());
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Deferred(message)) => Err(Unsettled::Later(message)),
    }
}
