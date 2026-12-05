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

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;

use chrono::{DateTime, Utc};
use tracing::warn;

use super::{ActiveWorkers, Retry, earliest};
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

/// How an attempt that did not settle its event ended
#[derive(Debug)]
enum Unsettled {
    /// A failure that spends one of the event's attempts
    Retryable(String),
    /// The caller cannot take the event yet, or the daemon could not try
    Later(String),
}

impl From<AppError> for Unsettled {
    fn from(error: AppError) -> Self {
        Self::Later(error.to_string())
    }
}

/// Send committed watch events for as long as the daemon runs
pub(crate) async fn run(state: AppState) {
    let mut retries: HashMap<WatchId, Retry> = HashMap::new();
    // retryable failures of the event each watch is on, by its seq; kept in
    // memory, so a restart grants a fresh budget
    let mut attempts: HashMap<WatchId, (u64, u32)> = HashMap::new();
    // when the event each watch is on was first deferred, by its seq; like a
    // task's wait, the limit counts from there, and a restart starts it over
    let mut waiting: HashMap<WatchId, (u64, DateTime<Utc>)> = HashMap::new();
    let mut workers: ActiveWorkers<WatchId, Attempt> = ActiveWorkers::default();
    let changes = StoreChanges::subscribe(&state.store).await;
    let mut next_retry = None;
    loop {
        tokio::select! {
            () = changes.changed_or(next_retry) => {}
            result = workers.join_next(), if !workers.is_empty() => {
                if let Some((watch, joined)) = result {
                    match joined {
                        Ok((seq, Ok(()))) => {
                            let _ = seq;
                            retries.remove(&watch);
                            attempts.remove(&watch);
                            waiting.remove(&watch);
                        }
                        Ok((seq, Err(unsettled))) => {
                            let error = match unsettled {
                                Unsettled::Retryable(error) => {
                                    let spent = spent(&attempts, watch, seq);
                                    attempts.insert(watch, (seq, spent + 1));
                                    error
                                }
                                Unsettled::Later(error) => {
                                    if waiting.get(&watch).is_none_or(|(on, _)| *on != seq) {
                                        waiting.insert(watch, (seq, state.clock.now()));
                                    }
                                    error
                                }
                            };
                            warn!(%watch, "watch event delivery deferred: {error}");
                            let retry = Retry::after_failure(retries.get(&watch).copied(), Instant::now());
                            retries.insert(watch, retry);
                        }
                        Err(error) => {
                            warn!(%watch, "watch delivery worker exited abnormally: {error}");
                            let retry = Retry::after_failure(retries.get(&watch).copied(), Instant::now());
                            retries.insert(watch, retry);
                        }
                    }
                }
            }
        }
        next_retry = match schedule(&state, &retries, &attempts, &waiting, &mut workers).await {
            Ok(next) => next,
            Err(error) => {
                warn!("watch event scan: {error}");
                Some(Instant::now() + Duration::from_secs(1))
            }
        };
    }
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

/// Retryable failures the event `seq` of `watch` has had
fn spent(attempts: &HashMap<WatchId, (u64, u32)>, watch: WatchId, seq: u64) -> u32 {
    attempts
        .get(&watch)
        .filter(|(on, _)| *on == seq)
        .map_or(0, |(_, spent)| *spent)
}

type Attempt = (u64, Result<(), Unsettled>);

/// Start a sender for each watch with a pending event, and return the
/// earliest time a backing-off one may be tried again
async fn schedule(
    state: &AppState,
    retries: &HashMap<WatchId, Retry>,
    attempts: &HashMap<WatchId, (u64, u32)>,
    waiting: &HashMap<WatchId, (u64, DateTime<Utc>)>,
    workers: &mut ActiveWorkers<WatchId, Attempt>,
) -> Result<Option<Instant>, AppError> {
    let pending = call(&state.store, |reply| StoreMsg::PendingWatchEvents { reply }).await?;
    let mut next_retry = None;
    for (watch, event) in pending {
        if workers.len() >= MAX_SENDERS {
            break;
        }
        let id = watch.id;
        if workers.contains(&id) {
            continue;
        }
        if let Some(until) = retries
            .get(&id)
            .and_then(|retry| retry.waiting_until(Instant::now()))
        {
            next_retry = earliest(next_retry, Some(until));
            continue;
        }
        let last = spent(attempts, id, event.seq) + 1 >= MAX_ATTEMPTS;
        // a caller that never comes back would hold its watch's later events
        // forever, so a wait ends at the limit task callbacks have
        let waited_out = waiting
            .get(&id)
            .filter(|(on, _)| *on == event.seq)
            .is_some_and(|(_, since)| state.clock.now() - *since >= THREAD_WAIT_LIMIT);
        let state = state.clone();
        workers.spawn(id, async move {
            let result = deliver(&state, &watch, &event, last, waited_out).await;
            (event.seq, result)
        });
    }
    Ok(next_retry)
}

/// Try one event; with `last`, a retryable failure settles it as failed, and
/// with `waited_out`, so does a wait for the caller
async fn deliver(
    state: &AppState,
    watch: &ThreadWatch,
    event: &WatchEvent,
    last: bool,
    waited_out: bool,
) -> Result<(), Unsettled> {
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
        Some(DeliveryOutcome::Retryable(message)) if last => {
            warn!(watch = %watch.id, seq = event.seq, "watch event not delivered after {MAX_ATTEMPTS} attempts: {message}");
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Retryable(message)) => Err(Unsettled::Retryable(message)),
        Some(DeliveryOutcome::Deferred(message)) if waited_out => {
            warn!(watch = %watch.id, seq = event.seq, "watch event not delivered after waiting {} days for the caller: {message}", THREAD_WAIT_LIMIT.num_days());
            Ok(settle("failed").await?)
        }
        Some(DeliveryOutcome::Deferred(message)) => Err(Unsettled::Later(message)),
    }
}

#[cfg(test)]
mod tests {
    use super::super::ActiveWorkers;
    use super::Attempt;
    use crate::thread_watch::WatchId;

    #[tokio::test]
    async fn panicked_watch_worker_clears_active_and_returns_id() {
        let id = WatchId::new();
        let mut workers: ActiveWorkers<WatchId, Attempt> = ActiveWorkers::default();
        assert!(workers.spawn(id, async { panic!("watch delivery panic") }));
        assert!(workers.contains(&id));

        let (returned, joined) = workers.join_next().await.unwrap();
        assert_eq!(returned, id);
        assert!(joined.unwrap_err().is_panic());
        assert!(!workers.contains(&id));
        assert_eq!(workers.len(), 0);
    }
}
