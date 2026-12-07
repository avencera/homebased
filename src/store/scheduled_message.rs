//! Direct messages the daemon holds until a set time
//!
//! Every change loads one [`ScheduledMessage`], applies one of its transition
//! methods, and saves it in the same immediate transaction, so a cancel and the
//! fire loop's claim cannot both win

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::{Store, fmt_time, parse_time};
use crate::error::AppError;
use crate::message::MessageId;
use crate::message::schedule::{
    AttemptOutcome, MAX_IN_FLIGHT, ScheduleMessageRequest, ScheduledMessage,
};

/// Due scheduled messages claimed for this daemon together with the next wake
/// time for remaining waiting rows or non-active claims
#[derive(Debug, Clone)]
pub struct ClaimedScheduledMessages {
    /// Newly claimed messages ready to dispatch
    pub claimed: Vec<ScheduledMessage>,
    /// Earliest wake time for remaining waiting messages or orphaned claims
    pub next_due: Option<DateTime<Utc>>,
}

impl Store {
    /// Save a new scheduled message, or return the one a retry of the same
    /// call saved
    ///
    /// # Errors
    ///
    /// `message_conflict` when the UUID was saved with different content
    pub fn schedule_message(
        &mut self,
        request: ScheduleMessageRequest,
        now: DateTime<Utc>,
    ) -> Result<ScheduledMessage, AppError> {
        request.validate()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = load(&tx, request.request.message_id)? {
            if !existing.same_request(&request) {
                return Err(AppError::MessageConflict { id: existing.id() });
            }
            return Ok(existing);
        }
        let message = ScheduledMessage::new(request, now);
        save(&tx, &message)?;
        tx.commit()?;
        Ok(message)
    }

    /// Scheduled messages by due time; only those still owed an attempt
    /// unless `include_closed`
    ///
    /// # Errors
    ///
    /// `internal` for a row that does not decode
    pub fn scheduled_messages(
        &self,
        include_closed: bool,
    ) -> Result<Vec<ScheduledMessage>, AppError> {
        let sql = if include_closed {
            "SELECT record_json FROM scheduled_messages ORDER BY deliver_at, message_id"
        } else {
            "SELECT record_json FROM scheduled_messages
             WHERE state IN ('waiting', 'sending') ORDER BY deliver_at, message_id"
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        rows.map(|row| decode(&row?)).collect()
    }

    /// Cancel a message that was not sent yet
    ///
    /// # Errors
    ///
    /// `scheduled_message_not_found`, or `scheduled_message_closed` once an
    /// attempt started
    pub fn cancel_scheduled_message(
        &mut self,
        id: MessageId,
        now: DateTime<Utc>,
    ) -> Result<ScheduledMessage, AppError> {
        self.change(id, |message| message.cancel(now))
    }

    /// Reclaim any expired in-flight claims, then move up to the available
    /// concurrency slots of due waiting messages to sending and return them
    ///
    /// # Errors
    ///
    /// `internal` for a row that does not decode
    pub fn claim_due_scheduled_messages(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<Vec<ScheduledMessage>, AppError> {
        Ok(self
            .claim_due_scheduled_messages_limited(now, MAX_IN_FLIGHT, &[])?
            .claimed)
    }

    /// Reclaim expired orphaned claims and claim due waiting messages while
    /// keeping every `active` in-process attempt in `Sending` so it cannot be
    /// cancelled, reclaimed, or double-spawned while still running
    ///
    /// # Errors
    ///
    /// `internal` for a row that does not decode
    pub fn claim_due_scheduled_messages_active(
        &mut self,
        now: DateTime<Utc>,
        active: &[MessageId],
    ) -> Result<ClaimedScheduledMessages, AppError> {
        self.claim_due_scheduled_messages_limited(now, MAX_IN_FLIGHT, active)
    }

    /// Reclaim expired non-active claims and claim due waiting messages up to
    /// `max_in_flight` total concurrent rows, returning the next wake time
    /// excluding `active` and newly claimed rows
    pub(crate) fn claim_due_scheduled_messages_limited(
        &mut self,
        now: DateTime<Utc>,
        max_in_flight: usize,
        active: &[MessageId],
    ) -> Result<ClaimedScheduledMessages, AppError> {
        let local_slots = max_in_flight.saturating_sub(active.len());
        let initial_due = next_scheduled_message_due_on(&self.conn, max_in_flight, active)?;
        // the fire loop asks after every commit, so the write lock waits
        // until a waiting message is due or an orphaned claim expires
        if local_slots == 0 || initial_due.is_none_or(|due| due > now) {
            return Ok(ClaimedScheduledMessages {
                claimed: Vec::new(),
                next_due: initial_due,
            });
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let sending: Vec<String> = {
            // repeating the partial index predicate lets SQLite scan only open rows
            let mut stmt = tx.prepare(
                "SELECT record_json FROM scheduled_messages
                 WHERE state IN ('waiting', 'sending') AND state = 'sending'",
            )?;
            let rows = stmt.query_map([], |row| row.get(0))?;
            rows.collect::<Result<_, _>>()?
        };
        let mut active_sending = 0usize;
        let mut reclaimed_any = false;
        for json in sending {
            let mut message = decode(&json)?;
            if active.contains(&message.id()) {
                // keep live in-process sends in `Sending` so cancellation is
                // refused and no duplicate attempt can start while running
                active_sending += 1;
            } else if message.reclaim_expired(now) {
                save(&tx, &message)?;
                reclaimed_any = true;
            } else {
                active_sending += 1;
            }
        }
        let slots = max_in_flight
            .saturating_sub(active_sending)
            .min(local_slots);
        if slots == 0 {
            // compute the next wake time before committing so a query error
            // rolls back instead of stranding state changes
            let next_due = next_scheduled_message_due_on(&tx, max_in_flight, active)?;
            if reclaimed_any {
                tx.commit()?;
            }
            return Ok(ClaimedScheduledMessages {
                claimed: Vec::new(),
                next_due,
            });
        }
        let fetch_limit = i64::try_from(slots.saturating_add(active.len())).unwrap_or(i64::MAX);
        let due: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT record_json FROM scheduled_messages
                 WHERE due_at IS NOT NULL AND due_at <= ?1
                 ORDER BY due_at, message_id
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![fmt_time(now), fetch_limit], |row| row.get(0))?;
            rows.collect::<Result<_, _>>()?
        };
        let mut claimed = Vec::with_capacity(slots.min(due.len()));
        for json in due {
            if claimed.len() >= slots {
                break;
            }
            let mut message = decode(&json)?;
            if active.contains(&message.id()) {
                continue;
            }
            message.claim(now)?;
            save(&tx, &message)?;
            claimed.push(message);
        }
        let mut post_active = Vec::with_capacity(active.len() + claimed.len());
        post_active.extend_from_slice(active);
        post_active.extend(claimed.iter().map(ScheduledMessage::id));
        // compute next_due inside the transaction before committing so an error
        // rolls back the claim instead of leaving unstarted rows in `Sending`
        let next_due = next_scheduled_message_due_on(&tx, max_in_flight, &post_active)?;
        if reclaimed_any || !claimed.is_empty() {
            tx.commit()?;
        }
        Ok(ClaimedScheduledMessages { claimed, next_due })
    }

    /// When the fire loop next needs to act: the earliest waiting due time or
    /// in-flight claim expiry, or only the earliest claim expiry while all
    /// concurrency slots are occupied
    ///
    /// # Errors
    ///
    /// `internal` for a stored time or row that does not decode
    pub fn next_scheduled_message_due(&self) -> Result<Option<DateTime<Utc>>, AppError> {
        next_scheduled_message_due_on(&self.conn, MAX_IN_FLIGHT, &[])
    }

    /// Record how one in-flight attempt ended
    ///
    /// # Errors
    ///
    /// `scheduled_message_not_found`, or `internal` when no attempt is in flight
    pub fn settle_scheduled_message(
        &mut self,
        id: MessageId,
        outcome: AttemptOutcome,
        now: DateTime<Utc>,
    ) -> Result<ScheduledMessage, AppError> {
        self.change(id, |message| message.settle(outcome, now))
    }

    /// Put attempts that a daemon stop cut short back in line, returning how many
    ///
    /// # Errors
    ///
    /// `internal` for a row that does not decode
    pub fn requeue_interrupted_scheduled_messages(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<usize, AppError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let sending: Vec<String> = {
            let mut stmt =
                tx.prepare("SELECT record_json FROM scheduled_messages WHERE state = 'sending'")?;
            let rows = stmt.query_map([], |row| row.get(0))?;
            rows.collect::<Result<_, _>>()?
        };
        let mut requeued = 0;
        for json in sending {
            let mut message = decode(&json)?;
            if message.requeue_interrupted(now) {
                save(&tx, &message)?;
                requeued += 1;
            }
        }
        tx.commit()?;
        Ok(requeued)
    }

    fn change(
        &mut self,
        id: MessageId,
        apply: impl FnOnce(&mut ScheduledMessage) -> Result<(), AppError>,
    ) -> Result<ScheduledMessage, AppError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut message = load(&tx, id)?.ok_or(AppError::ScheduledMessageNotFound { id })?;
        apply(&mut message)?;
        save(&tx, &message)?;
        tx.commit()?;
        Ok(message)
    }
}

fn load(tx: &Transaction<'_>, id: MessageId) -> Result<Option<ScheduledMessage>, AppError> {
    tx.query_row(
        "SELECT record_json FROM scheduled_messages WHERE message_id = ?1",
        [id.to_string()],
        |row| row.get::<_, String>(0),
    )
    .optional()?
    .map(|json| decode(&json))
    .transpose()
}

fn save(tx: &Transaction<'_>, message: &ScheduledMessage) -> Result<(), AppError> {
    tx.execute(
        "INSERT INTO scheduled_messages (message_id, state, due_at, deliver_at, record_json)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (message_id) DO UPDATE SET
             state = excluded.state, due_at = excluded.due_at, record_json = excluded.record_json",
        params![
            message.id().to_string(),
            message.state.name(),
            message.state.due_at().map(fmt_time),
            fmt_time(message.deliver_at),
            serde_json::to_string(message)?,
        ],
    )?;
    Ok(())
}

fn next_scheduled_message_due_on(
    conn: &Connection,
    max_in_flight: usize,
    active: &[MessageId],
) -> Result<Option<DateTime<Utc>>, AppError> {
    // compare covering-index counts first: because `state = 'waiting'` iff
    // `due_at IS NOT NULL`, equal counts mean zero `sending` rows and avoid
    // table lookups over a waiting backlog
    let open_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM scheduled_messages WHERE state IN ('waiting', 'sending')",
        [],
        |row| row.get(0),
    )?;
    if open_count == 0 {
        return Ok(None);
    }
    let waiting_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM scheduled_messages WHERE due_at IS NOT NULL",
        [],
        |row| row.get(0),
    )?;
    let mut sending_count = 0usize;
    let mut earliest_expiry: Option<DateTime<Utc>> = None;
    if open_count > waiting_count {
        let mut stmt = conn.prepare(
            "SELECT record_json FROM scheduled_messages
             WHERE state IN ('waiting', 'sending') AND state = 'sending'",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        for row in rows {
            let message = decode(&row?)?;
            sending_count += 1;
            // active in-process sends wake the loop via `JoinSet`, not lease
            // expiry, so skip their timestamps to avoid spinning past expiry
            if !active.contains(&message.id())
                && let Some(expires) = message.state.claim_expires_at()
            {
                earliest_expiry = Some(match earliest_expiry {
                    Some(current) => current.min(expires),
                    None => expires,
                });
            }
        }
    }
    if sending_count >= max_in_flight {
        // while all slots are full, waking for past waiting rows would spin
        // until a settlement commits or an orphaned claim expires
        return Ok(earliest_expiry);
    }
    let due: Option<String> = conn.query_row(
        "SELECT MIN(due_at) FROM scheduled_messages WHERE due_at IS NOT NULL",
        [],
        |row| row.get(0),
    )?;
    let waiting_due = due.as_deref().map(parse_time).transpose()?;
    Ok(match (waiting_due, earliest_expiry) {
        (Some(wait), Some(expire)) => Some(wait.min(expire)),
        (wait, expire) => wait.or(expire),
    })
}

fn decode(json: &str) -> Result<ScheduledMessage, AppError> {
    serde_json::from_str(json).map_err(|error| AppError::Internal {
        message: format!("saved scheduled message does not decode: {error}"),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use chrono::{DateTime, TimeDelta, Utc};
    use uuid::Uuid;

    use crate::domain::{API_VERSION, ActiveTurn, ThreadId};
    use crate::error::AppError;
    use crate::message::schedule::{
        AttemptOutcome, CLAIM_LEASE, MAX_IN_FLIGHT, ScheduleMessageRequest, ScheduledMessage,
        ScheduledState,
    };
    use crate::message::{MessageId, MessageSendRequest, MessageSourceSelector, MessageTarget};
    use crate::store::Store;
    use crate::thread_ref::Caller;

    fn reminder(deliver_at: DateTime<Utc>, body: &str) -> ScheduleMessageRequest {
        let message_id = MessageId::new();
        let thread = ThreadId(Uuid::now_v7());
        ScheduleMessageRequest {
            api_version: API_VERSION,
            deliver_at,
            request: MessageSendRequest {
                api_version: API_VERSION,
                message_id,
                target: MessageTarget::Caller {
                    caller: Caller {
                        t3_thread: Some("abc123".into()),
                        session: Some(thread),
                    },
                },
                source: MessageSourceSelector::Thread { thread },
                body: body.into(),
                reply_to: None,
                conversation_id: message_id.as_uuid(),
                active_turn: ActiveTurn::Queue,
            },
        }
    }

    #[test]
    fn scheduled_messages_survive_a_reopen_and_move_through_their_states() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let now: DateTime<Utc> = "2026-12-04T21:00:00Z".parse().unwrap();
        let soon = now + TimeDelta::minutes(5);
        let later = now + TimeDelta::hours(2);

        let mut store = Store::open(&path).unwrap();
        let first = reminder(soon, "check the build");
        let second = reminder(later, "check the deploy");
        let saved = store.schedule_message(first.clone(), now).unwrap();
        assert_eq!(saved.state.due_at(), Some(soon));
        // a retried call returns what it saved; changed content is refused
        assert_eq!(store.schedule_message(first.clone(), now).unwrap(), saved);
        let mut changed = first.clone();
        changed.deliver_at = later;
        assert!(matches!(
            store.schedule_message(changed, now),
            Err(AppError::MessageConflict { .. })
        ));
        store.schedule_message(second.clone(), now).unwrap();

        assert!(store.claim_due_scheduled_messages(now).unwrap().is_empty());
        let claimed = store.claim_due_scheduled_messages(soon).unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id(), first.request.message_id);
        assert!(matches!(
            store.cancel_scheduled_message(first.request.message_id, soon),
            Err(AppError::ScheduledMessageClosed { .. })
        ));
        drop(store);

        // a stop while the first attempt was in flight puts it back in line
        let mut store = Store::open(&path).unwrap();
        assert_eq!(
            store.requeue_interrupted_scheduled_messages(soon).unwrap(),
            1
        );
        let claimed = store.claim_due_scheduled_messages(soon).unwrap();
        assert_eq!(claimed.len(), 1);
        let settled = store
            .settle_scheduled_message(
                first.request.message_id,
                AttemptOutcome::Failed(AppError::AgentThreadNotFound {
                    selector: "gone".into(),
                }),
                soon,
            )
            .unwrap();
        assert!(matches!(
            settled.state,
            ScheduledState::Failed { attempts: 2, .. }
        ));

        let cancelled = store
            .cancel_scheduled_message(second.request.message_id, soon)
            .unwrap();
        assert_eq!(
            cancelled.state,
            ScheduledState::Cancelled { cancelled_at: soon }
        );
        assert!(
            store
                .claim_due_scheduled_messages(later)
                .unwrap()
                .is_empty()
        );

        assert!(store.scheduled_messages(false).unwrap().is_empty());
        let all = store.scheduled_messages(true).unwrap();
        let ids: Vec<_> = all.iter().map(|message| message.id()).collect();
        assert_eq!(ids, [first.request.message_id, second.request.message_id]);
        assert!(matches!(
            store.cancel_scheduled_message(MessageId::new(), soon),
            Err(AppError::ScheduledMessageNotFound { .. })
        ));
    }

    #[test]
    fn an_idle_claim_reads_without_waiting_for_the_write_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let now: DateTime<Utc> = "2026-12-04T21:00:00Z".parse().unwrap();
        let soon = now + TimeDelta::minutes(5);
        let mut store = Store::open(&path).unwrap();
        assert_eq!(store.next_scheduled_message_due().unwrap(), None);
        store
            .schedule_message(reminder(soon, "later"), now)
            .unwrap();
        assert_eq!(store.next_scheduled_message_due().unwrap(), Some(soon));

        // another connection holds the write lock, as a busy worker would
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        store
            .conn
            .busy_timeout(std::time::Duration::from_millis(20))
            .unwrap();
        let changes = store.total_changes();
        assert!(store.claim_due_scheduled_messages(now).unwrap().is_empty());
        assert_eq!(store.total_changes(), changes);
        // a due message does need the lock
        assert!(store.claim_due_scheduled_messages(soon).is_err());

        writer.execute_batch("COMMIT").unwrap();
        let claimed = store.claim_due_scheduled_messages(soon).unwrap();
        assert_eq!(claimed.len(), 1);
        let lease = TimeDelta::from_std(CLAIM_LEASE).unwrap();
        assert_eq!(
            store.next_scheduled_message_due().unwrap(),
            Some(soon + lease)
        );
        // before lease expiry, another claim does not need the write lock
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(store.claim_due_scheduled_messages(soon).unwrap().is_empty());
        writer.execute_batch("COMMIT").unwrap();

        // once settled, no further wakeup is scheduled
        store
            .settle_scheduled_message(
                claimed[0].id(),
                AttemptOutcome::Failed(AppError::AgentThreadNotFound {
                    selector: "gone".into(),
                }),
                soon,
            )
            .unwrap();
        assert_eq!(store.next_scheduled_message_due().unwrap(), None);
    }

    #[test]
    fn stale_sending_claim_recovers_after_lease_expiry_without_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let now: DateTime<Utc> = "2026-12-04T21:00:00Z".parse().unwrap();
        let due = now + TimeDelta::minutes(5);
        let lease = TimeDelta::from_std(CLAIM_LEASE).unwrap();
        let mut store = Store::open(&path).unwrap();

        let request = reminder(due, "recover stale claim");
        let id = request.request.message_id;
        store.schedule_message(request, now).unwrap();

        let first = store.claim_due_scheduled_messages(due).unwrap();
        assert_eq!(first.len(), 1);
        assert!(matches!(
            first[0].state,
            ScheduledState::Sending { attempt: 1, .. }
        ));
        // next due tracks the active claim's expiry even with no waiting rows
        assert_eq!(
            store.next_scheduled_message_due().unwrap(),
            Some(due + lease)
        );

        // simulating a lost claim response or failed settle: before expiry it stays sending
        assert!(
            store
                .claim_due_scheduled_messages(due + lease - TimeDelta::seconds(1))
                .unwrap()
                .is_empty()
        );

        // at lease expiry it is reclaimed and re-claimed automatically during normal operation
        let recovered = store.claim_due_scheduled_messages(due + lease).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].id(), id);
        assert!(matches!(
            recovered[0].state,
            ScheduledState::Sending { attempt: 2, .. }
        ));
        assert_eq!(
            store.next_scheduled_message_due().unwrap(),
            Some(due + lease + lease)
        );
    }

    #[test]
    fn claim_batch_is_bounded_by_concurrency_limit_under_backlog() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let now: DateTime<Utc> = "2026-12-04T21:00:00Z".parse().unwrap();
        let due = now + TimeDelta::minutes(1);
        let lease = TimeDelta::from_std(CLAIM_LEASE).unwrap();
        let mut store = Store::open(&path).unwrap();

        let total = MAX_IN_FLIGHT + 4;
        for index in 0..total {
            store
                .schedule_message(
                    reminder(
                        due + TimeDelta::seconds(i64::try_from(index).unwrap()),
                        &format!("backlog {index}"),
                    ),
                    now,
                )
                .unwrap();
        }
        let all_due = due + TimeDelta::seconds(i64::try_from(total).unwrap());

        let first_batch = store.claim_due_scheduled_messages(all_due).unwrap();
        assert_eq!(first_batch.len(), MAX_IN_FLIGHT);
        // while saturated, next due points to the earliest claim expiry rather than spinning on waiting backlog
        assert_eq!(
            store.next_scheduled_message_due().unwrap(),
            Some(all_due + lease)
        );
        assert!(
            store
                .claim_due_scheduled_messages(all_due)
                .unwrap()
                .is_empty()
        );

        // settling one frees exactly one concurrency slot for the next waiting message
        store
            .settle_scheduled_message(
                first_batch[0].id(),
                AttemptOutcome::Failed(AppError::AgentThreadNotFound {
                    selector: "gone".into(),
                }),
                all_due,
            )
            .unwrap();
        assert!(
            store
                .next_scheduled_message_due()
                .unwrap()
                .is_some_and(|next| next <= all_due)
        );
        let next_batch = store.claim_due_scheduled_messages(all_due).unwrap();
        assert_eq!(next_batch.len(), 1);
    }

    #[test]
    fn active_in_process_sends_stay_sending_and_uncancellable_past_lease_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let now: DateTime<Utc> = "2026-12-04T21:00:00Z".parse().unwrap();
        let first_due = now + TimeDelta::minutes(1);
        let lease = TimeDelta::from_std(CLAIM_LEASE).unwrap();
        let mut store = Store::open(&path).unwrap();

        // MAX_IN_FLIGHT - 1 sends start and stay active in-process past lease expiry
        let active_count = MAX_IN_FLIGHT - 1;
        for index in 0..active_count {
            store
                .schedule_message(
                    reminder(
                        first_due + TimeDelta::seconds(i64::try_from(index).unwrap()),
                        &format!("active send {index}"),
                    ),
                    now,
                )
                .unwrap();
        }
        let claimed_at = first_due + TimeDelta::seconds(i64::try_from(active_count).unwrap());
        let initial = store
            .claim_due_scheduled_messages_active(claimed_at, &[])
            .unwrap();
        assert_eq!(initial.claimed.len(), active_count);
        assert_eq!(initial.next_due, None);
        let active_ids: Vec<MessageId> = initial.claimed.iter().map(ScheduledMessage::id).collect();

        // past lease expiry with no backlog, none of the active rows are reclaimed
        // and next_due stays None so the fire loop does not spin
        let after_expiry = claimed_at + lease + TimeDelta::seconds(5);
        let idle_poll = store
            .claim_due_scheduled_messages_active(after_expiry, &active_ids)
            .unwrap();
        assert!(idle_poll.claimed.is_empty());
        assert_eq!(idle_poll.next_due, None);
        for &id in &active_ids {
            assert!(matches!(
                store.cancel_scheduled_message(id, after_expiry),
                Err(AppError::ScheduledMessageClosed { .. })
            ));
        }

        // when new waiting messages arrive, only the single remaining slot is
        // claimed and all active rows remain uncancellable in Sending
        let mut extra_ids = Vec::new();
        for index in 0..3 {
            let extra = store
                .schedule_message(
                    reminder(
                        after_expiry - TimeDelta::seconds(i64::from(3 - index)),
                        &format!("waiting {index}"),
                    ),
                    now,
                )
                .unwrap();
            extra_ids.push(extra.id());
        }
        let filled = store
            .claim_due_scheduled_messages_active(after_expiry, &active_ids)
            .unwrap();
        assert_eq!(filled.claimed.len(), 1);
        assert_eq!(filled.claimed[0].id(), extra_ids[0]);
        assert_eq!(filled.next_due, None);
        for &id in &active_ids {
            assert!(matches!(
                store.cancel_scheduled_message(id, after_expiry),
                Err(AppError::ScheduledMessageClosed { .. })
            ));
        }

        // once an active task exits without settling (e.g. panic) and leaves the
        // active set, its expired row is reclaimed on the next pass
        let remaining_active: Vec<MessageId> = active_ids[1..]
            .iter()
            .copied()
            .chain(std::iter::once(extra_ids[0]))
            .collect();
        let recovered = store
            .claim_due_scheduled_messages_active(after_expiry, &remaining_active)
            .unwrap();
        assert_eq!(recovered.claimed.len(), 1);
        assert!(matches!(
            store
                .scheduled_messages(false)
                .unwrap()
                .iter()
                .find(|msg| msg.id() == active_ids[0])
                .unwrap()
                .state,
            ScheduledState::Waiting {
                failed_attempts: 1,
                ..
            } | ScheduledState::Sending { attempt: 2, .. }
        ));
    }

    #[test]
    fn claim_rolls_back_when_next_wake_query_fails() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let now = Utc::now();
        let valid_due = now + TimeDelta::seconds(10);
        let later_due = now + TimeDelta::seconds(60);

        let valid = store
            .schedule_message(reminder(valid_due, "valid message"), now)
            .unwrap();
        let corrupt = store
            .schedule_message(reminder(later_due, "corrupt timestamp"), now)
            .unwrap();

        // corrupt the later row's `due_at` so the next-wake parse fails after
        // `valid` would otherwise be moved to `Sending`
        store
            .conn
            .execute(
                "UPDATE scheduled_messages SET due_at = 'not-a-timestamp' WHERE message_id = ?1",
                [corrupt.id().to_string()],
            )
            .unwrap();

        let err = store
            .claim_due_scheduled_messages_active(valid_due + TimeDelta::seconds(1), &[])
            .unwrap_err();
        assert!(matches!(err, AppError::Internal { .. }));

        // `valid` must remain `Waiting`, never stranded in `Sending`
        let saved = store
            .scheduled_messages(false)
            .unwrap()
            .into_iter()
            .find(|msg| msg.id() == valid.id())
            .unwrap();
        assert!(matches!(saved.state, ScheduledState::Waiting { .. }));
    }
}
