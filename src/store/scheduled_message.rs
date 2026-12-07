//! Direct messages the daemon holds until a set time
//!
//! Every change loads one [`ScheduledMessage`], applies one of its transition
//! methods, and saves it in the same immediate transaction, so a cancel and the
//! fire loop's claim cannot both win

use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use super::{Store, fmt_time, parse_time};
use crate::error::AppError;
use crate::message::MessageId;
use crate::message::schedule::{AttemptOutcome, ScheduleMessageRequest, ScheduledMessage};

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

    /// Move every waiting message due by `now` to sending and return them
    ///
    /// # Errors
    ///
    /// `internal` for a row that does not decode
    pub fn claim_due_scheduled_messages(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<Vec<ScheduledMessage>, AppError> {
        // the fire loop asks after every commit, so the write lock waits
        // until a message is due
        if self
            .next_scheduled_message_due()?
            .is_none_or(|due| due > now)
        {
            return Ok(Vec::new());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let due: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT record_json FROM scheduled_messages
                 WHERE due_at IS NOT NULL AND due_at <= ?1 ORDER BY due_at",
            )?;
            let rows = stmt.query_map([fmt_time(now)], |row| row.get(0))?;
            rows.collect::<Result<_, _>>()?
        };
        if due.is_empty() {
            return Ok(Vec::new());
        }
        let mut claimed = Vec::with_capacity(due.len());
        for json in due {
            let mut message = decode(&json)?;
            message.claim(now)?;
            save(&tx, &message)?;
            claimed.push(message);
        }
        tx.commit()?;
        Ok(claimed)
    }

    /// When the earliest waiting message's next attempt is due, or `None`
    /// when none waits
    ///
    /// # Errors
    ///
    /// `internal` for a stored time that does not parse
    pub fn next_scheduled_message_due(&self) -> Result<Option<DateTime<Utc>>, AppError> {
        let due: Option<String> = self.conn.query_row(
            "SELECT MIN(due_at) FROM scheduled_messages WHERE due_at IS NOT NULL",
            [],
            |row| row.get(0),
        )?;
        due.as_deref().map(parse_time).transpose()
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
    use crate::message::schedule::{AttemptOutcome, ScheduleMessageRequest, ScheduledState};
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
        assert_eq!(store.claim_due_scheduled_messages(soon).unwrap().len(), 1);
        assert_eq!(store.next_scheduled_message_due().unwrap(), None);
    }
}
