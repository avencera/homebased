//! Direct messages that the sender's daemon holds until a set time
//!
//! A scheduled message is an ordinary [`MessageSendRequest`] plus the time to
//! send it. The sender's daemon keeps it and, once it is due, sends it through
//! the same path as `homebased message send`, so the destination is looked up
//! only then: a T3 thread that started a new session in the meantime still
//! gets it. A send that fails in a way a retry can fix is tried again with
//! backoff under the same message UUID, which the receiver deduplicates, until
//! [`RETRY_WINDOW`] after the due time
//!
//! Each message moves through [`ScheduledState`] only by the methods on
//! [`ScheduledMessage`], so a store that loads, applies one, and saves cannot
//! write a transition the model does not allow

use std::time::Duration;

use chrono::{
    DateTime, Days, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, SubsecRound, TimeDelta,
    TimeZone, Utc,
};
use serde::{Deserialize, Serialize};

use super::{MessageId, MessageSendRequest, MessageSendResponse};
use crate::domain::{API_VERSION, ThreadId};
use crate::error::AppError;
use crate::machine::MachineId;

/// How long after its due time a message keeps being retried
pub const RETRY_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

/// Wait before the first retry; each later retry waits twice as long
const FIRST_RETRY: Duration = Duration::from_secs(30);

/// Longest wait between two retries
const MAX_RETRY: Duration = Duration::from_secs(15 * 60);

/// How long an in-flight claim stays owned before it becomes recoverable
///
/// Comfortably longer than a single send attempt's timeout so live sends settle
/// before expiry, while claims stranded by a timed-out store call or failed
/// settlement recover without a daemon restart
pub const CLAIM_LEASE: Duration = Duration::from_secs(5 * 60);

const CLAIM_LEASE_DELTA: TimeDelta = TimeDelta::seconds(5 * 60);

/// Maximum scheduled messages claimed and sent concurrently
pub const MAX_IN_FLIGHT: usize = 8;

/// Body of `POST /v1/messages/schedule`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleMessageRequest {
    /// Public API schema version
    pub api_version: u32,
    /// When the daemon sends the message
    pub deliver_at: DateTime<Utc>,
    /// The message, exactly as `homebased message send` would send it
    pub request: MessageSendRequest,
}

impl ScheduleMessageRequest {
    /// Validate fields that do not depend on the daemon
    ///
    /// # Errors
    ///
    /// `usage` or `message_invalid` for a request [`MessageSendRequest::validate`] refuses
    pub fn validate(&self) -> Result<(), AppError> {
        if self.api_version != API_VERSION {
            return Err(AppError::Usage {
                message: "unsupported API version".into(),
            });
        }
        self.request.validate()
    }
}

/// Response with one scheduled message, from scheduling or cancelling it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledMessageResponse {
    /// Public API schema version
    pub api_version: u32,
    /// The message as the daemon saved it
    pub message: ScheduledMessage,
}

/// Response of `GET /v1/messages/scheduled`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledMessageList {
    /// Public API schema version
    pub api_version: u32,
    /// Messages by due time
    pub messages: Vec<ScheduledMessage>,
}

/// One message the daemon holds until its time, and where it stands
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledMessage {
    /// The message as it will be sent
    pub request: MessageSendRequest,
    /// When the message is due
    pub deliver_at: DateTime<Utc>,
    /// When the daemon accepted it
    pub scheduled_at: DateTime<Utc>,
    /// Where it stands now
    pub state: ScheduledState,
}

/// Where one scheduled message stands
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScheduledState {
    /// Not sent yet; the daemon sends it at `next_attempt_at`
    Waiting {
        /// Send attempts that failed so far
        failed_attempts: u32,
        /// When the next attempt starts
        next_attempt_at: DateTime<Utc>,
        /// Why the latest attempt failed, when one did
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_error: Option<AttemptError>,
    },
    /// An attempt is in flight
    Sending {
        /// This attempt's number, from 1
        attempt: u32,
        /// When it started
        started_at: DateTime<Utc>,
    },
    /// The receiver queued it
    Delivered {
        /// Attempts it took, from 1
        attempts: u32,
        /// When the sender saw the receipt
        delivered_at: DateTime<Utc>,
        /// Machine that queued it
        destination_machine: MachineId,
        /// Thread it was queued to
        destination_thread: ThreadId,
    },
    /// No further attempt will be made
    Failed {
        /// Attempts made, from 1
        attempts: u32,
        /// When the daemon gave up
        failed_at: DateTime<Utc>,
        /// Why the last attempt failed
        error: AttemptError,
    },
    /// Cancelled before it was sent
    Cancelled {
        /// When it was cancelled
        cancelled_at: DateTime<Utc>,
    },
}

impl ScheduledState {
    /// Stable name of this state, as JSON and the CLI show it
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Waiting { .. } => "waiting",
            Self::Sending { .. } => "sending",
            Self::Delivered { .. } => "delivered",
            Self::Failed { .. } => "failed",
            Self::Cancelled { .. } => "cancelled",
        }
    }

    /// Whether the daemon still owes this message an attempt
    #[must_use]
    pub const fn is_open(&self) -> bool {
        matches!(self, Self::Waiting { .. } | Self::Sending { .. })
    }

    /// When the next attempt starts, for a waiting message
    #[must_use]
    pub const fn due_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Waiting {
                next_attempt_at, ..
            } => Some(*next_attempt_at),
            _ => None,
        }
    }

    /// When an in-flight claim expires and may be reclaimed
    #[must_use]
    pub fn claim_expires_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Sending { started_at, .. } => Some(claim_expiry(*started_at)),
            _ => None,
        }
    }

    /// When the fire loop next needs to act on this message: its next attempt
    /// while waiting, or its claim expiry while an attempt is in flight
    #[must_use]
    pub fn next_due_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Waiting {
                next_attempt_at, ..
            } => Some(*next_attempt_at),
            Self::Sending { started_at, .. } => Some(claim_expiry(*started_at)),
            Self::Delivered { .. } | Self::Failed { .. } | Self::Cancelled { .. } => None,
        }
    }
}

/// Error code and text from one failed attempt
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptError {
    /// Stable error code, as the CLI's JSON error envelope gives it
    pub code: String,
    /// Error text
    pub message: String,
}

impl From<&AppError> for AttemptError {
    fn from(error: &AppError) -> Self {
        Self {
            code: error.code().to_owned(),
            message: error.to_string(),
        }
    }
}

/// How one attempt ended, as the fire loop reports it to [`ScheduledMessage::settle`]
#[derive(Debug)]
pub enum AttemptOutcome {
    /// The receiver queued the message
    Delivered(MessageSendResponse),
    /// The attempt failed
    Failed(AppError),
}

impl ScheduledMessage {
    /// A message accepted at `now`, waiting for `deliver_at`
    #[must_use]
    pub fn new(request: ScheduleMessageRequest, now: DateTime<Utc>) -> Self {
        let deliver_at = stored(request.deliver_at);
        Self {
            deliver_at,
            scheduled_at: now,
            state: ScheduledState::Waiting {
                failed_attempts: 0,
                next_attempt_at: deliver_at,
                last_error: None,
            },
            request: request.request,
        }
    }

    /// Stable identity of the message
    #[must_use]
    pub const fn id(&self) -> MessageId {
        self.request.message_id
    }

    /// Whether `request` asks for exactly this message, so a retried schedule
    /// call returns it instead of failing
    #[must_use]
    pub fn same_request(&self, request: &ScheduleMessageRequest) -> bool {
        self.request == request.request && self.deliver_at == stored(request.deliver_at)
    }

    /// Start an attempt, for a waiting message that is due at `now`
    ///
    /// # Errors
    ///
    /// `internal` when the message is not waiting or not due yet
    pub fn claim(&mut self, now: DateTime<Utc>) -> Result<(), AppError> {
        match self.state {
            ScheduledState::Waiting {
                failed_attempts,
                next_attempt_at,
                ..
            } if next_attempt_at <= now => {
                self.state = ScheduledState::Sending {
                    attempt: failed_attempts + 1,
                    started_at: stored(now),
                };
                Ok(())
            }
            _ => Err(AppError::Internal {
                message: format!(
                    "scheduled message {} is {}, not due",
                    self.id(),
                    self.state.name()
                ),
            }),
        }
    }

    /// Record how the in-flight attempt ended
    ///
    /// A failure a retry can fix (see [`super::send_retryable`]) waits for the
    /// next backoff step while that step is inside [`RETRY_WINDOW`]; any other
    /// failure is final
    ///
    /// # Errors
    ///
    /// `internal` when no attempt is in flight
    pub fn settle(&mut self, outcome: AttemptOutcome, now: DateTime<Utc>) -> Result<(), AppError> {
        let ScheduledState::Sending { attempt, .. } = self.state else {
            return Err(AppError::Internal {
                message: format!(
                    "scheduled message {} is {}, not sending",
                    self.id(),
                    self.state.name()
                ),
            });
        };
        self.state = match outcome {
            AttemptOutcome::Delivered(response) => ScheduledState::Delivered {
                attempts: attempt,
                delivered_at: now,
                destination_machine: response.destination_machine,
                destination_thread: response.destination_thread,
            },
            AttemptOutcome::Failed(error) => {
                let retry = if super::send_retryable(&error) {
                    next_retry(attempt, self.deliver_at, now)
                } else {
                    None
                };
                match retry {
                    Some(next_attempt_at) => ScheduledState::Waiting {
                        failed_attempts: attempt,
                        next_attempt_at,
                        last_error: Some(AttemptError::from(&error)),
                    },
                    None => ScheduledState::Failed {
                        attempts: attempt,
                        failed_at: now,
                        error: AttemptError::from(&error),
                    },
                }
            }
        };
        Ok(())
    }

    /// Put an attempt that a daemon stop cut short back in line
    ///
    /// The receiver deduplicates by message UUID, so sending it again cannot
    /// queue it twice. Returns whether the message changed
    pub fn requeue_interrupted(&mut self, now: DateTime<Utc>) -> bool {
        let ScheduledState::Sending { attempt, .. } = self.state else {
            return false;
        };
        self.state = ScheduledState::Waiting {
            failed_attempts: attempt,
            next_attempt_at: stored(now),
            last_error: Some(AttemptError {
                code: "interrupted".into(),
                message: "the daemon stopped while this attempt was in flight".into(),
            }),
        };
        true
    }

    /// Reclaim an in-flight claim whose lease expired without settling
    ///
    /// Inside [`RETRY_WINDOW`] the message returns to waiting at `now` so the
    /// next claim retries it; past the window it fails so a message whose
    /// settlement keeps failing cannot loop indefinitely. Returns whether the
    /// message changed
    pub fn reclaim_expired(&mut self, now: DateTime<Utc>) -> bool {
        let ScheduledState::Sending {
            attempt,
            started_at,
        } = self.state
        else {
            return false;
        };
        if claim_expiry(started_at) > now {
            return false;
        }
        let error = AttemptError {
            code: "claim_expired".into(),
            message: "previous send attempt did not settle before its claim expired".into(),
        };
        let now_stored = stored(now);
        let within_window = TimeDelta::from_std(RETRY_WINDOW)
            .ok()
            .is_some_and(|window| now_stored <= self.deliver_at + window);
        self.state = if within_window {
            ScheduledState::Waiting {
                failed_attempts: attempt,
                next_attempt_at: now_stored,
                last_error: Some(error),
            }
        } else {
            ScheduledState::Failed {
                attempts: attempt,
                failed_at: now,
                error,
            }
        };
        true
    }

    /// Cancel a message that was not sent yet
    ///
    /// Cancelling a cancelled message changes nothing
    ///
    /// # Errors
    ///
    /// `scheduled_message_closed` once an attempt started or the message failed
    pub fn cancel(&mut self, now: DateTime<Utc>) -> Result<(), AppError> {
        match self.state {
            ScheduledState::Waiting { .. } => {
                self.state = ScheduledState::Cancelled { cancelled_at: now };
                Ok(())
            }
            ScheduledState::Cancelled { .. } => Ok(()),
            ScheduledState::Sending { .. }
            | ScheduledState::Delivered { .. }
            | ScheduledState::Failed { .. } => Err(AppError::ScheduledMessageClosed {
                id: self.id(),
                state: self.state.name().to_owned(),
            }),
        }
    }
}

/// `at` as the store's indexed due time keeps it, to the millisecond
///
/// The poll selects rows by that text and [`ScheduledMessage::claim`] checks
/// the decoded time, so the two must agree on every due time
fn stored(at: DateTime<Utc>) -> DateTime<Utc> {
    at.trunc_subsecs(3)
}

fn claim_expiry(started_at: DateTime<Utc>) -> DateTime<Utc> {
    stored(started_at + CLAIM_LEASE_DELTA)
}

/// When the retry after failed attempt number `attempt` starts, or `None`
/// once that is past [`RETRY_WINDOW`] after `deliver_at`
fn next_retry(
    attempt: u32,
    deliver_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    let doublings = attempt.saturating_sub(1).min(16);
    let wait = FIRST_RETRY.saturating_mul(1 << doublings).min(MAX_RETRY);
    let next = stored(now + TimeDelta::from_std(wait).ok()?);
    let deadline = deliver_at + TimeDelta::from_std(RETRY_WINDOW).ok()?;
    (next <= deadline).then_some(next)
}

/// Read `--at` as a time in `now`'s time zone
///
/// Takes RFC 3339 (`2026-12-04T16:30:00-06:00`), a local date and time
/// (`2026-12-04 16:30`, `2026-12-04 4:30 PM`), or a local time alone (`16:30`,
/// `4:30 PM`, `4pm`), which means its next occurrence
///
/// # Errors
///
/// `usage` for text in none of these forms, a local time the zone skips, or a
/// date and time that is not after `now`
pub fn parse_at<Tz: TimeZone>(raw: &str, now: &DateTime<Tz>) -> Result<DateTime<Utc>, AppError> {
    let at = parse_retry_at(raw, now)?;
    if at <= now.with_timezone(&Utc) {
        return Err(AppError::Usage {
            message: format!("--at {raw} is not in the future"),
        });
    }
    Ok(at)
}

/// Read `--at` as [`parse_at`] does, but allow a time that has passed
///
/// An explicit retry of a schedule, under its `--message-id`, must name the
/// time the first attempt asked for, which may have passed while the daemon
/// was busy: the daemon then returns the message it saved, or sends one it
/// never saved at once
///
/// # Errors
///
/// `usage` for text in none of the forms or a local time the zone skips
pub fn parse_retry_at<Tz: TimeZone>(
    raw: &str,
    now: &DateTime<Tz>,
) -> Result<DateTime<Utc>, AppError> {
    let text = raw.trim();
    let at = if let Ok(at) = DateTime::parse_from_rfc3339(text) {
        at.with_timezone(&Utc)
    } else if let Some(naive) = parse_local_date_time(text) {
        local(&now.timezone(), naive, raw)?
    } else if let Some(time) = parse_local_time(text) {
        let today = now.date_naive();
        let at = local(&now.timezone(), today.and_time(time), raw)?;
        if at > now.with_timezone(&Utc) {
            at
        } else {
            let tomorrow = today
                .checked_add_days(Days::new(1))
                .ok_or_else(|| bad_at(raw))?;
            local(&now.timezone(), tomorrow.and_time(time), raw)?
        }
    } else {
        return Err(bad_at(raw));
    };
    Ok(at)
}

/// Read `--in` as a time after `now`
///
/// # Errors
///
/// `usage` for text `humantime` cannot read or a zero duration
pub fn parse_in(raw: &str, now: DateTime<Utc>) -> Result<DateTime<Utc>, AppError> {
    let wait = humantime::parse_duration(raw.trim()).map_err(|error| AppError::Usage {
        message: format!("--in {raw}: {error}; use a duration such as 90s, 20m, or 2h30m"),
    })?;
    if wait.is_zero() {
        return Err(AppError::Usage {
            message: "--in must be longer than zero".into(),
        });
    }
    let wait = TimeDelta::from_std(wait).map_err(|_| AppError::Usage {
        message: format!("--in {raw} is too long"),
    })?;
    now.checked_add_signed(wait).ok_or_else(|| AppError::Usage {
        message: format!("--in {raw} is too long"),
    })
}

const DATE_TIME_FORMATS: [&str; 8] = [
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M",
    "%Y-%m-%d %I:%M:%S %p",
    "%Y-%m-%d %I:%M %p",
    "%Y-%m-%d %I:%M%p",
    "%Y-%m-%d %I%p",
];

const TIME_FORMATS: [&str; 7] = [
    "%H:%M:%S",
    "%H:%M",
    "%I:%M:%S %p",
    "%I:%M %p",
    "%I:%M%p",
    "%I %p",
    "%I%p",
];

fn parse_local_date_time(text: &str) -> Option<NaiveDateTime> {
    let upper = text.to_ascii_uppercase();
    DATE_TIME_FORMATS
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(&upper, format).ok())
        .or_else(|| {
            // chrono needs a minute to build a time from `%I%p`
            let (date, hour) = upper.split_once(' ')?;
            let date = NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
            Some(date.and_time(parse_hour_only(hour.trim())?))
        })
}

fn parse_local_time(text: &str) -> Option<NaiveTime> {
    let upper = text.to_ascii_uppercase();
    TIME_FORMATS
        .iter()
        .find_map(|format| NaiveTime::parse_from_str(&upper, format).ok())
        .or_else(|| parse_hour_only(&upper))
}

/// `4PM` or `4 PM`, which chrono does not parse without a minute
fn parse_hour_only(upper: &str) -> Option<NaiveTime> {
    let (hour, meridiem) = if let Some(hour) = upper.strip_suffix("AM") {
        (hour, 0)
    } else {
        (upper.strip_suffix("PM")?, 12)
    };
    let hour: u32 = hour.trim().parse().ok()?;
    if !(1..=12).contains(&hour) {
        return None;
    }
    NaiveTime::from_hms_opt(hour % 12 + meridiem, 0, 0)
}

fn local<Tz: TimeZone>(
    zone: &Tz,
    naive: NaiveDateTime,
    raw: &str,
) -> Result<DateTime<Utc>, AppError> {
    match zone.from_local_datetime(&naive) {
        LocalResult::Single(at) => Ok(at.with_timezone(&Utc)),
        // a time a fall-back change repeats means its first occurrence
        LocalResult::Ambiguous(first, _) => Ok(first.with_timezone(&Utc)),
        LocalResult::None => Err(AppError::Usage {
            message: format!("--at {raw} is skipped by a clock change in the local time zone"),
        }),
    }
}

fn bad_at(raw: &str) -> AppError {
    AppError::Usage {
        message: format!(
            "--at {raw}: use RFC 3339, a local `YYYY-MM-DD HH:MM`, or a local time such as 16:30 or 4:30pm"
        ),
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, FixedOffset, TimeZone, Utc};
    use uuid::Uuid;

    use super::{
        AttemptOutcome, RETRY_WINDOW, ScheduleMessageRequest, ScheduledMessage, ScheduledState,
        parse_at, parse_in,
    };
    use crate::domain::{API_VERSION, ActiveTurn, ThreadId};
    use crate::error::AppError;
    use crate::machine::MachineId;
    use crate::message::{
        MessageId, MessageReceipt, MessageSendRequest, MessageSendResponse, MessageSourceSelector,
        MessageTarget,
    };

    fn central() -> FixedOffset {
        FixedOffset::west_opt(6 * 3600).expect("offset")
    }

    fn central_now() -> DateTime<FixedOffset> {
        central()
            .with_ymd_and_hms(2026, 12, 4, 15, 0, 0)
            .single()
            .expect("time")
    }

    fn utc(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .expect("rfc 3339")
            .with_timezone(&Utc)
    }

    #[test]
    fn at_reads_each_form_in_the_callers_zone() {
        let now = central_now();
        let cases = [
            ("2026-12-04T22:30:00Z", "2026-12-04T22:30:00Z"),
            ("2026-12-04 16:30", "2026-12-04T22:30:00Z"),
            ("2026-12-05 9:15 am", "2026-12-05T15:15:00Z"),
            ("2026-12-05 9am", "2026-12-05T15:00:00Z"),
            ("4:30 PM", "2026-12-04T22:30:00Z"),
            ("4:30pm", "2026-12-04T22:30:00Z"),
            ("5pm", "2026-12-04T23:00:00Z"),
            ("17:45", "2026-12-04T23:45:00Z"),
            // a time that already passed today means tomorrow
            ("9:00 AM", "2026-12-05T15:00:00Z"),
            ("12am", "2026-12-05T06:00:00Z"),
        ];
        for (raw, expected) in cases {
            assert_eq!(parse_at(raw, &now).expect(raw), utc(expected), "{raw}");
        }
    }

    #[test]
    fn at_refuses_a_past_time_and_unknown_text() {
        let now = central_now();
        for raw in [
            "2026-12-04 14:00",
            "2026-12-04T20:00:00Z",
            "tomorrow",
            "13pm",
        ] {
            let error = parse_at(raw, &now).expect_err(raw);
            assert!(matches!(error, AppError::Usage { .. }), "{raw}: {error}");
        }
    }

    #[test]
    fn in_adds_a_duration_and_refuses_zero() {
        let now = utc("2026-12-04T21:00:00Z");
        assert_eq!(
            parse_in("1h30m", now).expect("duration"),
            utc("2026-12-04T22:30:00Z")
        );
        assert!(parse_in("0s", now).is_err());
        assert!(parse_in("soon", now).is_err());
    }

    fn scheduled(deliver_at: DateTime<Utc>) -> ScheduledMessage {
        let message_id = MessageId::new();
        ScheduledMessage::new(
            ScheduleMessageRequest {
                api_version: API_VERSION,
                deliver_at,
                request: MessageSendRequest {
                    api_version: API_VERSION,
                    message_id,
                    target: MessageTarget::Task {
                        task: crate::domain::TaskId::new(),
                    },
                    source: MessageSourceSelector::Thread {
                        thread: ThreadId(Uuid::now_v7()),
                    },
                    body: "check the run".into(),
                    reply_to: None,
                    conversation_id: message_id.as_uuid(),
                    active_turn: ActiveTurn::Queue,
                },
            },
            deliver_at - chrono::TimeDelta::hours(1),
        )
    }

    fn unavailable(message: &ScheduledMessage) -> AppError {
        AppError::MessageOutcomeUnknown {
            id: message.id(),
            machine: MachineId::new(),
            message: "peer did not answer".into(),
        }
    }

    #[test]
    fn a_message_is_claimed_only_once_due_and_settles_delivered() {
        let due = utc("2026-12-04T22:30:00Z");
        let mut message = scheduled(due);
        assert!(message.claim(due - chrono::TimeDelta::seconds(1)).is_err());
        message.claim(due).expect("due");
        assert!(message.claim(due).is_err(), "an attempt is in flight");
        assert!(matches!(
            message.cancel(due),
            Err(AppError::ScheduledMessageClosed { .. })
        ));

        let machine = MachineId::new();
        let thread = ThreadId(Uuid::now_v7());
        let response = MessageSendResponse {
            api_version: API_VERSION,
            message_id: message.id(),
            destination_machine: machine,
            destination_thread: thread,
            destination_cwd: "/tmp".into(),
            receipt: MessageReceipt {
                api_version: API_VERSION,
                protocol_version: 1,
                message_id: message.id(),
                destination_thread: thread,
                destination_cwd: "/tmp".into(),
                delivered_at: due,
            },
        };
        message
            .settle(AttemptOutcome::Delivered(response), due)
            .expect("settle");
        assert_eq!(
            message.state,
            ScheduledState::Delivered {
                attempts: 1,
                delivered_at: due,
                destination_machine: machine,
                destination_thread: thread,
            }
        );
    }

    #[test]
    fn a_due_time_with_nanoseconds_is_claimable_at_its_stored_millisecond() {
        let due = utc("2026-12-04T22:30:00.248713205Z");
        let mut message = scheduled(due);
        let stored = utc("2026-12-04T22:30:00.248Z");
        assert_eq!(message.deliver_at, stored);
        // the poll's text comparison finds it due here, so the claim must agree
        message
            .claim(utc("2026-12-04T22:30:00.2485Z"))
            .expect("due at its stored millisecond");
    }

    #[test]
    fn a_retryable_failure_backs_off_until_the_window_closes() {
        let due = utc("2026-12-04T22:30:00Z");
        let mut message = scheduled(due);
        message.claim(due).expect("due");
        let error = unavailable(&message);
        message
            .settle(AttemptOutcome::Failed(error), due)
            .expect("settle");
        assert_eq!(
            message.state.due_at(),
            Some(due + chrono::TimeDelta::seconds(30))
        );

        let second = due + chrono::TimeDelta::seconds(30);
        message.claim(second).expect("retry due");
        let error = unavailable(&message);
        message
            .settle(AttemptOutcome::Failed(error), second)
            .expect("settle");
        assert_eq!(
            message.state.due_at(),
            Some(second + chrono::TimeDelta::seconds(60))
        );

        let late = due + chrono::TimeDelta::from_std(RETRY_WINDOW).expect("window");
        message.state = ScheduledState::Sending {
            attempt: 9,
            started_at: late,
        };
        let error = unavailable(&message);
        message
            .settle(AttemptOutcome::Failed(error), late)
            .expect("settle");
        assert!(matches!(
            message.state,
            ScheduledState::Failed { attempts: 9, .. }
        ));
    }

    #[test]
    fn a_busy_daemon_backs_off_instead_of_failing_the_message() {
        let due = utc("2026-12-04T22:30:00Z");
        let mut message = scheduled(due);
        message.claim(due).expect("due");
        message
            .settle(AttemptOutcome::Failed(AppError::DaemonBusy), due)
            .expect("settle");
        let ScheduledState::Waiting {
            failed_attempts: 1,
            next_attempt_at,
            last_error: Some(error),
        } = &message.state
        else {
            panic!("expected waiting, got {:?}", message.state);
        };
        assert_eq!(*next_attempt_at, due + chrono::TimeDelta::seconds(30));
        assert_eq!(error.code, "daemon_busy");
    }

    #[test]
    fn a_permanent_failure_ends_at_once_and_cancel_is_idempotent() {
        let due = utc("2026-12-04T22:30:00Z");
        let mut message = scheduled(due);
        message.claim(due).expect("due");
        message
            .settle(
                AttemptOutcome::Failed(AppError::AgentThreadNotFound {
                    selector: "gone".into(),
                }),
                due,
            )
            .expect("settle");
        let ScheduledState::Failed { error, .. } = &message.state else {
            panic!("expected failed, got {:?}", message.state);
        };
        assert_eq!(error.code, "agent_thread_not_found");

        let mut waiting = scheduled(due);
        waiting.cancel(due).expect("cancel");
        waiting.cancel(due).expect("cancel again");
        assert_eq!(
            waiting.state,
            ScheduledState::Cancelled { cancelled_at: due }
        );
    }

    #[test]
    fn expired_sending_claim_requeues_within_window_and_fails_past_window() {
        let due = utc("2026-12-04T22:30:00Z");
        let lease = chrono::TimeDelta::from_std(super::CLAIM_LEASE).expect("lease");
        let mut message = scheduled(due);
        message.claim(due).expect("claim");
        assert_eq!(message.state.due_at(), None);
        assert_eq!(message.state.claim_expires_at(), Some(due + lease));
        assert_eq!(message.state.next_due_at(), Some(due + lease));

        assert!(!message.reclaim_expired(due + lease - chrono::TimeDelta::seconds(1)));
        assert!(message.reclaim_expired(due + lease));
        assert!(matches!(
            message.state,
            ScheduledState::Waiting {
                failed_attempts: 1,
                next_attempt_at,
                last_error: Some(ref error),
            } if next_attempt_at == due + lease && error.code == "claim_expired"
        ));

        let late = due + chrono::TimeDelta::from_std(RETRY_WINDOW).expect("window");
        message.state = ScheduledState::Sending {
            attempt: 3,
            started_at: late,
        };
        assert!(message.reclaim_expired(late + lease));
        assert!(matches!(
            message.state,
            ScheduledState::Failed {
                attempts: 3,
                ref error,
                ..
            } if error.code == "claim_expired"
        ));
    }
}
