//! Held origin routes, their dependencies, and the terminal outcomes that release them
//!
//! A task's outcome is saved on its origin route in the same transaction that
//! accepts its terminal event, or that ends a held route before launch, so the
//! dependency release reads one durable value after any restart

use std::num::NonZeroU64;
use std::path::Path;

use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::Store;
use super::chain::{chain_of_on, end_chain_on};
use crate::callback::{UnlaunchedEnding, unlaunched_event};
use crate::dependency::{
    Dependencies, Dependency, DependencyId, DependencyLookup, DependencyOutcome, DependencyState,
    HeldCancellation, ReleaseRule, TaskOutcome,
};
use crate::domain::{CallbackStatus, ProcessStatus, TaskId};
use crate::error::AppError;
use crate::events::{DeliveryState, EventPayload, TaskEvent};
use crate::machine::MachineId;
use crate::machine_wait::CoalesceKey;
use crate::queue::delivery::{HeldJobEnding, JobRoute, JobSubmission, RoutedJobEvent};
use crate::queue::{JobId, Priority, QueueError};
use crate::submission::{
    DependentRoute, HeldPhase, OriginRoute, PreAcceptanceRejection, SubmissionState,
};
use crate::waiting::ChainState;

fn decode_route(json: &str) -> Result<OriginRoute, AppError> {
    let route: OriginRoute = serde_json::from_str(json)?;
    route.validate().map_err(|error| AppError::Internal {
        message: format!("invalid saved origin route: {error}"),
    })?;
    Ok(route)
}

fn decode_after(json: Option<&str>) -> Result<Option<Dependencies>, AppError> {
    Ok(json.map(serde_json::from_str).transpose()?)
}

/// Read one route and its dependencies inside the caller's transaction
pub(super) fn dependent_route_on(
    conn: &Connection,
    task: TaskId,
) -> Result<Option<(OriginRoute, Option<Dependencies>)>, AppError> {
    let saved: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT route_json,after_json FROM origin_routes WHERE task_id=?1",
            [task.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((route_json, after_json)) = saved else {
        return Ok(None);
    };
    let route = decode_route(&route_json)?;
    if route.task != task {
        return Err(AppError::ClusterTaskConflict { task });
    }
    Ok(Some((route, decode_after(after_json.as_deref())?)))
}

fn save_route_on(conn: &Connection, route: &OriginRoute) -> Result<(), AppError> {
    route.validate().map_err(|error| AppError::Internal {
        message: format!("invalid held route transition: {error}"),
    })?;
    conn.execute(
        "UPDATE origin_routes SET route_json=?1 WHERE task_id=?2",
        params![serde_json::to_string(route)?, route.task.to_string()],
    )?;
    Ok(())
}

/// How a newer route with the same coalesce key and execution machine affects a
/// waiting route about to launch
enum CoalescedSuperseder {
    /// No newer non-rejected route exists; the waiting route may launch
    None,
    /// A newer route is still awaiting its first executor decision (`Waiting`
    /// or `Launching` from `hold_and_send`); defer without launching or
    /// cancelling until it resolves
    Pending,
    /// A newer route was definitively accepted; cancel the older route atomically
    Confirmed(TaskId),
}

enum HeldLaunch<'a> {
    Begin,
    Refuse(&'a str),
}

/// Cancel older waiting routes with the same coalesce key and execution machine
/// inside the transaction that inserts an already-admitted held replacement
pub(super) fn supersede_coalesced_waiting_on(
    conn: &Connection,
    tasks_dir: &Path,
    key: &CoalesceKey,
    execution_machine: MachineId,
    by: TaskId,
) -> Result<Vec<TaskId>, AppError> {
    let mut statement = conn.prepare(
        "SELECT route_json FROM origin_routes
         WHERE coalesce_key = ?1 AND task_id < ?2 AND json_valid(route_json)
           AND json_extract(route_json, '$.execution_machine') = ?3
           AND json_extract(route_json, '$.submission.type') = 'held'
           AND json_extract(route_json, '$.submission.phase.type') = 'waiting'
         ORDER BY task_id",
    )?;
    let rows = statement
        .query_map(
            params![key.as_str(), by.to_string(), execution_machine.to_string()],
            |row| row.get::<_, String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let cause = HeldCancellation::Superseded { by };
    let mut superseded = Vec::with_capacity(rows.len());
    for json in rows {
        let mut route = decode_route(&json)?;
        route.submission = SubmissionState::Held {
            phase: HeldPhase::Cancelled { cause },
        };
        append_unlaunched_event_on(
            conn,
            tasks_dir,
            &mut route,
            UnlaunchedEnding::Cancelled(cause),
        )?;
        superseded.push(route.task);
    }
    Ok(superseded)
}

/// Whether `task` still waits on at least one unfinished dependency
///
/// Only routes already admitted by the origin hold on pending dependencies;
/// `hold_and_send` only runs when every dependency already succeeded
fn waiting_on_dependencies_on(conn: &Connection, task: TaskId) -> Result<bool, AppError> {
    let Some((_, Some(after))) = dependent_route_on(conn, task)? else {
        return Ok(false);
    };
    for &id in after.ids() {
        let pending = if let Some(state) = task_dependency_state_on(conn, id.as_task())? {
            matches!(state, DependencyState::Pending)
        } else if let Some(state) = job_dependency_state_on(conn, id.as_job())? {
            matches!(state, DependencyState::Pending)
        } else {
            false
        };
        if pending {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Inspect the newest non-rejected route with the same coalesce key and
/// execution machine to decide whether `route` may launch, must defer, or is
/// superseded
///
/// A route that the executor rejected was never accepted and must not cancel
/// older valid waiting work; one still awaiting its executor decision defers
/// `route` so neither double-launch nor premature cancellation can happen
fn superseding_coalesced_task_on(
    conn: &Connection,
    route: &OriginRoute,
) -> Result<CoalescedSuperseder, AppError> {
    let key: Option<String> = conn
        .query_row(
            "SELECT coalesce_key FROM origin_routes WHERE task_id = ?1",
            [route.task.to_string()],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let Some(key) = key else {
        return Ok(CoalescedSuperseder::None);
    };
    let newer: Option<(String, String)> = conn
        .query_row(
            "SELECT task_id, route_json FROM origin_routes
             WHERE coalesce_key = ?1 AND task_id > ?2 AND json_valid(route_json)
               AND json_extract(route_json, '$.execution_machine') = ?3
               AND json_extract(route_json, '$.submission.type') <> 'rejected'
             ORDER BY task_id DESC
             LIMIT 1",
            params![
                key,
                route.task.to_string(),
                route.execution_machine.to_string()
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((task, route_json)) = newer else {
        return Ok(CoalescedSuperseder::None);
    };
    let by: TaskId = task.parse().map_err(|_| AppError::Internal {
        message: format!("invalid task id {task} in origin routes"),
    })?;
    let newer_route = decode_route(&route_json)?;
    match newer_route.submission {
        SubmissionState::Rejected { .. } => Ok(CoalescedSuperseder::None),
        SubmissionState::Held {
            phase: HeldPhase::Waiting,
        } => {
            // new submits with pending dependencies supersede atomically on
            // insert; a row saved before that change that still waits on a
            // pending dependency (including `route`) was already admitted and
            // must supersede `route` instead of deadlocking
            if waiting_on_dependencies_on(conn, by)? {
                Ok(CoalescedSuperseder::Confirmed(by))
            } else {
                Ok(CoalescedSuperseder::Pending)
            }
        }
        SubmissionState::Held {
            phase: HeldPhase::Launching,
        } => Ok(CoalescedSuperseder::Pending),
        SubmissionState::Accepted
        | SubmissionState::AcceptanceUnknown
        | SubmissionState::Held {
            phase: HeldPhase::Cancelled { .. },
        } => Ok(CoalescedSuperseder::Confirmed(by)),
    }
}

fn task_dependency_state_on(
    conn: &Connection,
    task: TaskId,
) -> Result<Option<DependencyState>, AppError> {
    // a run of a chain ends with the whole chain, even after it parked
    if let Some(chain) = chain_of_on(conn, task)? {
        return Ok(Some(match chain.state {
            ChainState::Ended { outcome } => DependencyState::Ended(outcome.into()),
            ChainState::Running { .. } | ChainState::Waiting { .. } => DependencyState::Pending,
        }));
    }

    let saved: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT route_json,outcome FROM origin_routes WHERE task_id=?1",
            [task.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((route_json, outcome)) = saved else {
        return Ok(None);
    };

    let outcome = match outcome {
        Some(outcome) => Some(DependencyOutcome::Known(
            TaskOutcome::from_storage(&outcome).ok_or_else(|| AppError::Internal {
                message: format!("unknown task outcome {outcome} for {task}"),
            })?,
        )),
        None => unrecorded_outcome(&decode_route(&route_json)?),
    };
    let state = outcome.map_or(DependencyState::Pending, DependencyState::Ended);
    Ok(Some(state))
}

fn job_dependency_state_on(
    conn: &Connection,
    job: JobId,
) -> Result<Option<DependencyState>, AppError> {
    let saved: Option<String> = conn
        .query_row(
            "SELECT route_json FROM resource_job_routes WHERE job_id = ?1",
            [job.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(json) = saved else {
        return Ok(None);
    };
    let route: JobRoute = serde_json::from_str(&json)?;
    if route.job != job
        || route.thread != route.spec.thread
        || route.digest != route.spec.digest()?
    {
        return Err(QueueError::Corrupt {
            message: format!("job route {job} has inconsistent identity"),
        }
        .into());
    }
    let closed = match &route.submission {
        JobSubmission::Rejected { .. }
        | JobSubmission::Ended {
            ending: HeldJobEnding::Refused { .. },
        } => Some(TaskOutcome::Failed),
        JobSubmission::Ended { .. } => Some(TaskOutcome::Cancelled),
        JobSubmission::Unknown | JobSubmission::Accepted | JobSubmission::Held => None,
    };
    let outcome = match closed {
        Some(outcome) => Some(outcome),
        None => job_final_outcome_on(conn, job)?,
    };
    Ok(Some(outcome.map_or(DependencyState::Pending, |outcome| {
        DependencyState::Ended(outcome.into())
    })))
}

fn job_final_outcome_on(conn: &Connection, job: JobId) -> Result<Option<TaskOutcome>, AppError> {
    let mut statement =
        conn.prepare("SELECT event_json FROM resource_job_inbox WHERE job_id = ?1 ORDER BY seq")?;
    let events = statement
        .query_map([job.to_string()], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for json in events {
        let envelope: RoutedJobEvent = serde_json::from_str(&json)?;
        if let Some(outcome) = TaskOutcome::from_job_event(envelope.event.event) {
            return Ok(Some(outcome));
        }
    }
    Ok(None)
}

/// Save how a task ended; the first terminal outcome wins
///
/// When the task owns the work of a chain, the chain ends with it
pub(super) fn record_outcome_on(
    conn: &Connection,
    task: TaskId,
    outcome: TaskOutcome,
) -> Result<(), AppError> {
    conn.execute(
        "UPDATE origin_routes SET outcome=?1 WHERE task_id=?2 AND outcome IS NULL",
        params![outcome.as_str(), task.to_string()],
    )?;
    end_chain_on(conn, task, outcome)
}

/// Outcome named by a terminal callback event, or `None` for any other event
pub(super) fn terminal_outcome(payload: &EventPayload) -> Option<TaskOutcome> {
    match payload {
        EventPayload::Callback {
            event,
            state: Some(state),
        } if state.is_terminal() => TaskOutcome::from_event(event.event),
        EventPayload::Callback { .. }
        | EventPayload::State { .. }
        | EventPayload::Report { .. } => None,
    }
}

/// Queue the origin's own terminal event for a route that never launched
///
/// The event takes the next origin sequence and waits for delivery like an
/// executor event. The route keeps no process state, because no process ran
pub(super) fn append_unlaunched_event_on(
    conn: &Connection,
    tasks_dir: &Path,
    route: &mut OriginRoute,
    ending: UnlaunchedEnding,
) -> Result<(), AppError> {
    let spec = &route.spec;
    let (state, outcome) = match &ending {
        UnlaunchedEnding::Cancelled(_) => (ProcessStatus::Cancelled, TaskOutcome::Cancelled),
        UnlaunchedEnding::LaunchRefused(_) => (ProcessStatus::Failed, TaskOutcome::Failed),
    };
    let evidence = tasks_dir.join(route.task.to_string());
    let callback = unlaunched_event(route.task, spec, evidence, ending);
    let seq = route
        .last_accepted_seq
        .checked_add(1)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| AppError::Internal {
            message: "origin event sequence exhausted".into(),
        })?;
    let event = TaskEvent {
        task: route.task,
        seq,
        origin_machine: route.origin_machine,
        execution_machine: route.execution_machine,
        payload: EventPayload::Callback {
            event: Box::new(callback),
            state: Some(state),
        },
    };
    let delivery = DeliveryState::PendingDelivery {
        attempts: 0,
        last_error: None,
    };
    conn.execute(
        "INSERT INTO origin_inbox (task_id,seq,event_json,delivery_json,settled_at)
         VALUES (?1,?2,?3,?4,NULL)",
        params![
            route.task.to_string(),
            i64::try_from(seq.get()).map_err(|_| AppError::Internal {
                message: "origin event sequence exceeds storage".into(),
            })?,
            serde_json::to_string(&event)?,
            serde_json::to_string(&delivery)?,
        ],
    )?;
    route.last_accepted_seq = seq.get();
    route.last_updated_at = Utc::now();
    save_route_on(conn, route)?;
    record_outcome_on(conn, route.task, outcome)?;
    Ok(())
}

/// How a released held route ends when its executor refused it before acceptance
pub(super) fn refused_launch_ending(reason: &str) -> UnlaunchedEnding {
    if reason == PreAcceptanceRejection::Cancelled.as_str() {
        UnlaunchedEnding::Cancelled(HeldCancellation::Requested)
    } else {
        UnlaunchedEnding::LaunchRefused(reason.to_owned())
    }
}

/// What the origin knows about one dependency from its route alone
///
/// A route that closed before any task ran never produces a terminal event,
/// so its closure is its ending
fn closed_route_outcome(route: &OriginRoute) -> Option<TaskOutcome> {
    match &route.submission {
        SubmissionState::Rejected { .. } => Some(TaskOutcome::Failed),
        SubmissionState::Held {
            phase: HeldPhase::Cancelled { .. },
        } => Some(TaskOutcome::Cancelled),
        SubmissionState::AcceptanceUnknown
        | SubmissionState::Accepted
        | SubmissionState::Held { .. } => None,
    }
}

/// How a dependency with no saved outcome ended, or `None` while it runs
///
/// Every terminal event saves its outcome with the route's terminal state, so
/// a terminal state without one breaks that rule. Its process status cannot
/// stand in for the outcome, so it reads as unknown, which never releases
fn unrecorded_outcome(route: &OriginRoute) -> Option<DependencyOutcome> {
    if let Some(outcome) = closed_route_outcome(route) {
        return Some(outcome.into());
    }
    route
        .last_execution_state
        .is_some_and(ProcessStatus::is_terminal)
        .then_some(DependencyOutcome::Unknown)
}

/// Held routes whose task never launched: held, cancelled, or refused
const UNLAUNCHED: &str = "json_extract(route_json, '$.submission.type') IN ('held', 'rejected')";

/// A route that may start held: with dependencies, a machine wait, a peak,
/// or a hold at the memory gate behind a GPU job
///
/// Unqualified, so it reads `origin_routes` columns in a join with `tasks`
const HOLDABLE_ROUTE: &str = "(after_json IS NOT NULL OR wait_for_machine = 1
     OR mem_peak_mib IS NOT NULL OR gate_hold = 1)";

/// The holdable routes that also match `filter`, in submit order
pub(super) fn dependent_routes_sql(filter: &str) -> String {
    format!(
        "SELECT task_id,route_json,after_json,after_rule,wait_for_machine,
                COALESCE(lowered_peak_mib, mem_peak_mib),priority
         FROM origin_routes
         WHERE {HOLDABLE_ROUTE} AND json_valid(route_json) AND {filter}
         ORDER BY task_id"
    )
}

/// One task that its origin holds or ended before launch, for the task list
#[derive(Debug, Clone)]
pub struct UnlaunchedTask {
    /// Saved route and its dependencies
    pub held: DependentRoute,
    /// Delivery of the terminal event, once the origin ended the task
    pub callback: CallbackStatus,
    /// Chain of a held continuation
    pub chain: Option<crate::waiting::ChainView>,
}

/// What a priority change did to a task's route
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriorityChange {
    /// The task waits for memory at the new level
    Changed,
    /// This machine accepted no submit for the task
    NoRoute,
    /// The task runs on another machine, so it never meets this machine's memory gate
    Remote,
    /// The task already left the wait: released, launched, or ended
    NotWaiting,
}

/// Result of asking the origin to cancel a held route
#[derive(Debug, Clone)]
pub enum HeldCancel {
    /// The route is cancelled before launch, by this call or an earlier one
    Cancelled(OriginRoute),
    /// The route already launched or closed, so ordinary cancellation applies
    NotHeld(OriginRoute),
}

impl Store {
    /// Routes that still wait for dependencies or for their remote launch to be answered
    pub fn held_routes(&self) -> Result<Vec<DependentRoute>, AppError> {
        self.dependent_routes(super::schema::HELD_ROUTE)
    }

    /// Set the level a held task is admitted at by this machine's memory gate
    ///
    /// Only a route still held and waiting that runs on this machine changes;
    /// otherwise the result says why it did not
    pub fn set_held_priority(
        &self,
        task: TaskId,
        priority: Priority,
    ) -> Result<PriorityChange, AppError> {
        let changed = self.conn.execute(
            "UPDATE origin_routes SET priority = ?2
             WHERE task_id = ?1
               AND json_extract(route_json, '$.origin_machine')
                   = json_extract(route_json, '$.execution_machine')
               AND json_extract(route_json, '$.submission.type') = 'held'
               AND json_extract(route_json, '$.submission.phase.type') = 'waiting'",
            params![task.to_string(), priority.rank()],
        )?;
        if changed > 0 {
            return Ok(PriorityChange::Changed);
        }

        let local: Option<bool> = self
            .conn
            .query_row(
                "SELECT json_extract(route_json, '$.origin_machine')
                     = json_extract(route_json, '$.execution_machine')
                 FROM origin_routes WHERE task_id = ?1",
                [task.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(match local {
            None => PriorityChange::NoRoute,
            Some(false) => PriorityChange::Remote,
            Some(true) => PriorityChange::NotWaiting,
        })
    }

    /// Local tasks released from a hold whose committed rows still wait for a worker
    ///
    /// A released task has no caller to retry its launch, so its origin
    /// resumes it, as a submit retry resumes an ordinary one. A row stays
    /// queued until its worker claims it, so a task here never ran
    pub fn unstarted_dependent_tasks(&self) -> Result<Vec<TaskId>, AppError> {
        let mut statement = self.conn.prepare(&format!(
            "SELECT r.task_id FROM origin_routes r JOIN tasks t ON t.id = r.task_id
             WHERE {HOLDABLE_ROUTE} AND t.status = 'queued' AND json_valid(r.route_json)
               AND json_extract(r.route_json, '$.submission.type') = 'accepted'
               AND json_extract(r.route_json, '$.origin_machine')
                   = json_extract(r.route_json, '$.execution_machine')
             ORDER BY r.task_id",
        ))?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|task| {
                task.parse().map_err(|_| AppError::Internal {
                    message: format!("invalid task id {task} in origin routes"),
                })
            })
            .collect()
    }

    /// Holdable routes that never launched a task: held, cancelled, or refused
    ///
    /// The origin is the only machine with a record of these tasks, so its task
    /// list shows them
    pub fn unlaunched_tasks(&self) -> Result<Vec<UnlaunchedTask>, AppError> {
        self.dependent_routes(UNLAUNCHED)?
            .into_iter()
            .map(|held| self.unlaunched(held))
            .collect()
    }

    /// One holdable task that never launched, or `None` for any other task
    pub fn unlaunched_task(&self, task: TaskId) -> Result<Option<UnlaunchedTask>, AppError> {
        let Some(held) = self
            .dependent_routes(&format!("task_id = '{task}' AND {UNLAUNCHED}"))?
            .pop()
        else {
            return Ok(None);
        };
        self.unlaunched(held).map(Some)
    }

    fn unlaunched(&self, held: DependentRoute) -> Result<UnlaunchedTask, AppError> {
        let callback = self
            .terminal_callback_delivery(held.route.task)?
            .as_ref()
            .and_then(DeliveryState::callback_status)
            .unwrap_or(CallbackStatus::Pending);
        let chain = self.chain_view(held.route.task)?;
        Ok(UnlaunchedTask {
            held,
            callback,
            chain,
        })
    }

    /// Routes that may be held: those with dependencies, a machine wait, a
    /// peak, or a hold at the memory gate
    fn dependent_routes(&self, filter: &str) -> Result<Vec<DependentRoute>, AppError> {
        let mut statement = self.conn.prepare(&dependent_routes_sql(filter))?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, bool>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(
                |(task, route_json, after_json, rule, waits_for_machine, mem_peak, priority)| {
                    let route = decode_route(&route_json)?;
                    if route.task.to_string() != task {
                        return Err(AppError::ClusterTaskConflict { task: route.task });
                    }
                    let after = decode_after(after_json.as_deref())?;
                    let rule =
                        ReleaseRule::from_storage(&rule).ok_or_else(|| AppError::Internal {
                            message: format!("unknown release rule {rule} for {task}"),
                        })?;
                    Ok(DependentRoute {
                        route,
                        after,
                        rule,
                        waits_for_machine,
                        mem_peak: super::identity::stored_mem_peak(mem_peak)?,
                        priority: super::identity::stored_priority(priority)?,
                    })
                },
            )
            .collect()
    }

    /// Cancel waiting coalesced routes already superseded by a newer admitted
    /// route before a daemon stop interrupted supersession
    ///
    /// Decisions are computed against the pre-update snapshot inside one
    /// immediate transaction so multi-step chains (`A <- B <- C`) all cancel
    /// together
    pub fn reconcile_coalesced_waiting_routes(&mut self) -> Result<Vec<TaskId>, AppError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows: Vec<String> = {
            let mut statement = tx.prepare(
                "SELECT route_json FROM origin_routes
                 WHERE coalesce_key IS NOT NULL AND json_valid(route_json)
                   AND json_extract(route_json, '$.submission.type') = 'held'
                   AND json_extract(route_json, '$.submission.phase.type') = 'waiting'
                 ORDER BY task_id",
            )?;
            let mapped = statement.query_map([], |row| row.get::<_, String>(0))?;
            mapped.collect::<Result<Vec<_>, _>>()?
        };
        let mut to_cancel = Vec::new();
        for json in rows {
            let route = decode_route(&json)?;
            if let CoalescedSuperseder::Confirmed(by) = superseding_coalesced_task_on(&tx, &route)?
            {
                to_cancel.push((route, by));
            }
        }
        let mut cancelled = Vec::with_capacity(to_cancel.len());
        for (mut route, by) in to_cancel {
            let cause = HeldCancellation::Superseded { by };
            route.submission = SubmissionState::Held {
                phase: HeldPhase::Cancelled { cause },
            };
            append_unlaunched_event_on(
                &tx,
                &self.tasks_dir,
                &mut route,
                UnlaunchedEnding::Cancelled(cause),
            )?;
            cancelled.push(route.task);
        }
        if !cancelled.is_empty() {
            tx.commit()?;
        }
        Ok(cancelled)
    }

    /// Older routes that a newer submit with this coalesce key and machine replaces
    ///
    /// Only routes that still wait on this origin are returned: a launching or
    /// launched one may already run on its executor. UUID v7 task ids sort by
    /// creation, so a retry of an older request never replaces a newer one
    pub fn coalesced_waiting_routes(
        &self,
        key: &CoalesceKey,
        execution_machine: MachineId,
        newer: TaskId,
    ) -> Result<Vec<OriginRoute>, AppError> {
        let mut statement = self.conn.prepare(
            "SELECT route_json FROM origin_routes
             WHERE coalesce_key = ?1 AND task_id < ?2 AND json_valid(route_json)
               AND json_extract(route_json, '$.execution_machine') = ?3
               AND json_extract(route_json, '$.submission.type') = 'held'
               AND json_extract(route_json, '$.submission.phase.type') = 'waiting'
             ORDER BY task_id",
        )?;
        let rows = statement
            .query_map(
                params![
                    key.as_str(),
                    newer.to_string(),
                    execution_machine.to_string()
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        rows.iter().map(|json| decode_route(json)).collect()
    }

    /// What each entry names and its state, or `None` for an entry with no
    /// task or job route here
    pub fn dependency_states(&self, ids: &[DependencyId]) -> Result<DependencyLookup, AppError> {
        ids.iter()
            .map(|&id| self.dependency_state(id).map(|state| (id, state)))
            .collect()
    }

    /// A task route wins over a job route; UUIDs are random, so one entry
    /// never names both
    fn dependency_state(
        &self,
        id: DependencyId,
    ) -> Result<Option<(Dependency, DependencyState)>, AppError> {
        let task = id.as_task();
        if let Some(state) = self.task_dependency_state(task)? {
            return Ok(Some((Dependency::Task(task), state)));
        }
        let job = id.as_job();
        Ok(self
            .job_dependency_state(job)?
            .map(|state| (Dependency::Job(job), state)))
    }

    /// How a job submitted through this origin ended, or `None` without its route
    ///
    /// Its events reach this origin's job inbox wherever it queued, and its
    /// final event names the outcome. A job that never reached its queue
    /// ended with its route
    fn job_dependency_state(&self, job: JobId) -> Result<Option<DependencyState>, AppError> {
        job_dependency_state_on(&self.conn, job)
    }

    fn task_dependency_state(&self, task: TaskId) -> Result<Option<DependencyState>, AppError> {
        if self.job_run_link(task)?.is_some() {
            return Err(AppError::Usage {
                message: format!(
                    "run task {task} cannot be used in after; a run belongs to its job, so wait on the job instead"
                ),
            });
        }
        task_dependency_state_on(&self.conn, task)
    }

    /// Cancel a held route before launch and queue its `TASK_CANCELLED` event
    ///
    /// Only a waiting route can be cancelled here. A route whose launch began
    /// is returned unchanged, because its executor may already hold the task
    pub fn cancel_held_route(
        &mut self,
        task: TaskId,
        cause: HeldCancellation,
    ) -> Result<HeldCancel, AppError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (mut route, _) =
            dependent_route_on(&tx, task)?.ok_or(AppError::TaskNotFound { id: task })?;
        let result = match &route.submission {
            SubmissionState::Held {
                phase: HeldPhase::Waiting,
            } => {
                route.submission = SubmissionState::Held {
                    phase: HeldPhase::Cancelled { cause },
                };
                append_unlaunched_event_on(
                    &tx,
                    &self.tasks_dir,
                    &mut route,
                    UnlaunchedEnding::Cancelled(cause),
                )?;
                HeldCancel::Cancelled(route)
            }
            SubmissionState::Held {
                phase: HeldPhase::Cancelled { .. },
            } => HeldCancel::Cancelled(route),
            _ => HeldCancel::NotHeld(route),
        };
        tx.commit()?;
        Ok(result)
    }

    /// Mark a waiting remote route as launching before its first send
    ///
    /// If a newer accepted route with the same coalesce key and execution
    /// machine exists, the superseded waiting route is cancelled atomically
    /// instead of launching. A launching route is returned unchanged so a
    /// resend keeps its identity; any other route is returned as saved for the
    /// caller to inspect
    pub fn begin_held_launch(&mut self, task: TaskId) -> Result<OriginRoute, AppError> {
        self.update_held_launch(task, HeldLaunch::Begin)
    }

    /// Reject a waiting launch unless a newer coalesced task takes precedence
    pub fn refuse_held_launch(
        &mut self,
        task: TaskId,
        reason: &str,
    ) -> Result<OriginRoute, AppError> {
        self.update_held_launch(task, HeldLaunch::Refuse(reason))
    }

    fn update_held_launch(
        &mut self,
        task: TaskId,
        launch: HeldLaunch<'_>,
    ) -> Result<OriginRoute, AppError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (mut route, _) =
            dependent_route_on(&tx, task)?.ok_or(AppError::TaskNotFound { id: task })?;
        if matches!(
            route.submission,
            SubmissionState::Held {
                phase: HeldPhase::Waiting
            }
        ) {
            if matches!(launch, HeldLaunch::Begin)
                && route.origin_machine == route.execution_machine
            {
                return Err(AppError::Internal {
                    message: format!("local held task {task} has no remote launch"),
                });
            }
            match (superseding_coalesced_task_on(&tx, &route)?, launch) {
                (CoalescedSuperseder::Confirmed(by), _) => {
                    let cause = HeldCancellation::Superseded { by };
                    route.submission = SubmissionState::Held {
                        phase: HeldPhase::Cancelled { cause },
                    };
                    append_unlaunched_event_on(
                        &tx,
                        &self.tasks_dir,
                        &mut route,
                        UnlaunchedEnding::Cancelled(cause),
                    )?;
                }
                (CoalescedSuperseder::Pending, _) => {}
                (CoalescedSuperseder::None, HeldLaunch::Begin) => {
                    route.submission = SubmissionState::Held {
                        phase: HeldPhase::Launching,
                    };
                    route.last_updated_at = Utc::now();
                    save_route_on(&tx, &route)?;
                }
                (CoalescedSuperseder::None, HeldLaunch::Refuse(reason)) => {
                    route.submission = SubmissionState::Rejected {
                        reason: reason.to_owned(),
                    };
                    append_unlaunched_event_on(
                        &tx,
                        &self.tasks_dir,
                        &mut route,
                        UnlaunchedEnding::LaunchRefused(reason.to_owned()),
                    )?;
                }
            }
        }
        tx.commit()?;
        Ok(route)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tempfile::tempdir;

    use super::HeldCancel;
    use crate::dependency::{
        Dependencies, Dependency, DependencyState, HeldCancellation, TaskOutcome,
    };
    use crate::domain::{TaskEnv, TaskId};
    use crate::events::EventPayload;
    use crate::machine::MachineId;
    use crate::machine_wait::{CoalesceKey, MachineWait};
    use crate::queue::Priority;
    use crate::store::Store;
    use crate::submission::{
        CallbackContext, GateHold, HeldPhase, NewHeldRoute, OriginRoute, ReleaseTerms, RequestId,
        SubmissionState,
    };

    fn held_route(execution_machine: MachineId) -> OriginRoute {
        let spec = serde_json::from_value(serde_json::json!({
            "api_version": 1,
            "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
            "name": "held task",
            "cwd": "/tmp",
            "machine": "executor",
            "timeout": "4h",
            "workload": {"type": "task", "command": ["echo", "hello"]}
        }))
        .unwrap();
        OriginRoute::new_held(NewHeldRoute {
            request: RequestId::new(),
            task: TaskId::new(),
            origin_machine: MachineId::new(),
            execution_machine,
            callback: CallbackContext {
                env: TaskEnv {
                    path: "/bin".into(),
                    home: "/tmp".into(),
                },
                cwd: Path::new("/tmp").to_path_buf(),
                codex: Path::new("/bin/echo").to_path_buf().into(),
            },
            spec,
        })
    }

    fn after() -> Dependencies {
        Dependencies::of_tasks(&[TaskId::new()]).unwrap()
    }

    fn after_terms(after: Dependencies) -> ReleaseTerms {
        ReleaseTerms {
            after: Some(after),
            machine_wait: None,
            mem_peak: None,
        }
    }

    fn terminal_callback(store: &Store, task: TaskId) -> crate::callback::HomebasedEvent {
        let events = store.inbound_events(task).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0].event.payload {
            EventPayload::Callback { event, state } => {
                assert!(state.is_some_and(crate::domain::ProcessStatus::is_terminal));
                (**event).clone()
            }
            other => panic!("expected a terminal callback, got {other:?}"),
        }
    }

    #[test]
    fn a_route_yields_to_a_gpu_job_only_when_it_runs_here_without_a_peak() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();
        let local = || {
            let mut route = held_route(machine);
            route.origin_machine = machine;
            route.spec.machine = None;
            route
        };
        let none = ReleaseTerms::default();
        let peak = ReleaseTerms {
            mem_peak: Some(crate::memory::MemPeak::parse("1").unwrap()),
            ..ReleaseTerms::default()
        };
        let mut insert = |route: &OriginRoute, terms: &ReleaseTerms, gate| {
            store.insert_origin_route_admitting(route, terms, Priority::Low, gate, false)
        };
        // nothing else holds a route without terms
        assert!(insert(&local(), &none, GateHold::Terms).is_err());
        // a remote route never meets this machine's gate
        assert!(insert(&held_route(machine), &none, GateHold::YieldsToGpuJob).is_err());
        // a peak waits for room on its own
        assert!(insert(&local(), &peak, GateHold::YieldsToGpuJob).is_err());
        // only a held route waits at the gate
        let mut accepted = local();
        accepted.submission = SubmissionState::Accepted;
        assert!(insert(&accepted, &none, GateHold::YieldsToGpuJob).is_err());

        let route = local();
        insert(&route, &none, GateHold::YieldsToGpuJob).unwrap();
        // the release loop reads it with the routes its terms hold
        let held = store.held_routes().unwrap();
        let tasks: Vec<TaskId> = held.iter().map(|held| held.route.task).collect();
        assert_eq!(tasks, [route.task]);
        assert_eq!((held[0].mem_peak, held[0].priority), (None, Priority::Low));

        // a retry returns the saved route, whatever the gate would decide now
        let retried = store
            .insert_origin_route_at(&route, &none, Priority::High)
            .unwrap();
        assert_eq!(retried.task, route.task);
        assert_eq!(store.held_routes().unwrap()[0].priority, Priority::Low);
        // its level changes while it waits
        assert_eq!(
            store.set_held_priority(route.task, Priority::High).unwrap(),
            super::PriorityChange::Changed
        );
        assert_eq!(store.held_routes().unwrap()[0].priority, Priority::High);
    }

    #[test]
    fn a_held_route_needs_dependencies_and_a_retry_must_repeat_them() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let route = held_route(MachineId::new());
        assert!(store.insert_origin_route(&route).is_err());

        let after = after();
        store
            .insert_origin_route_with(&route, &after_terms(after.clone()))
            .unwrap();
        let mut retry = route.clone();
        retry.task = TaskId::new();
        assert_eq!(
            store
                .insert_origin_route_with(&retry, &after_terms(after.clone()))
                .unwrap()
                .task,
            route.task
        );
        assert!(
            store
                .insert_origin_route_with(&retry, &after_terms(self::after()))
                .is_err()
        );
        assert_eq!(
            store.route_release_terms(route.task).unwrap(),
            Some(after_terms(after))
        );
        assert_eq!(
            store.dependency_states(&[route.task.into()]).unwrap(),
            vec![(
                route.task.into(),
                Some((Dependency::Task(route.task), DependencyState::Pending))
            )]
        );
    }

    fn machine_terms(coalesce: Option<&str>) -> ReleaseTerms {
        ReleaseTerms {
            after: None,
            machine_wait: Some(MachineWait {
                coalesce: coalesce.map(|key| CoalesceKey::new(key.into()).unwrap()),
            }),
            mem_peak: None,
        }
    }

    #[test]
    fn a_machine_wait_holds_without_dependencies_and_coalesces_only_older_waiting_routes() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();
        let key = CoalesceKey::new("fleet-update".into()).unwrap();

        // without a machine wait or dependencies a route cannot start held
        let plain = held_route(machine);
        assert!(store.insert_origin_route(&plain).is_err());

        let oldest = held_route(machine);
        let launching = held_route(machine);
        let elsewhere = held_route(MachineId::new());
        let other_key = held_route(machine);
        let newest = held_route(machine);
        for (route, terms) in [
            (&oldest, machine_terms(Some("fleet-update"))),
            (&launching, machine_terms(Some("fleet-update"))),
            (&elsewhere, machine_terms(Some("fleet-update"))),
            (&other_key, machine_terms(Some("other"))),
        ] {
            store.insert_origin_route_with(route, &terms).unwrap();
        }
        // `launching` starts before `newest` arrives, so it is left alone
        store.begin_held_launch(launching.task).unwrap();
        store
            .insert_origin_route_with(&newest, &machine_terms(Some("fleet-update")))
            .unwrap();

        // the same request with other terms is a conflict
        assert!(
            store
                .insert_origin_route_with(&oldest, &machine_terms(None))
                .is_err()
        );
        assert_eq!(
            store.route_terms(oldest.task).unwrap(),
            Some(machine_terms(Some("fleet-update")))
        );

        let held = store.held_routes().unwrap();
        assert_eq!(held.len(), 5);
        assert!(held.iter().all(|route| route.after.is_none()));

        let replaced: Vec<_> = store
            .coalesced_waiting_routes(&key, machine, newest.task)
            .unwrap()
            .into_iter()
            .map(|route| route.task)
            .collect();
        assert_eq!(replaced, [oldest.task]);
        // an older request never replaces a newer one
        assert!(
            store
                .coalesced_waiting_routes(&key, machine, oldest.task)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn cancelling_a_held_route_is_idempotent_and_ends_it_as_cancelled() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let route = held_route(MachineId::new());
        store
            .insert_origin_route_with(&route, &after_terms(after()))
            .unwrap();

        let cause = HeldCancellation::Requested;
        assert!(matches!(
            store.cancel_held_route(route.task, cause).unwrap(),
            HeldCancel::Cancelled(_)
        ));
        assert!(matches!(
            store.cancel_held_route(route.task, cause).unwrap(),
            HeldCancel::Cancelled(_)
        ));
        let event = terminal_callback(&store, route.task);
        assert_eq!(event.event, crate::callback::EventKind::TaskCancelled);
        assert_eq!(event.cancel_reason, Some(cause));
        assert_eq!(
            store.dependency_states(&[route.task.into()]).unwrap(),
            vec![(
                route.task.into(),
                Some((
                    Dependency::Task(route.task),
                    DependencyState::Ended(TaskOutcome::Cancelled.into())
                ))
            )]
        );
        // a cancelled route never launches
        let saved = store.begin_held_launch(route.task).unwrap();
        assert!(matches!(
            saved.submission,
            SubmissionState::Held {
                phase: HeldPhase::Cancelled { .. }
            }
        ));
    }

    #[test]
    fn a_refused_remote_launch_tells_the_thread_and_fails_dependents() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let route = held_route(MachineId::new());
        store
            .insert_origin_route_with(&route, &after_terms(after()))
            .unwrap();
        let launching = store.begin_held_launch(route.task).unwrap();
        assert!(matches!(
            launching.submission,
            SubmissionState::Held {
                phase: HeldPhase::Launching
            }
        ));
        // a launching route may be on its executor, so it cannot be cancelled locally
        assert!(matches!(
            store
                .cancel_held_route(route.task, HeldCancellation::Requested)
                .unwrap(),
            HeldCancel::NotHeld(_)
        ));

        let rejected = store
            .resolve_origin_route(
                route.task,
                SubmissionState::Rejected {
                    reason: "cwd_not_found".into(),
                },
            )
            .unwrap();
        assert_eq!(rejected.last_accepted_seq, 1);
        let event = terminal_callback(&store, route.task);
        assert_eq!(event.event, crate::callback::EventKind::TaskFailed);
        assert_eq!(
            event.process,
            Some(crate::callback::ProcessPayload::SpawnFailed {
                message: "cwd_not_found".into()
            })
        );
        assert_eq!(
            store.dependency_states(&[route.task.into()]).unwrap(),
            vec![(
                route.task.into(),
                Some((
                    Dependency::Task(route.task),
                    DependencyState::Ended(TaskOutcome::Failed.into())
                ))
            )]
        );
    }

    #[test]
    fn launch_refusal_defers_to_a_pending_replacement_then_cancels_once() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();
        let older = held_route(machine);
        let newer = held_route(machine);
        let terms = machine_terms(Some("build"));
        store.insert_origin_route_with(&older, &terms).unwrap();
        store.insert_origin_route_with(&newer, &terms).unwrap();

        let reason = "incompatible protocol";
        let deferred = store.refuse_held_launch(older.task, reason).unwrap();
        assert_eq!(deferred, older);
        assert!(store.inbound_events(older.task).unwrap().is_empty());
        store.begin_held_launch(newer.task).unwrap();
        assert_eq!(store.refuse_held_launch(older.task, reason).unwrap(), older);
        assert!(store.inbound_events(older.task).unwrap().is_empty());

        store
            .resolve_origin_route(newer.task, SubmissionState::Accepted)
            .unwrap();
        let cancelled = store.refuse_held_launch(older.task, reason).unwrap();
        let cause = HeldCancellation::Superseded { by: newer.task };
        assert_eq!(
            cancelled.submission,
            SubmissionState::Held {
                phase: HeldPhase::Cancelled { cause }
            }
        );
        assert_eq!(
            store.refuse_held_launch(older.task, reason).unwrap(),
            cancelled
        );
        let event = terminal_callback(&store, older.task);
        assert_eq!(event.event, crate::callback::EventKind::TaskCancelled);
        assert_eq!(event.cancel_reason, Some(cause));
    }

    #[test]
    fn launch_refusal_fails_the_older_task_after_a_replacement_is_rejected() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();
        let older = held_route(machine);
        let newer = held_route(machine);
        let terms = machine_terms(Some("build"));
        store.insert_origin_route_with(&older, &terms).unwrap();
        store.insert_origin_route_with(&newer, &terms).unwrap();
        let reason = "incompatible protocol";
        assert_eq!(store.refuse_held_launch(older.task, reason).unwrap(), older);
        store.refuse_held_launch(newer.task, reason).unwrap();
        let rejected = store.refuse_held_launch(older.task, reason).unwrap();
        assert_eq!(
            rejected.submission,
            SubmissionState::Rejected {
                reason: reason.into()
            }
        );
        assert_eq!(
            terminal_callback(&store, older.task).event,
            crate::callback::EventKind::TaskFailed
        );
    }

    #[test]
    fn begin_held_launch_cancels_superseded_coalesced_route_atomically() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();
        let other_machine = MachineId::new();

        let older = held_route(machine);
        let newer = held_route(machine);
        let different_key = held_route(machine);
        let different_machine = held_route(other_machine);

        // simulate a crash between accepting `newer` and cancelling `older`:
        // both remain waiting in the store without calling cancel_held_route
        store
            .insert_origin_route_with(&older, &machine_terms(Some("fleet-update")))
            .unwrap();
        store
            .insert_origin_route_with(&different_key, &machine_terms(Some("other-job")))
            .unwrap();
        store
            .insert_origin_route_with(&different_machine, &machine_terms(Some("fleet-update")))
            .unwrap();
        store
            .insert_origin_route_with(&newer, &machine_terms(Some("fleet-update")))
            .unwrap();

        // while `newer` has not yet been confirmed by its executor, `older`
        // defers in `Waiting` (neither launching nor prematurely cancelling)
        let deferred = store.begin_held_launch(older.task).unwrap();
        assert!(matches!(
            deferred.submission,
            SubmissionState::Held {
                phase: HeldPhase::Waiting
            }
        ));

        // unrelated keys, other machines, and the newest route still launch normally
        for unaffected in [&different_key, &different_machine, &newer] {
            let launched = store.begin_held_launch(unaffected.task).unwrap();
            assert!(matches!(
                launched.submission,
                SubmissionState::Held {
                    phase: HeldPhase::Launching
                }
            ));
        }

        // while `newer` is `Launching`, `older` still defers so a later rejection
        // of `newer` cannot leave both tasks dead
        let still_deferred = store.begin_held_launch(older.task).unwrap();
        assert!(matches!(
            still_deferred.submission,
            SubmissionState::Held {
                phase: HeldPhase::Waiting
            }
        ));

        // once `newer` is accepted, attempting to release `older` atomically
        // cancels `older` as superseded instead of launching
        store
            .resolve_origin_route(newer.task, SubmissionState::Accepted)
            .unwrap();
        let older_result = store.begin_held_launch(older.task).unwrap();
        assert!(matches!(
            older_result.submission,
            SubmissionState::Held {
                phase: HeldPhase::Cancelled {
                    cause: HeldCancellation::Superseded { by }
                }
            } if by == newer.task
        ));
        let event = terminal_callback(&store, older.task);
        assert_eq!(event.event, crate::callback::EventKind::TaskCancelled);
        assert_eq!(
            event.cancel_reason,
            Some(HeldCancellation::Superseded { by: newer.task })
        );

        // a newer coalesced route with `after` still waiting on executor
        // acceptance also defers the older route rather than cancelling it
        // prematurely before the executor validates the replacement
        let older_dep = held_route(machine);
        let newer_dep = held_route(machine);
        store
            .insert_origin_route_with(&older_dep, &machine_terms(Some("dep-coalesce")))
            .unwrap();
        let mut newer_dep_terms = machine_terms(Some("dep-coalesce"));
        newer_dep_terms.after = Some(after());
        store
            .insert_origin_route_with(&newer_dep, &newer_dep_terms)
            .unwrap();
        let deferred_dep = store.begin_held_launch(older_dep.task).unwrap();
        assert!(matches!(
            deferred_dep.submission,
            SubmissionState::Held {
                phase: HeldPhase::Waiting
            }
        ));
        // once the replacement is rejected by the executor, the older route launches
        store.begin_held_launch(newer_dep.task).unwrap();
        store
            .resolve_origin_route(
                newer_dep.task,
                SubmissionState::Rejected {
                    reason: "cwd_not_found".into(),
                },
            )
            .unwrap();
        let launched_dep = store.begin_held_launch(older_dep.task).unwrap();
        assert!(matches!(
            launched_dep.submission,
            SubmissionState::Held {
                phase: HeldPhase::Launching
            }
        ));
    }

    #[test]
    fn rejected_coalesced_replacement_does_not_cancel_older_waiting_route() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();

        let valid = held_route(machine);
        let rejected = held_route(machine);
        store
            .insert_origin_route_with(&valid, &machine_terms(Some("fleet-update")))
            .unwrap();
        store
            .insert_origin_route_with(&rejected, &machine_terms(Some("fleet-update")))
            .unwrap();
        store.begin_held_launch(rejected.task).unwrap();
        // while `rejected` is still Launching, `valid` defers rather than cancelling
        let deferred = store.begin_held_launch(valid.task).unwrap();
        assert!(matches!(
            deferred.submission,
            SubmissionState::Held {
                phase: HeldPhase::Waiting
            }
        ));
        store
            .resolve_origin_route(
                rejected.task,
                SubmissionState::Rejected {
                    reason: "cwd_not_found".into(),
                },
            )
            .unwrap();

        // once `rejected` is rejected, `valid` launches normally
        let launched = store.begin_held_launch(valid.task).unwrap();
        assert!(matches!(
            launched.submission,
            SubmissionState::Held {
                phase: HeldPhase::Launching
            }
        ));
    }

    #[test]
    fn admitted_held_replacement_supersedes_atomically_even_if_later_rejected() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();

        // older route A waits on its machine; newer route B shares the coalesce
        // key and is admitted directly on pending `after: [A]`
        let older = held_route(machine);
        let newer = held_route(machine);
        store
            .insert_origin_route_with(&older, &machine_terms(Some("fleet-update")))
            .unwrap();
        let mut newer_terms = machine_terms(Some("fleet-update"));
        newer_terms.after = Some(Dependencies::new(vec![older.task.into()]).unwrap());
        let inserted = store
            .insert_origin_route_admitting(
                &newer,
                &newer_terms,
                Priority::default(),
                GateHold::Terms,
                true,
            )
            .unwrap();
        assert_eq!(inserted.superseded, vec![older.task]);

        // A is already cancelled in the exact commit that admitted B, breaking
        // any `after: [A]` deadlock without needing a separate supersede step
        assert_eq!(
            store.dependency_states(&[older.task.into()]).unwrap(),
            vec![(
                older.task.into(),
                Some((
                    Dependency::Task(older.task),
                    DependencyState::Ended(TaskOutcome::Cancelled.into())
                ))
            )]
        );
        let event = terminal_callback(&store, older.task);
        assert_eq!(event.event, crate::callback::EventKind::TaskCancelled);
        assert_eq!(
            event.cancel_reason,
            Some(HeldCancellation::Superseded { by: newer.task })
        );

        // even if B is later rejected by the executor (e.g. missing cwd), A
        // stays permanently cancelled and never launches
        store.begin_held_launch(newer.task).unwrap();
        store
            .resolve_origin_route(
                newer.task,
                SubmissionState::Rejected {
                    reason: "cwd_not_found".into(),
                },
            )
            .unwrap();
        let older_after_rejection = store.begin_held_launch(older.task).unwrap();
        assert!(matches!(
            older_after_rejection.submission,
            SubmissionState::Held {
                phase: HeldPhase::Cancelled {
                    cause: HeldCancellation::Superseded { by }
                }
            } if by == newer.task
        ));
    }

    #[test]
    fn restart_reconciles_legacy_unsuperseded_coalesced_dependency_chain() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("db")).unwrap();
        let machine = MachineId::new();

        // simulate rows saved by an older daemon that inserted B (`after: [A]`)
        // without atomically cancelling A before stopping
        let older = held_route(machine);
        let newer = held_route(machine);
        store
            .insert_origin_route_with(&older, &machine_terms(Some("fleet-update")))
            .unwrap();
        let mut newer_terms = machine_terms(Some("fleet-update"));
        newer_terms.after = Some(Dependencies::new(vec![older.task.into()]).unwrap());
        store
            .insert_origin_route_with(&newer, &newer_terms)
            .unwrap();

        // an unrelated un-admitted `hold_and_send` pair on another key must
        // stay untouched until its executor decides
        let keep_older = held_route(machine);
        let pending_newer = held_route(machine);
        store
            .insert_origin_route_with(&keep_older, &machine_terms(Some("other-key")))
            .unwrap();
        store
            .insert_origin_route_with(&pending_newer, &machine_terms(Some("other-key")))
            .unwrap();

        let cancelled = store.reconcile_coalesced_waiting_routes().unwrap();
        assert_eq!(cancelled, vec![older.task]);

        // A is cancelled and its outcome ended so B is no longer deadlocked
        assert_eq!(
            store.dependency_states(&[older.task.into()]).unwrap(),
            vec![(
                older.task.into(),
                Some((
                    Dependency::Task(older.task),
                    DependencyState::Ended(TaskOutcome::Cancelled.into())
                ))
            )]
        );
        assert_eq!(
            store.dependency_states(&[keep_older.task.into()]).unwrap(),
            vec![(
                keep_older.task.into(),
                Some((Dependency::Task(keep_older.task), DependencyState::Pending))
            )]
        );

        // even if `begin_held_launch` runs directly before startup reconciliation,
        // a legacy replacement waiting on A cancels A instead of deadlocking
        let legacy_a = held_route(machine);
        let legacy_b = held_route(machine);
        store
            .insert_origin_route_with(&legacy_a, &machine_terms(Some("direct-launch")))
            .unwrap();
        let mut legacy_b_terms = machine_terms(Some("direct-launch"));
        legacy_b_terms.after = Some(Dependencies::new(vec![legacy_a.task.into()]).unwrap());
        store
            .insert_origin_route_with(&legacy_b, &legacy_b_terms)
            .unwrap();
        let resolved = store.begin_held_launch(legacy_a.task).unwrap();
        assert!(matches!(
            resolved.submission,
            SubmissionState::Held {
                phase: HeldPhase::Cancelled {
                    cause: HeldCancellation::Superseded { by }
                }
            } if by == legacy_b.task
        ));
    }
}
