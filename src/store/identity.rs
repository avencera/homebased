//! Durable origin and executor task identities

use chrono::{TimeDelta, Utc};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::{Store, fmt_time};
use crate::child_thread::OpenWork;
use crate::domain::{TaskId, ThreadId};
use crate::error::AppError;
use crate::machine::MachineId;
use crate::machine_wait::{CoalesceKey, MachineWait};
use crate::memory::MemPeak;
use crate::queue::Priority;
use crate::queue::delivery::JobRoute;
use crate::submission::{
    ExecutionRecord, ExecutorIdentity, GateHold, HeldPhase, OriginRoute, PreAcceptanceRejection,
    RejectionTombstone, ReleaseTerms, RequestId, SubmissionState,
};

/// Age after which a queue job route no longer counts as waiting
///
/// Nothing closes a route whose queue owner never reports an ending, such as a
/// machine that left the fleet. GPU jobs can run for days, so this is longer
/// than the task wait limit
pub(super) const JOB_WAIT_LIMIT: TimeDelta = TimeDelta::days(7);

/// Saved origin route together with any older coalesced waiting routes
/// cancelled atomically in the same transaction
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsertedOriginRoute {
    /// Saved origin route
    pub route: OriginRoute,
    /// Older waiting routes cancelled as superseded by this admission
    pub superseded: Vec<TaskId>,
}

/// A durable identity operation failed without changing its existing owner
#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    /// The UUID already identifies different content or a different owner
    #[error("identity conflict")]
    Conflict,
    /// The requested origin route does not exist
    #[error("origin route not found")]
    RouteNotFound,
    /// Storage or stored data failed
    #[error(transparent)]
    Storage(#[from] AppError),
}

impl IdentityError {
    /// Report an unusable saved owner of `task` as a cluster conflict
    pub(super) fn into_task_error(self, task: TaskId) -> AppError {
        match self {
            Self::Conflict | Self::RouteNotFound => AppError::ClusterTaskConflict { task },
            Self::Storage(error) => error,
        }
    }
}

fn encode<T: serde::Serialize>(value: &T) -> Result<String, IdentityError> {
    Ok(serde_json::to_string(value).map_err(AppError::from)?)
}

fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, IdentityError> {
    Ok(serde_json::from_str(value).map_err(AppError::from)?)
}

fn decode_route(value: &str) -> Result<OriginRoute, IdentityError> {
    let route: OriginRoute = decode(value)?;
    route.validate().map_err(|error| {
        IdentityError::Storage(AppError::Internal {
            message: format!("invalid saved origin route: {error}"),
        })
    })?;
    Ok(route)
}

pub(super) fn executor_identity_on(
    conn: &Connection,
    task: TaskId,
) -> Result<Option<ExecutorIdentity>, IdentityError> {
    let data: Option<String> = conn
        .query_row(
            "SELECT identity_json FROM executor_identities WHERE task_id=?1",
            [task.to_string()],
            |row| row.get(0),
        )
        .optional()
        .map_err(storage)?;
    data.as_deref().map(decode).transpose()
}

fn validate_route(route: &OriginRoute) -> Result<(), IdentityError> {
    route.validate().map_err(|error| {
        IdentityError::Storage(AppError::Internal {
            message: format!("invalid origin route: {error}"),
        })
    })
}

/// Whether a retry repeats the saved route's request, owner, thread, and content
///
/// Direct retries keep the first route's generated task, destination, and
/// callback context
/// Release terms saved with one route, or `None` when no route has the task
fn release_terms_on(
    conn: &Connection,
    task: TaskId,
) -> Result<Option<ReleaseTerms>, IdentityError> {
    let saved = conn
        .query_row(
            "SELECT after_json,wait_for_machine,coalesce_key,mem_peak_mib FROM origin_routes
             WHERE task_id=?1",
            [task.to_string()],
            |row| {
                Ok(SavedTerms {
                    after: row.get(0)?,
                    wait_for_machine: row.get(1)?,
                    coalesce: row.get(2)?,
                    mem_peak: row.get(3)?,
                })
            },
        )
        .optional()
        .map_err(storage)?;
    let Some(SavedTerms {
        after,
        wait_for_machine,
        coalesce,
        mem_peak,
    }) = saved
    else {
        return Ok(None);
    };
    let mem_peak = stored_mem_peak(mem_peak).map_err(IdentityError::Storage)?;
    let after = after.as_deref().map(decode).transpose()?;
    let coalesce = coalesce
        .map(CoalesceKey::new)
        .transpose()
        .map_err(|error| {
            IdentityError::Storage(AppError::Internal {
                message: format!("invalid saved coalesce key for {task}: {error}"),
            })
        })?;
    let machine_wait = wait_for_machine.then_some(MachineWait { coalesce });
    Ok(Some(ReleaseTerms {
        after,
        machine_wait,
        mem_peak,
    }))
}

/// The release columns of one origin route, as stored
struct SavedTerms {
    after: Option<String>,
    wait_for_machine: bool,
    coalesce: Option<String>,
    mem_peak: Option<i64>,
}

/// A route's saved `priority` rank
pub(super) fn stored_priority(rank: i64) -> Result<Priority, AppError> {
    Priority::from_rank(rank).ok_or_else(|| AppError::Internal {
        message: format!("a route priority rank of {rank} is out of range"),
    })
}

/// A route's saved `mem_peak_mib`
pub(super) fn stored_mem_peak(mib: Option<i64>) -> Result<Option<MemPeak>, AppError> {
    mib.map(|mib| {
        u64::try_from(mib)
            .map_err(|_| format!("a memory peak of {mib} MiB is out of range"))
            .and_then(MemPeak::from_mib)
    })
    .transpose()
    .map_err(|message| AppError::Internal { message })
}

fn same_route_identity(left: &OriginRoute, right: &OriginRoute) -> bool {
    left.request == right.request
        && left.origin_machine == right.origin_machine
        && left.thread == right.thread
        && left.spec == right.spec
}

fn save_route(tx: &rusqlite::Transaction<'_>, route: &OriginRoute) -> Result<(), IdentityError> {
    tx.execute(
        "UPDATE origin_routes SET route_json=?1 WHERE task_id=?2",
        params![encode(route)?, route.task.to_string()],
    )
    .map_err(storage)?;
    Ok(())
}

/// Insert the first executor identity of `task`, owned by `origin`
pub(super) fn insert_identity_on(
    conn: &Connection,
    task: TaskId,
    origin: MachineId,
    identity: &ExecutorIdentity,
) -> Result<(), AppError> {
    conn.execute(
        "INSERT INTO executor_identities (task_id,origin_machine,identity_json) VALUES (?1,?2,?3)",
        params![
            task.to_string(),
            origin.to_string(),
            serde_json::to_string(identity)?
        ],
    )?;
    Ok(())
}

/// Whether a task row already uses `task`, which then cannot take a new identity
pub(super) fn task_row_exists(conn: &Connection, task: TaskId) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1)",
        [task.to_string()],
        |row| row.get(0),
    )
}

/// A task or queue job that still owes a thread events
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwedTarget {
    /// Thread its events go to
    pub thread: ThreadId,
    /// The task or job, as [`OpenWork::Task`] or [`OpenWork::Job`]
    pub work: OpenWork,
}

fn storage(error: rusqlite::Error) -> IdentityError {
    IdentityError::Storage(AppError::from(error))
}

impl Store {
    /// Release terms saved with a route, or `None` when no route has the task
    pub fn route_release_terms(&self, task: TaskId) -> Result<Option<ReleaseTerms>, AppError> {
        release_terms_on(&self.conn, task).map_err(|error| error.into_task_error(task))
    }

    /// Origin threads that still wait for a task or queue job callback
    ///
    /// An accepted, unconfirmed, or held task submission calls back until its
    /// task reports an outcome. A rejected or cancelled submission never does.
    /// A run that parked has a terminal state but no outcome, and its
    /// continuation has a route of its own. A queue job waits until an ending
    /// event reached the thread, or until [`JOB_WAIT_LIMIT`] passes
    pub fn waiting_threads(&self) -> Result<Vec<ThreadId>, AppError> {
        let mut threads: Vec<ThreadId> = Vec::new();
        for owed in self.owed_targets()? {
            if !threads.contains(&owed.thread) {
                threads.push(owed.thread);
            }
        }
        Ok(threads)
    }

    /// Each task and queue job that still owes its origin thread events, by
    /// the rule of [`Self::waiting_threads`], tasks first
    pub fn owed_targets(&self) -> Result<Vec<OwedTarget>, AppError> {
        let mut tasks = self.conn.prepare(&owed_routes_sql())?;
        let task_routes = tasks
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        // settled, not just accepted: an ending still owed to the thread keeps it waiting
        let mut jobs = self.conn.prepare(
            "SELECT r.route_json FROM resource_job_routes r
             WHERE json_valid(r.route_json) AND r.created_at >= ?1
               AND json_extract(r.route_json, '$.submission.state') != 'rejected'
               AND NOT EXISTS (
                   SELECT 1 FROM resource_job_inbox i
                   WHERE i.job_id = r.job_id AND i.seq <= r.settled_seq
                     AND json_extract(i.event_json, '$.event.event')
                         IN ('JOB_SUCCEEDED', 'JOB_FAILED', 'JOB_CANCELLED'))
             ORDER BY r.job_id",
        )?;
        let job_routes = jobs
            .query_map([fmt_time(Utc::now() - JOB_WAIT_LIMIT)], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut owed = Vec::new();
        for json in task_routes {
            let route: OriginRoute = serde_json::from_str(&json)?;
            owed.push(OwedTarget {
                thread: route.thread,
                work: OpenWork::Task { id: route.task.0 },
            });
        }
        for json in job_routes {
            let route: JobRoute = serde_json::from_str(&json)?;
            owed.push(OwedTarget {
                thread: route.thread,
                work: OpenWork::Job {
                    id: route.job.as_uuid(),
                },
            });
        }
        // no session waits on a task submitted without a thread
        owed.retain(|target| !target.thread.is_detached());
        Ok(owed)
    }

    /// Insert an origin route once; an identical request returns the saved route
    pub fn insert_origin_route(
        &mut self,
        route: &OriginRoute,
    ) -> Result<OriginRoute, IdentityError> {
        self.insert_origin_route_with(route, &ReleaseTerms::default())
    }

    /// Insert an origin route with its release terms, at the default priority
    pub fn insert_origin_route_with(
        &mut self,
        route: &OriginRoute,
        terms: &ReleaseTerms,
    ) -> Result<OriginRoute, IdentityError> {
        self.insert_origin_route_at(route, terms, Priority::default())
    }

    /// Insert an origin route with the release terms and memory priority it
    /// was submitted with
    ///
    /// The terms take part in the retry identity: the same request with a
    /// different `after` list or machine wait is a conflict. The priority does
    /// not, since `task priority` changes it while the route waits, so a retry
    /// keeps the saved one. Only a route with dependencies, a machine wait,
    /// or a peak may start held
    pub fn insert_origin_route_at(
        &mut self,
        route: &OriginRoute,
        terms: &ReleaseTerms,
        priority: Priority,
    ) -> Result<OriginRoute, IdentityError> {
        Ok(self
            .insert_origin_route_admitting(route, terms, priority, GateHold::Terms, false)?
            .route)
    }

    /// Insert an origin route and, when `supersede_older` is set for an
    /// already-admitted held route, cancel older coalesced waiting routes for
    /// the same key and execution machine atomically in the same transaction
    ///
    /// A route may also start held at the memory gate by `gate`, which, like
    /// the priority, a retry does not compare. Only a held route that runs on
    /// its origin without a peak can yield to a GPU job, since a peak waits
    /// for room on its own
    pub fn insert_origin_route_admitting(
        &mut self,
        route: &OriginRoute,
        terms: &ReleaseTerms,
        priority: Priority,
        gate: GateHold,
        supersede_older: bool,
    ) -> Result<InsertedOriginRoute, IdentityError> {
        validate_route(route)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        let saved: Option<String> = tx
            .query_row(
                "SELECT route_json FROM origin_routes WHERE request_id=?1",
                [route.request.0.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage)?;
        if let Some(saved) = saved {
            let existing = decode_route(&saved)?;
            let saved_terms = release_terms_on(&tx, existing.task)?;
            if !same_route_identity(&existing, route) || saved_terms.as_ref() != Some(terms) {
                return Err(IdentityError::Conflict);
            }
            return Ok(InsertedOriginRoute {
                route: existing,
                superseded: Vec::new(),
            });
        }
        if let SubmissionState::Held { phase } = &route.submission
            && (!(terms.may_hold() || gate == GateHold::YieldsToGpuJob)
                || !matches!(phase, HeldPhase::Waiting))
        {
            return Err(IdentityError::Conflict);
        }
        if gate == GateHold::YieldsToGpuJob
            && (route.origin_machine != route.execution_machine
                || terms.mem_peak.is_some()
                || !matches!(route.submission, SubmissionState::Held { .. }))
        {
            return Err(IdentityError::Conflict);
        }
        let occupied: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM origin_routes WHERE task_id=?1)",
                [route.task.to_string()],
                |row| row.get(0),
            )
            .map_err(storage)?;
        if occupied {
            return Err(IdentityError::Conflict);
        }
        let after_json = terms.after.as_ref().map(encode).transpose()?;
        let coalesce = terms
            .machine_wait
            .as_ref()
            .and_then(|wait| wait.coalesce.as_ref());
        tx.execute(
            "INSERT INTO origin_routes
                 (request_id,task_id,route_json,after_json,wait_for_machine,coalesce_key,
                  mem_peak_mib,priority,gate_hold)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                route.request.0.to_string(),
                route.task.to_string(),
                encode(route)?,
                after_json,
                terms.machine_wait.is_some(),
                coalesce.map(CoalesceKey::as_str),
                terms.mem_peak.map(MemPeak::stored),
                priority.rank(),
                gate.stored(),
            ],
        )
        .map_err(storage)?;
        let superseded = if supersede_older
            && let Some(key) = coalesce
            && matches!(
                route.submission,
                SubmissionState::Held {
                    phase: HeldPhase::Waiting
                }
            ) {
            super::dependency::supersede_coalesced_waiting_on(
                &tx,
                &self.tasks_dir,
                key,
                route.execution_machine,
                route.task,
            )?
        } else {
            Vec::new()
        };
        tx.commit().map_err(storage)?;
        Ok(InsertedOriginRoute {
            route: route.clone(),
            superseded,
        })
    }

    /// Read a saved origin route by caller request UUID
    pub fn origin_route_by_request(
        &self,
        request: RequestId,
    ) -> Result<Option<OriginRoute>, IdentityError> {
        let data: Option<String> = self
            .conn
            .query_row(
                "SELECT route_json FROM origin_routes WHERE request_id=?1",
                [request.0.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage)?;
        let route = data.as_deref().map(decode_route).transpose()?;
        if route.as_ref().is_some_and(|route| route.request != request) {
            return Err(IdentityError::Conflict);
        }

        Ok(route)
    }

    /// Release terms saved with a route, or `None` when no route has the task
    pub fn route_terms(&self, task: TaskId) -> Result<Option<ReleaseTerms>, IdentityError> {
        release_terms_on(&self.conn, task)
    }

    /// Read a saved origin route by global task UUID
    pub fn origin_route_by_task(&self, task: TaskId) -> Result<Option<OriginRoute>, IdentityError> {
        let data: Option<String> = self
            .conn
            .query_row(
                "SELECT route_json FROM origin_routes WHERE task_id=?1",
                [task.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage)?;
        let route = data.as_deref().map(decode_route).transpose()?;
        if route.as_ref().is_some_and(|route| route.task != task) {
            return Err(IdentityError::Conflict);
        }

        Ok(route)
    }

    /// Find origin routes whose executor has not yet given a definitive answer
    pub fn unknown_origin_routes(&self) -> Result<Vec<OriginRoute>, IdentityError> {
        // the daemon rescans every minute, so skip decoding settled routes
        let mut statement = self.conn.prepare(&unknown_routes_sql()).map_err(storage)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(storage)?;
        let mut routes = Vec::new();
        for row in rows {
            let (request, task, json) = row.map_err(storage)?;
            let route = decode_route(&json)?;
            if route.request.0.to_string() != request || route.task.to_string() != task {
                return Err(IdentityError::Conflict);
            }
            if matches!(route.submission, SubmissionState::AcceptanceUnknown) {
                routes.push(route);
            }
        }
        Ok(routes)
    }

    /// Set a definitive submission result only while acceptance is unknown
    ///
    /// A released held route resolves the same way. Nobody waits on its submit
    /// response, so a refusal also queues its terminal event
    pub fn resolve_origin_route(
        &mut self,
        task: TaskId,
        outcome: SubmissionState,
    ) -> Result<OriginRoute, IdentityError> {
        if matches!(
            outcome,
            SubmissionState::AcceptanceUnknown | SubmissionState::Held { .. }
        ) {
            return Err(IdentityError::Conflict);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        let data: Option<String> = tx
            .query_row(
                "SELECT route_json FROM origin_routes WHERE task_id=?1",
                [task.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage)?;
        let mut route = decode_route(data.as_deref().ok_or(IdentityError::RouteNotFound)?)?;
        match &route.submission {
            SubmissionState::AcceptanceUnknown => {
                route.submission = outcome;
                route.last_updated_at = chrono::Utc::now();
                save_route(&tx, &route)?;
                tx.commit().map_err(storage)?;
                Ok(route)
            }
            SubmissionState::Held {
                phase: HeldPhase::Launching,
            } => {
                let refused = match &outcome {
                    SubmissionState::Rejected { reason } => {
                        Some(super::dependency::refused_launch_ending(reason))
                    }
                    _ => None,
                };
                route.submission = outcome;
                route.last_updated_at = chrono::Utc::now();
                match refused {
                    Some(ending) => super::dependency::append_unlaunched_event_on(
                        &tx,
                        &self.tasks_dir,
                        &mut route,
                        ending,
                    )?,
                    None => save_route(&tx, &route)?,
                }
                tx.commit().map_err(storage)?;
                Ok(route)
            }
            old if encode(old)? == encode(&outcome)? => Ok(route),
            _ => Err(IdentityError::Conflict),
        }
    }

    /// Read accepted identity or rejection tombstone by task UUID
    pub fn executor_identity(
        &self,
        task: TaskId,
    ) -> Result<Option<ExecutorIdentity>, IdentityError> {
        executor_identity_on(&self.conn, task)
    }

    /// Atomically accept a task UUID, or return its existing identity
    pub fn accept_execution(
        &mut self,
        record: &ExecutionRecord,
    ) -> Result<ExecutorIdentity, IdentityError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        if let Some(existing) = executor_identity_on(&tx, record.task)? {
            if let ExecutorIdentity::Accepted(saved) = &existing
                && (saved.origin_machine != record.origin_machine
                    || saved.execution_machine != record.execution_machine
                    || saved.spec != record.spec)
            {
                return Err(IdentityError::Conflict);
            }
            if let ExecutorIdentity::Rejected(saved) = &existing
                && (saved.origin_machine != record.origin_machine
                    || saved.execution_machine != record.execution_machine)
            {
                return Err(IdentityError::Conflict);
            }
            return Ok(existing);
        }
        if task_row_exists(&tx, record.task).map_err(storage)? {
            return Err(IdentityError::Conflict);
        }
        let accepted = ExecutorIdentity::Accepted(record.clone());
        insert_identity_on(&tx, record.task, record.origin_machine, &accepted)?;
        tx.commit().map_err(storage)?;
        Ok(accepted)
    }

    /// Store a definitive rejection, or return the identity that won the race
    pub fn reject_execution(
        &mut self,
        tombstone: &RejectionTombstone,
    ) -> Result<ExecutorIdentity, IdentityError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        if let Some(existing) = executor_identity_on(&tx, tombstone.task)? {
            let (origin, execution) = match &existing {
                ExecutorIdentity::Accepted(row) => (row.origin_machine, row.execution_machine),
                ExecutorIdentity::Rejected(row) => (row.origin_machine, row.execution_machine),
            };
            if origin != tombstone.origin_machine || execution != tombstone.execution_machine {
                return Err(IdentityError::Conflict);
            }
            return Ok(existing);
        }
        if task_row_exists(&tx, tombstone.task).map_err(storage)? {
            return Err(IdentityError::Conflict);
        }
        let rejected = ExecutorIdentity::Rejected(tombstone.clone());
        insert_identity_on(&tx, tombstone.task, tombstone.origin_machine, &rejected)?;
        tx.commit().map_err(storage)?;
        Ok(rejected)
    }

    /// Abandon an unaccepted UUID without making an absent lookup a rejection
    pub fn abandon_before_acceptance(
        &mut self,
        task: TaskId,
        origin: MachineId,
        execution: MachineId,
    ) -> Result<ExecutorIdentity, IdentityError> {
        self.reject_execution(&RejectionTombstone {
            task,
            origin_machine: origin,
            execution_machine: execution,
            reason: PreAcceptanceRejection::Abandoned.as_str().into(),
        })
    }
}

/// Task routes that still owe their thread events, from the
/// `origin_routes_owed` index
pub(in crate::store) fn owed_routes_sql() -> String {
    format!(
        "SELECT route_json FROM origin_routes WHERE {} ORDER BY task_id",
        super::schema::OWED_ROUTE
    )
}

/// Routes whose executor has not answered, from the `origin_routes_unknown` index
pub(in crate::store) fn unknown_routes_sql() -> String {
    format!(
        "SELECT request_id,task_id,route_json FROM origin_routes WHERE {} ORDER BY request_id",
        super::schema::UNKNOWN_ROUTE
    )
}

#[cfg(test)]
mod tests;
