//! Requester delivery and executor receipt storage

use rusqlite::{OptionalExtension, TransactionBehavior, params};

use super::identity::{insert_identity_on, task_row_exists};
use super::schema::{PENDING_CANCELLATION_REQUEST, PENDING_EXECUTOR_CANCELLATION};
use super::{Store, fmt_time};
use crate::cancellation::{
    CancellationDelivery, CancellationReceipt, CancellationRequest, CancellationRequestIdentity,
    ExecutorCancelState,
};
use crate::domain::TaskId;
use crate::error::AppError;
use crate::submission::{ExecutorIdentity, PreAcceptanceRejection, RejectionTombstone};

fn encode<T: serde::Serialize>(value: &T) -> Result<String, AppError> {
    Ok(serde_json::to_string(value)?)
}

fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, AppError> {
    Ok(serde_json::from_str(value)?)
}

fn conflict(task: TaskId) -> AppError {
    AppError::ClusterTaskConflict { task }
}

impl Store {
    /// Save one requester-owned record before any network send
    pub fn insert_cancellation_request(
        &mut self,
        request: CancellationRequest,
    ) -> Result<(CancellationRequest, bool), AppError> {
        let now = fmt_time(self.now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<String> = tx
            .query_row(
                "SELECT request_json FROM cancellation_requests WHERE task_id=?1",
                [request.task.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(existing) = existing {
            let saved: CancellationRequest = decode(&existing)?;
            if saved.requester_machine != request.requester_machine
                || saved.cancellation != request.cancellation
                || saved.execution_machine != request.execution_machine
                || saved.origin_machine != request.origin_machine
                || saved.target != request.target
            {
                return Err(conflict(request.task));
            }
            return Ok((saved, false));
        }
        let settled_at =
            (!matches!(request.delivery, CancellationDelivery::Pending)).then_some(now);
        tx.execute(
            "INSERT INTO cancellation_requests (task_id,request_json,settled_at) VALUES (?1,?2,?3)",
            params![request.task.to_string(), encode(&request)?, settled_at],
        )?;
        tx.commit()?;
        Ok((request, true))
    }

    /// Read the retained caller-owned cancellation for one task
    pub fn cancellation_request(
        &self,
        task: TaskId,
    ) -> Result<Option<CancellationRequest>, AppError> {
        let request: Option<String> = self
            .conn
            .query_row(
                "SELECT request_json FROM cancellation_requests WHERE task_id=?1",
                [task.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        request.map(|request| decode(&request)).transpose()
    }

    /// List pending requests for requester restart recovery
    pub fn pending_cancellation_requests(&self) -> Result<Vec<CancellationRequest>, AppError> {
        let mut stmt = self.conn.prepare(&pending_requests_sql())?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut pending = Vec::new();
        for row in rows {
            let request: CancellationRequest = decode(&row?)?;
            if matches!(request.delivery, CancellationDelivery::Pending) {
                pending.push(request);
            }
        }
        Ok(pending)
    }

    /// Complete requester delivery only with a matching executor receipt
    pub fn acknowledge_cancellation(
        &mut self,
        receipt: &CancellationReceipt,
    ) -> Result<CancellationRequest, AppError> {
        let now = fmt_time(self.now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let data: String = tx.query_row(
            "SELECT request_json FROM cancellation_requests WHERE task_id=?1",
            [receipt.request.task.to_string()],
            |row| row.get(0),
        )?;
        let mut request: CancellationRequest = decode(&data)?;
        if request.identity() != receipt.request {
            return Err(conflict(request.task));
        }
        match &request.delivery {
            CancellationDelivery::Pending => {
                request.delivery = CancellationDelivery::Delivered {
                    result: receipt.state.clone(),
                };
                tx.execute(
                    "UPDATE cancellation_requests SET request_json=?1, settled_at=?3
                     WHERE task_id=?2",
                    params![encode(&request)?, request.task.to_string(), now],
                )?;
                tx.commit()?;
            }
            CancellationDelivery::Delivered { result } if result == &receipt.state => {}
            CancellationDelivery::Delivered { .. } => {
                return Err(conflict(request.task));
            }
        }
        Ok(request)
    }

    /// Atomically retain executor receipt and pre-acceptance tombstone
    pub fn receive_cancellation(
        &mut self,
        request: CancellationRequestIdentity,
    ) -> Result<CancellationReceipt, AppError> {
        let now = fmt_time(self.now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous: Option<String> = tx
            .query_row(
                "SELECT receipt_json FROM executor_cancellations WHERE cancellation_id=?1",
                [request.cancellation.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(previous) = previous {
            let receipt: CancellationReceipt = decode(&previous)?;
            if receipt.request != request {
                return Err(conflict(request.task));
            }
            return Ok(receipt);
        }
        let identity: Option<String> = tx
            .query_row(
                "SELECT identity_json FROM executor_identities WHERE task_id=?1",
                [request.task.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let state = if let Some(identity) = identity {
            match decode::<ExecutorIdentity>(&identity)? {
                ExecutorIdentity::Accepted(record) => {
                    if record.origin_machine != request.origin_machine
                        || record.execution_machine != request.execution_machine
                    {
                        ExecutorCancelState::Rejected {
                            reason: "cluster_task_conflict".into(),
                        }
                    } else if record.state.is_terminal() {
                        ExecutorCancelState::AlreadyTerminal {
                            status: record.state,
                        }
                    } else {
                        ExecutorCancelState::PendingApplication
                    }
                }
                ExecutorIdentity::Rejected(record) => {
                    if record.origin_machine != request.origin_machine
                        || record.execution_machine != request.execution_machine
                    {
                        ExecutorCancelState::Rejected {
                            reason: "cluster_task_conflict".into(),
                        }
                    } else if record.reason == PreAcceptanceRejection::Cancelled.as_str() {
                        ExecutorCancelState::PreventedBeforeStart {
                            reason: record.reason,
                        }
                    } else {
                        ExecutorCancelState::Rejected {
                            reason: record.reason,
                        }
                    }
                }
            }
        } else {
            if task_row_exists(&tx, request.task)? {
                return Err(conflict(request.task));
            }
            let reason = PreAcceptanceRejection::Cancelled.as_str().to_string();
            let tombstone = ExecutorIdentity::Rejected(RejectionTombstone {
                task: request.task,
                origin_machine: request.origin_machine,
                execution_machine: request.execution_machine,
                reason: reason.clone(),
            });
            insert_identity_on(&tx, request.task, request.origin_machine, &tombstone)?;
            ExecutorCancelState::PreventedBeforeStart { reason }
        };
        // a receipt the executor answers at once never waits to be applied
        let settled_at = (!matches!(state, ExecutorCancelState::PendingApplication)).then_some(now);
        let receipt = CancellationReceipt { request, state };
        tx.execute(
            "INSERT INTO executor_cancellations (cancellation_id,task_id,receipt_json,settled_at)
             VALUES (?1,?2,?3,?4)",
            params![
                request.cancellation.to_string(),
                request.task.to_string(),
                encode(&receipt)?,
                settled_at
            ],
        )?;
        tx.commit()?;
        Ok(receipt)
    }

    /// Find accepted cancellation receipts that still need process termination
    pub fn pending_executor_cancellations(&self) -> Result<Vec<CancellationReceipt>, AppError> {
        let mut stmt = self.conn.prepare(&pending_receipts_sql())?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut pending = Vec::new();
        for row in rows {
            let receipt: CancellationReceipt = decode(&row?)?;
            if matches!(receipt.state, ExecutorCancelState::PendingApplication) {
                pending.push(receipt);
            }
        }
        Ok(pending)
    }

    /// Set the retained executor result after the normal task cancellation path
    pub fn finish_executor_cancellation(
        &mut self,
        cancellation: uuid::Uuid,
        state: ExecutorCancelState,
    ) -> Result<CancellationReceipt, AppError> {
        let now = fmt_time(self.now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let data: String = tx.query_row(
            "SELECT receipt_json FROM executor_cancellations WHERE cancellation_id=?1",
            [cancellation.to_string()],
            |row| row.get(0),
        )?;
        let mut receipt: CancellationReceipt = decode(&data)?;
        if matches!(receipt.state, ExecutorCancelState::PendingApplication) {
            // the executor only ever leaves `pending_application` for a final state
            let settled_at =
                (!matches!(state, ExecutorCancelState::PendingApplication)).then_some(now);
            receipt.state = state;
            tx.execute(
                "UPDATE executor_cancellations SET receipt_json=?1, settled_at=?3
                 WHERE cancellation_id=?2",
                params![encode(&receipt)?, cancellation.to_string(), settled_at],
            )?;
            tx.commit()?;
        }
        Ok(receipt)
    }

    /// Delete up to `limit` cancellations of each side that settled at or
    /// before `cutoff`, returning how many went
    ///
    /// A pending one has no `settled_at`, so it always stays. A cancel of a
    /// task whose request was pruned saves a new one, and the executor
    /// answers it from the task's state, which identities keep
    pub(crate) fn prune_settled_cancellations(
        &self,
        cutoff: &str,
        limit: i64,
    ) -> Result<usize, AppError> {
        let requests = self.conn.execute(
            "DELETE FROM cancellation_requests WHERE task_id IN (
                 SELECT task_id FROM cancellation_requests
                 WHERE settled_at IS NOT NULL AND settled_at <= ?1
                 ORDER BY settled_at LIMIT ?2)",
            params![cutoff, limit],
        )?;
        let receipts = self.conn.execute(
            "DELETE FROM executor_cancellations WHERE cancellation_id IN (
                 SELECT cancellation_id FROM executor_cancellations
                 WHERE settled_at IS NOT NULL AND settled_at <= ?1
                 ORDER BY settled_at LIMIT ?2)",
            params![cutoff, limit],
        )?;
        Ok(requests + receipts)
    }
}

/// Requests whose executor has not yet answered, in the shape the
/// `cancellation_requests_pending` partial index serves
pub(in crate::store) fn pending_requests_sql() -> String {
    format!(
        "SELECT request_json FROM cancellation_requests
         WHERE {PENDING_CANCELLATION_REQUEST} ORDER BY task_id"
    )
}

/// Receipts still awaiting process termination, in the shape the
/// `executor_cancellations_pending` partial index serves
pub(in crate::store) fn pending_receipts_sql() -> String {
    format!(
        "SELECT receipt_json FROM executor_cancellations
         WHERE {PENDING_EXECUTOR_CANCELLATION} ORDER BY cancellation_id"
    )
}
