//! Started work that declared a memory peak, for the memory gate

use rusqlite::{OptionalExtension, params};

use super::Store;
use super::identity::stored_mem_peak;
use crate::domain::TaskId;
use crate::error::AppError;
use crate::machine::MachineId;
use crate::memory::{Claim, ClaimOwner, MemPeak};
use crate::queue::RunPhase;

/// What lowering a task's peak did
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeakChange {
    /// The task waits for, or holds, the new peak; also when it was already that
    Lowered,
    /// This machine accepted no submit for the task
    NoRoute,
    /// The task was submitted without a peak, so it holds no room
    NoPeak,
    /// The new peak is over the one the task has, which may already be
    /// promised to other work
    Raise {
        /// The peak the task has now
        current: MemPeak,
    },
    /// The task ended or was cancelled before it started, so it holds no room
    Ended,
}

impl Store {
    /// Every task and GPU queue run on `machine` that started with a peak and has not ended
    ///
    /// A task claims the peak its owner lowered it to with `task peak`, or
    /// else the one it was submitted with. A task is a claim from the moment
    /// its row exists, before its worker
    /// spawns, so no pass can start into the room it was admitted with. A run
    /// is a claim until its child exits; cleanup holds no memory worth counting
    pub fn memory_claims(&self, machine: MachineId) -> Result<Vec<Claim>, AppError> {
        let mut statement = self.conn.prepare(
            "SELECT tasks.id, COALESCE(routes.lowered_peak_mib, routes.mem_peak_mib), tasks.child_pid
             FROM tasks
             JOIN origin_routes AS routes ON routes.task_id = tasks.id
             WHERE routes.mem_peak_mib IS NOT NULL
               AND tasks.resource_job_id IS NULL
               AND tasks.status IN ('queued', 'running')",
        )?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<u32>>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut claims = Vec::with_capacity(rows.len());
        for (task, peak, root) in rows {
            if let Some(peak) = stored_mem_peak(peak)? {
                claims.push(Claim {
                    owner: ClaimOwner::Task(task.parse()?),
                    peak,
                    root,
                });
            }
        }

        for record in self.resources_on(machine)? {
            let Some(run) = record.run else {
                continue;
            };
            if !matches!(
                run.phase,
                RunPhase::Launching { .. } | RunPhase::Executing { .. } | RunPhase::Stopping { .. }
            ) {
                continue;
            }
            let Some(peak) = self.job(run.job)?.and_then(|job| job.spec.mem_peak) else {
                continue;
            };
            claims.push(Claim {
                owner: ClaimOwner::Job(run.job),
                peak,
                root: self.child_pid(run.task)?,
            });
        }
        Ok(claims)
    }

    /// Lower the peak a held or started task waits for or holds, keeping
    /// the submitted one for comparing submit retries
    ///
    /// A peak only goes down: room a lower peak gives back may be granted to
    /// other work at once, so raising it again could overcommit the bar
    pub fn lower_peak(&self, task: TaskId, peak: MemPeak) -> Result<PeakChange, AppError> {
        let id = task.to_string();
        let mib = i64::try_from(peak.mib()).map_err(|_| AppError::Internal {
            message: format!("a memory peak of {peak} is out of range"),
        })?;
        let saved: Option<(Option<i64>, Option<i64>)> = self
            .conn
            .query_row(
                "SELECT mem_peak_mib, lowered_peak_mib FROM origin_routes WHERE task_id = ?1",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((Some(submitted), lowered)) = saved else {
            return Ok(match saved {
                None => PeakChange::NoRoute,
                Some(_) => PeakChange::NoPeak,
            });
        };
        // an ended task holds no room, whatever peak is asked for
        let active: bool = self.conn.query_row(
            &format!(
                "SELECT EXISTS (SELECT 1 FROM origin_routes WHERE task_id = ?1 AND {})
                     OR EXISTS (SELECT 1 FROM tasks
                                WHERE id = ?1 AND status IN ('queued', 'running'))",
                super::schema::HELD_ROUTE
            ),
            [&id],
            |row| row.get(0),
        )?;
        if !active {
            return Ok(PeakChange::Ended);
        }
        let current = lowered.unwrap_or(submitted);
        if mib > current {
            let current = stored_mem_peak(Some(current))?.ok_or_else(|| AppError::Internal {
                message: format!("task {task} lost its memory peak"),
            })?;
            return Ok(PeakChange::Raise { current });
        }
        // the submitted peak itself is no change, and the column holds only a lower one
        if mib < submitted {
            self.conn.execute(
                "UPDATE origin_routes SET lowered_peak_mib = ?2 WHERE task_id = ?1",
                params![id, mib],
            )?;
        }
        Ok(PeakChange::Lowered)
    }

    fn child_pid(&self, task: TaskId) -> Result<Option<u32>, AppError> {
        Ok(self
            .conn
            .query_row(
                "SELECT child_pid FROM tasks WHERE id = ?1",
                params![task.to_string()],
                |row| row.get::<_, Option<u32>>(0),
            )
            .optional()?
            .flatten())
    }
}
