//! Queue invariants that store tests and the queue simulation both check,
//! and the delivery cursors the simulation reads

use rusqlite::OptionalExtension;

use super::Store;
use crate::queue::delivery::RoutedJobEvent;
use crate::queue::{JobEvent, JobId};

impl Store {
    /// Check every stored queue invariant, naming the first that fails
    ///
    /// Positions are dense within each level, a job is active exactly when it
    /// owns a launching, executing, or stopping run, and each run's task
    /// belongs to the run's job, number, and step
    pub(crate) fn check_queue_invariants(&self) -> Result<(), String> {
        let text = |error: rusqlite::Error| error.to_string();
        let mut statement = self
            .conn
            .prepare(
                "SELECT machine, priority, position FROM resource_jobs
                 WHERE position IS NOT NULL ORDER BY machine, priority, position",
            )
            .map_err(text)?;
        let slots: Vec<(String, i64, i64)> = statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .map_err(text)?
            .collect::<Result<_, _>>()
            .map_err(text)?;
        let mut expected = 0;
        let mut level: Option<(String, i64)> = None;
        for (machine, priority, position) in slots {
            let key = Some((machine, priority));
            if key != level {
                level = key;
                expected = 0;
            }
            expected += 1;
            if position != expected {
                return Err(format!(
                    "slots of {level:?} are not dense: {position} where {expected} belongs"
                ));
            }
        }

        let mismatched: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM resource_jobs j
                 LEFT JOIN resources r ON r.run_job = j.id
                    AND r.run_phase IN ('launching', 'executing', 'stopping')
                 WHERE (j.state = 'active') != (r.id IS NOT NULL)
                    OR (j.state = 'active' AND j.active_resource != r.id)",
                [],
                |row| row.get(0),
            )
            .map_err(text)?;
        if mismatched != 0 {
            return Err(format!("{mismatched} active jobs do not match their runs"));
        }

        let foreign_runs: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM resources r JOIN tasks t ON t.id = r.run_task
                 WHERE t.resource_job_id IS NOT r.run_job OR t.run_number IS NOT r.run_number
                    OR t.step_index IS NOT r.run_step",
                [],
                |row| row.get(0),
            )
            .map_err(text)?;
        if foreign_runs != 0 {
            return Err(format!(
                "{foreign_runs} run tasks do not match their active runs"
            ));
        }
        Ok(())
    }

    /// Last event of `job` the authority's outbox counts as acknowledged
    pub(crate) fn job_acknowledged_seq(&self, job: JobId) -> Result<u64, String> {
        let seq: Option<i64> = self
            .conn
            .query_row(
                "SELECT acknowledged_seq FROM resource_job_delivery WHERE job_id = ?1",
                [job.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        u64::try_from(seq.unwrap_or(0)).map_err(|error| error.to_string())
    }

    /// Every event in `job`'s origin inbox, in sequence order
    pub(crate) fn job_inbox_events(&self, job: JobId) -> Result<Vec<JobEvent>, String> {
        let text = |error: rusqlite::Error| error.to_string();
        let mut statement = self
            .conn
            .prepare("SELECT event_json FROM resource_job_inbox WHERE job_id = ?1 ORDER BY seq")
            .map_err(text)?;
        let rows: Vec<String> = statement
            .query_map([job.to_string()], |row| row.get(0))
            .map_err(text)?
            .collect::<Result<_, _>>()
            .map_err(text)?;
        rows.iter()
            .map(|json| {
                serde_json::from_str::<RoutedJobEvent>(json)
                    .map(|envelope| envelope.event)
                    .map_err(|error| error.to_string())
            })
            .collect()
    }
}
