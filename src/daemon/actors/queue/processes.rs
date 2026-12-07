//! The worker processes behind queue runs
//!
//! The queue actor decides from durable state; starting, watching, signalling
//! and sweeping the processes of a run goes through [`RunProcesses`]. The
//! daemon uses [`Supervised`], which hands each step to the supervisor and the
//! cleanup sweep exactly as before the seam existed. Simulation tests put
//! seeded fake workers behind the same trait

use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::sync::Arc;

use nix::unistd::Pid;
use ractor::ActorRef;
use tokio::sync::watch;

use crate::cleanup::{self, CleanupTiming, GroupOutcome, SweepOutcome};
use crate::daemon::actors::supervisor::SupervisorMsg;
use crate::daemon::actors::{call, task};
use crate::domain::{
    ProcessGroupExitEvidence, ProcessStatus, TaskId, TaskRow, WorkExitEvidence, Workload,
};
use crate::error::AppError;
use crate::home::Home;
use crate::queue::CleanupFailure;
use crate::queue::checkpoint::Checkpoint;
use crate::store::CancelResult;

/// Starts, watches, signals and sweeps the worker of each queue run
pub(crate) trait RunProcesses: Send + Sync + 'static {
    /// Start the worker of the reserved run `task`, or end the run as a spawn
    /// failure when preparing its files failed
    fn launch(
        &self,
        task: TaskId,
        prepared: Result<(), AppError>,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    /// Watch the worker of a stored run; this never starts one
    fn observe(&self, task: TaskId) -> impl Future<Output = Result<(), AppError>> + Send;

    /// Watch the workers of multiple stored runs, skipping any already watched
    fn observe_many(&self, tasks: &[TaskId]) -> impl Future<Output = Result<(), AppError>> + Send {
        async move {
            for &task in tasks {
                self.observe(task).await?;
            }
            Ok(())
        }
    }

    /// Tell the worker that the store committed its stop marker
    fn signal_stop(&self, task: TaskId, result: &CancelResult);

    /// Ask the run to yield at its next checkpoint
    fn request_yield(&self, checkpoint: &Checkpoint) -> Result<(), AppError>;

    /// Kill what the ended run `row` left behind, sparing `protected`
    fn cleanup(
        &self,
        row: TaskRow,
        protected: BTreeSet<Pid>,
    ) -> impl Future<Output = Result<(), CleanupFailure>> + Send;
}

/// Real workers, launched and watched by the daemon's supervisor
pub(crate) struct Supervised {
    /// State directory of this daemon
    pub home: Home,
    /// Worker launch and watch owner
    pub supervisor: ActorRef<SupervisorMsg>,
    /// Live set of tasks that already have a running `TaskActor`
    pub watched: watch::Receiver<Arc<HashSet<TaskId>>>,
}

impl RunProcesses for Supervised {
    async fn launch(&self, task: TaskId, prepared: Result<(), AppError>) -> Result<(), AppError> {
        call(&self.supervisor, |reply| SupervisorMsg::LaunchQueueRun {
            task,
            prepared,
            reply,
        })
        .await
    }

    async fn observe(&self, task: TaskId) -> Result<(), AppError> {
        if self.watched.borrow().contains(&task) {
            return Ok(());
        }
        call(&self.supervisor, |reply| SupervisorMsg::ObserveQueueRun {
            task,
            reply,
        })
        .await
    }

    async fn observe_many(&self, tasks: &[TaskId]) -> Result<(), AppError> {
        let unwatched: Vec<TaskId> = {
            let watched = self.watched.borrow();
            tasks
                .iter()
                .copied()
                .filter(|task| !watched.contains(task))
                .collect()
        };
        if unwatched.is_empty() {
            return Ok(());
        }
        call(&self.supervisor, |reply| SupervisorMsg::ObserveQueueRuns {
            tasks: unwatched,
            reply,
        })
        .await
    }

    fn signal_stop(&self, task: TaskId, result: &CancelResult) {
        task::signal_stop(task, result);
    }

    fn request_yield(&self, checkpoint: &Checkpoint) -> Result<(), AppError> {
        checkpoint.request_yield(&self.home)
    }

    async fn cleanup(&self, row: TaskRow, protected: BTreeSet<Pid>) -> Result<(), CleanupFailure> {
        tokio::task::spawn_blocking(move || cleanup_run(&row, &protected))
            .await
            .unwrap_or_else(|error| {
                Err(cleanup::CleanupFailure::EnumerationFailed {
                    message: format!("cleanup thread: {error}"),
                }
                .into())
            })
    }
}

fn cleanup_run(row: &TaskRow, protected: &BTreeSet<Pid>) -> Result<(), CleanupFailure> {
    if matches!(row.workload, Workload::Container(_)) {
        return match row.work_exit_evidence() {
            WorkExitEvidence::Unconfirmed => Err(CleanupFailure::ContainerUnconfirmed),
            _ => Ok(()),
        };
    }
    if row.status() == ProcessStatus::Lost {
        let Some(child) = row.child else {
            return Err(CleanupFailure::ProcessGroupUnconfirmed);
        };
        if let GroupOutcome::Incomplete(failure) =
            cleanup::cleanup_lost_group(child, row.id, protected, CleanupTiming::STANDARD)
        {
            return Err(failure.into());
        }
    } else if row.process_group_exit_evidence == ProcessGroupExitEvidence::Unconfirmed {
        return Err(CleanupFailure::ProcessGroupUnconfirmed);
    }
    match cleanup::sweep_marker(
        row.id,
        row.child.map(|child| child.start),
        protected,
        CleanupTiming::STANDARD,
    ) {
        SweepOutcome::Completed { .. } => Ok(()),
        SweepOutcome::Incomplete(failure) => Err(failure.into()),
    }
}
