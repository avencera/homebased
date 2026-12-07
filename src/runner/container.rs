//! Task-run worker for a container task: launch or adopt, then record the witness

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use tokio::time;
use tracing::warn;

use super::{
    CANCELLATION_POLL, Sigterm, is_cancel_requested, lock_store, next_handle, record_exit,
    spawn_cancel_check,
};
use crate::container::docker::{CreateContext, DockerCli, append_note, create_args};
use crate::container::lifecycle::{
    CONTAINER_TIMING, ContainerLedger, ContainerRun, ContainerRunEnd, Interrupt, Interrupts,
    OBSERVED_EXIT_FILE, ObservedContainerExit, read_observed_exit, write_observed_exit,
};
use crate::container::{ContainerUser, ContainerWorkload, check_container_host};
use crate::domain::{
    ContainerId, ExitReason, ProcessGroupExitEvidence, ProcessStatus, TaskExitEvidence, TaskId,
    TaskRow,
};
use crate::error::AppError;
use crate::home::TaskPaths;
use crate::store::Store;

/// How this worker came to the container task
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Entry {
    /// This worker won the queued-to-running transition and creates the container
    Launch,
    /// An earlier worker stopped while the task ran; adopt its container
    Adopt,
}

/// Supervise one container task and record how it ended
pub(super) async fn run(
    store: &Arc<Mutex<Store>>,
    row: &TaskRow,
    workload: &ContainerWorkload,
    paths: &TaskPaths,
    entry: Entry,
    sigterm: &mut Sigterm,
) -> Result<(), AppError> {
    let id = row.id;
    let engine = DockerCli::new(row.binary.clone(), row.env.clone());
    let ledger = StoreLedger {
        store,
        task: id,
        observed_exit_path: paths.dir.join(OBSERVED_EXIT_FILE),
    };
    let mut interrupts = WorkerInterrupts::new(store, id, sigterm);
    let mut run = ContainerRun::new(
        &engine,
        &ledger,
        &mut interrupts,
        id,
        paths.output.clone(),
        CONTAINER_TIMING,
    );
    let end = match entry {
        Entry::Launch => {
            // a host input that disappeared since acceptance fails before any Docker call
            if let Err(error) = check_container_host(workload) {
                let message = error.to_string();
                append_note(&paths.output, &message);
                return record_exit(
                    store,
                    id,
                    paths,
                    &ExitReason::SpawnFailed { message },
                    ProcessGroupExitEvidence::NoChildSpawned.into(),
                    row,
                )
                .await;
            }
            let args = create_args(
                workload,
                &CreateContext {
                    task: id,
                    cidfile: &paths.container_cid,
                    default_user: ContainerUser::current(),
                },
            );
            run.launch(&args, &paths.container_cid).await
        }
        Entry::Adopt => run.adopt(&paths.container_cid).await,
    };
    match end {
        ContainerRunEnd::Finished { reason, evidence } => {
            record_exit(
                store,
                id,
                paths,
                &reason,
                TaskExitEvidence {
                    // the worker's Docker clients prove nothing about the container
                    process_group: ProcessGroupExitEvidence::Unconfirmed,
                    container: evidence,
                },
                row,
            )
            .await
        }
        ContainerRunEnd::Lost { note } => {
            append_note(&paths.output, &note);
            if lock_store(store)
                .cas_status(id, ProcessStatus::Running, ProcessStatus::Lost)?
                .is_none()
            {
                warn!(%id, "container task changed before it could be marked lost");
            }
            Ok(())
        }
        // the container keeps running; the daemon starts a worker that adopts it
        ContainerRunEnd::Detached => Ok(()),
    }
}

/// Task records that the container witness writes through the worker's store
struct StoreLedger<'a> {
    store: &'a Arc<Mutex<Store>>,
    task: TaskId,
    observed_exit_path: PathBuf,
}

impl ContainerLedger for StoreLedger<'_> {
    fn saved_container(&self) -> Result<Option<ContainerId>, AppError> {
        Ok(lock_store(self.store)
            .task_container(self.task)?
            .and_then(|record| record.container_id))
    }

    fn save_container(&self, id: &ContainerId) -> Result<(), AppError> {
        lock_store(self.store).save_task_container_id(self.task, id)
    }

    fn record_started(&self) -> Result<(), AppError> {
        let store = lock_store(self.store);
        store.record_task_container_started(self.task)?;
        store.confirm_job_run_started(self.task)
    }

    fn record_observed(&self) -> Result<(), AppError> {
        lock_store(self.store).reset_task_container_adoptions(self.task)
    }

    fn observed_exit(&self) -> Result<Option<ObservedContainerExit>, AppError> {
        Ok(read_observed_exit(&self.observed_exit_path)?)
    }

    fn save_observed_exit(&self, exit: &ObservedContainerExit) -> Result<(), AppError> {
        write_observed_exit(&self.observed_exit_path, exit)
    }
}

/// Cancellation marker and SIGTERM as seen by the worker
///
/// SIGTERM with a saved cancellation marker cancels the task. SIGTERM without
/// one only stops this worker; the container keeps running for a later worker
struct WorkerInterrupts<'a> {
    store: &'a Arc<Mutex<Store>>,
    task: TaskId,
    sigterm: &'a mut Sigterm,
    poll: time::Interval,
    in_flight: Option<tokio::task::JoinHandle<Result<bool, AppError>>>,
}

impl<'a> WorkerInterrupts<'a> {
    fn new(store: &'a Arc<Mutex<Store>>, task: TaskId, sigterm: &'a mut Sigterm) -> Self {
        let mut poll = time::interval(CANCELLATION_POLL);
        poll.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        Self {
            store,
            task,
            sigterm,
            poll,
            in_flight: None,
        }
    }
}

impl Interrupts for WorkerInterrupts<'_> {
    fn cancel_requested(&mut self) -> bool {
        match lock_store(self.store).require_task(self.task) {
            Ok(row) => row.cancel_requested_at.is_some(),
            Err(error) => {
                warn!(task = %self.task, "read cancellation state: {error}");
                false
            }
        }
    }

    async fn next(&mut self) -> Interrupt {
        loop {
            tokio::select! {
                () = self.sigterm.wait() => {
                    let cancelled = match is_cancel_requested(self.store, self.task).await {
                        Ok(requested) => requested,
                        Err(error) => {
                            warn!(task = %self.task, "read cancellation state: {error}");
                            false
                        }
                    };
                    return if cancelled {
                        Interrupt::Cancel
                    } else {
                        Interrupt::Detach
                    };
                }
                checked = next_handle(&mut self.in_flight) => match checked {
                    Ok(Ok(true)) => return Interrupt::Cancel,
                    Ok(Ok(false)) => {}
                    Ok(Err(error)) => warn!(task = %self.task, "read cancellation state: {error}"),
                    Err(error) => warn!(task = %self.task, "cancellation check task: {error}"),
                },
                _ = self.poll.tick() => {
                    if self.in_flight.is_none() {
                        self.in_flight = Some(spawn_cancel_check(self.store, self.task));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::signal::unix::{SignalKind, signal};
    use tokio::time;

    use super::WorkerInterrupts;
    use crate::container::lifecycle::{Interrupt, Interrupts};
    use crate::domain::{TaskEnv, TaskId, TaskName, TaskWorkload, ThreadId, Workload};
    use crate::envrc::EnvrcPolicy;
    use crate::home::Home;
    use crate::invocation::CommandLine;
    use crate::runner::{Sigterm, lock_store};
    use crate::store::{NewTask, Store, new_queued_task};

    #[tokio::test]
    async fn worker_interrupts_preserves_sigterm_when_dropped_mid_db_check() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let id = TaskId::new();
        let store = Store::open(&home.db_path()).unwrap();
        let row = new_queued_task(NewTask {
            id,
            name: TaskName::parse("container sigterm latch").unwrap(),
            thread: ThreadId(uuid::Uuid::now_v7()),
            workload: Workload::Task(TaskWorkload {
                command: CommandLine::try_from_argv(vec!["/bin/true".into()]).unwrap(),
                envrc: EnvrcPolicy::Ignore,
            }),
            cwd: "/tmp".into(),
            timeout: Duration::from_secs(30),
            env: TaskEnv {
                path: "/bin".into(),
                home: "/tmp".into(),
            },
            binary: "/bin/true".into(),
        });
        store.insert_task(&row).unwrap();
        let store = Arc::new(Mutex::new(store));
        let mut sigterm = Sigterm::pre_triggered(signal(SignalKind::terminate()).unwrap());
        let mut interrupts = WorkerInterrupts::new(&store, id, &mut sigterm);

        // hold the store lock on another thread so `next()` blocks in
        // `is_cancel_requested` and gets dropped when the outer select picks
        // another branch
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder_store = store.clone();
        let holder = std::thread::spawn(move || {
            let _held = lock_store(&holder_store);
            let _ = locked_tx.send(());
            let _ = release_rx.recv();
        });
        locked_rx.recv().unwrap();
        let raced = tokio::select! {
            _ = interrupts.next() => false,
            () = time::sleep(Duration::from_millis(50)) => true,
        };
        let _ = release_tx.send(());
        holder.join().unwrap();
        assert!(
            raced,
            "outer select must drop interrupts.next() mid-DB-check"
        );

        // the next poll must still observe the latched SIGTERM and detach
        let next = time::timeout(Duration::from_secs(2), interrupts.next())
            .await
            .unwrap();
        assert_eq!(next, Interrupt::Detach);
    }
}
