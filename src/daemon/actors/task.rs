//! One `TaskActor` per non-terminal task: flock watch, apply, inactivity timer

use std::io;
#[cfg(target_os = "macos")]
use std::os::fd::AsRawFd;
use std::os::fd::{FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Utc};
use nix::unistd::Pid;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::task::AbortHandle;

use crate::cleanup;
use crate::clock::Clock;
use crate::container::lifecycle::{OBSERVED_EXIT_FILE, read_observed_exit};
use crate::daemon::actors::{StoreMsg, call};
use crate::domain::{
    AgentKind, ContainerExitEvidence, ExitReason, ProcessGroupExitEvidence, ProcessStatus,
    TaskExitEvidence, TaskId, TaskRow, TaskState, Workload,
};
use crate::error::AppError;
use crate::home::{self, Home, LockMode};
use crate::runner::{self, SignalWorkerOutcome};
use crate::store::{CancelResult, ExitJson};
use crate::usage;

/// Retry interval when an attention event cannot be committed
const ATTENTION_RETRY: Duration = Duration::from_secs(30);

/// Initial retry delay when terminal settlement fails transiently after lock release
const SETTLEMENT_RETRY_INITIAL: Duration = Duration::from_millis(250);

/// Upper bound on exponential backoff between settlement retries
const SETTLEMENT_RETRY_MAX: Duration = Duration::from_secs(30);

/// Adopting workers that may stop in a row before they reach a container
///
/// Each worker that reaches the container ends the streak, so this bounds only
/// a worker that keeps failing before it can observe the container
const CONTAINER_ADOPTION_LIMIT: u32 = 3;

/// Longest single sleep before the deadline is recomputed from the wall clock
/// and `output.log` mtime. The inactivity timer has no product maximum, so
/// bounded hops re-check for wall-clock changes and new output, and keep each
/// sleep within a practical timer limit
const ATTENTION_HOP_MAX: Duration = Duration::from_secs(3600);

/// Per-task messages
pub enum TaskMsg {
    /// `runner.lock` is free; apply `exit.json` or Lost
    LockReleased,
    /// Output-inactivity timer fired
    AttentionDue,
}

/// Holds refs; `Arguments` is the `TaskId`
pub struct TaskActor {
    /// State dir
    pub home: Home,
    /// Store actor
    pub(crate) store: ActorRef<StoreMsg>,
    /// Wall-clock time for the inactivity check
    pub(crate) clock: Clock,
}

/// In-memory attention phase for one watch actor
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttentionPhase {
    /// Timer may still fire
    Armed,
    /// Produced, or the task went terminal; no further reminder
    Done,
}

/// Bounded exponential backoff for retrying settlement after transient failures
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SettlementBackoff {
    attempts: u32,
}

impl SettlementBackoff {
    const fn new() -> Self {
        Self { attempts: 0 }
    }

    fn next_delay(&mut self) -> Duration {
        let shift = self.attempts.min(10);
        self.attempts = self.attempts.saturating_add(1);
        let factor = 1_u32.checked_shl(shift).unwrap_or(u32::MAX);
        SETTLEMENT_RETRY_INITIAL
            .saturating_mul(factor)
            .min(SETTLEMENT_RETRY_MAX)
    }
}

/// Observation phase for a task's worker lock and terminal settlement
enum LockPhase {
    /// Watching a live worker via child exit, pidfd/kqueue, or detached flock thread
    Watching { watcher: Option<AbortHandle> },
    /// Waiting to retry settlement after a transient store or watcher error
    Retrying {
        backoff: SettlementBackoff,
        timer: AbortHandle,
    },
    /// Settled or actively processing a lock release
    Idle,
}

impl LockPhase {
    fn abort(&mut self) {
        match std::mem::replace(self, Self::Idle) {
            Self::Watching {
                watcher: Some(handle),
            }
            | Self::Retrying { timer: handle, .. } => handle.abort(),
            Self::Watching { watcher: None } | Self::Idle => {}
        }
    }

    fn take_backoff_and_abort(&mut self) -> SettlementBackoff {
        match std::mem::replace(self, Self::Idle) {
            Self::Retrying { backoff, timer } => {
                timer.abort();
                backoff
            }
            Self::Watching { watcher } => {
                if let Some(handle) = watcher {
                    handle.abort();
                }
                SettlementBackoff::new()
            }
            Self::Idle => SettlementBackoff::new(),
        }
    }
}

/// Runtime state of one watch actor
pub struct TaskWatch {
    id: TaskId,
    attention: AttentionPhase,
    attention_timer: Option<AbortHandle>,
    lock_phase: LockPhase,
}

impl TaskWatch {
    fn replace_attention_timer(&mut self, timer: AbortHandle) {
        self.cancel_attention_timer();
        self.attention_timer = Some(timer);
    }

    fn cancel_attention_timer(&mut self) {
        if let Some(timer) = self.attention_timer.take() {
            timer.abort();
        }
    }

    fn set_lock_phase(&mut self, phase: LockPhase) {
        self.lock_phase.abort();
        self.lock_phase = phase;
    }
}

impl Drop for TaskWatch {
    fn drop(&mut self) {
        self.cancel_attention_timer();
        self.lock_phase.abort();
    }
}

impl Actor for TaskActor {
    type Msg = TaskMsg;
    type State = TaskWatch;
    type Arguments = TaskId;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        id: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        let row = call(&self.store, |reply| StoreMsg::GetTask { id, reply })
            .await?
            .ok_or(AppError::TaskNotFound { id })?;
        let lock_watcher = watch_worker(&myself, &self.home, id, row.pid())?;

        let (attention, attention_timer) = if row.state.is_terminal() || row.check_due_at.is_some()
        {
            (AttentionPhase::Done, None)
        } else {
            let output = self.home.task_paths(id).output;
            let timer = arm_attention_timer(myself.clone(), &row, output, self.clock);
            (AttentionPhase::Armed, Some(timer))
        };
        Ok(TaskWatch {
            id,
            attention,
            attention_timer,
            lock_phase: LockPhase::Watching {
                watcher: lock_watcher,
            },
        })
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match message {
            TaskMsg::LockReleased => {
                let mut backoff = state.lock_phase.take_backoff_and_abort();
                match apply_after_lock(self, state.id).await {
                    Ok(AfterLock::Settled) => myself.stop(None),
                    Ok(AfterLock::WorkerRunning(pid)) => {
                        match watch_worker(&myself, &self.home, state.id, pid) {
                            Ok(watcher) => {
                                state.set_lock_phase(LockPhase::Watching { watcher });
                            }
                            Err(err) => {
                                let delay = backoff.next_delay();
                                tracing::warn!(
                                    id = %state.id,
                                    retry_ms = delay.as_millis(),
                                    "watch adopting worker, retrying: {err}"
                                );
                                let timer = schedule_settlement_retry(&myself, delay);
                                state.set_lock_phase(LockPhase::Retrying { backoff, timer });
                            }
                        }
                    }
                    Err(err) => {
                        let delay = backoff.next_delay();
                        tracing::warn!(
                            id = %state.id,
                            retry_ms = delay.as_millis(),
                            "apply after lock failed, retrying: {err}"
                        );
                        let timer = schedule_settlement_retry(&myself, delay);
                        state.set_lock_phase(LockPhase::Retrying { backoff, timer });
                    }
                }
            }
            TaskMsg::AttentionDue => {
                state.cancel_attention_timer();
                if state.attention != AttentionPhase::Armed {
                    return Ok(());
                }
                match start_attention_reminder(self, myself.clone(), state.id).await {
                    Ok(AttentionStep::Deferred(timer)) => {
                        state.replace_attention_timer(timer);
                    }
                    Ok(AttentionStep::Done) => state.attention = AttentionPhase::Done,
                    Err(err) => {
                        tracing::warn!(id = %state.id, "attention reminder: {err}");
                        state.replace_attention_timer(schedule_attention_retry(&myself));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Watch a task worker until it exits and releases `runner.lock`
///
/// Prefers zero-thread async notifications: Tokio's `SIGCHLD` child reaper for
/// workers spawned by this daemon, or `pidfd_open` (Linux) / `kqueue` `NOTE_EXIT`
/// (macOS) for cross-restart recovered workers with a verified PID. Falls back to
/// a detached blocking `flock` thread only when no PID can be watched safely or
/// `runner.lock` stays held after the worker exits
fn watch_worker(
    myself: &ActorRef<TaskMsg>,
    home: &Home,
    id: TaskId,
    known_pid: Option<i32>,
) -> Result<Option<AbortHandle>, AppError> {
    let lock_path = home.task_paths(id).runner_lock;
    match home::flock_exclusive(&lock_path, LockMode::NonBlocking) {
        Ok(_lock) => {
            if let Err(err) = myself.cast(TaskMsg::LockReleased) {
                tracing::debug!(%id, "lock watch cast: {err}");
            }
            return Ok(None);
        }
        Err(AppError::LockHeld { .. }) => {}
        Err(err) => {
            tracing::warn!(%id, "non-blocking flock check: {err}");
            if let Err(cast_err) = myself.cast(TaskMsg::LockReleased) {
                tracing::debug!(%id, "lock watch cast: {cast_err}");
            }
            return Ok(None);
        }
    }

    // tier 1: direct child spawned by this daemon (reaped via Tokio SIGCHLD)
    if let Some((_pid, mut exited)) = runner::spawned_worker_exit(id) {
        let watch = myself.clone();
        let handle = tokio::spawn(async move {
            while !*exited.borrow_and_update() {
                if exited.changed().await.is_err() {
                    break;
                }
            }
            finish_after_worker_exit(&watch, &lock_path, id).await;
        });
        return Ok(Some(handle.abort_handle()));
    }

    // tier 2: recovered worker from before a daemon restart, watched by pidfd/kqueue
    if let Some(pid) = known_pid {
        match PidExitWatcher::open(pid) {
            Ok(PidOpen::AlreadyExited) => {
                let watch = myself.clone();
                let handle = tokio::spawn(async move {
                    finish_after_worker_exit(&watch, &lock_path, id).await;
                });
                return Ok(Some(handle.abort_handle()));
            }
            Ok(PidOpen::Watching(watcher)) => {
                // verify identity while the watcher pins the PID so PID reuse
                // cannot stall the watch on an unrelated process
                if cleanup::is_task_worker(Pid::from_raw(pid), id) {
                    let watch = myself.clone();
                    let handle = tokio::spawn(async move {
                        if let Err(err) = watcher.wait().await {
                            tracing::warn!(%id, pid, "async pid exit watch: {err}");
                        }
                        finish_after_worker_exit(&watch, &lock_path, id).await;
                    });
                    return Ok(Some(handle.abort_handle()));
                }
                // if the worker exited between open and cmdline read, the lock is already free
                if home::flock_exclusive(&lock_path, LockMode::NonBlocking).is_ok() {
                    if let Err(err) = myself.cast(TaskMsg::LockReleased) {
                        tracing::debug!(%id, "lock watch cast: {err}");
                    }
                    return Ok(None);
                }
            }
            Err(err) => {
                tracing::debug!(%id, pid, "pid exit watcher unavailable, falling back to flock: {err}");
            }
        }
    }

    // tier 3: unknown or unverifiable recovered PID falls back to blocking flock
    watch_runner_lock_blocking(myself, lock_path, id)?;
    Ok(None)
}

/// Confirm `runner.lock` is released after a watched worker exits, falling back
/// to a blocking flock only if another holder still owns the lock
async fn finish_after_worker_exit(myself: &ActorRef<TaskMsg>, lock_path: &Path, id: TaskId) {
    // allow a brief window for kernel fd teardown after exit notification
    for attempt in 0..10 {
        match home::flock_exclusive(lock_path, LockMode::NonBlocking) {
            Ok(_lock) => {
                if let Err(err) = myself.cast(TaskMsg::LockReleased) {
                    tracing::debug!(%id, "lock watch cast: {err}");
                }
                return;
            }
            Err(AppError::LockHeld { .. }) if attempt < 9 => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(AppError::LockHeld { .. }) => {
                if let Err(err) = watch_runner_lock_blocking(myself, lock_path.to_path_buf(), id) {
                    tracing::warn!(%id, "fallback flock watch: {err}");
                    let _ = myself.cast(TaskMsg::LockReleased);
                }
                return;
            }
            Err(err) => {
                tracing::warn!(%id, "flock check after worker exit: {err}");
                if let Err(cast_err) = myself.cast(TaskMsg::LockReleased) {
                    tracing::debug!(%id, "lock watch cast: {cast_err}");
                }
                return;
            }
        }
    }
}

/// Fallback blocking `flock` watcher for recovered workers without a watchable PID
///
/// A dedicated OS thread, not `spawn_blocking`: the `flock` is uninterruptible
/// and the tokio blocking pool waits for every thread on runtime drop, which
/// would hold `serve` open past SIGTERM until the worker exits (REQ-23, DEC-21).
/// This thread may outlive the runtime; the cast simply fails once the actor is gone
fn watch_runner_lock_blocking(
    myself: &ActorRef<TaskMsg>,
    lock_path: PathBuf,
    id: TaskId,
) -> Result<(), AppError> {
    let watch = myself.clone();
    std::thread::Builder::new()
        .name(format!("hb-lock-{id}"))
        .spawn(move || {
            if let Err(err) = home::flock_exclusive(&lock_path, LockMode::Blocking) {
                tracing::warn!(%id, "flock watch: {err}");
            }
            if let Err(err) = watch.cast(TaskMsg::LockReleased) {
                tracing::debug!(%id, "lock watch cast: {err}");
            }
        })
        .map(|_| ())
        .map_err(|err| AppError::Internal {
            message: format!("spawn lock watch thread: {err}"),
        })
}

enum PidOpen {
    Watching(PidExitWatcher),
    AlreadyExited,
}

#[cfg(target_os = "linux")]
struct PidExitWatcher {
    fd: tokio::io::unix::AsyncFd<OwnedFd>,
}

#[cfg(target_os = "linux")]
impl PidExitWatcher {
    fn open(pid: i32) -> io::Result<PidOpen> {
        if pid <= 0 {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        // SAFETY: pidfd_open takes a PID and flags and returns an O_CLOEXEC fd or -1
        let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        if raw < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ESRCH) {
                return Ok(PidOpen::AlreadyExited);
            }
            return Err(err);
        }
        let fd = i32::try_from(raw).map_err(|_| io::Error::other("pidfd out of i32 range"))?;
        // SAFETY: kernel just returned this descriptor and nothing else owns it
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        let async_fd =
            tokio::io::unix::AsyncFd::with_interest(owned, tokio::io::Interest::READABLE)?;
        Ok(PidOpen::Watching(Self { fd: async_fd }))
    }

    async fn wait(self) -> io::Result<()> {
        // a pidfd signals readable once the process has exited
        let _guard = self.fd.readable().await?;
        Ok(())
    }
}

#[cfg(target_os = "macos")]
struct PidExitWatcher {
    kq: tokio::io::unix::AsyncFd<OwnedFd>,
}

#[cfg(target_os = "macos")]
impl PidExitWatcher {
    fn open(pid: i32) -> io::Result<PidOpen> {
        if pid <= 0 {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        // SAFETY: kqueue takes no arguments and returns a new descriptor or -1
        let raw = unsafe { libc::kqueue() };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: kernel just returned this descriptor and nothing else owns it
        let owned = unsafe { OwnedFd::from_raw_fd(raw) };
        // XNU rejects `F_SETFL(O_NONBLOCK)` on kqueue descriptors with ENOTTY;
        // `kevent` with a zero timeout is already non-blocking
        nix::fcntl::fcntl(
            &owned,
            nix::fcntl::FcntlArg::F_SETFD(nix::fcntl::FdFlag::FD_CLOEXEC),
        )
        .map_err(io::Error::from)?;

        let change = libc::kevent {
            ident: pid as libc::uintptr_t,
            filter: libc::EVFILT_PROC,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: libc::NOTE_EXIT,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        // SAFETY: change is an initialized kevent of length 1
        let status = unsafe {
            libc::kevent(
                owned.as_raw_fd(),
                &change,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if status < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ESRCH) {
                return Ok(PidOpen::AlreadyExited);
            }
            return Err(err);
        }
        let kq = tokio::io::unix::AsyncFd::with_interest(owned, tokio::io::Interest::READABLE)?;
        Ok(PidOpen::Watching(Self { kq }))
    }

    async fn wait(self) -> io::Result<()> {
        loop {
            let mut guard = self.kq.readable().await?;
            // SAFETY: kevent is plain integer/pointer fields, so zeroed is valid
            let mut event: libc::kevent = unsafe { std::mem::zeroed() };
            let zero = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: event holds 1 writable kevent and zero is a valid timeout
            let count = unsafe {
                libc::kevent(
                    self.kq.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    &mut event,
                    1,
                    &zero,
                )
            };
            if count > 0 {
                return Ok(());
            }
            if count == 0 {
                guard.clear_ready();
                continue;
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
    }
}

/// Time left before an inactivity reminder is due. Saturating throughout:
/// neither a timeout near `u64::MAX` nor a clock that moved backwards can
/// overflow or collapse the wait to zero
fn inactivity_wait(
    created_at: DateTime<Utc>,
    last_output_at: Option<DateTime<Utc>>,
    timeout: Duration,
    now: DateTime<Utc>,
) -> Duration {
    let activity_at = last_output_at
        .filter(|at| *at > created_at)
        .unwrap_or(created_at);
    let elapsed = (now - activity_at).to_std().unwrap_or(Duration::ZERO);
    timeout.saturating_sub(elapsed)
}

/// Modification time of a non-empty `output.log`. An empty or missing file is
/// not activity: the runner creates the log at spawn
pub(crate) fn last_output_at(output: &Path) -> Option<DateTime<Utc>> {
    let metadata = match std::fs::metadata(output) {
        Ok(metadata) if metadata.len() != 0 => metadata,
        Ok(_) => return None,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return None,
        Err(err) => {
            tracing::warn!(path = %output.display(), "output metadata: {err}");
            return None;
        }
    };
    match metadata.modified() {
        Ok(modified) => Some(DateTime::<Utc>::from(modified)),
        Err(err) => {
            tracing::warn!(path = %output.display(), "output modified time: {err}");
            None
        }
    }
}

/// Hand-rolled rather than `send_after`: the wait is re-derived from the wall
/// clock and `output.log` mtime on every hop so a long timeout survives clock
/// changes, suspend, and new output
fn arm_attention_timer(
    myself: ActorRef<TaskMsg>,
    row: &TaskRow,
    output: impl AsRef<Path>,
    clock: Clock,
) -> AbortHandle {
    let created_at = row.created_at;
    let timeout = row.timeout;
    let output = output.as_ref().to_path_buf();
    tokio::spawn(async move {
        loop {
            let wait = inactivity_wait(created_at, last_output_at(&output), timeout, clock.now());
            if wait.is_zero() {
                break;
            }
            tokio::time::sleep(wait.min(ATTENTION_HOP_MAX)).await;
        }
        if let Err(err) = myself.cast(TaskMsg::AttentionDue) {
            tracing::debug!("attention timer cast: {err}");
        }
    })
    .abort_handle()
}

fn schedule_attention_retry(myself: &ActorRef<TaskMsg>) -> AbortHandle {
    myself
        .send_after(ATTENTION_RETRY, || TaskMsg::AttentionDue)
        .abort_handle()
}

fn schedule_settlement_retry(myself: &ActorRef<TaskMsg>, delay: Duration) -> AbortHandle {
    myself
        .send_after(delay, || TaskMsg::LockReleased)
        .abort_handle()
}

/// Outcome of starting one attention attempt
enum AttentionStep {
    /// The task has not started or output resumed, so another check is armed
    Deferred(AbortHandle),
    /// Nothing to produce: already recorded, or the task is terminal
    Done,
}

/// Append one inactivity event before any later terminal event can be produced
async fn start_attention_reminder(
    actor: &TaskActor,
    myself: ActorRef<TaskMsg>,
    id: TaskId,
) -> Result<AttentionStep, AppError> {
    let Some(row) = call(&actor.store, |reply| StoreMsg::GetTask { id, reply }).await? else {
        return Ok(AttentionStep::Done);
    };

    if row.check_due_at.is_some() {
        return Ok(AttentionStep::Done);
    }
    match row.state {
        TaskState::Queued => {
            return Ok(AttentionStep::Deferred(schedule_attention_retry(&myself)));
        }
        TaskState::Running { .. } => {}
        TaskState::Finished { .. } | TaskState::Lost | TaskState::Preempted { .. } => {
            return Ok(AttentionStep::Done);
        }
    }

    let output = actor.home.task_paths(id).output;
    if !inactivity_wait(
        row.created_at,
        last_output_at(&output),
        row.timeout,
        actor.clock.now(),
    )
    .is_zero()
    {
        return Ok(AttentionStep::Deferred(arm_attention_timer(
            myself,
            &row,
            output,
            actor.clock,
        )));
    }

    if call(&actor.store, |reply| StoreMsg::QueueTaskJob {
        task: id,
        reply,
    })
    .await?
    .is_some()
    {
        let produced = call(&actor.store, |reply| StoreMsg::QueueCheckDue {
            task: id,
            reply,
        })
        .await?;
        return Ok(if produced {
            AttentionStep::Done
        } else {
            AttentionStep::Deferred(schedule_attention_retry(&myself))
        });
    }
    if !call(&actor.store, |reply| StoreMsg::IsEventTask { id, reply }).await? {
        return Err(AppError::Internal {
            message: format!("task {id} has no durable event identity"),
        });
    }
    call(&actor.store, |reply| StoreMsg::ProduceAttentionEvent {
        id,
        reply,
    })
    .await?;
    Ok(AttentionStep::Done)
}

/// What the watch does after the worker released `runner.lock`
enum AfterLock {
    /// The task has its terminal state, so the watch ends
    Settled,
    /// A worker holds the lock again, so the watch continues
    WorkerRunning(Option<i32>),
}

/// Parsed state of a task's `exit.json` during post-lock settlement
enum ExitJsonState {
    /// Valid exit record written by the worker
    Present(ExitJson),
    /// No `exit.json` exists on disk
    Missing,
    /// `exit.json` exists on disk but could not be parsed (corrupt, truncated, or non-UTF-8)
    Corrupt(String),
}

fn read_exit_json_for_recovery(path: &Path) -> Result<ExitJsonState, io::Error> {
    match std::fs::read(path) {
        Ok(bytes) => match serde_json::from_slice::<ExitJson>(&bytes) {
            Ok(exit) => Ok(ExitJsonState::Present(exit)),
            Err(err) => Ok(ExitJsonState::Corrupt(err.to_string())),
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(ExitJsonState::Missing),
        Err(err) => Err(err),
    }
}

/// Validate that a parsed `exit.json` satisfies the store's exit-evidence and
/// transition invariants so a semantically corrupt file never loops forever
fn validate_exit_json_for_row(row: &TaskRow, exit: &ExitJson) -> Result<(), String> {
    let from = row.status();
    let to = ProcessStatus::from(&exit.reason);
    crate::domain::check_status_transition(from, to).map_err(|err| err.to_string())?;
    let evidence = exit.evidence();
    if evidence.process_group == ProcessGroupExitEvidence::ConfirmedExited
        && from != ProcessStatus::Running
    {
        return Err("confirmed process-group exit requires a running task worker".into());
    }
    if evidence.process_group == ProcessGroupExitEvidence::NoChildSpawned
        && from != ProcessStatus::Queued
        && !matches!(exit.reason, ExitReason::SpawnFailed { .. })
    {
        return Err("no-child evidence after start requires a spawn failure".into());
    }
    if evidence.container != ContainerExitEvidence::Unconfirmed
        && !matches!(row.workload, Workload::Container(_))
    {
        return Err("container evidence requires a container task".into());
    }
    match &evidence.container {
        ContainerExitEvidence::Unconfirmed => Ok(()),
        _ if from != ProcessStatus::Running => {
            Err("container evidence requires a running task worker".into())
        }
        ContainerExitEvidence::NeverStarted
            if !matches!(
                exit.reason,
                ExitReason::SpawnFailed { .. } | ExitReason::Cancelled
            ) =>
        {
            Err("never-started container evidence requires a spawn failure or a cancel".into())
        }
        ContainerExitEvidence::Confirmed { exit_code, .. }
            if !matches!(exit.reason, ExitReason::Cancelled)
                && exit.reason != (ExitReason::Exit { code: *exit_code }) =>
        {
            Err("confirmed container evidence must match the task exit code".into())
        }
        ContainerExitEvidence::NeverStarted | ContainerExitEvidence::Confirmed { .. } => Ok(()),
    }
}

async fn apply_after_lock(actor: &TaskActor, id: TaskId) -> Result<AfterLock, AppError> {
    let Some(row) = call(&actor.store, |reply| StoreMsg::GetTask { id, reply }).await? else {
        return Ok(AfterLock::Settled);
    };
    if row.state.is_terminal() {
        record_missing_usage(actor, &row).await;
        return Ok(AfterLock::Settled);
    }
    let paths = actor.home.task_paths(id);
    // hold the runner lock across settlement (or pass it into adoption) so a
    // concurrent launch retry cannot acquire the lock while we commit Lost/Exit
    let held_lock = if matches!(paths.runner_lock.try_exists(), Ok(true)) {
        match home::flock_exclusive(&paths.runner_lock, LockMode::NonBlocking) {
            Ok(lock) => Some(lock),
            Err(AppError::LockHeld { .. }) => return Ok(AfterLock::WorkerRunning(row.pid())),
            Err(err) => return Err(err),
        }
    } else {
        None
    };
    match read_exit_json_for_recovery(&paths.exit_json)? {
        ExitJsonState::Present(exit) => {
            let mut validation = validate_exit_json_for_row(&row, &exit);
            if validation.is_ok()
                && let ContainerExitEvidence::Confirmed { container_id, .. } =
                    &exit.container_exit_evidence
            {
                let saved_id = call(&actor.store, |reply| StoreMsg::TaskContainer { id, reply })
                    .await?
                    .and_then(|record| record.container_id);
                if let Some(saved_id) = saved_id
                    && saved_id != *container_id
                {
                    validation = Err(format!(
                        "confirmed container evidence {container_id} does not match saved container {saved_id}"
                    ));
                }
            }
            match validation {
                Ok(()) => {
                    apply_exit(actor, row, &exit.reason, exit.evidence()).await?;
                }
                Err(reason) => {
                    tracing::warn!(
                        %id,
                        path = %paths.exit_json.display(),
                        "inconsistent exit.json, falling back to recovery: {reason}"
                    );
                    return settle_corrupt_exit_json(actor, row, held_lock).await;
                }
            }
        }
        ExitJsonState::Missing
            if matches!(row.workload, Workload::Container(_))
                && matches!(row.state, TaskState::Running { .. }) =>
        {
            return adopt_container(actor, row, held_lock).await;
        }
        ExitJsonState::Missing => {
            apply_lost(actor, row).await?;
        }
        ExitJsonState::Corrupt(err) => {
            tracing::warn!(
                %id,
                path = %paths.exit_json.display(),
                "corrupt exit.json, falling back to recovery: {err}"
            );
            return settle_corrupt_exit_json(actor, row, held_lock).await;
        }
    };
    drop(held_lock);
    Ok(AfterLock::Settled)
}

async fn settle_corrupt_exit_json(
    actor: &TaskActor,
    row: TaskRow,
    held_lock: Option<std::fs::File>,
) -> Result<AfterLock, AppError> {
    let paths = actor.home.task_paths(row.id);
    if matches!(row.workload, Workload::Container(_))
        && matches!(row.state, TaskState::Running { .. })
    {
        if apply_observed_container_exit(actor, &row).await? {
            drop(held_lock);
            return Ok(AfterLock::Settled);
        }
        // no valid observed exit record exists; remove the corrupt exit.json and
        // adopt the container so a still-running container is not stranded in Docker.
        // If removal fails (e.g. read-only dir), fall back to Lost instead of looping.
        if let Err(err) = std::fs::remove_file(&paths.exit_json)
            && err.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(
                id = %row.id,
                path = %paths.exit_json.display(),
                "cannot remove corrupt exit.json, marking task lost: {err}"
            );
            apply_lost(actor, row).await?;
            drop(held_lock);
            return Ok(AfterLock::Settled);
        }
        return adopt_container(actor, row, held_lock).await;
    }
    apply_lost(actor, row).await?;
    drop(held_lock);
    Ok(AfterLock::Settled)
}

/// Start a worker that adopts a running container task's container
///
/// The container runs under dockerd, so the task stays running while it runs.
/// The new worker finds the container by its saved ID, ID file, or name, and
/// finishes the witness. A streak of workers that never reach the container
/// ends with the task lost (unless an observed container exit was already persisted)
async fn adopt_container(
    actor: &TaskActor,
    row: TaskRow,
    held_lock: Option<std::fs::File>,
) -> Result<AfterLock, AppError> {
    let id = row.id;
    let claimed = call(&actor.store, |reply| StoreMsg::ClaimContainerAdoption {
        id,
        limit: CONTAINER_ADOPTION_LIMIT,
        reply,
    })
    .await?;
    if !claimed {
        tracing::warn!(%id, "container workers stopped {CONTAINER_ADOPTION_LIMIT} times in a row before they reached the container");
        apply_observed_container_exit_or_lost(actor, row).await?;
        drop(held_lock);
        return Ok(AfterLock::Settled);
    }
    let paths = actor.home.task_paths(id);
    let lock = match held_lock {
        Some(lock) => lock,
        None => match home::flock_exclusive(&paths.runner_lock, LockMode::NonBlocking) {
            Ok(lock) => lock,
            // another worker took the lock first, so watch that worker
            Err(AppError::LockHeld { .. }) => return Ok(AfterLock::WorkerRunning(None)),
            Err(err) => return Err(err),
        },
    };
    let pid = match runner::spawn_task_run(&actor.home, id, lock) {
        Ok(pid) => pid,
        Err(err) => {
            tracing::warn!(%id, "spawn container adoption worker: {err}");
            apply_observed_container_exit_or_lost(actor, row).await?;
            return Ok(AfterLock::Settled);
        }
    };
    tracing::info!(%id, pid, "worker stopped; adopting the running container");
    let pid_i32 = i32::try_from(pid).ok();
    if let Some(pid) = pid_i32
        && let Err(err) = call(&actor.store, |reply| StoreMsg::SetPid { id, pid, reply }).await
    {
        // the worker is already running and writes its own pid on start, so keep watching it
        tracing::warn!(%id, pid, "record adopting worker pid: {err}");
    }
    Ok(AfterLock::WorkerRunning(pid_i32))
}

/// Apply a verified persisted observed container exit if present and consistent
/// with the saved container ID, returning `true` when it settled the task
async fn apply_observed_container_exit(actor: &TaskActor, row: &TaskRow) -> Result<bool, AppError> {
    let observed_path = actor.home.task_paths(row.id).dir.join(OBSERVED_EXIT_FILE);
    let observed = match read_observed_exit(&observed_path) {
        Ok(Some(observed)) => observed,
        Ok(None) => return Ok(false),
        Err(err) => {
            tracing::warn!(
                id = %row.id,
                path = %observed_path.display(),
                "read observed container exit: {err}"
            );
            return Ok(false);
        }
    };
    let saved_id = call(&actor.store, |reply| StoreMsg::TaskContainer {
        id: row.id,
        reply,
    })
    .await?
    .and_then(|record| record.container_id);
    if let Some(saved_id) = saved_id
        && saved_id != observed.container_id
    {
        tracing::warn!(
            id = %row.id,
            saved = %saved_id,
            observed = %observed.container_id,
            "observed container exit ID does not match saved container ID; ignoring"
        );
        return Ok(false);
    }
    apply_exit(
        actor,
        row.clone(),
        &observed.reason,
        TaskExitEvidence {
            process_group: ProcessGroupExitEvidence::Unconfirmed,
            container: ContainerExitEvidence::Unconfirmed,
        },
    )
    .await?;
    Ok(true)
}

/// Preserve a persisted observed container exit when adoption cannot continue,
/// falling back to `Lost` only when no valid exit was observed
async fn apply_observed_container_exit_or_lost(
    actor: &TaskActor,
    row: TaskRow,
) -> Result<TaskRow, AppError> {
    if apply_observed_container_exit(actor, &row).await? {
        return require_task(&actor.store, row.id).await;
    }
    apply_lost(actor, row).await
}

/// The worker released the lock without writing `exit.json`
async fn apply_lost(actor: &TaskActor, row: TaskRow) -> Result<TaskRow, AppError> {
    if row.state.is_terminal() {
        return Ok(row);
    }
    let id = row.id;
    let paths = actor.home.task_paths(id);
    record_usage(actor, &row).await;
    let worker_thread = runner::worker_thread(&row, &paths);
    let cas = call(&actor.store, |reply| StoreMsg::CasStatus {
        id,
        from: row.status(),
        to: ProcessStatus::Lost,
        worker_thread,
        reply,
    })
    .await?;
    match cas {
        Some(row) => {
            tracing::info!(%id, "runner lost");
            Ok(row)
        }
        // a cancel or exit landed first; report whatever it stored
        None => require_task(&actor.store, id).await,
    }
}

/// The worker wrote `exit.json`; adopt its reason if the row is still live
async fn apply_exit(
    actor: &TaskActor,
    row: TaskRow,
    reason: &ExitReason,
    evidence: TaskExitEvidence,
) -> Result<TaskRow, AppError> {
    if row.state.is_terminal() {
        return Ok(row);
    }
    let id = row.id;
    let paths = actor.home.task_paths(id);
    record_usage(actor, &row).await;
    let worker_thread = runner::worker_thread(&row, &paths);
    let cas = call(&actor.store, |reply| StoreMsg::CasExit {
        id,
        from: row.status(),
        reason: reason.clone(),
        evidence,
        worker_thread,
        reply,
    })
    .await?;
    match cas {
        Some(row) => Ok(row),
        None => require_task(&actor.store, id).await,
    }
}

/// Save a stopped worker's token usage before its exit commits, so the exit
/// event carries it
///
/// The read runs off the async workers, since a log can be large. Usage is an
/// observation, so a failure is logged and never holds the exit back
async fn record_usage(actor: &TaskActor, row: &TaskRow) {
    let id = row.id;
    let workload = row.workload.clone();
    let output = actor.home.task_paths(id).output;
    let read =
        tokio::task::spawn_blocking(move || usage::read_task_usage(&workload, &output)).await;
    let usage = match read {
        Ok(Some(usage)) => usage,
        Ok(None) => return,
        Err(err) => {
            tracing::warn!(%id, "read usage: {err}");
            return;
        }
    };
    if let Err(err) = call(&actor.store, |reply| StoreMsg::RecordUsage {
        id,
        usage,
        reply,
    })
    .await
    {
        tracing::warn!(%id, "record usage: {err}");
    }
}

/// Record usage for a Claude worker whose runner committed its exit without it
///
/// A runner started by an older release is still running when the daemon
/// updates, and the backfill skips it because it has not ended yet
async fn record_missing_usage(actor: &TaskActor, row: &TaskRow) {
    if !matches!(&row.workload, Workload::Agent(agent) if agent.agent.kind == AgentKind::Claude) {
        return;
    }
    let id = row.id;
    match call(&actor.store, |reply| StoreMsg::TaskUsage { id, reply }).await {
        Ok(Some(_)) => {}
        Ok(None) => record_usage(actor, row).await,
        Err(err) => tracing::warn!(%id, "read usage: {err}"),
    }
}

/// Request cancel in the store, then signal a live worker when needed. Every state change is
/// a store CAS, so this needs no per-task actor and the supervisor runs it
/// directly
pub(crate) async fn cancel_task(
    store: &ActorRef<StoreMsg>,
    id: TaskId,
) -> Result<CancelResult, AppError> {
    let result = call(store, |reply| StoreMsg::RequestCancel { id, reply }).await?;
    signal_stop(id, &result);
    Ok(result)
}

/// SIGTERM the worker of a stop the store just committed, only after verifying
/// the recorded PID still belongs to this task's `task-run` worker
pub(crate) fn signal_stop(id: TaskId, result: &CancelResult) {
    // signal the worker pid, not `-pid`: `task-run` forwards to the child's own process group
    match result.signal_worker() {
        SignalWorkerOutcome::NotRunning
        | SignalWorkerOutcome::MissingPid
        | SignalWorkerOutcome::Signalled(_)
        | SignalWorkerOutcome::AlreadyExited(_) => {}
        SignalWorkerOutcome::IdentityMismatch(pid) => {
            tracing::warn!(
                %id,
                pid = pid.as_raw(),
                "skipped SIGTERM: pid is not this task's worker; durable cancel marker remains"
            );
        }
        SignalWorkerOutcome::SignalFailed { pid, error } => {
            tracing::warn!(%id, pid = pid.as_raw(), "SIGTERM worker: {error}");
        }
    }
}

async fn require_task(store: &ActorRef<StoreMsg>, id: TaskId) -> Result<TaskRow, AppError> {
    call(store, |reply| StoreMsg::GetTask { id, reply })
        .await?
        .ok_or(AppError::TaskNotFound { id })
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;

    use chrono::{TimeDelta, Utc};
    use ractor::Actor;
    use tempfile::tempdir;

    use super::{
        ATTENTION_HOP_MAX, AttentionPhase, TaskWatch, cancel_task, inactivity_wait, last_output_at,
    };

    #[test]
    fn inactivity_wait_counts_down_from_creation_without_output() {
        let created = Utc::now();
        let timeout = Duration::from_secs(4 * 3600);
        assert_eq!(inactivity_wait(created, None, timeout, created), timeout);
        assert_eq!(
            inactivity_wait(created, None, timeout, created + TimeDelta::hours(1)),
            Duration::from_secs(3 * 3600)
        );
    }

    #[test]
    fn inactivity_wait_is_zero_once_overdue() {
        let created = Utc::now();
        let timeout = Duration::from_secs(2 * 3600);
        assert_eq!(
            inactivity_wait(created, None, timeout, created + TimeDelta::hours(3)),
            Duration::ZERO
        );
    }

    #[test]
    fn recent_output_restarts_the_inactivity_window() {
        let created = Utc::now();
        let output = created + TimeDelta::hours(2);
        let now = created + TimeDelta::hours(3);
        let timeout = Duration::from_secs(2 * 3600);
        assert_eq!(
            inactivity_wait(created, Some(output), timeout, now),
            Duration::from_secs(3600)
        );
    }

    #[test]
    fn inactivity_wait_is_zero_when_output_is_stale() {
        let created = Utc::now();
        let output = created + TimeDelta::hours(1);
        let now = output + TimeDelta::hours(3);
        let timeout = Duration::from_secs(2 * 3600);
        assert_eq!(
            inactivity_wait(created, Some(output), timeout, now),
            Duration::ZERO
        );
    }

    #[test]
    fn inactivity_wait_ignores_output_older_than_creation() {
        let created = Utc::now();
        let output = created - TimeDelta::hours(1);
        let timeout = Duration::from_secs(2 * 3600);
        assert_eq!(
            inactivity_wait(
                created,
                Some(output),
                timeout,
                created + TimeDelta::hours(1)
            ),
            Duration::from_secs(3600)
        );
    }

    #[test]
    fn last_output_at_ignores_missing_and_empty_files() {
        let dir = tempdir().unwrap();
        assert_eq!(last_output_at(&dir.path().join("missing.log")), None);

        let empty = dir.path().join("empty.log");
        std::fs::write(&empty, b"").unwrap();
        assert_eq!(last_output_at(&empty), None);
    }

    #[test]
    fn last_output_at_reads_mtime_of_non_empty_output() {
        use nix::sys::time::{TimeVal, TimeValLike};

        let dir = tempdir().unwrap();
        let path = dir.path().join("output.log");
        std::fs::write(&path, b"bytes").unwrap();
        let at = Utc::now() - TimeDelta::hours(2);
        let tv = TimeVal::seconds(at.timestamp());
        nix::sys::stat::utimes(&path, &tv, &tv).unwrap();
        let got = last_output_at(&path).unwrap();
        assert_eq!(got.timestamp(), at.timestamp());
    }

    #[test]
    fn inactivity_wait_survives_a_clock_that_moved_backwards() {
        let created = Utc::now();
        let timeout = Duration::from_secs(2 * 3600);
        // a backwards clock must not shorten the wait, and must not panic
        assert_eq!(
            inactivity_wait(created, None, timeout, created - TimeDelta::hours(5)),
            timeout
        );
    }

    #[test]
    fn inactivity_wait_handles_a_timeout_wider_than_any_instant() {
        let created = Utc::now();
        let huge = Duration::from_secs(u64::MAX);
        let wait = inactivity_wait(created, None, huge, created + TimeDelta::hours(1));
        assert_eq!(wait, huge - Duration::from_secs(3600));
        // hops keep each sleep within a practical timer limit
        assert_eq!(wait.min(ATTENTION_HOP_MAX), ATTENTION_HOP_MAX);
        let _ = tokio::time::Instant::now() + wait.min(ATTENTION_HOP_MAX);
    }

    #[tokio::test]
    async fn dropping_a_watch_cancels_its_attention_timer() {
        let fired = Arc::new(AtomicBool::new(false));
        let fired_by_timer = fired.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            fired_by_timer.store(true, Ordering::SeqCst);
        })
        .abort_handle();
        let watch = TaskWatch {
            id: TaskId::new(),
            attention: AttentionPhase::Armed,
            attention_timer: Some(timer),
            lock_phase: super::LockPhase::Idle,
        };
        drop(watch);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!fired.load(Ordering::SeqCst));
    }

    use crate::daemon::actors::{StoreActor, StoreMsg, call};
    use crate::domain::{
        Agent, AgentKind, AgentWorkload, ProcessStatus, TaskEnv, TaskId, Workload,
    };
    use crate::home::Home;
    use crate::store::{CancelResult, NewTask, new_queued_task};

    #[tokio::test]
    async fn queued_cancel_persists_a_terminal_event_without_direct_delivery() {
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();

        let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
            .await
            .unwrap();

        let id = TaskId::new();
        let cwd = dir.path().to_path_buf();
        let spec: crate::spec::NormalizedSpec = serde_json::from_value(serde_json::json!({
            "api_version": 1,
            "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
            "name": "cancel test",
            "cwd": cwd,
            "timeout": "4h",
            "workload": { "type": "task", "command": ["/bin/true"] }
        }))
        .unwrap();
        let row = new_queued_task(NewTask {
            id,
            name: spec.name.clone(),
            thread: spec.thread,
            workload: Workload::Agent(AgentWorkload {
                agent: Agent::new(AgentKind::Claude, None),
                extra_args: vec![],
                report_trailer: false,
                resume_thread: None,
                persist_session: false,
            }),
            cwd,
            timeout: spec.timeout,
            env: TaskEnv {
                path: dir.path().join("empty-bin").display().to_string(),
                home: dir.path().display().to_string(),
            },
            binary: Path::new("/bin/true").to_path_buf(),
        });
        crate::store::Store::open(&home.db_path())
            .unwrap()
            .insert_local_task(
                &row,
                &spec,
                crate::machine::MachineId::new(),
                crate::submission::RequestId::new(),
                crate::submission::CallbackExecutable::Unavailable {
                    reason: "no codex in this test".into(),
                },
            )
            .unwrap();

        let result = cancel_task(&store, id).await.unwrap();
        assert!(matches!(result, CancelResult::CancelledQueued(_)));

        let final_row = call(&store, |reply| StoreMsg::GetTask { id, reply })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(final_row.status(), ProcessStatus::Cancelled);
        let outbound = crate::store::Store::open(&home.db_path())
            .unwrap()
            .pending_outbound_events(id)
            .unwrap();
        let terminal = outbound.last().unwrap();
        assert_eq!(terminal.event.seq.get(), 2);
        assert!(matches!(
            terminal.event.payload,
            crate::events::EventPayload::Callback {
                state: Some(ProcessStatus::Cancelled),
                ..
            }
        ));
        let pending_inbox = call(&store, |reply| StoreMsg::PendingInboxTasks { reply })
            .await
            .unwrap();
        assert!(pending_inbox.is_empty());

        store.stop(None);
        let _ = store_handle.await;
    }

    #[tokio::test]
    async fn pid_exit_watcher_wakes_on_process_exit_without_os_threads() {
        use super::{PidExitWatcher, PidOpen};

        let mut child = tokio::process::Command::new("/bin/sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = i32::try_from(child.id().unwrap()).unwrap();

        let watcher = match PidExitWatcher::open(pid).unwrap() {
            PidOpen::Watching(watcher) => watcher,
            PidOpen::AlreadyExited => panic!("fresh child should still be live"),
        };

        let watch_task = tokio::spawn(async move { watcher.wait().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !watch_task.is_finished(),
            "watcher must stay pending while the process is alive"
        );

        child.kill().await.unwrap();
        let _ = child.wait().await.unwrap();

        tokio::time::timeout(Duration::from_secs(2), watch_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        // a non-existent PID reports AlreadyExited rather than blocking
        assert!(matches!(
            PidExitWatcher::open(pid).unwrap(),
            PidOpen::AlreadyExited
        ));
    }

    #[tokio::test]
    async fn task_actor_watches_recovered_worker_via_pid_watcher_and_flock_fallback() {
        use std::os::fd::AsRawFd;
        use std::os::unix::process::CommandExt;

        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();

        let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
            .await
            .unwrap();

        // case 1: recovered worker with verified `task-run --id <id>` argv (pidfd/kqueue path)
        let id_pid = TaskId::new();
        let paths_pid = home.prepare_task(id_pid).unwrap();
        let lock_pid = crate::home::flock_exclusive(
            &paths_pid.runner_lock,
            crate::home::LockMode::NonBlocking,
        )
        .unwrap();
        let lock_fd = lock_pid.as_raw_fd();
        // `read` is a shell builtin, so no grandchild forks and inherits lock_fd
        let mut recovered_cmd = std::process::Command::new("/bin/sh");
        recovered_cmd
            .args([
                "-c",
                "read -r _",
                "task-run",
                "task-run",
                "--id",
                &id_pid.to_string(),
            ])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        unsafe {
            recovered_cmd.pre_exec(move || crate::runner::prepare_worker(lock_fd));
        }
        let mut recovered = tokio::process::Command::from(recovered_cmd)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let _recovered_stdin = recovered.stdin.take();
        drop(lock_pid);
        let recovered_pid = i32::try_from(recovered.id().unwrap()).unwrap();
        assert!(
            crate::cleanup::is_task_worker(nix::unistd::Pid::from_raw(recovered_pid), id_pid),
            "test worker must pass task-run argv verification"
        );

        let mut row_pid = new_queued_task(NewTask {
            id: id_pid,
            name: crate::domain::TaskName::parse("recovered pid watch").unwrap(),
            thread: "01a0ab97-a7aa-7463-a5b0-8d500e40e431".parse().unwrap(),
            workload: Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec!["/bin/true".into()])
                    .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd: dir.path().to_path_buf(),
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: dir.path().display().to_string(),
            },
            binary: Path::new("/bin/true").to_path_buf(),
        });
        row_pid.state = crate::domain::TaskState::Running {
            pid: Some(recovered_pid),
        };
        crate::store::Store::open(&home.db_path())
            .unwrap()
            .insert_task(&row_pid)
            .unwrap();

        let (_actor_pid, handle_pid) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            id_pid,
        )
        .await
        .unwrap();

        recovered.kill().await.unwrap();
        let _ = recovered.wait().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), handle_pid)
            .await
            .unwrap()
            .unwrap();
        let settled_pid = call(&store, |reply| StoreMsg::GetTask { id: id_pid, reply })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled_pid.status(), ProcessStatus::Lost);

        // case 2: recovered worker with unknown PID falls back cleanly to flock
        let id_flock = TaskId::new();
        let paths_flock = home.prepare_task(id_flock).unwrap();
        let lock_flock = crate::home::flock_exclusive(
            &paths_flock.runner_lock,
            crate::home::LockMode::NonBlocking,
        )
        .unwrap();
        let mut row_flock = row_pid;
        row_flock.id = id_flock;
        row_flock.state = crate::domain::TaskState::Running { pid: None };
        crate::store::Store::open(&home.db_path())
            .unwrap()
            .insert_task(&row_flock)
            .unwrap();

        let (_actor_flock, handle_flock) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            id_flock,
        )
        .await
        .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(lock_flock);
        tokio::time::timeout(Duration::from_secs(5), handle_flock)
            .await
            .unwrap()
            .unwrap();
        let settled_flock = call(&store, |reply| StoreMsg::GetTask {
            id: id_flock,
            reply,
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(settled_flock.status(), ProcessStatus::Lost);

        store.stop(None);
        let _ = store_handle.await;
    }

    #[test]
    fn settlement_backoff_grows_exponentially_and_caps_at_max() {
        let mut backoff = super::SettlementBackoff::new();
        assert_eq!(backoff.next_delay(), Duration::from_millis(250));
        assert_eq!(backoff.next_delay(), Duration::from_millis(500));
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));
        assert_eq!(backoff.next_delay(), Duration::from_secs(2));
        for _ in 0..20 {
            let delay = backoff.next_delay();
            assert!(delay <= super::SETTLEMENT_RETRY_MAX);
        }
        assert_eq!(backoff.next_delay(), super::SETTLEMENT_RETRY_MAX);
    }

    #[tokio::test]
    async fn lock_released_retries_transient_store_failure_until_settled() {
        use std::sync::atomic::AtomicUsize;

        struct FlakyStoreActor {
            real: ractor::ActorRef<StoreMsg>,
            fail_get_calls: Arc<AtomicUsize>,
            get_attempts: Arc<AtomicUsize>,
        }

        impl ractor::Actor for FlakyStoreActor {
            type Msg = StoreMsg;
            type State = ();
            type Arguments = ();

            async fn pre_start(
                &self,
                _myself: ractor::ActorRef<Self::Msg>,
                (): Self::Arguments,
            ) -> Result<Self::State, ractor::ActorProcessingErr> {
                Ok(())
            }

            async fn handle(
                &self,
                _myself: ractor::ActorRef<Self::Msg>,
                message: Self::Msg,
                _state: &mut Self::State,
            ) -> Result<(), ractor::ActorProcessingErr> {
                match message {
                    StoreMsg::GetTask { id, reply } => {
                        let attempt = self.get_attempts.fetch_add(1, Ordering::SeqCst);
                        // attempt 0 is TaskActor::pre_start; fail attempts 1 and 2 transiently
                        if attempt > 0
                            && self
                                .fail_get_calls
                                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                                    n.checked_sub(1)
                                })
                                .is_ok()
                        {
                            let _ = reply.send(Err(crate::error::AppError::DaemonBusy));
                            return Ok(());
                        }
                        let _ = self.real.cast(StoreMsg::GetTask { id, reply });
                    }
                    other => {
                        let _ = self.real.cast(other);
                    }
                }
                Ok(())
            }
        }

        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let (real_store, real_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
            .await
            .unwrap();
        let fail_get_calls = Arc::new(AtomicUsize::new(2));
        let get_attempts = Arc::new(AtomicUsize::new(0));
        let (flaky_store, flaky_handle) = ractor::Actor::spawn(
            None,
            FlakyStoreActor {
                real: real_store.clone(),
                fail_get_calls: Arc::clone(&fail_get_calls),
                get_attempts: Arc::clone(&get_attempts),
            },
            (),
        )
        .await
        .unwrap();

        let id = TaskId::new();
        home.prepare_task(id).unwrap();
        let mut row = new_queued_task(NewTask {
            id,
            name: crate::domain::TaskName::parse("retry transient store").unwrap(),
            thread: "01a0ab97-a7aa-7463-a5b0-8d500e40e431".parse().unwrap(),
            workload: Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec!["/bin/true".into()])
                    .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd: dir.path().to_path_buf(),
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: dir.path().display().to_string(),
            },
            binary: Path::new("/bin/true").to_path_buf(),
        });
        row.state = crate::domain::TaskState::Running { pid: None };
        crate::store::Store::open(&home.db_path())
            .unwrap()
            .insert_task(&row)
            .unwrap();

        // lock is free, so TaskActor immediately fires LockReleased, hits two
        // DaemonBusy failures, retries with backoff, and settles the task Lost
        let (_actor, handle) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: flaky_store.clone(),
                clock: crate::clock::Clock::System,
            },
            id,
        )
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("TaskActor must retry transient errors until settled")
            .unwrap();
        assert_eq!(fail_get_calls.load(Ordering::SeqCst), 0);
        assert!(get_attempts.load(Ordering::SeqCst) >= 4);
        let settled = call(&real_store, |reply| StoreMsg::GetTask { id, reply })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.status(), ProcessStatus::Lost);

        flaky_store.stop(None);
        let _ = flaky_handle.await;
        real_store.stop(None);
        let _ = real_handle.await;
    }

    #[tokio::test]
    async fn corrupt_exit_json_marks_task_lost_without_looping() {
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
            .await
            .unwrap();

        let id = TaskId::new();
        let paths = home.prepare_task(id).unwrap();
        // truncated/corrupt JSON must not stall or abandon recovery
        std::fs::write(&paths.exit_json, "{ \"reason\": \"exit\"").unwrap();

        let mut row = new_queued_task(NewTask {
            id,
            name: crate::domain::TaskName::parse("corrupt exit json").unwrap(),
            thread: "01a0ab97-a7aa-7463-a5b0-8d500e40e431".parse().unwrap(),
            workload: Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec!["/bin/true".into()])
                    .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd: dir.path().to_path_buf(),
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: dir.path().display().to_string(),
            },
            binary: Path::new("/bin/true").to_path_buf(),
        });
        row.state = crate::domain::TaskState::Running { pid: None };
        crate::store::Store::open(&home.db_path())
            .unwrap()
            .insert_task(&row)
            .unwrap();

        let (_actor, handle) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            id,
        )
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("corrupt exit.json must settle promptly")
            .unwrap();
        let settled = call(&store, |reply| StoreMsg::GetTask { id, reply })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.status(), ProcessStatus::Lost);

        store.stop(None);
        let _ = store_handle.await;
    }

    #[tokio::test]
    async fn container_adoption_exhaustion_preserves_persisted_observed_exit() {
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
            .await
            .unwrap();

        let id = TaskId::new();
        let paths = home.prepare_task(id).unwrap();
        let workload = crate::container::ContainerWorkload::from_value(&serde_json::json!({
            "image": format!("sha256:{}", "0".repeat(64)),
            "memory": "1g"
        }))
        .unwrap();
        let mut row = new_queued_task(NewTask {
            id,
            name: crate::domain::TaskName::parse("container observed fallback").unwrap(),
            thread: "01a0ab97-a7aa-7463-a5b0-8d500e40e431".parse().unwrap(),
            workload: Workload::Container(Box::new(workload)),
            cwd: dir.path().to_path_buf(),
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: dir.path().display().to_string(),
            },
            binary: Path::new("/usr/bin/docker").to_path_buf(),
        });
        row.state = crate::domain::TaskState::Running { pid: None };
        let direct_store = crate::store::Store::open(&home.db_path()).unwrap();
        direct_store.insert_task(&row).unwrap();
        for _ in 0..super::CONTAINER_ADOPTION_LIMIT {
            assert!(
                direct_store
                    .claim_task_container_adoption(id, super::CONTAINER_ADOPTION_LIMIT)
                    .unwrap()
            );
        }
        let cid = crate::domain::ContainerId::parse(&"ab".repeat(32)).unwrap();
        crate::container::lifecycle::write_observed_exit(
            &paths.dir.join(super::OBSERVED_EXIT_FILE),
            &crate::container::lifecycle::ObservedContainerExit {
                container_id: cid,
                exit_code: 0,
                reason: crate::domain::ExitReason::Exit { code: 0 },
            },
        )
        .unwrap();

        let (_actor, handle) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            id,
        )
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .unwrap()
            .unwrap();
        let settled = call(&store, |reply| StoreMsg::GetTask { id, reply })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.status(), ProcessStatus::Succeeded);

        store.stop(None);
        let _ = store_handle.await;
    }

    #[tokio::test]
    async fn invalid_utf8_and_conflicting_exit_json_settle_without_looping_and_preserve_container_exit()
     {
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let (store, store_handle) = StoreActor::spawn(None, StoreActor, home.db_path().into())
            .await
            .unwrap();
        let direct_store = crate::store::Store::open(&home.db_path()).unwrap();

        // case 1: invalid UTF-8 bytes in exit.json settle Lost promptly
        let utf8_id = TaskId::new();
        let utf8_paths = home.prepare_task(utf8_id).unwrap();
        std::fs::write(&utf8_paths.exit_json, [0xff, 0xfe, 0xfd]).unwrap();
        let mut utf8_row = new_queued_task(NewTask {
            id: utf8_id,
            name: crate::domain::TaskName::parse("bad utf8 exit").unwrap(),
            thread: "01a0ab97-a7aa-7463-a5b0-8d500e40e431".parse().unwrap(),
            workload: Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec!["/bin/true".into()])
                    .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd: dir.path().to_path_buf(),
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: dir.path().display().to_string(),
            },
            binary: Path::new("/bin/true").to_path_buf(),
        });
        utf8_row.state = crate::domain::TaskState::Running { pid: None };
        direct_store.insert_task(&utf8_row).unwrap();
        let (_a1, h1) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            utf8_id,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(3), h1)
            .await
            .expect("invalid UTF-8 exit.json must settle without looping")
            .unwrap();
        assert_eq!(
            direct_store.require_task(utf8_id).unwrap().status(),
            ProcessStatus::Lost
        );

        // case 2: valid JSON with conflicting exit evidence settles Lost promptly
        let conflict_id = TaskId::new();
        let conflict_paths = home.prepare_task(conflict_id).unwrap();
        crate::store::write_exit_json(
            &conflict_paths.exit_json,
            &crate::domain::ExitReason::Exit { code: 0 },
            crate::domain::ProcessGroupExitEvidence::NoChildSpawned,
        )
        .unwrap();
        let mut conflict_row = utf8_row.clone();
        conflict_row.id = conflict_id;
        direct_store.insert_task(&conflict_row).unwrap();
        let (_a2, h2) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            conflict_id,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(3), h2)
            .await
            .expect("conflicting exit.json must settle without looping")
            .unwrap();
        assert_eq!(
            direct_store.require_task(conflict_id).unwrap().status(),
            ProcessStatus::Lost
        );

        // case 3: truncated exit.json on a container task with valid container-exit.json preserves exit code
        let container_id = TaskId::new();
        let container_paths = home.prepare_task(container_id).unwrap();
        std::fs::write(&container_paths.exit_json, "{ \"reason\":").unwrap();
        let cid = crate::domain::ContainerId::parse(&"12".repeat(32)).unwrap();
        crate::container::lifecycle::write_observed_exit(
            &container_paths.dir.join(super::OBSERVED_EXIT_FILE),
            &crate::container::lifecycle::ObservedContainerExit {
                container_id: cid,
                exit_code: 0,
                reason: crate::domain::ExitReason::Exit { code: 0 },
            },
        )
        .unwrap();
        let workload = crate::container::ContainerWorkload::from_value(&serde_json::json!({
            "image": format!("sha256:{}", "0".repeat(64)),
            "memory": "1g"
        }))
        .unwrap();
        let mut container_row = new_queued_task(NewTask {
            id: container_id,
            name: crate::domain::TaskName::parse("corrupt exit with container record").unwrap(),
            thread: "01a0ab97-a7aa-7463-a5b0-8d500e40e431".parse().unwrap(),
            workload: Workload::Container(Box::new(workload)),
            cwd: dir.path().to_path_buf(),
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: dir.path().display().to_string(),
            },
            binary: Path::new("/usr/bin/docker").to_path_buf(),
        });
        container_row.state = crate::domain::TaskState::Running { pid: None };
        direct_store.insert_task(&container_row).unwrap();
        let (_a3, h3) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            container_id,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(3), h3)
            .await
            .expect("corrupt exit.json with container record must settle promptly")
            .unwrap();
        assert_eq!(
            direct_store.require_task(container_id).unwrap().status(),
            ProcessStatus::Succeeded
        );

        // case 4: observed container exit with mismatched saved container ID is ignored
        let mismatch_id = TaskId::new();
        let mismatch_paths = home.prepare_task(mismatch_id).unwrap();
        let saved_cid = crate::domain::ContainerId::parse(&"aa".repeat(32)).unwrap();
        let other_cid = crate::domain::ContainerId::parse(&"bb".repeat(32)).unwrap();
        crate::container::lifecycle::write_observed_exit(
            &mismatch_paths.dir.join(super::OBSERVED_EXIT_FILE),
            &crate::container::lifecycle::ObservedContainerExit {
                container_id: other_cid,
                exit_code: 0,
                reason: crate::domain::ExitReason::Exit { code: 0 },
            },
        )
        .unwrap();
        let mut mismatch_row = container_row;
        mismatch_row.id = mismatch_id;
        direct_store.insert_task(&mismatch_row).unwrap();
        direct_store
            .save_task_container_id(mismatch_id, &saved_cid)
            .unwrap();
        for _ in 0..super::CONTAINER_ADOPTION_LIMIT {
            assert!(
                direct_store
                    .claim_task_container_adoption(mismatch_id, super::CONTAINER_ADOPTION_LIMIT)
                    .unwrap()
            );
        }
        let (_a4, h4) = super::TaskActor::spawn(
            None,
            super::TaskActor {
                home: home.clone(),
                store: store.clone(),
                clock: crate::clock::Clock::System,
            },
            mismatch_id,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(3), h4)
            .await
            .expect("mismatched observed container exit must settle Lost")
            .unwrap();
        assert_eq!(
            direct_store.require_task(mismatch_id).unwrap().status(),
            ProcessStatus::Lost
        );

        store.stop(None);
        let _ = store_handle.await;
    }
}
