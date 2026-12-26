//! `task-run`: lock, setsid, spawn, process-group cleanup, `exit.json`, event

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::io::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Command as StdCommand, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nix::errno::Errno;
use nix::fcntl::{FcntlArg, FdFlag, fcntl};
#[cfg(target_os = "linux")]
use nix::sys::prctl;
use nix::sys::signal::{Signal, kill};
use nix::unistd::{Pid, setsid};
use tokio::io::AsyncWriteExt;
use tokio::process::Command as TokioCommand;
use tokio::signal::unix::{Signal as SignalStream, SignalKind, signal};
use tokio::time;
use tracing::{info, warn};

use crate::cleanup::{self, DescendantTracker};
use crate::domain::{
    ExitReason, ProcessGroupExitEvidence, ProcessStatus, TaskExitEvidence, TaskId, TaskIdentity,
    TaskRow, TaskState, ThreadId, Workload,
};
use crate::envrc::{Envrc, EnvrcPolicy};
use crate::error::AppError;
use crate::home::{self, Home, LockMode, TaskPaths};
use crate::invocation::{ChildInvocation, StdinPolicy, invocation_from_workload};
use crate::queue::gpu_idle::summary::EndReading;
use crate::report::REPORT_TRAILER;
use crate::run_env;
use crate::spec::GpuAccess;
use crate::store::{self, Store};
use crate::submission::ExecutorIdentity;
use crate::usage;

mod container;

const KILL_GRACE: Duration = Duration::from_secs(10);
const KILL_REAP_GRACE: Duration = Duration::from_secs(2);
const GROUP_POLL: Duration = Duration::from_millis(50);
/// Fallback DB poll for a persisted cancel marker when SIGTERM was missed
pub(crate) const CANCELLATION_POLL: Duration = Duration::from_secs(5);
/// How often the worker records the child's descendants; long-lived leftovers
/// such as MCP servers are seen on the first poll after they start
const DESCENDANT_POLL: Duration = Duration::from_secs(1);
/// Lock wait for the worker's connection. A worker that cannot claim its row
/// leaves the task lost, and nothing waits on it, so it outlasts slow daemon commits
pub(crate) const WORKER_BUSY_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy)]
enum ChildCancellationCause {
    PersistedMarker,
    Signal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskRunExit {
    reason: ExitReason,
    process_group_exit_evidence: ProcessGroupExitEvidence,
}

impl TaskRunExit {
    fn spawn_failed(message: String) -> Self {
        Self {
            reason: ExitReason::SpawnFailed { message },
            process_group_exit_evidence: ProcessGroupExitEvidence::NoChildSpawned,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct CleanupTiming {
    term_grace: Duration,
    kill_grace: Duration,
    poll: Duration,
}

const CLEANUP_TIMING: CleanupTiming = CleanupTiming {
    term_grace: KILL_GRACE,
    kill_grace: KILL_REAP_GRACE,
    poll: GROUP_POLL,
};

#[cfg(test)]
static TASK_RUN_EXECUTABLE_FOR_TESTS: std::sync::Mutex<Option<std::path::PathBuf>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) fn set_task_run_executable_for_tests(executable: std::path::PathBuf) {
    *TASK_RUN_EXECUTABLE_FOR_TESTS.lock().unwrap() = Some(executable);
}

struct SpawnedWorker {
    pid: u32,
    exited: tokio::sync::watch::Receiver<bool>,
}

fn spawned_workers() -> &'static Mutex<HashMap<TaskId, SpawnedWorker>> {
    static WORKERS: OnceLock<Mutex<HashMap<TaskId, SpawnedWorker>>> = OnceLock::new();
    WORKERS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn record_spawned_worker(id: TaskId, pid: u32, exited: tokio::sync::watch::Receiver<bool>) {
    let mut map = spawned_workers()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.insert(id, SpawnedWorker { pid, exited });
}

fn clear_spawned_worker(id: TaskId, pid: u32) {
    let mut map = spawned_workers()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if map.get(&id).is_some_and(|worker| worker.pid == pid) {
        map.remove(&id);
    }
}

/// Exit notification for a `task-run` worker spawned by this daemon process
pub(crate) fn spawned_worker_exit(id: TaskId) -> Option<(u32, tokio::sync::watch::Receiver<bool>)> {
    let map = spawned_workers()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.get(&id)
        .map(|worker| (worker.pid, worker.exited.clone()))
}

/// Outcome of attempting to signal a task's `task-run` worker on cancellation
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalWorkerOutcome {
    /// Task is already terminal or was cancelled while queued; no worker to signal
    NotRunning,
    /// Running row has no recorded worker PID yet; durable cancel marker remains in SQLite
    MissingPid,
    /// Target PID matched this task's `task-run` worker and received `SIGTERM`
    Signalled(Pid),
    /// Target PID had already exited (`ESRCH`)
    AlreadyExited(Pid),
    /// Target PID could not be verified as this task's `task-run` worker (for
    /// example, PID reuse after a crash or reboot); no signal was sent and the
    /// durable cancel marker remains in SQLite
    IdentityMismatch(Pid),
    /// Sending `SIGTERM` to a verified worker failed with an OS error
    SignalFailed {
        /// Verified worker PID
        pid: Pid,
        /// Kernel error returned when sending `SIGTERM`
        error: Errno,
    },
}

/// Signal the worker of a committed cancellation only after verifying its identity
#[must_use]
pub fn signal_cancel_worker(result: &store::CancelResult) -> SignalWorkerOutcome {
    match result {
        store::CancelResult::AlreadyTerminal(_) | store::CancelResult::CancelledQueued(_) => {
            SignalWorkerOutcome::NotRunning
        }
        store::CancelResult::SignalWorker(row) => match row.pid() {
            Some(pid) => signal_task_worker(row.id, pid),
            None => SignalWorkerOutcome::MissingPid,
        },
    }
}

/// Verify `pid` is running the expected `homebased` executable (exact or canonical path)
fn is_homebased_executable(pid: Pid) -> bool {
    let Some(actual) = worker_executable_path(pid) else {
        return false;
    };
    let Ok(expected) = task_run_executable() else {
        return false;
    };
    #[cfg(test)]
    {
        paths_match(&actual, &expected)
            || paths_match(&actual, &crate::test_support::homebased_binary())
    }
    #[cfg(not(test))]
    {
        paths_match(&actual, &expected)
    }
}

fn paths_match(actual: &Path, expected: &Path) -> bool {
    if actual == expected {
        return true;
    }
    match (
        std::fs::canonicalize(actual),
        std::fs::canonicalize(expected),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

#[cfg(target_os = "linux")]
fn worker_executable_path(pid: Pid) -> Option<std::path::PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    let bytes = path.as_os_str().as_bytes();
    Some(match bytes.strip_suffix(b" (deleted)") {
        Some(original) => std::path::Path::new(std::ffi::OsStr::from_bytes(original)).to_path_buf(),
        None => path,
    })
}

#[cfg(target_os = "macos")]
fn worker_executable_path(pid: Pid) -> Option<std::path::PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    let mut buffer = vec![0_u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    let size = u32::try_from(buffer.len()).ok()?;
    // SAFETY: kernel writes at most `size` bytes into the initialized buffer
    let length = unsafe { libc::proc_pidpath(pid.as_raw(), buffer.as_mut_ptr().cast(), size) };
    let length = usize::try_from(length).ok().filter(|length| *length > 0)?;
    buffer.truncate(length);
    Some(std::path::PathBuf::from(std::ffi::OsString::from_vec(
        buffer,
    )))
}

#[cfg(target_os = "linux")]
fn process_argv(pid: Pid) -> Option<Vec<Vec<u8>>> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    parse_linux_cmdline(&raw)
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_cmdline(raw: &[u8]) -> Option<Vec<Vec<u8>>> {
    if raw.is_empty() {
        return None;
    }
    // preserve interior empty arguments so an empty argv[1] cannot shift argv[2] into argv[1]
    let trimmed = raw.strip_suffix(&[0]).unwrap_or(raw);
    Some(
        trimmed
            .split(|byte| *byte == 0)
            .map(<[u8]>::to_vec)
            .collect(),
    )
}

#[cfg(target_os = "macos")]
fn process_argv(pid: Pid) -> Option<Vec<Vec<u8>>> {
    let mut mib_max = [libc::CTL_KERN, libc::KERN_ARGMAX];
    let mut argmax: libc::c_int = 0;
    let mut size = std::mem::size_of::<libc::c_int>();
    // SAFETY: `mib_max` has 2 elements and `argmax` is a writable `c_int`
    if unsafe {
        libc::sysctl(
            mib_max.as_mut_ptr(),
            2,
            std::ptr::from_mut(&mut argmax).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    } != 0
    {
        return None;
    }
    let cap = usize::try_from(argmax).ok()?;
    let mut buffer = vec![0_u8; cap];
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid.as_raw()];
    let mut len = buffer.len();
    // SAFETY: `mib` has 3 elements and kernel writes at most `len` bytes into `buffer`
    if unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            3,
            buffer.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    } != 0
    {
        return None;
    }
    let bytes = buffer.get(..len)?;
    let argc = i32::from_ne_bytes(bytes.get(..4)?.try_into().ok()?);
    let argc = usize::try_from(argc).ok()?;
    let mut rest = bytes.get(4..)?;
    let path_end = rest.iter().position(|byte| *byte == 0)?;
    // xnu aligns the saved path plus its stripped `executable_path=` prefix to 8 bytes
    let arg_start =
        (path_end + 1 + "executable_path=".len()).next_multiple_of(8) - "executable_path=".len();
    if rest.get(path_end..arg_start)?.iter().any(|byte| *byte != 0) {
        return None;
    }
    rest = rest.get(arg_start..)?;
    let mut args = Vec::with_capacity(argc);
    for _ in 0..argc {
        let end = rest.iter().position(|byte| *byte == 0)?;
        args.push(rest[..end].to_vec());
        rest = &rest[end + 1..];
    }
    Some(args)
}

/// Verify `args` is `<exe> <subcommand> ... --id <id> ...` with the worker
/// subcommand strictly at `argv[1]`
fn argv_matches_worker(args: &[Vec<u8>], subcommand: &[u8], id: &str) -> bool {
    if args.get(1).map(Vec::as_slice) != Some(subcommand) {
        return false;
    }
    let id_bytes = id.as_bytes();
    args[2..]
        .windows(2)
        .any(|pair| pair[0].as_slice() == b"--id" && pair[1].as_slice() == id_bytes)
}

fn is_verified_task_worker(pid: Pid, id: TaskId) -> bool {
    if !is_homebased_executable(pid) {
        return false;
    }
    let Some(args) = process_argv(pid) else {
        return false;
    };
    argv_matches_worker(&args, b"task-run", &id.to_string())
}

fn is_verified_service_worker(pid: Pid, id: crate::service::ServiceId) -> bool {
    if !is_homebased_executable(pid) {
        return false;
    }
    let Some(args) = process_argv(pid) else {
        return false;
    };
    argv_matches_worker(&args, b"service-run", &id.to_string())
}

/// Send `SIGTERM` to `raw_pid` only if the kernel confirms it is the live
/// `homebased service-run` worker for `id`
#[must_use]
pub(crate) fn signal_service_worker(
    id: crate::service::ServiceId,
    raw_pid: i32,
) -> SignalWorkerOutcome {
    signal_verified_worker(raw_pid, |pid| is_verified_service_worker(pid, id))
}

/// Send `SIGTERM` to `raw_pid` only if the kernel confirms it is the live
/// `homebased task-run` worker for `id`
///
/// On Linux the process is pinned with `pidfd_open` before verifying its
/// identity, executable, and argv and signalled through `pidfd_send_signal`,
/// preventing a PID-reuse race between verification and signaling. Elsewhere,
/// process identity is verified before and after checking executable and argv
#[must_use]
pub fn signal_task_worker(id: TaskId, raw_pid: i32) -> SignalWorkerOutcome {
    signal_verified_worker(raw_pid, |pid| is_verified_task_worker(pid, id))
}

fn signal_verified_worker(raw_pid: i32, verify: impl Fn(Pid) -> bool) -> SignalWorkerOutcome {
    let pid = Pid::from_raw(raw_pid);
    if raw_pid <= 0 {
        return SignalWorkerOutcome::IdentityMismatch(pid);
    }

    #[cfg(target_os = "linux")]
    {
        match pin_and_signal_worker_linux(pid, &verify) {
            Ok(outcome) => return outcome,
            // fall back to double-checked kill only when the kernel lacks pidfd syscalls
            Err(Errno::ENOSYS) => {}
            Err(_) => return SignalWorkerOutcome::IdentityMismatch(pid),
        }
    }

    signal_worker_verified_kill(pid, &verify)
}

#[cfg(target_os = "linux")]
fn pin_and_signal_worker_linux(
    pid: Pid,
    verify: &impl Fn(Pid) -> bool,
) -> Result<SignalWorkerOutcome, Errno> {
    // SAFETY: pidfd_open takes a positive PID and flags and returns an O_CLOEXEC fd or -1
    let raw_fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid.as_raw(), 0) };
    if raw_fd < 0 {
        let err = Errno::last();
        if err == Errno::ESRCH {
            return Ok(SignalWorkerOutcome::AlreadyExited(pid));
        }
        return Err(err);
    }
    let Ok(fd) = i32::try_from(raw_fd) else {
        return Err(Errno::EBADF);
    };
    // SAFETY: kernel just returned this descriptor and nothing else owns it
    let pidfd = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) };

    match cleanup::process_identity(pid) {
        Ok(_) => {}
        Err(err) if err.raw_os_error() == Some(libc::ESRCH) => {
            return Ok(SignalWorkerOutcome::AlreadyExited(pid));
        }
        Err(_) => return Ok(SignalWorkerOutcome::IdentityMismatch(pid)),
    }
    if !verify(pid) {
        return Ok(SignalWorkerOutcome::IdentityMismatch(pid));
    }

    // SAFETY: pidfd is a valid open pidfd and siginfo is null with flags 0
    let status = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            Signal::SIGTERM as libc::c_int,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if status < 0 {
        let error = Errno::last();
        if error == Errno::ESRCH {
            return Ok(SignalWorkerOutcome::AlreadyExited(pid));
        }
        if error == Errno::ENOSYS {
            return Err(Errno::ENOSYS);
        }
        return Ok(SignalWorkerOutcome::SignalFailed { pid, error });
    }
    Ok(SignalWorkerOutcome::Signalled(pid))
}

fn signal_worker_verified_kill(pid: Pid, verify: &impl Fn(Pid) -> bool) -> SignalWorkerOutcome {
    let before = match cleanup::process_identity(pid) {
        Ok(identity) => identity,
        Err(err) if err.raw_os_error() == Some(libc::ESRCH) => {
            return SignalWorkerOutcome::AlreadyExited(pid);
        }
        Err(_) => return SignalWorkerOutcome::IdentityMismatch(pid),
    };
    if !verify(pid) {
        return SignalWorkerOutcome::IdentityMismatch(pid);
    }
    if cleanup::process_identity(pid).ok() != Some(before) {
        return SignalWorkerOutcome::IdentityMismatch(pid);
    }
    match kill(pid, Signal::SIGTERM) {
        Ok(()) => SignalWorkerOutcome::Signalled(pid),
        Err(Errno::ESRCH) => SignalWorkerOutcome::AlreadyExited(pid),
        Err(error) => SignalWorkerOutcome::SignalFailed { pid, error },
    }
}

/// Spawn `homebased task-run` with an inherited exclusive flock
pub fn spawn_task_run(home: &Home, id: TaskId, lock: File) -> Result<u32, AppError> {
    let exe = task_run_executable()?;
    spawn_task_run_with_executable(&exe, home, id, lock)
}

fn spawn_task_run_with_executable(
    exe: &Path,
    home: &Home,
    id: TaskId,
    lock: File,
) -> Result<u32, AppError> {
    let fd = lock.as_raw_fd();
    // an error that stops the worker before `exit.json` is otherwise lost with it
    let worker_stderr = match OpenOptions::new()
        .create(true)
        .append(true)
        .open(home.task_paths(id).worker_log)
    {
        Ok(log) => Stdio::from(log),
        Err(err) => {
            warn!(%id, "open worker log: {err}");
            Stdio::null()
        }
    };
    let mut std_cmd = StdCommand::new(exe);
    run_env::scrub(&mut std_cmd)
        .arg("task-run")
        .arg("--home")
        .arg(home.root())
        .arg("--id")
        .arg(id.to_string())
        .arg("--lock-fd")
        .arg(fd.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(worker_stderr);
    unsafe {
        std_cmd.pre_exec(move || prepare_worker(fd));
    }

    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let mut cmd = TokioCommand::from(std_cmd);
        // workers must outlive daemon shutdown and restart
        cmd.kill_on_drop(false);
        let mut child = cmd.spawn().map_err(|err| AppError::Internal {
            message: format!("spawn task-run: {err}"),
        })?;
        let pid = child.id().ok_or_else(|| AppError::Internal {
            message: "spawned task-run exited before pid was read".into(),
        })?;
        // closing the parent's descriptor keeps the lock: the worker inherited the
        // same open file description
        drop(lock);
        let (tx, rx) = tokio::sync::watch::channel(false);
        record_spawned_worker(id, pid, rx);
        handle.spawn(async move {
            // reap the direct child on Tokio's SIGCHLD driver so it does not
            // linger as a zombie and costs no dedicated OS thread
            if let Err(err) = child.wait().await {
                warn!("reap task-run: {err}");
            }
            let _ = tx.send(true);
            clear_spawned_worker(id, pid);
        });
        return Ok(pid);
    }

    let child = std_cmd.spawn().map_err(|err| AppError::Internal {
        message: format!("spawn task-run: {err}"),
    })?;
    let pid = child.id();
    drop(lock);
    std::thread::spawn(move || {
        let mut child = child;
        if let Err(err) = child.wait() {
            warn!("reap task-run: {err}");
        }
    });
    Ok(pid)
}

pub(crate) fn task_run_executable() -> Result<std::path::PathBuf, AppError> {
    #[cfg(test)]
    if let Some(executable) = TASK_RUN_EXECUTABLE_FOR_TESTS
        .lock()
        .ok()
        .and_then(|executable| executable.clone())
    {
        return Ok(executable);
    }

    std::env::current_exe().map_err(|err| AppError::Internal {
        message: format!("current_exe: {err}"),
    })
}

/// `pre_exec` of a worker: its own session, and the inherited lock kept across exec
pub(crate) fn prepare_worker(fd: RawFd) -> io::Result<()> {
    setsid().map_err(io::Error::from)?;
    let borrowed = unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) };
    let flags = fcntl(borrowed, FcntlArg::F_GETFD).map_err(io::Error::from)?;
    let mut fdflag = FdFlag::from_bits_truncate(flags);
    fdflag.remove(FdFlag::FD_CLOEXEC);
    fcntl(borrowed, FcntlArg::F_SETFD(fdflag)).map_err(io::Error::from)?;
    Ok(())
}

/// Latched SIGTERM receiver so dropping an async cancellation check mid-DB-read
/// can never lose an already-consumed signal
pub(crate) struct Sigterm {
    stream: SignalStream,
    received: bool,
}

impl Sigterm {
    pub(crate) fn new(stream: SignalStream) -> Self {
        Self {
            stream,
            received: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn pre_triggered(stream: SignalStream) -> Self {
        Self {
            stream,
            received: true,
        }
    }

    pub(crate) async fn wait(&mut self) {
        if self.received {
            return;
        }
        let _ = self.stream.recv().await;
        self.received = true;
    }

    pub(crate) async fn poll_pending(&mut self) -> bool {
        if self.received {
            return true;
        }
        let got = tokio::select! {
            biased;
            _ = self.stream.recv() => true,
            () = std::future::ready(()) => false,
        };
        if got {
            self.received = true;
        }
        got
    }
}

/// Worker entry: hold the inherited lock until exit.json and event commit
pub async fn run(home: Home, id: TaskId, lock_fd: i32) -> Result<(), AppError> {
    let lock = unsafe { File::from_raw_fd(lock_fd) };
    // install the SIGTERM handler before any other work: everything below (the
    // Queued->Running CAS, set_pid, the feed read) is a window in which the
    // default disposition would kill this worker outright, leaving the task
    // Lost instead of Cancelled; Tokio latches a signal that arrives before the
    // first `recv()`, so a cancel in this window is still seen
    let mut sigterm =
        Sigterm::new(
            signal(SignalKind::terminate()).map_err(|err| AppError::Internal {
                message: format!("signal: {err}"),
            })?,
        );
    // the descriptor crosses exec only to enter this worker; workload children
    // must not hold it or surviving children can hide a lost worker from flock
    fcntl(&lock, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).map_err(io::Error::from)?;

    home.ensure()?;
    let store = Store::open_with_busy_timeout(&home.db_path(), WORKER_BUSY_TIMEOUT)?;
    let queued = store.require_task(id)?;
    let started = store
        .cas_status_with_worker_thread(
            id,
            ProcessStatus::Queued,
            ProcessStatus::Running,
            launch_worker_thread(&queued),
        )?
        .is_some();
    let row = store.require_task(id)?;
    // a container keeps running under dockerd after its worker stops, so a running
    // container task whose lock this worker holds is adopted, never relaunched
    let adopt_container = !started
        && matches!(row.workload, Workload::Container(_))
        && matches!(row.state, TaskState::Running { .. });
    if !started && !adopt_container {
        info!(%id, "CAS Queued→Running failed; exiting without spawn");
        return Ok(());
    }
    let pid = std::process::id() as i32;
    store.set_pid(id, pid)?;
    let paths = home.task_paths(id);
    let store = Arc::new(Mutex::new(store));
    if let Workload::Container(workload) = &row.workload {
        let entry = if adopt_container {
            container::Entry::Adopt
        } else {
            container::Entry::Launch
        };
        let configured = lock_store(&store)
            .run_checkpoint(id)?
            .map(|checkpoint| checkpoint.container_workload(&home, workload))
            .transpose()?;
        let workload = configured.as_ref().unwrap_or(workload);
        return container::run(&store, &row, workload, &paths, entry, &mut sigterm).await;
    }
    let exit = run_host_workload(&row, &home, &paths, &store, &mut sigterm).await?;

    record_exit(
        &store,
        id,
        &paths,
        &exit.reason,
        exit.process_group_exit_evidence.into(),
        &row,
    )
    .await
}

pub(crate) fn lock_store(store: &Mutex<Store>) -> std::sync::MutexGuard<'_, Store> {
    store
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) async fn is_cancel_requested(
    store: &Arc<Mutex<Store>>,
    id: TaskId,
) -> Result<bool, AppError> {
    let store = store.clone();
    tokio::task::spawn_blocking(move || {
        lock_store(&store)
            .require_task(id)
            .map(|row| row.cancel_requested_at.is_some())
    })
    .await
    .map_err(|err| AppError::Internal {
        message: format!("read cancellation state: {err}"),
    })?
}

async fn run_host_workload(
    row: &TaskRow,
    home: &Home,
    paths: &TaskPaths,
    store: &Arc<Mutex<Store>>,
    sigterm: &mut Sigterm,
) -> Result<TaskRunExit, AppError> {
    let invocation = match invocation_from_workload(
        &row.workload,
        &row.binary,
        &row.cwd,
        &paths.feed,
        TaskIdentity::Actual(row.id),
    ) {
        Ok(invocation) => invocation,
        Err(err) => {
            let message = err.to_string();
            std::fs::write(&paths.output, format!("homebased: {message}\n"))?;
            return Ok(TaskRunExit::spawn_failed(message));
        }
    };

    // only stdin-fed agents need the bytes; Grok reads the feed path from argv
    let feed = match invocation.stdin {
        StdinPolicy::PromptFeed => match std::fs::read(&paths.feed) {
            Ok(feed) => Some(feed),
            Err(err) => {
                let message = format!("read prompt feed: {err}");
                std::fs::write(&paths.output, format!("homebased: {message}\n"))?;
                return Ok(TaskRunExit::spawn_failed(message));
            }
        },
        StdinPolicy::Null => None,
    };

    Ok(
        run_child(&invocation, row, home, paths, feed, store, sigterm)
            .await
            .unwrap_or_else(|err| TaskRunExit::spawn_failed(err.to_string())),
    )
}

/// Write `exit.json`, then commit the terminal state it describes
///
/// The file lets the daemon apply the exit if this worker stops before the commit
async fn record_exit(
    store: &Arc<Mutex<Store>>,
    id: TaskId,
    paths: &TaskPaths,
    reason: &ExitReason,
    evidence: TaskExitEvidence,
    row: &TaskRow,
) -> Result<(), AppError> {
    store::write_exit_json(&paths.exit_json, reason, evidence.clone())?;
    let gpu_end = read_gpu_end(store, id).await;
    let store_guard = lock_store(store);
    record_usage(&store_guard, row, paths);
    let worker_thread = worker_thread(row, paths);
    if store_guard
        .cas_worker_exit(
            id,
            ProcessStatus::Running,
            reason,
            evidence,
            worker_thread,
            gpu_end.as_ref(),
        )?
        .is_none()
    {
        let current = store_guard.require_task(id)?;
        warn!(%id, status = %current.status(), "cas_exit failed");
    }
    Ok(())
}

/// Longest the end-of-attempt GPU read may hold the exit commit back
const GPU_END_READ_BUDGET: Duration = Duration::from_secs(2);

/// Read a GPU attempt's whole history from Netdata before the exit commits,
/// so the summary on its job event covers the attempt to its end
///
/// The read uses the agent and charts the idle watcher saved for the attempt,
/// and is bounded by [`GPU_END_READ_BUDGET`]. The exit commit saves it in the
/// same transaction, so it adds no write of its own. Like usage, it is an
/// observation: a failure leaves the watcher's totals in place
async fn read_gpu_end(store: &Arc<Mutex<Store>>, id: TaskId) -> Option<EndReading> {
    let watch = match lock_store(store).gpu_idle_watch(id) {
        Ok(Some(watch)) => watch,
        Ok(None) => return None,
        Err(err) => {
            warn!(%id, "read GPU accounting: {err}");
            return None;
        }
    };
    let charts = watch.usage.netdata.as_ref()?;
    let reading = EndReading::read(
        charts,
        watch.started_at,
        chrono::Utc::now(),
        watch.usage.power_limit_watts,
        GPU_END_READ_BUDGET,
    )
    .await;
    if reading.is_none() {
        info!(%id, "Netdata did not answer the end-of-attempt read; the summary uses sampled totals");
    }
    reading
}

/// Save the worker's token usage before the exit commits, so the exit event carries it
///
/// Usage is an observation, so a failure is logged and never holds the exit back
fn record_usage(store: &Store, row: &TaskRow, paths: &TaskPaths) {
    let Some(usage) = usage::read_task_usage(&row.workload, &paths.output) else {
        return;
    };
    if let Err(err) = store.record_task_usage(row.id, &usage) {
        warn!(id = %row.id, "record usage: {err}");
    }
}

const WORKER_THREAD_LOG_PREFIX_BYTES: usize = 64 * 1024;

/// Worker thread known before the child starts
///
/// A Claude worker runs under the session id derived from its task, so the
/// thread is saved with the running state and can take messages from its first
/// turn. Codex chooses its own thread, which is read from output at exit
fn launch_worker_thread(row: &TaskRow) -> Option<ThreadId> {
    match &row.workload {
        Workload::Agent(agent) if agent.agent.kind == crate::domain::AgentKind::Claude => {
            Some(row.id.claude_worker_thread())
        }
        _ => None,
    }
}

/// Read the Codex worker thread from the task output when its workload is Codex
pub(crate) fn worker_thread(row: &TaskRow, paths: &TaskPaths) -> Option<ThreadId> {
    match &row.workload {
        Workload::Agent(agent) if agent.agent.kind == crate::domain::AgentKind::Codex => {
            codex_worker_thread(&paths.output)
        }
        _ => None,
    }
}

fn codex_worker_thread(path: &Path) -> Option<ThreadId> {
    let mut file = File::open(path).ok()?;
    let mut bytes = Vec::new();
    let _ = file
        .by_ref()
        .take(WORKER_THREAD_LOG_PREFIX_BYTES as u64)
        .read_to_end(&mut bytes);
    parse_codex_worker_thread(&bytes)
}

fn parse_codex_worker_thread(log: &[u8]) -> Option<ThreadId> {
    log.get(..log.len().min(WORKER_THREAD_LOG_PREFIX_BYTES))?
        .split(|byte| *byte == b'\n')
        .find_map(|line| {
            let line = std::str::from_utf8(line).ok()?.trim();
            let uuid = line.strip_prefix("session id: ")?;
            uuid.parse().ok()
        })
}

/// The GPU access a task was submitted with, from its accepted spec
///
/// Every launched task that is not a queue run has an accepted identity; one
/// without it is hidden from the GPUs, like a spec that does not opt in
fn task_gpu_access(store: &Store, id: TaskId) -> Result<GpuAccess, AppError> {
    let identity = store
        .executor_identity(id)
        .map_err(|error| AppError::Internal {
            message: format!("read accepted spec of task {id}: {error}"),
        })?;
    Ok(match identity {
        Some(ExecutorIdentity::Accepted(record)) => record.spec.gpu,
        _ => GpuAccess::Hidden,
    })
}

async fn run_child(
    invocation: &ChildInvocation,
    row: &TaskRow,
    home: &Home,
    paths: &TaskPaths,
    feed: Option<Vec<u8>>,
    store: &Arc<Mutex<Store>>,
    sigterm: &mut Sigterm,
) -> Result<TaskRunExit, AppError> {
    let id = row.id;
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.output)?;
    // a cancel during a slow `.envrc` stops it rather than waiting it out;
    // dropping the lookup kills direnv's group, which is then confirmed gone
    let run_vars = run_variables(&lock_store(store), home, id)?;
    let envrc_group = AtomicI32::new(0);
    let envrc = tokio::select! {
        envrc = task_envrc(row, &run_vars, &envrc_group) => envrc,
        reason = cancellation(store, id, sigterm) => {
            warn!(%id, "stopped while loading .envrc: not starting the command");
            let process_group_exit_evidence = match envrc_group.load(Ordering::SeqCst) {
                0 => ProcessGroupExitEvidence::ConfirmedExited,
                pgid => cleanup_process_group(pgid).await,
            };
            return Ok(TaskRunExit { reason, process_group_exit_evidence });
        }
    };
    // a stop that arrived as the lookup finished must still win over the spawn
    if let Some(reason) = pending_cancellation(store, id, sigterm).await {
        warn!(%id, "stopped while loading .envrc: not starting the command");
        return Ok(TaskRunExit {
            reason,
            process_group_exit_evidence: ProcessGroupExitEvidence::ConfirmedExited,
        });
    }
    if let Some(line) = envrc.log_line() {
        io::Write::write_all(&mut log, format!("{line}\n").as_bytes())?;
    }
    let stdout = log.try_clone()?;
    let stderr = log;

    let mut cmd = TokioCommand::new(&invocation.program);
    run_env::scrub(cmd.as_std_mut());
    cmd.args(&invocation.args)
        .current_dir(&row.cwd)
        .env("PATH", &row.env.path)
        .env("HOME", &row.env.home);
    // before Homebased's own variables, so an `.envrc` cannot replace them
    envrc.apply(cmd.as_std_mut());
    // a temporary machine's pool variables, such as an upload token, which
    // its coordinator handed over at join instead of the boot data
    cmd.envs(pool_variables(home)?);
    cmd.env(run_env::TASK_ID, id.to_string())
        .env("HOMEBASED_HOME", home.root())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .kill_on_drop(true)
        .process_group(0);
    for (key, value) in invocation.environment.iter() {
        cmd.env(key, value);
    }
    cmd.envs(run_vars);
    match invocation.stdin {
        StdinPolicy::PromptFeed => {
            cmd.stdin(Stdio::piped());
        }
        StdinPolicy::Null => {
            cmd.stdin(Stdio::null());
        }
    }
    #[cfg(target_os = "linux")]
    {
        let oom_score = ChildOomScore::raised();
        unsafe {
            cmd.pre_exec(move || {
                prctl::set_pdeathsig(Some(Signal::SIGKILL)).map_err(io::Error::from)?;
                if let Some(score) = &oom_score {
                    score.apply();
                }
                Ok(())
            });
        }
    }

    let mut child = cmd.spawn().map_err(|err| AppError::Internal {
        message: format!("spawn child: {err}"),
    })?;
    let Some(child_pgid) = child.id().map(|pid| pid as i32) else {
        let reason =
            status_to_reason(child.wait().await).unwrap_or_else(|err| ExitReason::SpawnFailed {
                message: err.to_string(),
            });
        return Ok(TaskRunExit {
            reason,
            process_group_exit_evidence: ProcessGroupExitEvidence::Unconfirmed,
        });
    };
    let child_identity = record_child_identity(&lock_store(store), id, child_pgid);
    // only agent CLIs are expected to end everything they start; a plain task
    // may leave a shared server, such as a build cache daemon, that others use
    let mut descendants = child_identity
        .filter(|_| matches!(row.workload, Workload::Agent(_)))
        .map(DescendantTracker::new);
    let confirmed = lock_store(store).confirm_job_run_started(id);
    if let Err(error) = confirmed {
        let (evidence, _) = cancel_child_group(&mut child, child_pgid).await;
        return Ok(TaskRunExit {
            reason: ExitReason::SpawnFailed {
                message: format!("confirm job child start: {error}"),
            },
            process_group_exit_evidence: evidence,
        });
    }
    if invocation.stdin == StdinPolicy::PromptFeed
        && let Some(feed) = feed
        && let Some(mut stdin) = child.stdin.take()
    {
        tokio::spawn(async move {
            match stdin.write_all(&feed).await {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::BrokenPipe => {}
                Err(err) => warn!("prompt stdin write: {err}"),
            }
        });
    }

    let mut cancellation_poll = time::interval(CANCELLATION_POLL);
    cancellation_poll.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut descendant_poll = descendants.is_some().then(|| {
        let mut interval = time::interval(DESCENDANT_POLL);
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        interval
    });
    let mut observing: Option<tokio::task::JoinHandle<DescendantTracker>> = None;
    let mut cancel_check: Option<tokio::task::JoinHandle<Result<bool, AppError>>> = None;

    let cause = loop {
        tokio::select! {
            status = child.wait() => {
                let reason = status_to_reason(status).unwrap_or_else(|err| {
                    ExitReason::SpawnFailed {
                        message: err.to_string(),
                    }
                });
                // recorded descendants still lead to what they started since
                finish_observing(&mut descendants, &mut observing).await;
                observe_final_blocking(&mut descendants).await;
                // direct-child exit is not proof the process group is empty
                let process_group_exit_evidence = cleanup_process_group(child_pgid).await;
                stop_leftovers(id, store, descendants).await;
                return Ok(TaskRunExit { reason, process_group_exit_evidence });
            }
            observed = next_handle(&mut observing) => match observed {
                Ok(tracker) => descendants = Some(tracker),
                Err(err) => warn!(%id, "descendant observer task: {err}"),
            },
            () = next_tick(&mut descendant_poll) => {
                if observing.is_none()
                    && let Some(mut tracker) = descendants.take()
                {
                    observing = Some(tokio::task::spawn_blocking(move || {
                        tracker.observe();
                        tracker
                    }));
                }
            }
            () = sigterm.wait() => break ChildCancellationCause::Signal,
            checked = next_handle(&mut cancel_check) => match checked {
                Ok(Ok(true)) => break ChildCancellationCause::PersistedMarker,
                Ok(Ok(false)) => {}
                Ok(Err(err)) => warn!(%id, "read cancellation state: {err}"),
                Err(err) => warn!(%id, "cancellation check task: {err}"),
            },
            _ = cancellation_poll.tick() => {
                if cancel_check.is_none() {
                    cancel_check = Some(spawn_cancel_check(store, id));
                }
            }
        }
    };

    let cancelled = match cause {
        ChildCancellationCause::PersistedMarker => true,
        ChildCancellationCause::Signal => match is_cancel_requested(store, id).await {
            Ok(requested) => requested,
            Err(err) => {
                warn!(%id, "read cancellation state: {err}");
                false
            }
        },
    };
    match cause {
        ChildCancellationCause::PersistedMarker => {
            warn!(%id, "persisted cancellation marker: forwarding to child group")
        }
        ChildCancellationCause::Signal => {
            warn!(%id, cancelled, "SIGTERM: forwarding to child group")
        }
    }
    let reason = if cancelled {
        ExitReason::Cancelled
    } else {
        ExitReason::Signal { signal: 15 }
    };
    // the tree is intact until the group is signalled, so this catches
    // descendants started since the last poll
    finish_observing(&mut descendants, &mut observing).await;
    observe_final_blocking(&mut descendants).await;
    let exit = stop_child(&mut child, child_pgid, reason).await;
    stop_leftovers(id, store, descendants).await;
    Ok(exit)
}

pub(crate) async fn next_handle<T>(
    handle: &mut Option<tokio::task::JoinHandle<T>>,
) -> Result<T, tokio::task::JoinError> {
    match handle.as_mut() {
        Some(join) => {
            let result = join.await;
            *handle = None;
            result
        }
        None => std::future::pending().await,
    }
}

async fn next_tick(interval: &mut Option<time::Interval>) {
    match interval.as_mut() {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending().await,
    }
}

pub(crate) fn spawn_cancel_check(
    store: &Arc<Mutex<Store>>,
    id: TaskId,
) -> tokio::task::JoinHandle<Result<bool, AppError>> {
    let store = store.clone();
    tokio::task::spawn_blocking(move || {
        lock_store(&store)
            .require_task(id)
            .map(|row| row.cancel_requested_at.is_some())
    })
}

async fn finish_observing(
    descendants: &mut Option<DescendantTracker>,
    observing: &mut Option<tokio::task::JoinHandle<DescendantTracker>>,
) {
    if let Some(handle) = observing.take() {
        match handle.await {
            Ok(tracker) => *descendants = Some(tracker),
            Err(error) => warn!("join descendant observer: {error}"),
        }
    }
}

async fn observe_final_blocking(descendants: &mut Option<DescendantTracker>) {
    let Some(mut tracker) = descendants.take() else {
        return;
    };
    match tokio::task::spawn_blocking(move || {
        tracker.observe_final();
        tracker
    })
    .await
    {
        Ok(tracker) => *descendants = Some(tracker),
        Err(error) => warn!("observe final run descendants: {error}"),
    }
}

/// Resolve once the worker is told to stop before its child exists, with the
/// reason the task ends for
///
/// Watches the same two signals as the child loop: SIGTERM and the persisted
/// cancellation marker
/// A stop that is already pending, checked once without waiting
async fn pending_cancellation(
    store: &Arc<Mutex<Store>>,
    id: TaskId,
    sigterm: &mut Sigterm,
) -> Option<ExitReason> {
    let signalled_before = sigterm.poll_pending().await;
    match is_cancel_requested(store, id).await {
        Ok(true) => return Some(ExitReason::Cancelled),
        Ok(false) => {}
        Err(err) => warn!(%id, "read cancellation state: {err}"),
    }
    if signalled_before {
        return Some(ExitReason::Signal { signal: 15 });
    }
    // re-check SIGTERM after the async DB read so a signal arriving during the
    // read still prevents spawning the command
    if sigterm.poll_pending().await {
        return match is_cancel_requested(store, id).await {
            Ok(true) => Some(ExitReason::Cancelled),
            _ => Some(ExitReason::Signal { signal: 15 }),
        };
    }
    None
}

async fn cancellation(store: &Arc<Mutex<Store>>, id: TaskId, sigterm: &mut Sigterm) -> ExitReason {
    let mut poll = time::interval(CANCELLATION_POLL);
    poll.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut check: Option<tokio::task::JoinHandle<Result<bool, AppError>>> = None;
    loop {
        tokio::select! {
            () = sigterm.wait() => break,
            checked = next_handle(&mut check) => match checked {
                Ok(Ok(true)) => return ExitReason::Cancelled,
                Ok(Ok(false)) => {}
                Ok(Err(err)) => warn!(%id, "read cancellation state: {err}"),
                Err(err) => warn!(%id, "cancellation check task: {err}"),
            },
            _ = poll.tick() => {
                if check.is_none() {
                    check = Some(spawn_cancel_check(store, id));
                }
            }
        }
    }
    match is_cancel_requested(store, id).await {
        Ok(true) => ExitReason::Cancelled,
        _ => ExitReason::Signal { signal: 15 },
    }
}

/// The direnv environment a command task starts with
///
/// Only command workloads load it. An agent CLI keeps the environment it was
/// configured with, since an `.envrc` could switch its account or API key, and
/// a container gets only the variables its spec names
async fn task_envrc(row: &TaskRow, run_vars: &[(&str, String)], group: &AtomicI32) -> Envrc {
    // direnv gets the run's GPU selection but never its marker: what an
    // `.envrc` leaves running belongs to no run, as in a terminal
    let gpu: Vec<(&str, String)> = run_vars
        .iter()
        .filter(|(name, _)| {
            [run_env::CUDA_VISIBLE_DEVICES, run_env::CUDA_DEVICE_ORDER].contains(name)
        })
        .cloned()
        .collect();
    match &row.workload {
        Workload::Task(task) if task.envrc == EnvrcPolicy::Load => {
            Envrc::resolve(&row.cwd, &row.env.path, &row.env.home, &gpu, group).await
        }
        Workload::Task(_) | Workload::Agent(_) | Workload::Container(_) => Envrc::Absent,
    }
}

/// The run variables and GPU selection a child gets on top of the task's
///
/// A queue run gets its checkpoint's variables. Otherwise an empty device list
/// hides every GPU from a task that did not ask for them, so a CPU task cannot
/// open a CUDA context that takes memory from a GPU queue job
fn run_variables(
    store: &Store,
    home: &Home,
    id: TaskId,
) -> Result<Vec<(&'static str, String)>, AppError> {
    if let Some(checkpoint) = store.run_checkpoint(id)? {
        return Ok(checkpoint.host_environment(home));
    }
    if task_gpu_access(store, id)?.is_hidden() {
        return Ok(vec![(run_env::CUDA_VISIBLE_DEVICES, String::new())]);
    }
    Ok(Vec::new())
}

/// Save the child's identity for cleanup after a lost worker and return it
///
/// The child is not reaped yet, so its PID cannot be reused before the read. A
/// failure only weakens later cleanup, so the task keeps running
fn record_child_identity(store: &Store, id: TaskId, pid: i32) -> Option<cleanup::ProcessIdentity> {
    let identity = match cleanup::process_identity(Pid::from_raw(pid)) {
        Ok(identity) => identity,
        Err(err) => {
            warn!(%id, pid, "read child identity: {err}");
            return None;
        }
    };
    match store.set_child_identity(id, identity) {
        Ok(true) => {}
        Ok(false) => warn!(%id, %identity, "child identity not recorded: task row changed"),
        Err(err) => warn!(%id, %identity, "record child identity: {err}"),
    }
    Some(identity)
}

/// Stop what an agent run left outside the child's process group
///
/// Group cleanup cannot reach these: processes that carry the run marker after
/// leaving the group, and recorded descendants that also dropped the marker,
/// such as the MCP servers Codex starts. Workers that hold their run lock are
/// never signalled, whatever the record says. The sweep logs what it stopped
/// and why it could not finish
async fn stop_leftovers(
    id: TaskId,
    store: &Arc<Mutex<Store>>,
    descendants: Option<DescendantTracker>,
) {
    let Some(tracker) = descendants else {
        return;
    };
    let protected = match lock_store(store).cleanup_protected_pids() {
        Ok(pids) => pids.into_iter().map(Pid::from_raw).collect(),
        Err(err) => {
            warn!(%id, "read workers to protect; skipping leftover cleanup: {err}");
            return;
        }
    };
    let sweep = move || {
        let adopted = tracker.into_adopted();
        cleanup::sweep_run(id, &adopted, &protected, cleanup::CleanupTiming::STANDARD)
    };
    if let Err(error) = tokio::task::spawn_blocking(sweep).await {
        warn!(%id, "leftover cleanup: {error}");
    }
}

/// A Unix wait status is either an exit code or a terminating signal
pub(crate) fn status_to_reason(
    status: io::Result<std::process::ExitStatus>,
) -> Result<ExitReason, AppError> {
    let status = match status {
        Ok(status) => status,
        Err(err) => {
            return Ok(ExitReason::SpawnFailed {
                message: err.to_string(),
            });
        }
    };
    if let Some(code) = status.code() {
        return Ok(ExitReason::Exit { code });
    }
    if let Some(signal) = status.signal() {
        return Ok(ExitReason::Signal { signal });
    }
    Err(AppError::Internal {
        message: format!("child wait status has neither code nor signal: {status:?}"),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProcessGroupProbe {
    Alive,
    Exited,
    Unknown,
}

/// Probe one process group without treating unexpected errors as evidence of exit
fn process_group_probe(pgid: i32) -> ProcessGroupProbe {
    match kill(Pid::from_raw(-pgid), None) {
        Ok(()) => ProcessGroupProbe::Alive,
        Err(Errno::ESRCH) => ProcessGroupProbe::Exited,
        Err(err) => {
            warn!(pgid, "process group probe: {err}");
            ProcessGroupProbe::Unknown
        }
    }
}

/// Reap the direct child while giving the full group one shared TERM grace
async fn stop_child(
    child: &mut tokio::process::Child,
    pgid: i32,
    reason: ExitReason,
) -> TaskRunExit {
    let (process_group_exit_evidence, natural) = cancel_child_group(child, pgid).await;
    TaskRunExit {
        reason: natural.unwrap_or(reason),
        process_group_exit_evidence,
    }
}

struct ChildStop<'a> {
    child: &'a mut tokio::process::Child,
    reaped: bool,
    signalled: bool,
    natural: Option<ExitReason>,
}

impl ChildStop<'_> {
    fn reap(&mut self, pgid: i32) {
        if self.reaped {
            return;
        }
        match self.child.try_wait() {
            Ok(Some(status)) => {
                self.reaped = true;
                if !self.signalled {
                    self.natural = status_to_reason(Ok(status)).ok();
                }
            }
            Ok(None) => {}
            Err(error) => {
                warn!(pgid, "reap cancelled child: {error}");
            }
        }
    }

    fn signal(&mut self, pgid: i32, signal: Signal) -> Result<(), Errno> {
        // selection of the cancellation branch is not evidence that the child is live
        self.reap(pgid);
        // a natural exit inside the next call is recorded as cancellation: after
        // the group signal, it is indistinguishable from a TERM handler's exit 0
        let result = kill(Pid::from_raw(-pgid), signal);
        if result.is_ok() {
            self.signalled = true;
        }
        result
    }
}

/// Stop the child's whole process group with one shared TERM grace, then
/// KILL, and return the evidence with the child's own exit when it ended
/// before any signal
pub(crate) async fn cancel_child_group(
    child: &mut tokio::process::Child,
    child_pgid: i32,
) -> (ProcessGroupExitEvidence, Option<ExitReason>) {
    let state = std::sync::Mutex::new(ChildStop {
        child,
        reaped: false,
        signalled: false,
        natural: None,
    });
    let evidence = cleanup_process_group_with(
        child_pgid,
        || process_group_probe(child_pgid),
        |signal| {
            state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .signal(child_pgid, signal)
        },
        || {
            state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .reap(child_pgid)
        },
        CLEANUP_TIMING,
    )
    .await;
    let mut state = state
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !state.reaped {
        match time::timeout(KILL_REAP_GRACE, state.child.wait()).await {
            Ok(Ok(status)) if !state.signalled => state.natural = status_to_reason(Ok(status)).ok(),
            Ok(Err(error)) => warn!(child_pgid, "reap cancelled child: {error}"),
            Err(error) => warn!(child_pgid, "reap cancelled child timed out: {error}"),
            Ok(Ok(_)) => {}
        }
    }
    (evidence, state.natural)
}

/// Terminate remaining members of the child process group and confirm the result
pub(crate) async fn cleanup_process_group(child_pgid: i32) -> ProcessGroupExitEvidence {
    cleanup_process_group_with(
        child_pgid,
        || process_group_probe(child_pgid),
        |signal| kill(Pid::from_raw(-child_pgid), signal),
        || {},
        CLEANUP_TIMING,
    )
    .await
}

async fn cleanup_process_group_with(
    child_pgid: i32,
    mut probe: impl FnMut() -> ProcessGroupProbe,
    mut send_signal: impl FnMut(Signal) -> Result<(), Errno>,
    mut reap_child: impl FnMut(),
    timing: CleanupTiming,
) -> ProcessGroupExitEvidence {
    reap_child();
    if probe() == ProcessGroupProbe::Exited {
        return ProcessGroupExitEvidence::ConfirmedExited;
    }

    if let Err(err) = send_signal(Signal::SIGTERM) {
        warn!(child_pgid, "SIGTERM child group: {err}");
    }
    let term_deadline = time::Instant::now() + timing.term_grace;
    while time::Instant::now() < term_deadline {
        reap_child();
        if probe() == ProcessGroupProbe::Exited {
            return ProcessGroupExitEvidence::ConfirmedExited;
        }
        time::sleep(
            timing
                .poll
                .min(term_deadline.saturating_duration_since(time::Instant::now())),
        )
        .await;
    }

    reap_child();
    let mut killed_group = false;
    if probe() != ProcessGroupProbe::Exited {
        killed_group = true;
        if let Err(err) = send_signal(Signal::SIGKILL) {
            warn!(child_pgid, "SIGKILL child group: {err}");
        }
        let kill_deadline = time::Instant::now() + timing.kill_grace;
        while time::Instant::now() < kill_deadline {
            reap_child();
            if probe() == ProcessGroupProbe::Exited {
                return ProcessGroupExitEvidence::ConfirmedExited;
            }
            time::sleep(
                timing
                    .poll
                    .min(kill_deadline.saturating_duration_since(time::Instant::now())),
            )
            .await;
        }
    }

    reap_child();
    match probe() {
        ProcessGroupProbe::Exited if !killed_group => ProcessGroupExitEvidence::ConfirmedExited,
        ProcessGroupProbe::Exited => {
            warn!(
                child_pgid,
                "child process group exit was not confirmed within the kill grace"
            );
            ProcessGroupExitEvidence::Unconfirmed
        }
        ProcessGroupProbe::Alive | ProcessGroupProbe::Unknown => {
            warn!(child_pgid, "child process group exit remains unconfirmed");
            ProcessGroupExitEvidence::Unconfirmed
        }
    }
}

/// Write prompt evidence for an agent workload
pub fn write_task_files(
    paths: &TaskPaths,
    prompt: &str,
    report_trailer: bool,
) -> Result<(), AppError> {
    let trailer = if report_trailer {
        Some(REPORT_TRAILER)
    } else {
        None
    };
    paths.write_prompt(prompt, trailer)
}

/// Open `runner.lock` and take the exclusive flock before spawn
pub fn lock_before_spawn(paths: &TaskPaths) -> Result<File, AppError> {
    home::flock_exclusive(&paths.runner_lock, LockMode::Blocking)
}

/// How far each task's child raises its OOM score above the score it
/// inherits from the daemon
///
/// Tasks share the daemon's cgroup, so when it reaches its memory cap the
/// kernel picks among them and the daemon by badness, which this score
/// weights. A task should be preferred, whatever score the daemon itself was
/// started with
#[cfg(target_os = "linux")]
const TASK_OOM_SCORE_RAISE: i32 = 300;

/// The OOM score a task's child writes for itself, as the decimal text
/// `/proc/self/oom_score_adj` takes, or `None` when this process's score
/// cannot be read
///
/// Read before the fork, so the child only writes it
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy)]
struct ChildOomScore {
    text: [u8; 8],
    len: usize,
}

#[cfg(target_os = "linux")]
pub(crate) fn batch_oom_score() -> Option<i32> {
    let current: i32 = std::fs::read_to_string("/proc/self/oom_score_adj")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Some(current.saturating_add(TASK_OOM_SCORE_RAISE).min(1000))
}

#[cfg(target_os = "linux")]
impl ChildOomScore {
    /// This process's score raised by [`TASK_OOM_SCORE_RAISE`], up to the
    /// kernel's maximum of 1000
    fn raised() -> Option<Self> {
        let raised = batch_oom_score()?;
        let digits = raised.to_string();
        let mut text = [0u8; 8];
        text.get_mut(..digits.len())?
            .copy_from_slice(digits.as_bytes());
        Some(Self {
            text,
            len: digits.len(),
        })
    }

    /// Write the score for the calling process
    ///
    /// Runs between fork and exec, so it makes raw syscalls and allocates
    /// nothing. Raising a score needs no privilege; if the write still fails
    /// the child keeps the score it inherited
    fn apply(&self) {
        let path = c"/proc/self/oom_score_adj";
        let fd = unsafe { libc::open(path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC) };
        if fd < 0 {
            return;
        }

        unsafe {
            libc::write(fd, self.text.as_ptr().cast(), self.len);
            libc::close(fd);
        }
    }
}

/// Variables a temporary machine's coordinator handed it at join; none elsewhere
fn pool_variables(home: &Home) -> Result<Vec<(String, String)>, AppError> {
    let text = match std::fs::read_to_string(home.pool_env_path()) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    crate::pool::parse_env_file(&text).map_err(|message| AppError::Internal {
        message: format!("pool variables: {message}"),
    })
}

#[cfg(test)]
mod tests {
    use super::{
        AppError, ChildInvocation, CleanupTiming, Duration, ExitReason, File, Home, LockMode,
        ProcessGroupExitEvidence, ProcessGroupProbe, Signal, SignalKind, StdinPolicy, Store,
        TaskId, TaskPaths, ThreadId, TokioCommand, WORKER_THREAD_LOG_PREFIX_BYTES,
        cancel_child_group, cleanup_process_group_with, home, parse_codex_worker_thread,
        prepare_worker, run_child, signal, stop_child, store, time, write_task_files,
    };
    use std::io::Read;
    use std::os::unix::io::AsRawFd;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    #[test]
    fn parses_codex_session_header_from_output_log() {
        let thread: ThreadId = "01a0e487-b877-76e2-9dc2-806bff0bf685".parse().unwrap();
        assert_eq!(
            parse_codex_worker_thread(
                format!("startup\n  session id: {thread}  \nmore output\n").as_bytes()
            ),
            Some(thread)
        );
    }

    #[test]
    fn absent_codex_session_header_is_not_recorded() {
        assert_eq!(parse_codex_worker_thread(b"Codex started\nworking\n"), None);
    }

    #[test]
    fn malformed_codex_session_header_is_not_recorded() {
        assert_eq!(
            parse_codex_worker_thread(
                b"session id: not-a-uuid\nsession id: 01a0e487-b877-76e2-9dc2-806bff0bf685 extra\n"
            ),
            None
        );
    }

    #[test]
    fn codex_session_header_after_64_kib_is_ignored() {
        let mut output = vec![b'x'; WORKER_THREAD_LOG_PREFIX_BYTES];
        output.extend_from_slice(b"\nsession id: 01a0e487-b877-76e2-9dc2-806bff0bf685\n");
        assert_eq!(parse_codex_worker_thread(&output), None);
    }

    #[test]
    fn inherited_flock_held_after_parent_closes() {
        let dir = tempfile::tempdir().unwrap();
        let lock_path = dir.path().join("runner.lock");
        let lock = home::flock_exclusive(&lock_path, LockMode::Blocking).unwrap();
        let fd = lock.as_raw_fd();
        // `sleep` directly, not `sh -c`: a shell that forks instead of exec-ing
        // leaves a grandchild holding the inherited fd after the child is killed
        let mut child = unsafe {
            let mut cmd = Command::new("sleep");
            cmd.arg("2")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            cmd.pre_exec(move || prepare_worker(fd));
            cmd.spawn().unwrap()
        };
        drop(lock);
        let blocked = home::flock_exclusive(&lock_path, LockMode::NonBlocking);
        assert!(
            matches!(blocked, Err(AppError::LockHeld { .. })),
            "child should still hold the lock after parent close"
        );
        child.kill().unwrap();
        child.wait().unwrap();
        // a process that another test forks at this moment holds a copy of the
        // lock fd until its exec closes it, so allow a short release window
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while let Err(AppError::LockHeld { .. }) =
            home::flock_exclusive(&lock_path, LockMode::NonBlocking)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "lock should be free after the child exits"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    #[test]
    fn write_prompt_keeps_prompt_txt_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let paths = TaskPaths {
            prompt: dir.path().join("prompt.txt"),
            trailer: dir.path().join("prompt.trailer.txt"),
            feed: dir.path().join("prompt.feed.txt"),
            output: dir.path().join("output.log"),
            runner_lock: dir.path().join("runner.lock"),
            worker_log: dir.path().join("worker.log"),
            exit_json: dir.path().join("exit.json"),
            callback_log: dir.path().join("callback.log"),
            delivery_lock: dir.path().join("delivery.lock"),
            container_cid: dir.path().join("container.cid"),
            dir: dir.path().to_path_buf(),
        };
        std::fs::create_dir_all(&paths.dir).unwrap();
        write_task_files(&paths, "hello", true).unwrap();
        let mut buf = String::new();
        File::open(&paths.prompt)
            .unwrap()
            .read_to_string(&mut buf)
            .unwrap();
        assert_eq!(buf, "hello");
        let feed = std::fs::read_to_string(&paths.feed).unwrap();
        assert!(feed.starts_with("hello"));
        assert!(feed.contains("--- homebased ---"));
    }

    #[tokio::test]
    async fn foreground_child_exit_is_confirmed_by_process_group_probe() {
        let mut cmd = TokioCommand::new("/usr/bin/true");
        cmd.process_group(0).kill_on_drop(true);
        let mut child = cmd.spawn().unwrap();
        let child_pgid = child.id().unwrap() as i32;
        assert!(child.wait().await.unwrap().success());
        let mut sent_signals = Vec::new();

        assert_eq!(
            cleanup_process_group_with(
                child_pgid,
                || ProcessGroupProbe::Exited,
                |signal| {
                    sent_signals.push(signal);
                    Ok(())
                },
                || {},
                CleanupTiming {
                    term_grace: Duration::ZERO,
                    kill_grace: Duration::ZERO,
                    poll: Duration::ZERO,
                },
            )
            .await,
            ProcessGroupExitEvidence::ConfirmedExited
        );
        assert!(sent_signals.is_empty());
    }

    #[tokio::test]
    async fn cancellation_cleanup_reaps_and_confirms_its_owned_group() {
        let mut cmd = TokioCommand::new("/bin/sleep");
        cmd.arg("30").process_group(0).kill_on_drop(true);
        let mut child = cmd.spawn().unwrap();
        let child_pgid = child.id().unwrap() as i32;

        assert_eq!(
            cancel_child_group(&mut child, child_pgid).await.0,
            ProcessGroupExitEvidence::ConfirmedExited
        );
        assert!(child.try_wait().unwrap().is_some());
    }

    #[tokio::test]
    async fn worker_self_cancels_from_its_persisted_marker() {
        let directory = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(directory.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let id = TaskId::new();
        let paths = home.prepare_task(id).unwrap();
        let store = Store::open(&home.db_path()).unwrap();
        let mut row = store::new_queued_task(crate::store::NewTask {
            id,
            name: crate::domain::TaskName::parse("self-cancel test").unwrap(),
            thread: crate::domain::ThreadId(uuid::Uuid::now_v7()),
            workload: crate::domain::Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec![
                    "/bin/sleep".into(),
                    "30".into(),
                ])
                .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Load,
            }),
            cwd: "/tmp".into(),
            timeout: Duration::from_secs(30),
            env: crate::domain::TaskEnv {
                path: "/bin".into(),
                home: "/tmp".into(),
            },
            binary: "/bin/sleep".into(),
        });
        row.state = crate::domain::TaskState::Running {
            pid: Some(std::process::id() as i32),
        };
        store.insert_task(&row).unwrap();
        let _runner_lock = home::flock_exclusive(&paths.runner_lock, LockMode::Blocking).unwrap();
        let invocation = ChildInvocation {
            program: "/bin/sleep".into(),
            args: vec!["30".into()],
            stdin: StdinPolicy::Null,
            environment: Default::default(),
            managed_environment: None,
        };

        let database = home.db_path();
        let cancellation = tokio::spawn(async move {
            time::sleep(Duration::from_millis(50)).await;
            let cancellation_store = Store::open(&database).unwrap();
            assert!(matches!(
                cancellation_store.request_cancel(id).unwrap(),
                store::CancelResult::SignalWorker(_)
            ));
        });
        let store = std::sync::Arc::new(std::sync::Mutex::new(store));
        let mut sigterm = super::Sigterm::new(signal(SignalKind::terminate()).unwrap());
        let exit = time::timeout(
            Duration::from_secs(10),
            run_child(&invocation, &row, &home, &paths, None, &store, &mut sigterm),
        )
        .await
        .unwrap()
        .unwrap();
        cancellation.await.unwrap();

        assert_eq!(exit.reason, ExitReason::Cancelled);
        assert_eq!(
            exit.process_group_exit_evidence,
            ProcessGroupExitEvidence::ConfirmedExited
        );
    }

    #[tokio::test]
    async fn unknown_or_surviving_group_is_not_confirmed_by_signal_success() {
        let timing = CleanupTiming {
            term_grace: Duration::ZERO,
            kill_grace: Duration::ZERO,
            poll: Duration::ZERO,
        };
        for probe_result in [ProcessGroupProbe::Unknown, ProcessGroupProbe::Alive] {
            let mut sent_signals = Vec::new();
            let evidence = cleanup_process_group_with(
                999_999,
                || probe_result,
                |signal| {
                    sent_signals.push(signal);
                    Ok(())
                },
                || {},
                timing,
            )
            .await;

            assert_eq!(evidence, ProcessGroupExitEvidence::Unconfirmed);
            assert_eq!(sent_signals, [Signal::SIGTERM, Signal::SIGKILL]);
        }

        let mut probes = [
            ProcessGroupProbe::Alive,
            ProcessGroupProbe::Alive,
            ProcessGroupProbe::Exited,
        ]
        .into_iter();
        assert_eq!(
            cleanup_process_group_with(
                999_999,
                || probes.next().unwrap_or(ProcessGroupProbe::Exited),
                |_| Ok(()),
                || {},
                timing,
            )
            .await,
            ProcessGroupExitEvidence::Unconfirmed,
            "an exit probe after the kill grace must not hide the grace timeout"
        );
    }

    #[tokio::test]
    async fn cancel_preserves_an_already_exited_child() {
        for code in [0, 7] {
            let mut command = tokio::process::Command::new("/bin/sh");
            command
                .args(["-c", &format!("exit {code}")])
                .process_group(0)
                .kill_on_drop(true);
            let mut child = command.spawn().unwrap();
            let pgid = i32::try_from(child.id().unwrap()).unwrap();
            child.wait().await.unwrap();
            let exit = stop_child(&mut child, pgid, ExitReason::Cancelled).await;
            assert_eq!(exit.reason, ExitReason::Exit { code });
        }
    }

    #[tokio::test]
    async fn child_exit_after_homebased_signal_stays_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let ready = dir.path().join("ready");
        let mut command = tokio::process::Command::new("/bin/sh");
        command
            .args([
                "-c",
                "trap 'exit 0' TERM; echo ready > \"$1\"; while :; do :; done",
                "sh",
            ])
            .arg(&ready)
            .process_group(0)
            .kill_on_drop(true);
        let mut child = command.spawn().unwrap();
        let pgid = i32::try_from(child.id().unwrap()).unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !ready.exists() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let exit = stop_child(&mut child, pgid, ExitReason::Cancelled).await;
        assert_eq!(exit.reason, ExitReason::Cancelled);
        assert_eq!(child.try_wait().unwrap().unwrap().code(), Some(0));
    }

    #[tokio::test]
    async fn spawn_task_run_reaps_async_and_signals_exit_watch() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let id = TaskId::new();
        let paths = home.prepare_task(id).unwrap();
        let lock = home::flock_exclusive(&paths.runner_lock, LockMode::Blocking).unwrap();

        let fake_worker = dir.path().join("fake-worker.sh");
        std::fs::write(&fake_worker, "#!/bin/sh\nsleep 0.1\nexit 0\n").unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&fake_worker).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&fake_worker, perms).unwrap();
        }
        let pid = super::spawn_task_run_with_executable(&fake_worker, &home, id, lock).unwrap();
        let (recorded_pid, mut exited) = super::spawned_worker_exit(id).unwrap();
        assert_eq!(recorded_pid, pid);

        time::timeout(Duration::from_secs(5), async {
            while !*exited.borrow_and_update() {
                if exited.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(*exited.borrow());
    }

    #[tokio::test]
    async fn worker_reacts_immediately_to_sigterm_without_waiting_for_fallback_poll() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let id = TaskId::new();
        let paths = home.prepare_task(id).unwrap();
        let store = Store::open(&home.db_path()).unwrap();
        let row = store::new_queued_task(crate::store::NewTask {
            id,
            name: crate::domain::TaskName::parse("sigterm fast cancel").unwrap(),
            thread: crate::domain::ThreadId(uuid::Uuid::now_v7()),
            workload: crate::domain::Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec![
                    "/bin/sleep".into(),
                    "30".into(),
                ])
                .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd: "/tmp".into(),
            timeout: Duration::from_secs(30),
            env: crate::domain::TaskEnv {
                path: "/bin".into(),
                home: "/tmp".into(),
            },
            binary: "/bin/sleep".into(),
        });
        store.insert_task(&row).unwrap();
        let lock = home::flock_exclusive(&paths.runner_lock, LockMode::Blocking).unwrap();
        let exe = crate::test_support::homebased_binary();
        let pid = super::spawn_task_run_with_executable(&exe, &home, id, lock).unwrap();
        let (_, mut exited) = super::spawned_worker_exit(id).unwrap();

        // wait until the worker has transitioned the task to Running and recorded its child
        let ready_deadline = time::Instant::now() + Duration::from_secs(5);
        loop {
            let current = store.require_task(id).unwrap();
            if matches!(current.state, crate::domain::TaskState::Running { .. })
                && current.child.is_some()
            {
                break;
            }
            assert!(
                time::Instant::now() < ready_deadline,
                "worker did not start child in time: {current:?}"
            );
            time::sleep(Duration::from_millis(20)).await;
        }

        let started = time::Instant::now();
        assert!(matches!(
            store.request_cancel(id).unwrap(),
            store::CancelResult::SignalWorker(_)
        ));
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), Signal::SIGTERM).unwrap();

        // must react immediately to SIGTERM rather than waiting for the 5s fallback poll
        time::timeout(Duration::from_secs(2), async {
            while !*exited.borrow_and_update() {
                if exited.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "SIGTERM cancel took too long: {elapsed:?}"
        );

        let final_row = store.require_task(id).unwrap();
        assert_eq!(final_row.status(), crate::domain::ProcessStatus::Cancelled);
    }

    #[tokio::test]
    async fn sigterm_is_preserved_when_cancellation_is_dropped_mid_db_check() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let id = TaskId::new();
        let store = Store::open(&home.db_path()).unwrap();
        let row = store::new_queued_task(crate::store::NewTask {
            id,
            name: crate::domain::TaskName::parse("sigterm latch").unwrap(),
            thread: crate::domain::ThreadId(uuid::Uuid::now_v7()),
            workload: crate::domain::Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec!["/bin/true".into()])
                    .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd: "/tmp".into(),
            timeout: Duration::from_secs(30),
            env: crate::domain::TaskEnv {
                path: "/bin".into(),
                home: "/tmp".into(),
            },
            binary: "/bin/true".into(),
        });
        store.insert_task(&row).unwrap();
        let store = std::sync::Arc::new(std::sync::Mutex::new(store));
        let mut sigterm = super::Sigterm::pre_triggered(signal(SignalKind::terminate()).unwrap());

        // hold the store lock on another thread so `cancellation` blocks in
        // `is_cancel_requested` after observing SIGTERM and gets dropped by
        // the outer `select!`
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder_store = store.clone();
        let holder = std::thread::spawn(move || {
            let _held = super::lock_store(&holder_store);
            let _ = locked_tx.send(());
            let _ = release_rx.recv();
        });
        locked_rx.recv().unwrap();
        let raced = tokio::select! {
            _ = super::cancellation(&store, id, &mut sigterm) => false,
            () = time::sleep(Duration::from_millis(50)) => true,
        };
        let _ = release_tx.send(());
        holder.join().unwrap();
        assert!(raced, "outer select must drop cancellation mid-DB-check");

        // the subsequent check must still observe the latched SIGTERM
        assert_eq!(
            super::pending_cancellation(&store, id, &mut sigterm).await,
            Some(ExitReason::Signal { signal: 15 })
        );
    }

    #[tokio::test]
    async fn signal_task_worker_refuses_unrelated_pid_and_signals_verified_worker() {
        use nix::unistd::Pid;

        let target_id = TaskId::new();
        let other_id = TaskId::new();

        // non-positive PIDs are never signalled
        assert_eq!(
            super::signal_task_worker(target_id, 0),
            super::SignalWorkerOutcome::IdentityMismatch(Pid::from_raw(0))
        );
        assert_eq!(
            super::signal_task_worker(target_id, -1),
            super::SignalWorkerOutcome::IdentityMismatch(Pid::from_raw(-1))
        );

        // unrelated process must not be signalled
        let mut unrelated = TokioCommand::new("/bin/sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let unrelated_pid = i32::try_from(unrelated.id().unwrap()).unwrap();
        assert_eq!(
            super::signal_task_worker(target_id, unrelated_pid),
            super::SignalWorkerOutcome::IdentityMismatch(Pid::from_raw(unrelated_pid))
        );
        time::sleep(Duration::from_millis(50)).await;
        assert!(
            unrelated.try_wait().unwrap().is_none(),
            "unrelated process must stay alive after identity mismatch"
        );
        let _ = unrelated.kill().await;
        let _ = unrelated.wait().await;

        // worker belonging to a different task must not be signalled
        let mut other_worker = TokioCommand::new("/bin/sh")
            .args([
                "-c",
                "read -r _",
                "task-run",
                "task-run",
                "--id",
                &other_id.to_string(),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let _other_stdin = other_worker.stdin.take();
        let other_pid = i32::try_from(other_worker.id().unwrap()).unwrap();
        assert_eq!(
            super::signal_task_worker(target_id, other_pid),
            super::SignalWorkerOutcome::IdentityMismatch(Pid::from_raw(other_pid))
        );
        time::sleep(Duration::from_millis(50)).await;
        assert!(
            other_worker.try_wait().unwrap().is_none(),
            "worker for another task must not be signalled"
        );
        let _ = other_worker.kill().await;
        let _ = other_worker.wait().await;

        // non-homebased executable spoofing `task-run --id <target_id>` must be rejected
        let mut spoofed = TokioCommand::new("/bin/sh")
            .args([
                "-c",
                "read -r _",
                "task-run",
                "task-run",
                "--id",
                &target_id.to_string(),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let _spoofed_stdin = spoofed.stdin.take();
        let spoofed_pid = i32::try_from(spoofed.id().unwrap()).unwrap();
        assert_eq!(
            super::signal_task_worker(target_id, spoofed_pid),
            super::SignalWorkerOutcome::IdentityMismatch(Pid::from_raw(spoofed_pid))
        );
        time::sleep(Duration::from_millis(50)).await;
        assert!(
            spoofed.try_wait().unwrap().is_none(),
            "non-homebased executable spoofing task-run args must not be signalled"
        );
        let _ = spoofed.kill().await;
        let _ = spoofed.wait().await;

        // verified real `homebased task-run` worker for target_id receives SIGTERM and exits
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        home.ensure().unwrap();
        let paths = home.prepare_task(target_id).unwrap();
        let store = Store::open(&home.db_path()).unwrap();
        let row = store::new_queued_task(crate::store::NewTask {
            id: target_id,
            name: crate::domain::TaskName::parse("verified worker signal").unwrap(),
            thread: crate::domain::ThreadId(uuid::Uuid::now_v7()),
            workload: crate::domain::Workload::Task(crate::domain::TaskWorkload {
                command: crate::invocation::CommandLine::try_from_argv(vec![
                    "/bin/sleep".into(),
                    "30".into(),
                ])
                .unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd: "/tmp".into(),
            timeout: Duration::from_secs(30),
            env: crate::domain::TaskEnv {
                path: "/bin".into(),
                home: "/tmp".into(),
            },
            binary: "/bin/sleep".into(),
        });
        store.insert_task(&row).unwrap();
        let lock = home::flock_exclusive(&paths.runner_lock, LockMode::Blocking).unwrap();
        let exe = crate::test_support::homebased_binary();
        let verified_pid = i32::try_from(
            super::spawn_task_run_with_executable(&exe, &home, target_id, lock).unwrap(),
        )
        .unwrap();
        let (_, mut exited) = super::spawned_worker_exit(target_id).unwrap();

        let ready_deadline = time::Instant::now() + Duration::from_secs(5);
        loop {
            let current = store.require_task(target_id).unwrap();
            if matches!(current.state, crate::domain::TaskState::Running { .. })
                && current.child.is_some()
            {
                break;
            }
            assert!(
                time::Instant::now() < ready_deadline,
                "worker did not start child in time: {current:?}"
            );
            time::sleep(Duration::from_millis(20)).await;
        }

        // a real homebased worker for another task ID must not be signalled for other_id
        assert_eq!(
            super::signal_task_worker(other_id, verified_pid),
            super::SignalWorkerOutcome::IdentityMismatch(Pid::from_raw(verified_pid))
        );
        assert!(!*exited.borrow());

        // real homebased worker for target_id is verified and signalled
        let cancel = store.request_cancel(target_id).unwrap();
        assert_eq!(
            cancel.signal_worker(),
            super::SignalWorkerOutcome::Signalled(Pid::from_raw(verified_pid))
        );
        time::timeout(Duration::from_secs(5), async {
            while !*exited.borrow_and_update() {
                if exited.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("verified homebased worker must exit on SIGTERM");
        assert_eq!(
            store.require_task(target_id).unwrap().status(),
            crate::domain::ProcessStatus::Cancelled
        );

        // already-exited PID reports AlreadyExited
        assert_eq!(
            super::signal_task_worker(target_id, verified_pid),
            super::SignalWorkerOutcome::AlreadyExited(Pid::from_raw(verified_pid))
        );
    }

    #[test]
    fn argv_matches_worker_requires_subcommand_at_argv1_and_exact_id() {
        let to_vec = |items: &[&str]| -> Vec<Vec<u8>> {
            items.iter().map(|s| s.as_bytes().to_vec()).collect()
        };
        assert!(super::argv_matches_worker(
            &to_vec(&[
                "/usr/bin/homebased",
                "task-run",
                "--home",
                "/tmp",
                "--id",
                "abc",
                "--lock-fd",
                "3"
            ]),
            b"task-run",
            "abc"
        ));
        // subcommand token buried inside another command's args must be rejected
        assert!(!super::argv_matches_worker(
            &to_vec(&[
                "/usr/bin/homebased",
                "service",
                "start",
                "--",
                "task-run",
                "--id",
                "abc"
            ]),
            b"task-run",
            "abc"
        ));
        assert!(!super::argv_matches_worker(
            &to_vec(&["/usr/bin/homebased", "service-run", "--id", "other"]),
            b"service-run",
            "abc"
        ));
        // interior empty argv[1] must be preserved so argv[2] cannot shift into argv[1]
        let parsed =
            super::parse_linux_cmdline(b"/usr/bin/homebased\0\0task-run\0--id\0abc\0").unwrap();
        assert!(!super::argv_matches_worker(&parsed, b"task-run", "abc"));
    }
}
