//! `service-run`: the worker that supervises one service
//!
//! Like `task-run`, it runs in its own session and holds the service's
//! `runner.lock` for its whole life, so the daemon can restart without
//! touching the service and can tell a vanished worker from a live one. It
//! spawns the command in its own process group, decides readiness, enforces
//! the readiness timeout and any `--max` lifetime, stops the group when asked,
//! and records how the service ended exactly once

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use nix::fcntl::{FcntlArg, FdFlag, fcntl};
use nix::unistd::Pid;
use regex::Regex;
use tokio::net::TcpStream;
use tokio::process::Command as TokioCommand;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{self, Instant, MissedTickBehavior};
use tracing::warn;

use super::{Ending, Readiness, Service, ServiceEnd, ServiceId};
use crate::cleanup;
use crate::domain::ExitReason;
use crate::error::AppError;
use crate::home::{self, Home, LockMode, ServicePaths};
use crate::run_env;
use crate::runner;
use crate::store::Store;

/// How often the worker probes readiness before the service is ready
const READY_TICK: Duration = Duration::from_millis(250);

// with no readiness check, a service is up once it has run this long, so one
// that dies at once, such as on a bad flag, fails `start` instead of passing it
// and waking the owner with SERVICE_EXITED a moment later
const SPAWN_SETTLE: Duration = Duration::from_secs(1);

/// Fallback DB poll for a recorded stop request when SIGTERM was missed
const STOP_FALLBACK_POLL: Duration = Duration::from_secs(5);

/// How long one port probe may take
const PROBE_TIMEOUT: Duration = Duration::from_millis(250);

/// Chunk size read per iteration when scanning output for a readiness line
const LINE_SCAN_CHUNK_BYTES: usize = 64 * 1024;

/// Maximum bytes buffered for one unterminated output line during readiness scanning
const LINE_SCAN_MAX_PARTIAL_BYTES: usize = 1024 * 1024;

/// Create the service directory and take its exclusive `runner.lock`
///
/// Acquiring the lock before inserting the service row ensures a live row never
/// exists without a lock holder: an in-flight start holds the lock until
/// [`spawn_with_lock`] hands it to the worker across `exec`, while a daemon crash
/// or cancelled start releases it immediately for startup recovery
pub fn acquire_lock(home: &Home, id: ServiceId) -> Result<File, AppError> {
    let paths = home.service_paths(id);
    std::fs::create_dir_all(&paths.dir)?;
    home::flock_exclusive(&paths.runner_lock, LockMode::NonBlocking)
}

/// Spawn the `service-run` worker of `id` with the caller's environment
///
/// The environment goes to the worker process and from there to the
/// service; it is never written to disk. The worker inherits the service's
/// lock, taken here before the spawn, so the service is never unwatched
pub fn spawn(home: &Home, id: ServiceId, env: &BTreeMap<String, String>) -> Result<u32, AppError> {
    let lock = acquire_lock(home, id)?;
    let pid = spawn_with_lock(home, id, env, &lock)?;
    // the worker inherited the open file description, so closing the parent fd
    // keeps runner.lock held for the worker's lifetime
    drop(lock);
    Ok(pid)
}

/// Spawn the `service-run` worker of `id`, inheriting a `runner.lock` already
/// acquired with [`acquire_lock`]
///
/// The caller must drop `lock` after `Ok(pid)` so only the worker holds the
/// lock, and may keep `lock` held across cleanup if `Err` is returned
pub fn spawn_with_lock(
    home: &Home,
    id: ServiceId,
    env: &BTreeMap<String, String>,
    lock: &File,
) -> Result<u32, AppError> {
    let paths = home.service_paths(id);
    let fd = lock.as_raw_fd();
    let worker_stderr = match OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.worker_log)
    {
        Ok(log) => Stdio::from(log),
        Err(err) => {
            warn!(%id, "open service worker log: {err}");
            Stdio::null()
        }
    };
    let mut std_cmd = StdCommand::new(runner::task_run_executable()?);
    std_cmd.env_clear().envs(env);
    run_env::scrub(&mut std_cmd)
        .arg("service-run")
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
        std_cmd.pre_exec(move || runner::prepare_worker(fd));
    }

    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let mut cmd = TokioCommand::from(std_cmd);
        // service workers must outlive daemon shutdown and restart
        cmd.kill_on_drop(false);
        let mut child = cmd.spawn().map_err(|err| AppError::Internal {
            message: format!("spawn service-run: {err}"),
        })?;
        let pid = child.id().ok_or_else(|| AppError::Internal {
            message: "spawned service-run exited before pid was read".into(),
        })?;
        handle.spawn(async move {
            // reap on Tokio's SIGCHLD driver instead of a dedicated OS thread
            if let Err(err) = child.wait().await {
                warn!("reap service-run: {err}");
            }
        });
        return Ok(pid);
    }

    let child = std_cmd.spawn().map_err(|err| AppError::Internal {
        message: format!("spawn service-run: {err}"),
    })?;
    let pid = child.id();
    std::thread::spawn(move || {
        let mut child = child;
        if let Err(err) = child.wait() {
            warn!("reap service-run: {err}");
        }
    });
    Ok(pid)
}

/// Worker entry: supervise the service until it ends, then record the end
pub async fn run(home: Home, id: ServiceId, lock_fd: i32) -> Result<(), AppError> {
    let lock = unsafe { File::from_raw_fd(lock_fd) };
    // installed first, so a stop in the startup window is latched, not fatal
    let mut sigterm = signal(SignalKind::terminate()).map_err(|err| AppError::Internal {
        message: format!("signal: {err}"),
    })?;
    // the service must not hold the lock, or a leftover could hide a lost worker
    fcntl(&lock, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).map_err(io::Error::from)?;

    let store = Arc::new(Mutex::new(Store::open_with_busy_timeout(
        &home.db_path(),
        runner::WORKER_BUSY_TIMEOUT,
    )?));
    let record = runner::lock_store(&store)
        .service_record(id)?
        .ok_or(AppError::ServiceNotFound { service: id })?;
    if !record.is_live() {
        return Ok(());
    }
    if record.stop_request.is_some() {
        runner::lock_store(&store).end_service(id, ending(ServiceEnd::Stopped, None, None))?;
        return Ok(());
    }

    let paths = home.service_paths(id);
    let ending = supervise(&store, &record.service, &paths, &mut sigterm).await;
    runner::lock_store(&store).end_service(id, ending)?;
    drop(lock);
    Ok(())
}

fn ending(end: ServiceEnd, exit: Option<ExitReason>, detail: Option<String>) -> Ending {
    Ending {
        end,
        exit,
        detail,
        at: Utc::now(),
    }
}

/// Why the worker stops a service that is still running
enum Stop {
    /// A stop request or SIGTERM; the store applies a recorded request
    Signalled,
    /// Not ready by the readiness timeout
    NotReady,
    /// The `--max` lifetime elapsed
    MaxElapsed,
}

async fn supervise(
    store: &Arc<Mutex<Store>>,
    service: &Service,
    paths: &ServicePaths,
    sigterm: &mut tokio::signal::unix::Signal,
) -> Ending {
    // a port that already answers would make someone else's server count as this one
    if let Readiness::Port { port } = service.readiness
        && port_open(port).await
    {
        return ending(
            ServiceEnd::NotReady,
            None,
            Some(format!(
                "port {port} already accepts connections before the service started; stop what listens there or pick another port"
            )),
        );
    }

    let mut child = match spawn_child(service, &paths.output) {
        Ok(child) => child,
        Err(err) => {
            let message = format!("could not start {}: {err}", service.command[0]);
            if let Err(write) = append(&paths.output, &format!("homebased: {message}\n")) {
                warn!(id = %service.id, "write service log: {write}");
            }
            return ending(
                ServiceEnd::NotReady,
                Some(ExitReason::SpawnFailed {
                    message: err.to_string(),
                }),
                Some(message),
            );
        }
    };
    let Some(pgid) = child.id().map(|pid| pid as i32) else {
        let exit = runner::status_to_reason(child.wait().await).ok();
        return ending(ServiceEnd::NotReady, exit, Some("exited at once".into()));
    };
    let identity = cleanup::process_identity(Pid::from_raw(pgid)).ok();
    let started_res = {
        let store = store.clone();
        let id = service.id;
        let now = Utc::now();
        tokio::task::spawn_blocking(move || {
            runner::lock_store(&store).set_service_started(id, identity, false, now)
        })
        .await
    };
    match started_res {
        Ok(Ok(())) => {}
        Ok(Err(err)) => warn!(id = %service.id, "record service start: {err}"),
        Err(err) => warn!(id = %service.id, "record service start task: {err}"),
    }

    let started = Instant::now();
    let ready_deadline = started + service.ready_timeout;
    // a standing service has no lifetime limit
    let max_deadline = service.max().map(|max| started + max);
    let mut probe = Probe::new(&service.readiness, &paths.output, started);
    let mut stop_poll = time::interval(STOP_FALLBACK_POLL);
    stop_poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut stop_check: Option<tokio::task::JoinHandle<bool>> = None;

    // phase 1: poll readiness every 250ms until readiness is both observed and
    // durably persisted in SQLite; once observed, retries persist without re-probing
    let mut readiness = ReadinessPhase::Probing;
    let mut ready_tick = time::interval(READY_TICK);
    ready_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let early_stop = loop {
        let deadline = matches!(readiness, ReadinessPhase::Probing).then_some(ready_deadline);
        tokio::select! {
            status = child.wait() => {
                let exit = runner::status_to_reason(status).ok();
                // the leader is gone, but what it started may still hold the port
                runner::cleanup_process_group(pgid).await;
                if let ReadinessPhase::ObservedPendingPersist { at } = readiness
                    && retry_persist_ready_on_exit(
                        at,
                        |at| record_ready(store, service.id, at),
                        READY_EXIT_RETRY_INITIAL,
                        READY_EXIT_RETRY_ATTEMPTS,
                        READY_EXIT_RETRY_BUDGET,
                    )
                    .await
                {
                    return ending(ServiceEnd::Exited, exit, None);
                }
                return ending(ServiceEnd::NotReady, exit, Some("exited before it was ready".into()));
            }
            _ = sigterm.recv() => break Some(Stop::Signalled),
            () = sleep_deadline(max_deadline) => break Some(Stop::MaxElapsed),
            () = sleep_deadline(deadline) => {
                if advance_readiness(
                    &mut readiness,
                    || probe.ready(),
                    |at| record_ready(store, service.id, at),
                )
                .await
                {
                    break None;
                }
                if matches!(readiness, ReadinessPhase::Probing) {
                    break Some(Stop::NotReady);
                }
            }
            _ = ready_tick.tick() => {
                if advance_readiness(
                    &mut readiness,
                    || probe.ready(),
                    |at| record_ready(store, service.id, at),
                )
                .await
                {
                    break None;
                }
            }
            checked = runner::next_handle(&mut stop_check) => {
                if matches!(checked, Ok(true)) {
                    break Some(Stop::Signalled);
                }
            }
            _ = stop_poll.tick() => {
                if stop_check.is_none() {
                    stop_check = Some(spawn_stop_check(store, service.id));
                }
            }
        }
    };

    // phase 2: once ready, stop 250ms ticks and sleep until exit, signal,
    // max_deadline, or the slow fallback DB check
    let stop = match early_stop {
        Some(stop) => stop,
        None => loop {
            tokio::select! {
                status = child.wait() => {
                    let exit = runner::status_to_reason(status).ok();
                    // the leader is gone, but what it started may still hold the port
                    runner::cleanup_process_group(pgid).await;
                    return ending(ServiceEnd::Exited, exit, None);
                }
                _ = sigterm.recv() => break Stop::Signalled,
                () = sleep_deadline(max_deadline) => break Stop::MaxElapsed,
                checked = runner::next_handle(&mut stop_check) => {
                    if matches!(checked, Ok(true)) {
                        break Stop::Signalled;
                    }
                }
                _ = stop_poll.tick() => {
                    if stop_check.is_none() {
                        stop_check = Some(spawn_stop_check(store, service.id));
                    }
                }
            }
        },
    };

    let (_, natural) = runner::cancel_child_group(&mut child, pgid).await;
    match stop {
        Stop::NotReady => ending(
            ServiceEnd::NotReady,
            natural,
            Some(format!(
                "not ready within {} ({})",
                humantime::format_duration(service.ready_timeout),
                service.readiness
            )),
        ),
        Stop::MaxElapsed => ending(ServiceEnd::MaxElapsed, natural, None),
        // a recorded request replaces this end when the store applies it; a
        // SIGTERM nobody asked homebased for, such as a shutdown, is an end
        // the owner did not choose
        Stop::Signalled => ending(
            ServiceEnd::Exited,
            natural.or(Some(ExitReason::Signal { signal: 15 })),
            Some("the worker was sent SIGTERM".into()),
        ),
    }
}

/// Readiness observation and SQLite persistence state for one service worker
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadinessPhase {
    /// Probing the service until readiness is observed or `ready_deadline` passes
    Probing,
    /// Readiness was observed at `at`, retrying `ready_at` persistence without re-probing
    ObservedPendingPersist { at: DateTime<Utc> },
    /// `ready_at` has been durably persisted in SQLite
    Persisted,
}

/// Advance the readiness state machine once, returning `true` only after SQLite
/// confirms `ready_at` persistence
async fn advance_readiness<ProbeFn, ProbeFut, PersistFn, PersistFut>(
    phase: &mut ReadinessPhase,
    probe: ProbeFn,
    persist: PersistFn,
) -> bool
where
    ProbeFn: FnOnce() -> ProbeFut,
    ProbeFut: Future<Output = bool>,
    PersistFn: FnOnce(DateTime<Utc>) -> PersistFut,
    PersistFut: Future<Output = bool>,
{
    match *phase {
        ReadinessPhase::Persisted => true,
        ReadinessPhase::Probing => {
            if !probe().await {
                return false;
            }
            let at = Utc::now();
            if persist(at).await {
                *phase = ReadinessPhase::Persisted;
                true
            } else {
                *phase = ReadinessPhase::ObservedPendingPersist { at };
                false
            }
        }
        ReadinessPhase::ObservedPendingPersist { at } => {
            if persist(at).await {
                *phase = ReadinessPhase::Persisted;
                true
            } else {
                false
            }
        }
    }
}

/// Initial backoff for retrying `ready_at` persistence when a ready service exits
const READY_EXIT_RETRY_INITIAL: Duration = Duration::from_millis(50);

/// Maximum attempts to persist an observed `ready_at` before recording child exit
const READY_EXIT_RETRY_ATTEMPTS: usize = 6;

/// Total wall-clock budget for retrying `ready_at` persistence after child exit
///
/// Caps total delay even when an individual SQLite write blocks on busy timeout,
/// preventing repeated 120s waits from stalling exit recording
const READY_EXIT_RETRY_BUDGET: Duration = Duration::from_secs(5);

/// Retry persisting an already-observed `ready_at` timestamp when the child
/// exits before SQLite confirmed readiness
async fn retry_persist_ready_on_exit<PersistFn, PersistFut>(
    at: DateTime<Utc>,
    mut persist: PersistFn,
    mut delay: Duration,
    max_attempts: usize,
    budget: Duration,
) -> bool
where
    PersistFn: FnMut(DateTime<Utc>) -> PersistFut,
    PersistFut: Future<Output = bool>,
{
    let deadline = Instant::now() + budget;
    for attempt in 0..max_attempts {
        if persist(at).await {
            return true;
        }
        let now = Instant::now();
        if attempt + 1 >= max_attempts || now >= deadline {
            break;
        }
        let sleep_for = delay.min(deadline.saturating_duration_since(now));
        time::sleep(sleep_for).await;
        delay = delay.saturating_mul(2);
    }
    false
}

async fn sleep_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(at) => time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

async fn record_ready(store: &Arc<Mutex<Store>>, id: ServiceId, at: DateTime<Utc>) -> bool {
    let store = store.clone();
    match tokio::task::spawn_blocking(move || runner::lock_store(&store).set_service_ready(id, at))
        .await
    {
        Ok(Ok(())) => true,
        Ok(Err(err)) => {
            warn!(%id, "record service ready: {err}");
            false
        }
        Err(err) => {
            warn!(%id, "record service ready task: {err}");
            false
        }
    }
}

fn spawn_stop_check(store: &Arc<Mutex<Store>>, id: ServiceId) -> tokio::task::JoinHandle<bool> {
    let store = store.clone();
    tokio::task::spawn_blocking(move || stop_requested(&runner::lock_store(&store), id))
}

fn stop_requested(store: &Store, id: ServiceId) -> bool {
    match store.service_record(id) {
        Ok(Some(record)) => record.stop_request.is_some(),
        Ok(None) => false,
        Err(err) => {
            warn!(%id, "read service stop request: {err}");
            false
        }
    }
}

fn spawn_child(service: &Service, output: &Path) -> io::Result<tokio::process::Child> {
    let log = OpenOptions::new().create(true).append(true).open(output)?;
    let stderr = log.try_clone()?;
    let mut cmd = TokioCommand::new(&service.command[0]);
    run_env::scrub(cmd.as_std_mut());
    cmd.args(&service.command[1..])
        .current_dir(&service.cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr))
        // not tied to the worker's life: when the worker dies, the daemon kills
        // the whole group by the leader's recorded identity, which a leader
        // killed along with the worker would no longer match, orphaning its
        // children with the port they hold
        .process_group(0);
    // Python block-buffers stdout into a file, which would hold a ready line
    // back until the buffer fills; an explicit setting from the caller wins
    if std::env::var_os("PYTHONUNBUFFERED").is_none() {
        cmd.env("PYTHONUNBUFFERED", "1");
    }
    cmd.spawn()
}

fn append(path: &Path, text: &str) -> io::Result<()> {
    use std::io::Write;
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(text.as_bytes())
}

/// Whether a local TCP port accepts a connection on 127.0.0.1 or ::1
///
/// Both, because a server bound to `localhost` may listen only on ::1
pub(crate) async fn port_open(port: u16) -> bool {
    for host in ["127.0.0.1", "::1"] {
        let connect = TcpStream::connect((host, port));
        if matches!(time::timeout(PROBE_TIMEOUT, connect).await, Ok(Ok(_))) {
            return true;
        }
    }
    false
}

/// Readiness check of one service
enum Probe {
    /// Spawned at this instant
    Spawned(Instant),
    Port(u16),
    Line(LineScan),
}

impl Probe {
    fn new(readiness: &Readiness, output: &Path, started: Instant) -> Self {
        match readiness {
            Readiness::Spawned => Self::Spawned(started),
            Readiness::Port { port } => Self::Port(*port),
            // validated at start; an invalid pattern never matches
            Readiness::Line { pattern } => Self::Line(LineScan::new(
                output.to_path_buf(),
                Regex::new(pattern).ok(),
            )),
        }
    }

    async fn ready(&mut self) -> bool {
        match self {
            Self::Spawned(started) => started.elapsed() >= SPAWN_SETTLE,
            Self::Port(port) => port_open(*port).await,
            Self::Line(scan) => scan.matched().unwrap_or_else(|err| {
                warn!("read service output: {err}");
                false
            }),
        }
    }
}

/// Bounded buffering state for an unterminated output line
enum PartialLine {
    /// Accumulating bytes of the current line up to `max_partial_bytes`
    Buffering(Vec<u8>),
    /// Current line exceeded `max_partial_bytes`; discard remaining bytes until `\n`
    DiscardingUntilNewline,
}

/// Reads the output log in bounded chunks from where it last stopped and
/// matches each line without O(n^2) front-draining or unbounded buffering
struct LineScan {
    path: PathBuf,
    pattern: Option<Regex>,
    offset: u64,
    partial: PartialLine,
    chunk_bytes: usize,
    max_partial_bytes: usize,
}

impl LineScan {
    fn new(path: PathBuf, pattern: Option<Regex>) -> Self {
        Self::with_limits(
            path,
            pattern,
            LINE_SCAN_CHUNK_BYTES,
            LINE_SCAN_MAX_PARTIAL_BYTES,
        )
    }

    fn with_limits(
        path: PathBuf,
        pattern: Option<Regex>,
        chunk_bytes: usize,
        max_partial_bytes: usize,
    ) -> Self {
        Self {
            path,
            pattern,
            offset: 0,
            partial: PartialLine::Buffering(Vec::new()),
            chunk_bytes: chunk_bytes.max(1),
            max_partial_bytes: max_partial_bytes.max(1),
        }
    }

    /// Whether a line written since the last call matches
    fn matched(&mut self) -> io::Result<bool> {
        let Some(pattern) = &self.pattern else {
            return Ok(false);
        };
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err),
        };
        let file_len = file.metadata()?.len();
        if file_len < self.offset {
            self.offset = 0;
            self.partial = PartialLine::Buffering(Vec::new());
        }
        if file_len > self.offset {
            file.seek(SeekFrom::Start(self.offset))?;
            let mut remaining = file_len - self.offset;
            let mut chunk = vec![0_u8; self.chunk_bytes];
            while remaining > 0 {
                let to_read = usize::try_from(remaining)
                    .unwrap_or(self.chunk_bytes)
                    .min(self.chunk_bytes);
                let read_len = file.read(&mut chunk[..to_read])?;
                if read_len == 0 {
                    break;
                }
                remaining = remaining.saturating_sub(read_len as u64);
                let mut cursor = 0;
                while cursor < read_len {
                    let slice = &chunk[cursor..read_len];
                    match slice.iter().position(|&byte| byte == b'\n') {
                        Some(rel_nl) => {
                            let segment = &slice[..rel_nl];
                            cursor += rel_nl + 1;
                            match &mut self.partial {
                                PartialLine::Buffering(pending) => {
                                    let matched = if pending.is_empty() {
                                        // never match a truncated prefix as a complete line
                                        if segment.len() <= self.max_partial_bytes {
                                            line_matches(pattern, segment)
                                        } else {
                                            warn!(
                                                path = %self.path.display(),
                                                limit = self.max_partial_bytes,
                                                "service output line exceeded readiness scan limit; skipping oversized line"
                                            );
                                            false
                                        }
                                    } else if pending.len().saturating_add(segment.len())
                                        <= self.max_partial_bytes
                                    {
                                        pending.extend_from_slice(segment);
                                        let matched = line_matches(pattern, pending);
                                        pending.clear();
                                        matched
                                    } else {
                                        warn!(
                                            path = %self.path.display(),
                                            limit = self.max_partial_bytes,
                                            "service output line exceeded readiness scan limit; skipping oversized line"
                                        );
                                        pending.clear();
                                        false
                                    };
                                    if matched {
                                        self.offset += cursor as u64;
                                        return Ok(true);
                                    }
                                }
                                PartialLine::DiscardingUntilNewline => {
                                    self.partial = PartialLine::Buffering(Vec::new());
                                }
                            }
                        }
                        None => {
                            let segment = slice;
                            cursor = read_len;
                            match &mut self.partial {
                                PartialLine::Buffering(pending) => {
                                    if pending.len().saturating_add(segment.len())
                                        <= self.max_partial_bytes
                                    {
                                        pending.extend_from_slice(segment);
                                    } else {
                                        // drop oversized unterminated lines without matching
                                        // a truncated prefix as a complete line
                                        warn!(
                                            path = %self.path.display(),
                                            limit = self.max_partial_bytes,
                                            "service output line exceeded readiness scan limit; skipping oversized line"
                                        );
                                        self.partial = PartialLine::DiscardingUntilNewline;
                                    }
                                }
                                PartialLine::DiscardingUntilNewline => {}
                            }
                        }
                    }
                }
                self.offset += read_len as u64;
            }
        }
        // a prompt such as `Ready >` may never end its line
        Ok(match &self.partial {
            PartialLine::Buffering(pending) if !pending.is_empty() => {
                line_matches(pattern, pending)
            }
            PartialLine::Buffering(_) | PartialLine::DiscardingUntilNewline => false,
        })
    }
}

fn line_matches(pattern: &Regex, bytes: &[u8]) -> bool {
    let trimmed = bytes.strip_suffix(b"\r").unwrap_or(bytes);
    let text = String::from_utf8_lossy(trimmed);
    pattern.is_match(&strip_ansi(&text))
}

/// `text` without terminal color and cursor sequences, which dev servers
/// print around the words a ready pattern names
fn strip_ansi(text: &str) -> Cow<'_, str> {
    if !text.contains('\u{1b}') {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\u{1b}' {
            out.push(c);
            continue;
        }
        if chars.peek() != Some(&'[') {
            continue;
        }
        chars.next();
        // parameters and intermediates run until a final byte in `@`..=`~`
        for c in chars.by_ref() {
            if ('@'..='~').contains(&c) {
                break;
            }
        }
    }
    Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ready_line_matches_through_color_and_across_partial_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("output.log");
        let mut scan = LineScan::new(
            path.clone(),
            Regex::new(r"^Ready on http://localhost:\d+$").ok(),
        );
        assert!(!scan.matched().unwrap(), "no log yet");

        append(&path, "building...\n\u{1b}[32mReady on http://loc").unwrap();
        assert!(!scan.matched().unwrap());
        append(&path, "alhost:8787\u{1b}[0m\nmore\n").unwrap();
        assert!(scan.matched().unwrap());
        // the matched line is consumed, so later output alone does not match
        append(&path, "request served\n").unwrap();
        assert!(!scan.matched().unwrap());
    }

    #[tokio::test]
    async fn advance_readiness_retries_failed_persist_without_reprobing() {
        let mut phase = ReadinessPhase::Probing;
        let mut probe_calls = 0_usize;
        let mut persist_calls = 0_usize;
        let mut persisted_timestamps = Vec::new();

        // tick 1: not ready yet
        let done = advance_readiness(
            &mut phase,
            || {
                probe_calls += 1;
                async { false }
            },
            |at| {
                persist_calls += 1;
                persisted_timestamps.push(at);
                async { true }
            },
        )
        .await;
        assert!(!done);
        assert_eq!(phase, ReadinessPhase::Probing);
        assert_eq!(probe_calls, 1);
        assert_eq!(persist_calls, 0);

        // tick 2: readiness observed, but SQLite write fails -> ObservedPendingPersist
        let done = advance_readiness(
            &mut phase,
            || {
                probe_calls += 1;
                async { true }
            },
            |at| {
                persist_calls += 1;
                persisted_timestamps.push(at);
                async { false }
            },
        )
        .await;
        assert!(!done);
        let observed_at = match phase {
            ReadinessPhase::ObservedPendingPersist { at } => at,
            other => panic!("expected ObservedPendingPersist, got {other:?}"),
        };
        assert_eq!(probe_calls, 2);
        assert_eq!(persist_calls, 1);

        // tick 3: retries DB write WITHOUT calling probe again; fails again
        let done = advance_readiness(
            &mut phase,
            || {
                probe_calls += 1;
                async { panic!("probe must not be called once readiness is observed") }
            },
            |at| {
                persist_calls += 1;
                persisted_timestamps.push(at);
                async { false }
            },
        )
        .await;
        assert!(!done);
        assert_eq!(
            phase,
            ReadinessPhase::ObservedPendingPersist { at: observed_at }
        );
        assert_eq!(probe_calls, 2);
        assert_eq!(persist_calls, 2);

        // tick 4: retries DB write WITHOUT calling probe again; succeeds
        let done = advance_readiness(
            &mut phase,
            || {
                probe_calls += 1;
                async { panic!("probe must not be called once readiness is observed") }
            },
            |at| {
                persist_calls += 1;
                persisted_timestamps.push(at);
                async { true }
            },
        )
        .await;
        assert!(done);
        assert_eq!(phase, ReadinessPhase::Persisted);
        assert_eq!(probe_calls, 2);
        assert_eq!(persist_calls, 3);
        assert_eq!(persisted_timestamps, vec![observed_at; 3]);
    }

    #[test]
    fn line_scan_bounds_huge_unterminated_output_and_matches_later_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("output.log");
        let mut scan = LineScan::with_limits(
            path.clone(),
            Regex::new(r"^Ready on http://localhost:\d+$").ok(),
            4 * 1024,
            16 * 1024,
        );

        // write 256 KiB of unterminated progress output (16x the partial cap)
        let huge = ".".repeat(256 * 1024);
        append(&path, &huge).unwrap();
        assert!(!scan.matched().unwrap());
        assert!(
            matches!(scan.partial, PartialLine::DiscardingUntilNewline),
            "oversized unterminated line must drop its buffer instead of growing unbounded"
        );

        // more unterminated output stays in discarding mode
        append(&path, &".".repeat(32 * 1024)).unwrap();
        assert!(!scan.matched().unwrap());
        assert!(matches!(scan.partial, PartialLine::DiscardingUntilNewline));

        // once the oversized line terminates, the next line matches normally
        append(&path, "\nReady on http://localhost:9000\n").unwrap();
        assert!(scan.matched().unwrap());
        assert!(!scan.matched().unwrap());

        // default 1 MiB cap handles > 2 MiB unterminated line without unbounded buffering
        let big_path = dir.path().join("big.log");
        let mut default_scan =
            LineScan::new(big_path.clone(), Regex::new(r"^Server listening$").ok());
        let over_two_mib = vec![b'x'; 2 * 1024 * 1024 + 4096];
        std::fs::write(&big_path, &over_two_mib).unwrap();
        assert!(!default_scan.matched().unwrap());
        assert!(matches!(
            default_scan.partial,
            PartialLine::DiscardingUntilNewline
        ));
        append(&big_path, "\nServer listening\n").unwrap();
        assert!(default_scan.matched().unwrap());

        // unterminated prompt still matches without trailing newline
        let prompt_path = dir.path().join("prompt.log");
        let mut prompt_scan = LineScan::new(prompt_path.clone(), Regex::new(r"^Ready >$").ok());
        append(&prompt_path, "Ready >").unwrap();
        assert!(prompt_scan.matched().unwrap());

        // oversized line whose prefix matches `^x+$` but continues with non-x text must NOT false-match
        let anchored_path = dir.path().join("anchored.log");
        let mut anchored_scan =
            LineScan::with_limits(anchored_path.clone(), Regex::new(r"^x+$").ok(), 64, 128);
        let mut oversized_with_tail = "x".repeat(200);
        oversized_with_tail.push_str(" FAIL\n");
        append(&anchored_path, &oversized_with_tail).unwrap();
        assert!(
            !anchored_scan.matched().unwrap(),
            "truncated prefix of an oversized line must not match anchored regex"
        );
        append(&anchored_path, "xxxx\n").unwrap();
        assert!(anchored_scan.matched().unwrap());
    }

    #[tokio::test]
    async fn retry_persist_ready_on_exit_retries_transient_failures() {
        let observed_at = Utc::now();
        let mut attempts = 0_usize;
        let ok = retry_persist_ready_on_exit(
            observed_at,
            |at| {
                assert_eq!(at, observed_at);
                attempts += 1;
                async move { attempts >= 3 }
            },
            Duration::from_millis(1),
            5,
            Duration::from_secs(1),
        )
        .await;
        assert!(ok);
        assert_eq!(attempts, 3);

        // stops immediately once wall-clock budget is exhausted without repeating slow waits
        let mut slow_attempts = 0_usize;
        let ok = retry_persist_ready_on_exit(
            observed_at,
            |_| {
                slow_attempts += 1;
                async {
                    time::sleep(Duration::from_millis(30)).await;
                    false
                }
            },
            Duration::from_millis(10),
            6,
            Duration::from_millis(20),
        )
        .await;
        assert!(!ok);
        assert_eq!(slow_attempts, 1);
    }
}
