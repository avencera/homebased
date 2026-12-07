//! `service-run`: the worker that supervises one service
//!
//! Like `task-run`, it runs in its own session and holds the service's
//! `runner.lock` for its whole life, so the daemon can restart without
//! touching the service and can tell a vanished worker from a live one. It
//! spawns the command in its own process group, decides readiness, enforces
//! the readiness timeout and any `--max` lifetime, stops the group when asked,
//! and records how the service ended exactly once

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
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

/// Spawn the `service-run` worker of `id` with the caller's environment
///
/// The environment goes to the worker process and from there to the
/// service; it is never written to disk. The worker inherits the service's
/// lock, taken here before the spawn, so the service is never unwatched
pub fn spawn(home: &Home, id: ServiceId, env: &BTreeMap<String, String>) -> Result<u32, AppError> {
    let paths = home.service_paths(id);
    std::fs::create_dir_all(&paths.dir)?;
    let lock = home::flock_exclusive(&paths.runner_lock, LockMode::NonBlocking)?;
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
        // the worker holds the same open file description, so the lock stays held
        drop(lock);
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
    drop(lock);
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

    // phase 1: poll readiness every 250ms only until the service is ready
    let mut ready_tick = time::interval(READY_TICK);
    ready_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let early_stop = loop {
        tokio::select! {
            status = child.wait() => {
                let exit = runner::status_to_reason(status).ok();
                // the leader is gone, but what it started may still hold the port
                runner::cleanup_process_group(pgid).await;
                return ending(ServiceEnd::NotReady, exit, Some("exited before it was ready".into()));
            }
            _ = sigterm.recv() => break Some(Stop::Signalled),
            () = sleep_deadline(max_deadline) => break Some(Stop::MaxElapsed),
            () = time::sleep_until(ready_deadline) => {
                if probe.ready().await {
                    record_ready(store, service.id).await;
                    break None;
                }
                break Some(Stop::NotReady);
            }
            _ = ready_tick.tick() => {
                if probe.ready().await {
                    record_ready(store, service.id).await;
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

async fn sleep_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(at) => time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

async fn record_ready(store: &Arc<Mutex<Store>>, id: ServiceId) {
    let store = store.clone();
    let now = Utc::now();
    match tokio::task::spawn_blocking(move || runner::lock_store(&store).set_service_ready(id, now))
        .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => warn!(%id, "record service ready: {err}"),
        Err(err) => warn!(%id, "record service ready task: {err}"),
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
            Readiness::Line { pattern } => Self::Line(LineScan {
                path: output.to_path_buf(),
                pattern: Regex::new(pattern).ok(),
                offset: 0,
                partial: String::new(),
            }),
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

/// Reads the output log from where it last stopped and matches each line
struct LineScan {
    path: PathBuf,
    pattern: Option<Regex>,
    offset: u64,
    partial: String,
}

impl LineScan {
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
        file.seek(SeekFrom::Start(self.offset))?;
        let mut bytes = Vec::new();
        self.offset += file.read_to_end(&mut bytes)? as u64;
        self.partial.push_str(&String::from_utf8_lossy(&bytes));

        let mut found = false;
        while let Some(end) = self.partial.find('\n') {
            let line: String = self.partial.drain(..=end).collect();
            let line = line.trim_end_matches(['\n', '\r']);
            found |= pattern.is_match(&strip_ansi(line));
        }
        // a prompt such as `Ready >` may never end its line
        Ok(found || pattern.is_match(&strip_ansi(&self.partial)))
    }
}

/// `text` without terminal color and cursor sequences, which dev servers
/// print around the words a ready pattern names
fn strip_ansi(text: &str) -> String {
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
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ready_line_matches_through_color_and_across_partial_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("output.log");
        let mut scan = LineScan {
            path: path.clone(),
            pattern: Regex::new(r"^Ready on http://localhost:\d+$").ok(),
            offset: 0,
            partial: String::new(),
        };
        assert!(!scan.matched().unwrap(), "no log yet");

        append(&path, "building...\n\u{1b}[32mReady on http://loc").unwrap();
        assert!(!scan.matched().unwrap());
        append(&path, "alhost:8787\u{1b}[0m\nmore\n").unwrap();
        assert!(scan.matched().unwrap());
        // the matched line is consumed, so later output alone does not match
        append(&path, "request served\n").unwrap();
        assert!(!scan.matched().unwrap());
    }
}
