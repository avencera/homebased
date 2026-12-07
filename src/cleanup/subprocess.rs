//! Async bounded-timeout subprocess execution with process-group cleanup
//!
//! Runs a child in its own process group (`process_group(0)`), drains stdout
//! and stderr concurrently on Tokio's reactor with a per-stream byte cap (no
//! helper OS threads, no 20ms polling loops), and kills the entire process
//! group on timeout or future cancellation

use std::future::Future;
use std::io;
use std::process::{Command as StdCommand, ExitStatus, Stdio};
use std::time::Duration;

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command as TokioCommand};
use tokio::time;

/// Brief pipe drain after a timed-out child is reaped
const TIMEOUT_DRAIN: Duration = Duration::from_millis(100);

/// Bounds for one subprocess run
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubprocessOptions {
    /// Maximum runtime before the child's process group receives SIGKILL
    pub timeout: Duration,
    /// Maximum bytes retained per stream (stdout and stderr separately);
    /// excess bytes are still drained to EOF so a chatty child never deadlocks
    pub output_limit: usize,
    /// Maximum time to wait for stdout/stderr EOF after the direct child exits,
    /// bounding a detached descendant that inherited the pipes
    pub drain_timeout: Duration,
    /// Maximum time to wait to reap the child after SIGKILL on timeout
    pub reap_timeout: Duration,
}

/// Captured result of a subprocess that exited before its timeout
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubprocessOutput {
    /// Process exit status
    pub status: ExitStatus,
    /// Captured stdout, up to [`SubprocessOptions::output_limit`] bytes
    pub stdout: Vec<u8>,
    /// Captured stderr, up to [`SubprocessOptions::output_limit`] bytes
    pub stderr: Vec<u8>,
    /// Whether stdout exceeded [`SubprocessOptions::output_limit`]
    pub stdout_truncated: bool,
    /// Whether stderr exceeded [`SubprocessOptions::output_limit`]
    pub stderr_truncated: bool,
}

/// Failure modes of [`run_bounded`] and [`wait_bounded`]
#[derive(Debug)]
pub enum SubprocessError {
    /// Spawning the child failed
    Spawn(io::Error),
    /// Waiting on the child failed
    Wait(io::Error),
    /// Creating a fallback single-threaded Tokio runtime failed
    Runtime(io::Error),
    /// The child did not exit within `timeout`; its process group was sent SIGKILL
    TimedOut {
        /// Configured timeout
        timeout: Duration,
        /// Exit status if the child reaped within `reap_timeout`
        exit: Option<ExitStatus>,
    },
}

/// Spawn `command` in its own process group with piped stdout/stderr and null
/// stdin, then wait for it under `options`
pub async fn run_bounded(
    mut command: TokioCommand,
    options: SubprocessOptions,
) -> Result<SubprocessOutput, SubprocessError> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true);
    let child = command.spawn().map_err(SubprocessError::Spawn)?;
    wait_bounded(child, options).await
}

/// Drive an already-spawned `child` (created with `process_group(0)` and piped
/// stdout/stderr) until it exits or `options.timeout` elapses
pub async fn wait_bounded(
    mut child: Child,
    options: SubprocessOptions,
) -> Result<SubprocessOutput, SubprocessError> {
    let pgid = child.id().and_then(|pid| i32::try_from(pid).ok());
    let mut guard = KillGroupOnDrop(pgid);
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    let mut stdout_buf = Vec::new();
    let mut stderr_buf = Vec::new();
    let mut stdout_truncated = false;
    let mut stderr_truncated = false;

    let outcome = {
        let mut stdout_done = stdout.is_none();
        let mut stderr_done = stderr.is_none();
        let stdout_fut = read_bounded(
            stdout,
            &mut stdout_buf,
            &mut stdout_truncated,
            options.output_limit,
        );
        let stderr_fut = read_bounded(
            stderr,
            &mut stderr_buf,
            &mut stderr_truncated,
            options.output_limit,
        );
        tokio::pin!(stdout_fut);
        tokio::pin!(stderr_fut);

        let deadline = time::sleep(options.timeout);
        tokio::pin!(deadline);

        let wait_result = loop {
            tokio::select! {
                () = &mut stdout_fut, if !stdout_done => {
                    stdout_done = true;
                }
                () = &mut stderr_fut, if !stderr_done => {
                    stderr_done = true;
                }
                status = child.wait() => {
                    break Ok(status);
                }
                () = &mut deadline => {
                    break Err(());
                }
            }
        };

        match wait_result {
            Ok(Ok(status)) => {
                // the direct child exited cleanly; do not kill the group on drop
                guard.disarm();
                drain_remaining(
                    &mut stdout_fut,
                    &mut stdout_done,
                    &mut stderr_fut,
                    &mut stderr_done,
                    options.drain_timeout,
                )
                .await;
                Ok(status)
            }
            Ok(Err(error)) => {
                // the child may still be running (e.g. Tokio I/O driver shutdown);
                // keep `guard` armed so Drop kills the whole process group
                Err(SubprocessError::Wait(error))
            }
            Err(()) => {
                kill_group(pgid);
                let exit = match time::timeout(options.reap_timeout, child.wait()).await {
                    Ok(Ok(status)) => {
                        guard.disarm();
                        drain_remaining(
                            &mut stdout_fut,
                            &mut stdout_done,
                            &mut stderr_fut,
                            &mut stderr_done,
                            TIMEOUT_DRAIN,
                        )
                        .await;
                        Some(status)
                    }
                    Ok(Err(error)) => {
                        guard.disarm();
                        return Err(SubprocessError::Wait(error));
                    }
                    Err(_) => {
                        // already sent SIGKILL above; avoid signalling a reused PID later
                        guard.disarm();
                        None
                    }
                };
                Err(SubprocessError::TimedOut {
                    timeout: options.timeout,
                    exit,
                })
            }
        }
    };

    let status = outcome?;
    Ok(SubprocessOutput {
        status,
        stdout: stdout_buf,
        stderr: stderr_buf,
        stdout_truncated,
        stderr_truncated,
    })
}

/// Drive a bounded subprocess future from a blocking thread
///
/// Reuses the active Tokio runtime when called inside `spawn_blocking`, or
/// builds a single-threaded runtime when called from a synchronous test thread
pub fn run_on_runtime<F, T>(future: F) -> Result<T, SubprocessError>
where
    F: Future<Output = Result<T, SubprocessError>>,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => handle.block_on(future),
        Err(_) => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(SubprocessError::Runtime)?
            .block_on(future),
    }
}

/// Synchronous wrapper around [`run_bounded`] for blocking callers
pub fn run_bounded_blocking(
    command: StdCommand,
    options: SubprocessOptions,
) -> Result<SubprocessOutput, SubprocessError> {
    run_on_runtime(async move { run_bounded(TokioCommand::from(command), options).await })
}

async fn drain_remaining<F1, F2>(
    stdout_fut: &mut std::pin::Pin<&mut F1>,
    stdout_done: &mut bool,
    stderr_fut: &mut std::pin::Pin<&mut F2>,
    stderr_done: &mut bool,
    limit: Duration,
) where
    F1: Future<Output = ()>,
    F2: Future<Output = ()>,
{
    if *stdout_done && *stderr_done {
        return;
    }
    let sleep = time::sleep(limit);
    tokio::pin!(sleep);
    while !*stdout_done || !*stderr_done {
        tokio::select! {
            () = stdout_fut.as_mut(), if !*stdout_done => *stdout_done = true,
            () = stderr_fut.as_mut(), if !*stderr_done => *stderr_done = true,
            () = &mut sleep => break,
        }
    }
}

/// Drain an async pipe to EOF while storing at most `limit` bytes
///
/// Continuing to drain past `limit` prevents a chatty child from blocking on a
/// full pipe buffer or dying from an unexpected SIGPIPE
async fn read_bounded<R>(pipe: Option<R>, out: &mut Vec<u8>, truncated: &mut bool, limit: usize)
where
    R: AsyncRead + Unpin,
{
    let Some(mut pipe) = pipe else {
        return;
    };
    let mut chunk = [0_u8; 4096];
    loop {
        match pipe.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                let remaining = limit.saturating_sub(out.len());
                if remaining > 0 {
                    let take = read.min(remaining);
                    out.extend_from_slice(&chunk[..take]);
                    if take < read {
                        *truncated = true;
                    }
                } else {
                    *truncated = true;
                }
            }
        }
    }
}

fn kill_group(pgid: Option<i32>) {
    let Some(pgid) = pgid else {
        return;
    };
    // kill the whole process group and the leader directly
    let _ = kill(Pid::from_raw(-pgid), Signal::SIGKILL);
    let _ = kill(Pid::from_raw(pgid), Signal::SIGKILL);
}

/// Kills the child's process group if the caller cancels the future mid-run
struct KillGroupOnDrop(Option<i32>);

impl KillGroupOnDrop {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for KillGroupOnDrop {
    fn drop(&mut self) {
        kill_group(self.0);
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use nix::unistd::Pid;
    use tokio::process::Command as TokioCommand;

    use super::{SubprocessError, SubprocessOptions, run_bounded};
    use crate::cleanup::process_identity;

    fn options(timeout: Duration, output_limit: usize) -> SubprocessOptions {
        SubprocessOptions {
            timeout,
            output_limit,
            drain_timeout: Duration::from_secs(1),
            reap_timeout: Duration::from_secs(2),
        }
    }

    #[tokio::test]
    async fn captures_normal_exit_stdout_and_stderr() {
        let mut cmd = TokioCommand::new("/bin/sh");
        cmd.args(["-c", "printf 'hello out'; printf 'hello err' >&2; exit 7"]);
        let out = run_bounded(cmd, options(Duration::from_secs(5), 1024))
            .await
            .unwrap();
        assert_eq!(out.status.code(), Some(7));
        assert_eq!(out.stdout, b"hello out");
        assert_eq!(out.stderr, b"hello err");
        assert!(!out.stdout_truncated);
        assert!(!out.stderr_truncated);
    }

    #[tokio::test]
    async fn timeout_kills_entire_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("child.pid");
        let mut cmd = TokioCommand::new("/bin/sh");
        cmd.args([
            "-c",
            "sleep 60 & echo $! > \"$1\"; wait",
            "sh",
            &pid_file.to_string_lossy(),
        ]);
        let started = Instant::now();
        let err = run_bounded(cmd, options(Duration::from_millis(300), 4096))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();

        assert!(
            matches!(err, SubprocessError::TimedOut { exit: Some(_), .. }),
            "expected TimedOut with reaped exit, got {err:?}"
        );
        assert!(elapsed < Duration::from_secs(3), "too slow: {elapsed:?}");

        let child_pid: i32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // `process_identity` treats zombies as gone, avoiding false failures
        // when the killed descendant is waiting to be reaped by init
        let deadline = Instant::now() + Duration::from_secs(2);
        while process_identity(Pid::from_raw(child_pid)).is_ok() {
            assert!(
                Instant::now() < deadline,
                "descendant pid {child_pid} survived process-group SIGKILL"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn output_limit_caps_memory_without_stalling_chatty_child() {
        let mut cmd = TokioCommand::new("/bin/sh");
        // write 256 KiB (> typical OS pipe buffer) while capping capture at 1 KiB
        cmd.args(["-c", "dd if=/dev/zero bs=1024 count=256 2>/dev/null"]);
        let out = run_bounded(cmd, options(Duration::from_secs(5), 1024))
            .await
            .unwrap();
        assert!(out.status.success());
        assert_eq!(out.stdout.len(), 1024);
        assert!(out.stdout_truncated);
        assert!(!out.stderr_truncated);
    }
}
