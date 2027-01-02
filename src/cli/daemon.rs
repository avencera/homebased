//! `homebased daemon` commands

use std::process::{Command, ExitCode};
use std::time::Duration;

use crate::client::Client;
use crate::daemon::web::WebListen;
use crate::error::AppError;
use crate::install::{self, HostUnitState};
use crate::store::Store;
use clap::Subcommand;
use serde_json::{Value, json};

use super::Ctx;

/// Daemon subcommands.
#[derive(Debug, Subcommand)]
#[command(after_help = crate::cli::AFTER_HELP)]
pub enum DaemonCommand {
    /// Write and enable the host unit.
    Install {
        /// Print the unit or plist instead of installing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Disable and remove the host unit.
    Uninstall {
        /// Cancel in-flight tasks first.
        #[arg(long)]
        yes: bool,
    },
    /// Run the daemon in the foreground.
    Serve {
        /// Dashboard listen address. Default `off`.
        /// Pass `127.0.0.1:7677` for a local dashboard, or a LAN/Tailscale
        /// address for remote access on a trusted network. There is no
        /// application login or token: any peer that can reach the dashboard
        /// can read task data and every regular file available to the daemon
        /// user.
        #[arg(long, env = install::WEB_LISTEN_ENV, default_value_t)]
        web_listen: WebListen,
    },
    /// Restart only `serve`. Allowed with in-flight tasks.
    Restart,
    /// Stop `serve`. Refuses if tasks are in flight unless `--yes`.
    Stop {
        /// Cancel in-flight tasks, wait for callbacks, then stop.
        #[arg(long)]
        yes: bool,
    },
    /// Socket state and in-flight count. Works with the socket down.
    Status,
}

/// How stop/restart reach the selected home's daemon
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleRoute {
    /// Installed unit matches this home; use systemctl/launchctl
    HostSupervisor,
    /// No matching unit; signal or respawn through the selected socket
    Standalone,
}

impl LifecycleRoute {
    fn from_unit_state(state: &HostUnitState) -> Self {
        match state {
            HostUnitState::SelectedHome => Self::HostSupervisor,
            HostUnitState::Absent
            | HostUnitState::OtherHome { .. }
            | HostUnitState::Unrecognized => Self::Standalone,
        }
    }

    fn recheck(self, ctx: &Ctx) -> Result<Self, AppError> {
        match self {
            Self::HostSupervisor => {
                let current = install::inspect_host_unit(&ctx.home)?;
                Ok(Self::from_unit_state(&current))
            }
            Self::Standalone => Ok(Self::Standalone),
        }
    }
}

/// Dispatch a daemon command
pub async fn run(ctx: &Ctx, command: DaemonCommand) -> Result<ExitCode, AppError> {
    match command {
        DaemonCommand::Install { dry_run } => install(ctx, dry_run),
        DaemonCommand::Uninstall { yes } => uninstall(ctx, yes).await,
        DaemonCommand::Serve { web_listen } => {
            let config = ctx.config_location()?.load()?;
            crate::daemon::serve(ctx.home.clone(), web_listen, config).await?;
            Ok(ExitCode::SUCCESS)
        }
        DaemonCommand::Restart => restart(ctx).await,
        DaemonCommand::Stop { yes } => stop(ctx, yes).await,
        DaemonCommand::Status => status(ctx).await,
    }
}

fn install(ctx: &Ctx, dry_run: bool) -> Result<ExitCode, AppError> {
    let config = ctx.config_location()?.validated_host_unit_override()?;
    let text = install::render(&ctx.home, config.as_deref())?;
    if dry_run {
        match ctx.output {
            super::OutputMode::Json => {
                ctx.print_json(json!({
                    "api_version": crate::domain::API_VERSION,
                    "unit": text,
                    "kind": install::kind_name(),
                }))?;
            }
            _ => print!("{text}"),
        }

        return Ok(ExitCode::SUCCESS);
    }

    install::install(&ctx.home, config.as_deref())?;
    ctx.print_id(
        "installed",
        &format!("installed {}", install::unit_path().display()),
        json!({
            "api_version": crate::domain::API_VERSION,
            "path": install::unit_path(),
            "kind": install::kind_name(),
        }),
    )?;
    Ok(ExitCode::SUCCESS)
}

async fn uninstall(ctx: &Ctx, yes: bool) -> Result<ExitCode, AppError> {
    let state = install::inspect_host_unit(&ctx.home)?;
    match &state {
        HostUnitState::OtherHome { configured } => {
            return Err(AppError::HostUnitHomeMismatch {
                selected: ctx.home.root().to_path_buf(),
                configured: configured.clone(),
            });
        }
        HostUnitState::Unrecognized => {
            return Err(AppError::UnitInvalid {
                message: "host unit daemon invocation is unrecognized".into(),
            });
        }
        HostUnitState::Absent | HostUnitState::SelectedHome => {}
    }

    stop_with_route(ctx, yes, &state).await?;
    install::uninstall(&ctx.home)?;
    ctx.print_id(
        "uninstalled",
        "uninstalled host unit (database kept)",
        json!({
            "api_version": crate::domain::API_VERSION,
            "database": ctx.home.db_path(),
        }),
    )?;
    Ok(ExitCode::SUCCESS)
}

async fn status(ctx: &Ctx) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let body = if ctx.home.sock_path().exists() {
        client.get("/v1/status").await.ok()
    } else {
        None
    };
    let socket_up = body.is_some();
    // only the running daemon knows the port it bound, so a down socket means
    // no dashboard URL to print
    let web = body
        .as_ref()
        .and_then(|body| body.get("web"))
        .and_then(Value::as_str);
    let store = Store::open(&ctx.home.db_path())?;
    let in_flight = store.in_flight_count()?;
    match ctx.output {
        super::OutputMode::Quiet => println!("{in_flight}"),
        super::OutputMode::Json => ctx.print_json(json!({
            "api_version": crate::domain::API_VERSION,
            "socket": if socket_up { "up" } else { "down" },
            "in_flight": in_flight,
            "home": ctx.home.root(),
            "web": web,
        }))?,
        super::OutputMode::Human => {
            println!(
                "socket: {}  in_flight: {in_flight}  home: {}  web: {}",
                if socket_up { "up" } else { "down" },
                ctx.home.root().display(),
                web.unwrap_or("down"),
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn stop(ctx: &Ctx, yes: bool) -> Result<ExitCode, AppError> {
    let state = install::inspect_host_unit(&ctx.home)?;
    stop_with_route(ctx, yes, &state).await?;
    ctx.print_id(
        "stopped",
        "stopped",
        json!({"api_version": crate::domain::API_VERSION, "stopped": true}),
    )?;
    Ok(ExitCode::SUCCESS)
}

async fn stop_with_route(ctx: &Ctx, yes: bool, state: &HostUnitState) -> Result<(), AppError> {
    let client = Client::new(ctx.home.sock_path());
    let socket_up = client.get("/v1/status").await.ok();
    ensure_idle_or_cancel(ctx, yes, socket_up.is_some()).await?;
    let route = LifecycleRoute::from_unit_state(state).recheck(ctx)?;
    match route {
        LifecycleRoute::HostSupervisor => {
            install::host_stop()?;
        }
        LifecycleRoute::Standalone => {
            if let Some(body) = socket_up {
                signal_daemon(&body);
            }
        }
    }

    wait_socket_gone(&ctx.home.sock_path(), Duration::from_secs(15))?;
    Ok(())
}

fn signal_daemon(body: &Value) {
    let Some(pid) = body.get("pid").and_then(Value::as_u64) else {
        return;
    };

    // the daemon may already have exited between the status call and here
    if let Err(err) = nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(pid as i32),
        nix::sys::signal::Signal::SIGTERM,
    ) {
        eprintln!("warning: SIGTERM daemon {pid}: {err}");
    }
}

async fn restart(ctx: &Ctx) -> Result<ExitCode, AppError> {
    restart_daemon(ctx).await?;
    ctx.print_id(
        "restarted",
        "restarted",
        json!({"api_version": crate::domain::API_VERSION, "restarted": true}),
    )?;
    Ok(ExitCode::SUCCESS)
}

/// Restart serve for the selected home; workers keep running
pub(crate) async fn restart_daemon(ctx: &Ctx) -> Result<(), AppError> {
    let state = install::inspect_host_unit(&ctx.home)?;
    let route = LifecycleRoute::from_unit_state(&state).recheck(ctx)?;
    match route {
        LifecycleRoute::HostSupervisor => {
            install::host_restart()?;
        }
        LifecycleRoute::Standalone => {
            let mut cmd = standalone_command(ctx)?;
            let client = Client::new(ctx.home.sock_path());
            if let Ok(body) = client.get("/v1/status").await {
                signal_daemon(&body);
                wait_socket_gone(&ctx.home.sock_path(), Duration::from_secs(15))?;
            }
            #[cfg(unix)]
            {
                use std::os::unix::process::CommandExt;
                unsafe {
                    cmd.pre_exec(|| {
                        nix::unistd::setsid().map_err(std::io::Error::from)?;
                        Ok(())
                    });
                }
            }
            cmd.spawn()?;
        }
    }

    wait_socket_up(&ctx.home.sock_path(), Duration::from_secs(15))?;
    Ok(())
}

fn standalone_command(ctx: &Ctx) -> Result<Command, AppError> {
    let config = ctx.config_location()?.validated_host_unit_override()?;
    let mut cmd = Command::new(std::env::current_exe()?);
    // a daemon started from inside a task must not carry that task's
    // marker, or every cleanup of that run finds a protected process
    crate::run_env::scrub(&mut cmd)
        .arg("daemon")
        .arg("serve")
        .arg("--home")
        .arg(ctx.home.root())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    if let Some(path) = config {
        cmd.arg("--config").arg(path);
    }
    Ok(cmd)
}

async fn ensure_idle_or_cancel(ctx: &Ctx, yes: bool, socket_up: bool) -> Result<(), AppError> {
    let store = Store::open(&ctx.home.db_path())?;
    let in_flight = store.in_flight_count()?;
    if !yes {
        return if in_flight == 0 {
            Ok(())
        } else {
            Err(AppError::TasksInFlight { count: in_flight })
        };
    }
    if in_flight > 0 {
        cancel_in_flight(ctx, &store, socket_up).await?;
    }
    wait_terminal_and_callback(&store, Duration::from_secs(60), socket_up)
}

async fn cancel_in_flight(ctx: &Ctx, store: &Store, socket_up: bool) -> Result<(), AppError> {
    let tasks = store.non_terminal()?;
    if socket_up {
        let client = Client::new(ctx.home.sock_path());
        for row in tasks {
            let id = row.id;
            // cancel is idempotent and the daemon may be shutting down already
            if let Err(err) = client
                .post(&format!("/v1/tasks/{id}/cancel"), &json!({}))
                .await
            {
                eprintln!("warning: cancel {id}: {err}");
            }
        }

        return Ok(());
    }

    for row in tasks {
        let id = row.id;
        let result = store.request_cancel(id)?;
        match result.signal_worker() {
            crate::runner::SignalWorkerOutcome::NotRunning
            | crate::runner::SignalWorkerOutcome::MissingPid
            | crate::runner::SignalWorkerOutcome::Signalled(_)
            | crate::runner::SignalWorkerOutcome::AlreadyExited(_) => {}
            crate::runner::SignalWorkerOutcome::IdentityMismatch(pid) => {
                eprintln!(
                    "warning: skipped SIGTERM for task {id} pid {pid}: process is not this task's worker; cancel marker remains recorded"
                );
            }
            crate::runner::SignalWorkerOutcome::SignalFailed { pid, error } => {
                eprintln!("warning: SIGTERM worker {pid}: {error}");
            }
        }
    }
    Ok(())
}

fn wait_terminal_and_callback(
    store: &Store,
    budget: Duration,
    wait_for_callbacks: bool,
) -> Result<(), AppError> {
    let start = std::time::Instant::now();
    loop {
        let busy = store.in_flight_count()? > 0
            || (wait_for_callbacks && store.has_pending_terminal_callbacks()?);
        if !busy {
            return Ok(());
        }

        if start.elapsed() > budget {
            return Err(AppError::Internal {
                message: "timed out waiting for in-flight tasks to finish".into(),
            });
        }

        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait_socket_gone(path: &std::path::Path, budget: Duration) -> Result<(), AppError> {
    let start = std::time::Instant::now();
    while path.exists() {
        if start.elapsed() > budget {
            return Err(AppError::DaemonUnavailable {
                message: "socket still exists after stop timeout".into(),
            });
        }

        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

fn wait_socket_up(path: &std::path::Path, budget: Duration) -> Result<(), AppError> {
    let start = std::time::Instant::now();
    while !path.exists() {
        if start.elapsed() > budget {
            return Err(AppError::DaemonUnavailable {
                message: "socket did not appear after restart".into(),
            });
        }

        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    #[test]
    fn bugfix_stop_timeout_is_an_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("socket");
        let _listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        assert!(super::wait_socket_gone(&path, Duration::ZERO).is_err());
        std::fs::remove_file(&path).unwrap();
        assert!(super::wait_socket_gone(&path, Duration::ZERO).is_ok());
    }
    use std::time::Duration;

    use serde_json::json;
    use tempfile::tempdir;

    use super::wait_terminal_and_callback;
    use crate::domain::{TaskEnv, TaskId, TaskName, TaskWorkload, Workload};
    use crate::invocation::CommandLine;
    use crate::machine::MachineId;
    use crate::spec::NormalizedSpec;
    use crate::store::{CancelResult, NewTask, Store, new_queued_task};
    use crate::submission::{CallbackExecutable, RequestId};

    #[test]
    fn standalone_restart_passes_the_selected_config_to_serve() {
        use crate::cli::{Cli, Ctx};
        use clap::Parser;

        let dir = tempdir().unwrap();
        let config = dir.path().join("custom settings.toml");
        std::fs::write(&config, "").unwrap();
        let cli = Cli::parse_from([
            "homebased",
            "--config",
            config.to_str().unwrap(),
            "--home",
            dir.path().to_str().unwrap(),
            "daemon",
            "restart",
        ]);
        let cmd = super::standalone_command(&Ctx::new(&cli).unwrap()).unwrap();
        let serve =
            Cli::try_parse_from(std::iter::once(cmd.get_program()).chain(cmd.get_args())).unwrap();
        assert_eq!(serve.config, Some(config));
        assert_eq!(serve.home.as_deref(), Some(dir.path()));
    }

    #[test]
    fn stop_without_socket_waits_for_process_exit_but_not_callback_delivery() {
        let directory = tempdir().unwrap();
        let cwd = directory.path().to_path_buf();
        let spec: NormalizedSpec = serde_json::from_value(json!({
            "api_version": 1,
            "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
            "name": "stop test",
            "cwd": cwd,
            "timeout": "4h",
            "workload": { "type": "task", "command": ["/bin/true"] }
        }))
        .unwrap();
        let id = TaskId::new();
        let row = new_queued_task(NewTask {
            id,
            name: TaskName::parse("stop test").unwrap(),
            thread: spec.thread,
            workload: Workload::Task(TaskWorkload {
                command: CommandLine::try_from_argv(vec!["/bin/true".into()]).unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Load,
            }),
            cwd,
            timeout: spec.timeout,
            env: TaskEnv {
                path: String::new(),
                home: directory.path().display().to_string(),
            },
            binary: std::path::PathBuf::from("/bin/true"),
        });
        let store = Store::open(&directory.path().join("db")).unwrap();
        store
            .insert_local_task(
                &row,
                &spec,
                MachineId::new(),
                RequestId::new(),
                CallbackExecutable::available("/bin/true".into()),
            )
            .unwrap();
        assert!(matches!(
            store.request_cancel(id).unwrap(),
            CancelResult::CancelledQueued(_)
        ));
        assert!(store.has_pending_terminal_callbacks().unwrap());

        wait_terminal_and_callback(&store, Duration::ZERO, false).unwrap();
        assert!(wait_terminal_and_callback(&store, Duration::ZERO, true).is_err());
    }

    #[tokio::test]
    async fn offline_cancel_leaves_durable_marker_without_signalling_unrelated_pid() {
        let directory = tempdir().unwrap();
        let cwd = directory.path().to_path_buf();
        let mut unrelated = tokio::process::Command::new("/bin/sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let unrelated_pid = i32::try_from(unrelated.id().unwrap()).unwrap();

        let id = TaskId::new();
        let mut row = new_queued_task(NewTask {
            id,
            name: TaskName::parse("stale pid cancel").unwrap(),
            thread: "01a0ab97-a7aa-7463-a5b0-8d500e40e431".parse().unwrap(),
            workload: Workload::Task(TaskWorkload {
                command: CommandLine::try_from_argv(vec!["/bin/true".into()]).unwrap(),
                envrc: crate::envrc::EnvrcPolicy::Ignore,
            }),
            cwd,
            timeout: Duration::from_secs(60),
            env: TaskEnv {
                path: "/bin".into(),
                home: directory.path().display().to_string(),
            },
            binary: std::path::PathBuf::from("/bin/true"),
        });
        row.state = crate::domain::TaskState::Running {
            pid: Some(unrelated_pid),
        };
        let store = Store::open(&directory.path().join("db")).unwrap();
        store.insert_task(&row).unwrap();

        let result = store.request_cancel(id).unwrap();
        assert!(matches!(result, CancelResult::SignalWorker(_)));
        assert_eq!(
            result.signal_worker(),
            crate::runner::SignalWorkerOutcome::IdentityMismatch(nix::unistd::Pid::from_raw(
                unrelated_pid
            ))
        );
        // durable cancellation marker is still saved in SQLite
        let stored = store.require_task(id).unwrap();
        assert!(stored.cancel_requested_at.is_some());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            unrelated.try_wait().unwrap().is_none(),
            "unrelated PID must not be signalled on offline cancel"
        );
        let _ = unrelated.kill().await;
        let _ = unrelated.wait().await;
    }
}
