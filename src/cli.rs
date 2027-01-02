//! Clap tree, `--json`/`--quiet` output, error shape

pub mod cancel;
pub mod ci;
pub mod config;
pub mod daemon;
pub mod desktop;
pub mod fleet;
pub mod gc;
pub mod guide;
pub mod message;
pub mod notify;
pub mod overview;
pub mod pool;
pub mod resource;
pub mod service;
pub mod t3;
pub mod task;
pub mod thread;
pub mod update;
pub mod wait;

use crate::domain::API_VERSION;
use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use serde_json::Value;

use crate::config::{CONFIG_ENV, ConfigLocation};
use crate::domain::TaskId;
use crate::error::AppError;
use crate::home::Home;

pub(crate) const AFTER_HELP: &str = "\
Exit codes:
  0  success
  1  error
  2  usage
  3  not found
  4  permission
  5  conflict
";

/// Supervise long-running agent and general task workloads and report them to a Codex thread
#[derive(Debug, Parser)]
#[command(
    name = "homebased",
    version,
    about,
    after_help = AFTER_HELP,
    after_long_help = AFTER_HELP
)]
pub struct Cli {
    /// JSON on stdout. Conflicts with `--quiet`
    #[arg(long, global = true, conflicts_with = "quiet")]
    pub json: bool,
    /// Bare ids, one per line. Conflicts with `--json`
    #[arg(long, global = true, conflicts_with = "json")]
    pub quiet: bool,
    /// State directory. Overrides `HOMEBASED_HOME`
    #[arg(long, global = true, env = "HOMEBASED_HOME")]
    pub home: Option<PathBuf>,
    /// Config file. Overrides `HOMEBASED_CONFIG`. Default
    /// `~/.config/homebased/config.toml`
    #[arg(long, global = true, env = CONFIG_ENV)]
    pub config: Option<PathBuf>,
    /// Subcommand to run
    #[command(subcommand)]
    pub command: Command,
}

/// Top-level commands
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Host-unit and serve lifecycle
    Daemon {
        /// Daemon subcommand
        #[command(subcommand)]
        command: daemon::DaemonCommand,
    },
    /// Inspect and validate `config.toml`
    Config {
        /// Config subcommand
        #[command(subcommand)]
        command: config::ConfigCommand,
    },
    /// Pools of temporary machines that cloudlease creates as CI jobs need them
    Pool {
        /// Pool subcommand
        #[command(subcommand)]
        command: pool::PoolCommand,
    },
    /// Discover and manage fleet machines
    Fleet {
        /// Fleet subcommand
        #[command(subcommand)]
        command: fleet::FleetCommand,
    },
    /// Send a direct message to a Claude Code session or Codex thread on any Fleet machine
    Message {
        /// Message subcommand
        #[command(subcommand)]
        command: message::MessageCommand,
    },
    /// Send a push notification
    Notify {
        /// Notification subcommand
        #[command(subcommand)]
        command: notify::NotifyCommand,
    },
    /// Submit, inspect, cancel, and report tasks
    Task {
        /// Task subcommand
        #[command(subcommand)]
        command: task::TaskCommand,
    },
    /// Queue build and test jobs by class across Fleet machines, and manage CI slots
    Ci {
        /// CI subcommand
        #[command(subcommand)]
        command: ci::CiCommand,
    },
    /// Manage exclusive resources and priority jobs
    Resource {
        /// Resource subcommand
        #[command(subcommand)]
        command: resource::ResourceCommand,
    },
    /// Show the GPU queue in serving order, the same as `resource jobs`
    Queue(resource::MachineArgs),
    /// Manage GPU queue and CI jobs (shorthand for `homebased resource job`)
    #[command(hide = true)]
    Job {
        /// Job subcommand
        #[command(subcommand)]
        command: resource::JobCommand,
    },
    /// Cancel a task or a GPU queue or CI job, or stop a service, by its id
    ///
    /// The same as `task cancel`, `resource job cancel`, or `service stop`,
    /// whichever kind the id names
    Cancel {
        /// Full task, job, or service UUID
        id: uuid::Uuid,
    },
    /// Run long-lived processes, such as dev servers and emulators, that this thread starts and does not wait on
    ///
    /// A service runs under the daemon, detached from the caller's shell, in the
    /// caller's directory and with its whole environment. It belongs to the
    /// calling thread and is stopped when `service stop` asks, when that
    /// thread's T3 thread is archived, settled, or deleted, or when `--max`
    /// elapses. If it exits on its own, its owner gets one `SERVICE_EXITED`
    /// event. Use it instead of a background shell command for anything that
    /// keeps running, and `task run` for long commands whose end you wait on
    Service {
        /// Service subcommand
        #[command(subcommand)]
        command: service::ServiceCommand,
    },
    /// Read, compact, and watch the context of agent threads on any Fleet machine
    Thread {
        /// Thread subcommand
        #[command(subcommand)]
        command: thread::ThreadCommand,
    },
    /// Check T3 Code and launch threads in it on any Fleet machine
    T3 {
        /// T3 Code subcommand
        #[command(subcommand)]
        command: t3::T3Command,
    },
    /// Print each callback event of tasks, GPU queue jobs, and thread watches as it arrives, until all of them end
    ///
    /// Takes task, job, and watch ids alike, such as the ids `task run`, `task submit`,
    /// `resource job submit`, and `thread watch` print, 1 to 16 in total. Each must
    /// have been submitted or made from this session on this machine.
    ///
    /// Run this with `--next` as a background Bash command of Claude Code in a T3
    /// Code thread. While it runs, the events of these tasks and jobs reach the
    /// agent through this command's stdout instead of starting a new turn, and T3
    /// shows the thread as waiting.
    /// Each event is one `HOMEBASED_EVENT` line, the same line normal delivery
    /// sends, and nothing else is printed to stdout. An event counts as delivered
    /// once its line is printed; one that is not printed goes through normal
    /// delivery after a few seconds.
    ///
    /// A task's wait follows `TASK_WAITING` to its continuation run. A job's wait
    /// ends on `JOB_SUCCEEDED`, `JOB_FAILED`, or `JOB_CANCELLED`; its other events
    /// are printed and the wait goes on. A watch's wait ends on `THREAD_WATCH_ENDED`,
    /// or on the `THREAD_CONTEXT_OVER` or `THREAD_STALLED` that ends a `--once` watch.
    /// Rides out a daemon restart and exits 0 once every target has ended, or
    /// with `--next` about a second after the first event it prints. With
    /// `--next --final-only` it prints interim events as they come but exits
    /// only after an event that ends a target, or any watch event.
    ///
    /// In a Claude session that a T3 thread owns, a wait with no event that
    /// ends it exits 0 after 55 minutes, inside the session's hour-long prompt cache,
    /// and prints on stderr the command that waits again on the ids still
    /// pending. Give the background command a 2-hour timeout (7200000) so the
    /// wait ends first.
    ///
    /// For work expected to take over an hour, `--long` sleeps instead: run it
    /// as an ordinary command, not in the background. It holds each live task
    /// and job, prints on stderr whether each is `held`, `already_ended`, or
    /// `followed_to <continuation>`, and exits 0 at once, so the turn can end.
    /// The daemon then settles progress events (`TASK_REPORTED`, `TASK_WAITING`,
    /// `JOB_PREEMPTED`, GPU idle reminders) without waking the thread, and wakes
    /// it with the target's final event, whose line lists them under
    /// `held_events`, or with an alert (`JOB_ATTENTION`, `JOB_BLOCKED`,
    /// `TASK_CHECK_DUE`, `TASK_MEMORY_REVIEW`, `JOB_CHECK_DUE`, the first `JOB_GPU_IDLE` of an idle
    /// episode), after which the hold stays. When a held task parks, the hold
    /// follows its continuation and keeps the tasks and jobs it parked on, so
    /// only the chain's final event wakes the thread. A connected wait still
    /// takes the events first. A sleeping thread compacts when idle from 60K
    /// context tokens instead of 175K. A Claude T3 subagent (a `delegate_task`
    /// child), which T3 reports done when its turn ends, cannot sleep: `--long`
    /// waits up to 115 minutes there, and long work belongs in a child thread.
    /// A Codex, Antigravity, or Cursor T3 subagent is refused with `subagent_cannot_wait`.
    #[command(alias = "watch")]
    Wait(wait::WaitArgs),
    /// Prune the output of finished tasks, jobs, service runs, and idle CI
    /// slot clones now, as the daemon does on `retention.interval`
    Gc(gc::GcArgs),
    /// Replace this binary from GitHub and restart the daemon and dashboard
    Update(update::UpdateArgs),
    /// Summarize local work and check Fleet connections in both directions
    ///
    /// Ends with the commands that show each part in full
    Status,
    /// List every held, queued, or running task, GPU queue job, and service on this machine
    ///
    /// A GPU job's run task shows as its job. Ends with the commands that list each kind in full
    #[command(alias = "list", alias = "ps")]
    Ls,
    /// Print the version
    Version,
    /// Use a private Linux desktop or watch one over SSH
    Desktop {
        /// Desktop command
        #[command(subcommand)]
        command: desktop::DesktopCommand,
    },
    /// SSH transport for a local desktop socket
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    DesktopBridge {
        /// Carry the VNC stream
        #[arg(long)]
        stream: bool,
    },
    /// Private desktop service entry point
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    DesktopHelper { id: uuid::Uuid },
    /// Hidden worker parent of one agent
    #[command(name = "task-run", hide = true)]
    TaskRun {
        /// State directory
        #[arg(long)]
        home: PathBuf,
        /// Task id
        #[arg(long)]
        id: TaskId,
        /// Inherited flock file descriptor
        #[arg(long)]
        lock_fd: i32,
    },
    /// Hidden worker parent of one service
    #[command(name = "service-run", hide = true)]
    ServiceRun {
        /// State directory
        #[arg(long)]
        home: PathBuf,
        /// Service id
        #[arg(long)]
        id: crate::service::ServiceId,
        /// Inherited flock file descriptor
        #[arg(long)]
        lock_fd: i32,
    },
}

/// Output mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMode {
    /// Human text, color only on TTY without `NO_COLOR`
    Human,
    /// JSON objects with `api_version`
    Json,
    /// Bare values
    Quiet,
}

impl OutputMode {
    /// From global flags
    #[must_use]
    pub fn from_flags(json: bool, quiet: bool) -> Self {
        if json {
            Self::Json
        } else if quiet {
            Self::Quiet
        } else {
            Self::Human
        }
    }

    /// Whether stdout should use color
    #[must_use]
    pub fn color(self) -> bool {
        if self != Self::Human {
            return false;
        }
        if std::env::var_os("NO_COLOR").is_some() {
            return false;
        }
        io::stdout().is_terminal()
    }
}

/// Shared CLI context
pub struct Ctx {
    /// Output mode
    pub output: OutputMode,
    /// State dir
    pub home: Home,
    /// `--config` / `HOMEBASED_CONFIG` value, resolved on demand so commands
    /// that never read the config do not depend on it
    config: Option<PathBuf>,
}

impl Ctx {
    fn new(cli: &Cli) -> Result<Self, AppError> {
        Ok(Self {
            output: OutputMode::from_flags(cli.json, cli.quiet),
            home: Home::resolve(cli.home.clone())?,
            config: cli.config.clone(),
        })
    }

    /// Config file location for this invocation
    pub fn config_location(&self) -> Result<ConfigLocation, AppError> {
        ConfigLocation::resolve(self.config.clone())
    }

    /// Print a JSON object (adds `api_version` if missing)
    pub fn print_json(&self, mut value: Value) -> Result<(), AppError> {
        if let Some(obj) = value.as_object_mut() {
            obj.entry("api_version").or_insert(Value::from(API_VERSION));
        }
        println!("{}", serde_json::to_string_pretty(&value)?);
        Ok(())
    }

    /// Print a bare id in quiet mode, JSON, or human line
    pub fn print_id(&self, id: &str, human: &str, json: Value) -> Result<(), AppError> {
        match self.output {
            OutputMode::Quiet => {
                println!("{id}");
                Ok(())
            }
            OutputMode::Json => self.print_json(json),
            OutputMode::Human => {
                println!("{human}");
                Ok(())
            }
        }
    }

    /// Write an error to stderr
    pub fn print_error(&self, err: &AppError) {
        print_error(self.output, err);
    }

    /// What a retried request says about each retry: a warning for a human,
    /// nothing in JSON and quiet modes, which keep stderr to the final error
    /// envelope
    pub fn retry_notice(&self) -> impl FnMut(&AppError, std::time::Duration) + use<> {
        let announce = self.output == OutputMode::Human;
        move |error, delay| {
            if announce {
                eprintln!("warning: {error}; retrying in {delay:?}");
            }
        }
    }
}

/// Write an error to stderr in the requested output mode
fn print_error(output: OutputMode, err: &AppError) {
    // stderr is already failing if this write fails; there is nowhere left to report
    let _ = match output {
        OutputMode::Json => writeln!(io::stderr(), "{}", err.to_json()),
        OutputMode::Human | OutputMode::Quiet => {
            writeln!(io::stderr(), "error: {err} [{}]", err.code())
        }
    };
}

/// Parse argv and run
pub async fn run() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            // clap already wrote its own message
            let _ = err.print();
            guide::hint_unknown_command(&err, std::env::args_os());
            let code = u8::try_from(err.exit_code()).unwrap_or(2);
            return ExitCode::from(code);
        }
    };
    // the mode comes from the parsed flags, so a failure before `Ctx` exists
    // still reports in the shape the caller asked for
    let output = OutputMode::from_flags(cli.json, cli.quiet);
    match dispatch(cli).await {
        Ok(code) => code,
        Err(err) => {
            print_error(output, &err);
            err.to_exit_code()
        }
    }
}

async fn dispatch(cli: Cli) -> Result<ExitCode, AppError> {
    #[cfg(target_os = "linux")]
    if let Command::DesktopHelper { id } = cli.command {
        return crate::desktop::helper(id).await;
    }
    if let Command::TaskRun { home, id, lock_fd } = &cli.command {
        let home = Home::resolve(Some(home.clone()))?;
        crate::runner::run(home, *id, *lock_fd).await?;
        return Ok(ExitCode::SUCCESS);
    }
    if let Command::ServiceRun { home, id, lock_fd } = &cli.command {
        let home = Home::resolve(Some(home.clone()))?;
        crate::service::worker::run(home, *id, *lock_fd).await?;
        return Ok(ExitCode::SUCCESS);
    }
    let ctx = Ctx::new(&cli)?;
    match cli.command {
        Command::Desktop { command } => desktop::run(&ctx, command).await,
        #[cfg(target_os = "linux")]
        Command::DesktopBridge { stream } => desktop::bridge(&ctx, stream),
        Command::Daemon { command } => daemon::run(&ctx, command).await,
        Command::Config { command } => config::run(&ctx, command),
        Command::Fleet { command } => fleet::run(&ctx, command).await,
        Command::Pool { command } => pool::run(&ctx, command).await,
        Command::Message { command } => message::run(&ctx, command).await,
        Command::Notify { command } => notify::run(&ctx, command).await,
        Command::Task { command } => task::run(&ctx, command).await,
        Command::Resource { command } => resource::run(&ctx, command).await,
        Command::Queue(machine) => {
            resource::run(&ctx, resource::ResourceCommand::Jobs(machine)).await
        }
        Command::Job { command } => {
            resource::run(&ctx, resource::ResourceCommand::Job { command }).await
        }
        Command::Cancel { id } => cancel::run(&ctx, id).await,
        Command::Ci { command } => ci::run(&ctx, command).await,
        Command::Service { command } => service::run(&ctx, command).await,
        Command::T3 { command } => t3::run(&ctx, command).await,
        Command::Thread { command } => thread::run(&ctx, command).await,
        Command::Wait(args) => wait::wait(&ctx, args).await,
        Command::Gc(args) => gc::run(&ctx, args).await,
        Command::Update(args) => update::run(&ctx, args).await,
        Command::Status => overview::status(&ctx).await,
        Command::Ls => overview::list(&ctx).await,
        Command::Version => {
            version(&ctx)?;
            Ok(ExitCode::SUCCESS)
        }
        #[cfg(target_os = "linux")]
        Command::DesktopHelper { .. } => unreachable!("handled above"),
        Command::TaskRun { .. } | Command::ServiceRun { .. } => unreachable!("handled above"),
    }
}

fn version(ctx: &Ctx) -> Result<(), AppError> {
    let ver = env!("CARGO_PKG_VERSION");
    ctx.print_id(
        ver,
        ver,
        serde_json::json!({
            "api_version": API_VERSION,
            "version": ver,
            "name": "homebased",
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_aliases_and_task_list_filters_parse() {
        let id = "01a0ab97-a7aa-7463-a5b0-8d500e40e431";

        let cli = Cli::try_parse_from(["homebased", "task", "logs", id, "--tail", "20"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Task {
                command: task::TaskCommand::Log { tail: Some(20), .. }
            }
        ));

        let cli = Cli::try_parse_from(["homebased", "task", "status", id]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Task {
                command: task::TaskCommand::Show { .. }
            }
        ));

        let cli = Cli::try_parse_from(["homebased", "task", "list", "--limit", "15", "--active"])
            .unwrap();
        assert!(matches!(
            cli.command,
            Command::Task {
                command: task::TaskCommand::List {
                    limit: Some(15),
                    active: true,
                    running: false,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from(["homebased", "task", "list", "--running"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Task {
                command: task::TaskCommand::List {
                    active: false,
                    running: true,
                    ..
                }
            }
        ));

        // conflicting status filters and out-of-range limits fail at parse time
        assert!(
            Cli::try_parse_from(["homebased", "task", "list", "--active", "--running"]).is_err()
        );
        assert!(
            Cli::try_parse_from([
                "homebased",
                "task",
                "list",
                "--running",
                "--status",
                "failed"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "homebased",
                "task",
                "list",
                "--limit",
                "18446744073709551615"
            ])
            .is_err()
        );

        let cli = Cli::try_parse_from(["homebased", "resource", "job", "list"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Resource {
                command: resource::ResourceCommand::Job {
                    command: resource::JobCommand::List(_)
                }
            }
        ));

        let cli = Cli::try_parse_from(["homebased", "resource", "queue"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Resource {
                command: resource::ResourceCommand::Jobs(_)
            }
        ));

        let cli = Cli::try_parse_from(["homebased", "job", "list"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Job {
                command: resource::JobCommand::List(_)
            }
        ));

        let cli = Cli::try_parse_from(["homebased", "job", "show", id]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Job {
                command: resource::JobCommand::Show { .. }
            }
        ));

        let cli = Cli::try_parse_from(["homebased", "watch", "--long", id]).unwrap();
        assert!(matches!(cli.command, Command::Wait(_)));

        let cli = Cli::try_parse_from([
            "homebased",
            "message",
            "send",
            "--machine",
            "forge",
            "--to",
            id,
            "--message",
            "hi",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Message {
                command: message::MessageCommand::Send(_)
            }
        ));
    }
}
