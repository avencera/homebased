//! `homebased task` commands.

use std::io::{self, Read, Write};
use std::process::ExitCode;
use std::time::Duration;

use clap::Subcommand;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::busy_retry::BusyRetry;
use crate::callback::destination::SubmitOrigin;
use crate::callback::{last_event_for_row, notify_event};
use crate::client::Client;
use crate::daemon::api::views::TaskFollowupSource;
use crate::daemon::fleet_api::MachinesBody;
use crate::dependency::{Dependencies, DependencyId};
use crate::domain::{
    ProcessStatus, ReportKind, ReportOutcome, TASK_NAME_MAX_CHARS, TaskId, TaskStatus, ThreadId,
};
use crate::envrc::EnvrcPolicy;
use crate::error::AppError;
use crate::machine::MachineId;
use crate::machine_wait::MachineWait;
use crate::memory::{MemPeak, TaskMemoryWait, TaskMemoryWaitWire};
use crate::queue::Priority;
use crate::spec::{self, GpuAccess};
use crate::store::Store;
use crate::submission::RequestId;
use crate::t3::{ProviderThread, T3Env};
use crate::waiting::{WaitTargets, WaitingNotes, WaitingReport};

use super::Ctx;

mod usage;

pub use usage::UsageGrouping;

/// Task subcommands.
#[derive(Debug, Subcommand)]
#[command(after_help = crate::cli::AFTER_HELP)]
pub enum TaskCommand {
    /// Submit a JSON spec from a file or stdin (`-`).
    Submit {
        /// Spec file, or `-` for stdin.
        #[arg(long)]
        spec: String,
        /// Validate and print argv; spawn nothing.
        #[arg(long)]
        dry_run: bool,
        /// Stable UUID for retry after a lost submission response
        #[arg(long)]
        request_id: Option<uuid::Uuid>,
        /// Let a Homebased worker send events to a thread other than its parent task's thread
        #[arg(long)]
        allow_other_thread: bool,
    },
    /// Run a command as a `task` workload, without writing a spec.
    ///
    /// Runs in the current directory and reports to the calling Codex thread or
    /// Claude Code session, or to the parent task's thread inside a worker.
    /// Write a spec for an agent or container workload.
    #[command(
        after_help = "Example:\n  homebased task run --name \"release build\" -- cargo build --release"
    )]
    Run {
        /// Short goal label for the dashboard and events. Defaults to the command line
        #[arg(long)]
        name: Option<String>,
        /// Working directory. Defaults to the current one; with `--machine`, a path under home is sent as `~/...`
        #[arg(long)]
        cwd: Option<std::path::PathBuf>,
        /// Output-inactivity check, such as `2h`. Default 1h, minimum 30m
        #[arg(long)]
        timeout: Option<String>,
        /// Fleet machine that runs the command. Omit to run here
        #[arg(long)]
        machine: Option<String>,
        /// Task or GPU queue job this machine submitted that must succeed first. Repeat for each one
        #[arg(long = "after", value_name = "TASK_OR_JOB_ID")]
        after: Vec<DependencyId>,
        /// Hold the task while `--machine` is unreachable instead of failing
        #[arg(long, requires = "machine")]
        wait_for_machine: bool,
        /// Let the command see this machine's GPUs. By default a task runs with
        /// `CUDA_VISIBLE_DEVICES` empty; GPU work belongs in the GPU queue
        #[arg(long)]
        gpu_visible: bool,
        /// Peak host memory in GiB, such as `17` or `2.5`: the most the task
        /// will hold, not a cap it sets on itself. Holds the task until
        /// memory in use, plus room promised to work started or waiting ahead
        /// of it, plus this peak, fits under the memory bar (default 40 GiB).
        /// A started task keeps this room until it ends
        #[arg(long, value_name = "GIB")]
        mem_peak: Option<MemPeak>,
        /// Level at this machine's memory gate: high, medium (default) or low.
        /// Higher levels are admitted first, then submit order. A task
        /// without `--mem-peak` is held only while a GPU job at its level or
        /// higher waits for memory on a free GPU
        #[arg(long, value_name = "LEVEL", conflicts_with = "machine")]
        priority: Option<Priority>,
        /// Run without the working directory's `.envrc`. By default the command
        /// gets the environment of the `.envrc` that direnv already allows there
        #[arg(long)]
        no_envrc: bool,
        /// Validate and print argv; spawn nothing.
        #[arg(long)]
        dry_run: bool,
        /// Stable UUID for retry after a lost submission response
        #[arg(long)]
        request_id: Option<uuid::Uuid>,
        /// Let a Homebased worker send events to a thread other than its parent task's thread
        #[arg(long)]
        allow_other_thread: bool,
        /// Program and arguments, after `--`. No shell: use `-- sh -lc '...'` for shell syntax; the directory's allowed `.envrc` still loads
        #[arg(required = true, num_args = 1.., last = true, value_name = "COMMAND")]
        command: Vec<String>,
    },
    /// Resume a finished Codex worker, or a Claude worker that saved its session.
    Followup {
        /// Full source task UUID.
        task: TaskId,
        /// Prompt text. Exactly one of this or `--message-file` is required.
        #[arg(
            long,
            required_unless_present = "message_file",
            conflicts_with = "message_file"
        )]
        message: Option<String>,
        /// Prompt file. Exactly one of this or `--message` is required.
        #[arg(long, required_unless_present = "message", conflicts_with = "message")]
        message_file: Option<String>,
        /// Thread that receives events for the follow-up task.
        #[arg(long)]
        thread: Option<ThreadId>,
        /// Name for the follow-up task.
        #[arg(long)]
        name: Option<String>,
        /// Validate and print argv; spawn nothing.
        #[arg(long)]
        dry_run: bool,
        /// Stable UUID for retry after a lost submission response
        #[arg(long)]
        request_id: Option<uuid::Uuid>,
        /// Let a Homebased worker send events to a thread other than its parent task's thread
        #[arg(long)]
        allow_other_thread: bool,
    },
    /// Print the JSON Schema for the submit spec.
    Schema,
    /// List tasks.
    List {
        /// Filter by status, including `held`. Repeat or comma-separate.
        #[arg(
            long,
            value_enum,
            value_delimiter = ',',
            conflicts_with_all = ["active", "running"]
        )]
        status: Vec<TaskStatus>,
        /// Filter to non-terminal tasks (`held,queued,running`).
        #[arg(long, conflicts_with_all = ["status", "running"])]
        active: bool,
        /// Filter to currently running tasks (`--status running`).
        #[arg(long, conflicts_with_all = ["status", "active"])]
        running: bool,
        /// Return at most N newest matching tasks (printed oldest first).
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
        /// Filter by Codex thread id.
        #[arg(long)]
        thread: Option<ThreadId>,
    },
    /// Show one task.
    #[command(alias = "status")]
    Show {
        /// Full task UUID.
        id: TaskId,
    },
    /// Print `output.log`.
    #[command(alias = "logs")]
    Log {
        /// Full task UUID.
        id: TaskId,
        /// Last N lines.
        #[arg(long, conflicts_with_all = ["offset", "limit"])]
        tail: Option<usize>,
        /// Starting byte offset for bounded paged log reads.
        #[arg(long)]
        offset: Option<u64>,
        /// Maximum bytes to read for one paged log request.
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Token usage of finished Claude workers, which their own sessions do not keep.
    Usage {
        /// Count tasks submitted within this long, such as `24h` or `7d`.
        #[arg(long, default_value = "7d", value_parser = humantime::parse_duration)]
        since: Duration,
        /// Only tasks from this thread.
        #[arg(long)]
        thread: Option<ThreadId>,
        /// Rows of the human table. `--json` prints every grouping and task.
        #[arg(long, value_enum, default_value_t = UsageGrouping::Model)]
        by: UsageGrouping,
    },
    /// Cancel a task. Idempotent if already terminal.
    Cancel {
        /// Full task UUID.
        id: TaskId,
    },
    /// Change the level of a held task at this machine's memory gate.
    ///
    /// Higher levels are admitted first, then submit order. Run it on the
    /// machine that accepted the submit, while the task is still held
    Priority {
        /// Full task UUID.
        id: TaskId,
        /// high, medium or low
        level: Priority,
    },
    /// Lower the memory peak of a task that waits for memory or runs.
    ///
    /// The task keeps running; the room above the new peak goes back to
    /// waiting work at once, so a peak only goes down. Answer a
    /// `TASK_MEMORY_REVIEW` with it when no later phase needs the room. Run
    /// it on the machine that accepted the submit
    Peak {
        /// Full task UUID.
        id: TaskId,
        /// The new peak in GiB, such as 4 or 0.5
        peak: MemPeak,
    },
    /// Append a worker report. Writes SQLite directly.
    Report {
        /// Task id. Defaults to `HOMEBASED_TASK_ID`.
        #[arg(long)]
        id: Option<TaskId>,
        /// Outcome.
        #[arg(long, value_enum)]
        outcome: ReportKind,
        /// Summary text.
        #[arg(long, conflicts_with = "summary_file")]
        summary: Option<String>,
        /// Summary file, or `-` for stdin.
        #[arg(long)]
        summary_file: Option<String>,
        /// Task, or GPU queue job, this machine submitted to wait on, repeated
        /// for each one. Required with `--outcome waiting`. Name a job by its
        /// job id, not by the id of one of its runs.
        #[arg(long = "on", value_name = "TASK_OR_JOB_ID")]
        on: Vec<DependencyId>,
        /// Notes for the continuation, or `-` for stdin. Required with `--outcome waiting`.
        #[arg(long)]
        notes_file: Option<String>,
        /// Send an interim `TASK_REPORTED` event.
        #[arg(long)]
        notify: bool,
    },
}

struct FollowupOptions {
    message: Option<String>,
    message_file: Option<String>,
    thread: Option<ThreadId>,
    name: Option<String>,
    dry_run: bool,
    request_id: Option<uuid::Uuid>,
    allow_other_thread: bool,
}

/// Dispatch a task command.
pub async fn run(ctx: &Ctx, command: TaskCommand) -> Result<ExitCode, AppError> {
    match command {
        TaskCommand::Submit {
            spec,
            dry_run,
            request_id,
            allow_other_thread,
        } => {
            let value = spec::read_spec_value(&spec)?;
            submit_value(ctx, value, dry_run, request_id, allow_other_thread).await
        }
        TaskCommand::Run {
            name,
            cwd,
            timeout,
            machine,
            after,
            wait_for_machine,
            gpu_visible,
            mem_peak,
            priority,
            no_envrc,
            dry_run,
            request_id,
            allow_other_thread,
            command,
        } => {
            let value = run_spec(RunOptions {
                name,
                cwd,
                timeout,
                machine,
                after,
                wait_for_machine,
                gpu_visible,
                mem_peak,
                priority,
                no_envrc,
                command,
            })?;
            submit_value(ctx, value, dry_run, request_id, allow_other_thread).await
        }
        TaskCommand::Followup {
            task,
            message,
            message_file,
            thread,
            name,
            dry_run,
            request_id,
            allow_other_thread,
        } => {
            followup(
                ctx,
                task,
                FollowupOptions {
                    message,
                    message_file,
                    thread,
                    name,
                    dry_run,
                    request_id,
                    allow_other_thread,
                },
            )
            .await
        }
        TaskCommand::Schema => schema(ctx),
        TaskCommand::List {
            mut status,
            active,
            running,
            limit,
            thread,
        } => {
            if active {
                for s in [
                    TaskStatus::Held,
                    TaskStatus::Process(ProcessStatus::Queued),
                    TaskStatus::Process(ProcessStatus::Running),
                ] {
                    if !status.contains(&s) {
                        status.push(s);
                    }
                }
            }
            if running && !status.contains(&TaskStatus::Process(ProcessStatus::Running)) {
                status.push(TaskStatus::Process(ProcessStatus::Running));
            }
            list(ctx, status, thread, limit.map(|n| n as usize)).await
        }
        TaskCommand::Show { id } => show(ctx, id).await,
        TaskCommand::Log {
            id,
            tail,
            offset,
            limit,
        } => log_cmd(ctx, id, tail, offset, limit).await,
        TaskCommand::Usage { since, thread, by } => usage::usage(ctx, since, thread, by).await,
        TaskCommand::Cancel { id } => cancel(ctx, id).await,
        TaskCommand::Priority { id, level } => set_priority(ctx, id, level).await,
        TaskCommand::Peak { id, peak } => lower_peak(ctx, id, peak).await,
        TaskCommand::Report {
            id,
            outcome,
            summary,
            summary_file,
            on,
            notes_file,
            notify,
        } => {
            let input = ReportInput {
                outcome,
                summary,
                summary_file,
                on,
                notes_file,
            };
            report(ctx, id, input, notify)
        }
    }
}

/// Submit a decoded spec, filling in the calling session's thread when it has none
async fn submit_value(
    ctx: &Ctx,
    mut value: Value,
    dry_run: bool,
    request_id: Option<uuid::Uuid>,
    allow_other_thread: bool,
) -> Result<ExitCode, AppError> {
    let origin = SubmitOrigin::capture(&ctx.home)?;
    let submission = parse_submission(&origin, &mut value)?;
    submit_normalized(
        ctx,
        &origin,
        submission,
        dry_run,
        request_id,
        allow_other_thread,
    )
    .await
}

/// Parse a decoded spec into one submission, filling in the calling session's thread when it has none
fn parse_submission(origin: &SubmitOrigin, value: &mut Value) -> Result<Submission, AppError> {
    if let Some(thread) = origin.default_thread()? {
        spec::fill_missing_thread(value, thread);
    }
    let spec = spec::parse_spec_value(value)?;
    let normalized = spec::normalize(&spec)?;
    Ok(Submission {
        spec: normalized,
        after: spec.after,
        machine_wait: spec.machine_wait,
        mem_peak: spec.mem_peak,
        priority: spec.priority,
    })
}

/// Submit a decoded spec as `task submit` would and return the daemon's
/// response, printing nothing
pub(super) async fn submit_spec_value(ctx: &Ctx, mut value: Value) -> Result<Value, AppError> {
    let origin = SubmitOrigin::capture(&ctx.home)?;
    let submission = parse_submission(&origin, &mut value)?;
    let (body, remote) = submission_body(&origin, submission, None, false)?;
    let client = Client::new(ctx.home.sock_path());
    post_submit(&client, &body, remote, |_, _| {}).await
}

/// `task run` flags that shape the spec
struct RunOptions {
    name: Option<String>,
    cwd: Option<std::path::PathBuf>,
    timeout: Option<String>,
    machine: Option<String>,
    after: Vec<DependencyId>,
    wait_for_machine: bool,
    gpu_visible: bool,
    mem_peak: Option<MemPeak>,
    priority: Option<Priority>,
    no_envrc: bool,
    command: Vec<String>,
}

/// The submit spec `task run` stands for, validated by the same parser as a spec file
fn run_spec(options: RunOptions) -> Result<Value, AppError> {
    let RunOptions {
        name,
        cwd,
        timeout,
        machine,
        after,
        wait_for_machine,
        gpu_visible,
        mem_peak,
        priority,
        no_envrc,
        command,
    } = options;
    let cwd = match cwd {
        Some(cwd) => expand_home(cwd),
        None => std::env::current_dir()?,
    };
    let cwd = std::path::absolute(cwd)?;
    // the executor expands `~/` under its own home, which an absolute path from here would miss
    let cwd = if machine.is_some() {
        json!(super::t3::home_relative(cwd.to_string_lossy().into_owned()))
    } else {
        json!(cwd)
    };
    let mut spec = json!({
        "api_version": crate::domain::API_VERSION,
        "name": name.unwrap_or_else(|| command_name(&command)),
        "cwd": cwd,
        "workload": { "type": "task", "command": command },
    });
    if let Some(timeout) = timeout {
        spec["timeout"] = json!(timeout);
    }
    if let Some(machine) = machine {
        spec["machine"] = json!(machine);
    }
    if !after.is_empty() {
        spec["after"] = json!(after);
    }
    if wait_for_machine {
        spec["wait_for_machine"] = json!(true);
    }
    if gpu_visible {
        spec["gpu"] = json!(GpuAccess::Visible);
    }
    if let Some(peak) = mem_peak {
        spec["mem_peak"] = json!(peak);
    }
    if let Some(priority) = priority {
        spec["priority"] = json!(priority);
    }
    // only an opt-out is sent, so a machine on an older release still accepts the spec
    if no_envrc {
        spec["workload"]["envrc"] = json!(EnvrcPolicy::Ignore);
    }
    Ok(spec)
}

/// A quoted `~/path` under this machine's home, as the shell would have expanded it
pub(super) fn expand_home(path: std::path::PathBuf) -> std::path::PathBuf {
    match (path.strip_prefix("~"), std::env::home_dir()) {
        (Ok(rest), Some(home)) => home.join(rest),
        _ => path,
    }
}

/// Default `task run` name: the command line on one line, cut to a label
fn command_name(command: &[String]) -> String {
    const LABEL_CHARS: usize = 60;

    let line = command
        .iter()
        .flat_map(|arg| arg.split(|c: char| c.is_whitespace() || c.is_control()))
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if line.chars().count() <= LABEL_CHARS {
        return line;
    }

    let mut label: String = line.chars().take(LABEL_CHARS - 1).collect();
    label.push('…');
    label
}

/// One submit request: the normalized spec and the origin-only fields beside it
struct Submission {
    spec: crate::spec::NormalizedSpec,
    after: Option<Dependencies>,
    machine_wait: Option<MachineWait>,
    mem_peak: Option<MemPeak>,
    priority: Option<Priority>,
}

async fn submit_normalized(
    ctx: &Ctx,
    origin: &SubmitOrigin,
    submission: Submission,
    dry_run: bool,
    request_id: Option<uuid::Uuid>,
    allow_other_thread: bool,
) -> Result<ExitCode, AppError> {
    let thread = submission.spec.thread;
    let (body, remote) = submission_body(origin, submission, request_id, allow_other_thread)?;

    let client = Client::new(ctx.home.sock_path());
    if dry_run {
        let value = client.post("/v1/tasks/dry-run", &body).await?;
        match ctx.output {
            super::OutputMode::Quiet => {
                if let Some(argv) = value.get("argv").and_then(Value::as_array) {
                    for a in argv {
                        if let Some(s) = a.as_str() {
                            println!("{s}");
                        }
                    }
                }
            }
            _ => ctx.print_json(value)?,
        }
        return Ok(ExitCode::SUCCESS);
    }
    let value = post_submit(&client, &body, remote, ctx.retry_notice()).await?;
    let id = value
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    ctx.print_id(&id, &format!("submitted {id}"), value)?;

    print_t3_wait_hint(&id, thread);
    Ok(ExitCode::SUCCESS)
}

/// The `/v1/tasks` request body for one submission, and whether it runs on another machine
fn submission_body(
    origin: &SubmitOrigin,
    submission: Submission,
    request_id: Option<uuid::Uuid>,
    allow_other_thread: bool,
) -> Result<(Value, bool), AppError> {
    let Submission {
        spec: normalized,
        after,
        machine_wait,
        mem_peak,
        priority,
    } = submission;
    if normalized.machine.is_none() {
        spec::check_spec_host(&normalized)?;
    }
    origin.check_queued(normalized.thread, allow_other_thread)?;
    let env = crate::domain::TaskEnv::capture();
    let callback_cwd = std::env::current_dir()?;
    let remote = normalized.machine.is_some();
    let request_id = request_id.map(RequestId).unwrap_or_default();
    let mut body = json!({
        "spec": normalized,
        "env": env,
        "callback_cwd": callback_cwd,
        "request_id": request_id,
    });
    if let Some(after) = after {
        body["after"] = json!(after);
    }
    if let Some(wait) = machine_wait {
        body["wait_for_machine"] = json!(true);
        if let Some(key) = wait.coalesce {
            body["coalesce"] = json!(key);
        }
    }
    if let Some(peak) = mem_peak {
        body["mem_peak"] = json!(peak);
    }
    if let Some(priority) = priority {
        body["priority"] = json!(priority);
    }
    Ok((body, remote))
}

/// Print how to wait on work this session just submitted, when T3 owns it
///
/// `id` is the task or job id that follows `homebased wait`
pub(super) fn print_t3_wait_hint(id: &str, thread: ThreadId) {
    let (session, worker) = claude_caller_env();
    // stderr keeps `--json` and `--quiet` output parseable
    if let Some(hint) = t3_wait_hint(&T3Env::from_env(), id, thread, session, worker) {
        eprintln!("{hint}");
    }
}

/// This process's Claude Code session, and whether it runs as a homebased worker
fn claude_caller_env() -> (Option<ThreadId>, bool) {
    let session = std::env::var("CLAUDE_CODE_SESSION_ID")
        .ok()
        .and_then(|value| value.parse().ok());
    (session, std::env::var_os("HOMEBASED_TASK_ID").is_some())
}

/// Whether this process is the Claude session `thread`, which T3's state maps
/// to a T3 thread, and not a homebased worker, read from its environment
///
/// Only such a caller waits with a background `homebased wait`, whose
/// wake-ups should land inside the session's hour-long prompt cache. It does
/// not ask the T3 server, since the wake-up costs the same while it is down
pub(super) fn is_t3_claude_caller(thread: ThreadId) -> bool {
    let (session, worker) = claude_caller_env();
    claude_session_caller(thread, session, worker)
        && crate::t3::maps_session(&T3Env::from_env(), ProviderThread::Claude(thread))
}

/// Whether the caller is the Claude session `thread` itself, not a homebased worker
fn claude_session_caller(thread: ThreadId, session: Option<ThreadId>, worker: bool) -> bool {
    !worker && session == Some(thread)
}

/// How a Claude session that a T3 thread owns waits on a task or job it submitted
///
/// T3 lists the thread under Waiting only while a background `homebased wait`
/// is registered with `t3_background_wait`, and agents kept skipping that step.
/// A background command rather than a Monitor, because a Monitor expires after
/// 30 minutes and wakes the thread each time, which a queued GPU job turns into
/// hours of empty turns. Long work sleeps instead, since restarting the wait
/// every 55 minutes wakes the thread for nothing. A T3 subagent cannot sleep,
/// since T3 reports it done once a turn ends with no wait running, so it waits
/// for final events only and is told that long work belongs in a child thread.
/// A worker parks with `waiting` instead, and only the submitting session can
/// wait on the work
fn t3_wait_hint(
    env: &T3Env,
    id: &str,
    thread: ThreadId,
    session: Option<ThreadId>,
    worker: bool,
) -> Option<String> {
    if !claude_session_caller(thread, session, worker)
        || crate::t3::owner(env, ProviderThread::Claude(thread)) != Ok(true)
    {
        return None;
    }
    let cache = super::wait::CACHE_LIMIT.as_secs() / 60;
    // the wait picks its own deadline, so the Bash timeout is Claude Code's
    // maximum and only has to stay out of its way
    let subagent = crate::t3::owning_thread(env, thread)
        .is_some_and(|t3_thread| crate::t3::runs_delegated_task(env, &t3_thread));
    if subagent {
        return Some(format!(
            "T3: run `homebased wait --next --final-only {id}` as a background Bash command with timeout 7200000, pass its task id to t3_background_wait, and end the turn. It exits after a final event, or after {cache} minutes with none; handle its output and run the command it prints to start it again, until the final event, and keep a wait running whenever a turn ends before your final answer. This thread is a T3 subagent, which cannot sleep: work expected to take over an hour belongs in a child thread, launched with `homebased t3 launch --child`",
        ));
    }
    Some(format!(
        "T3: run `homebased wait --next {id}` as a background Bash command with timeout 7200000, pass its task id to t3_background_wait, and end the turn. It exits after the next events, or after {cache} minutes with none, inside the hour-long prompt cache; handle its output and run the command it prints to start it again, until the final event. For work expected to take over an hour, sleep instead: run `homebased wait --long {id}` as an ordinary command and end the turn. It exits at once, and the daemon wakes this thread only with the final event, which lists the progress events it held, or with an alert",
    ))
}

async fn followup(ctx: &Ctx, task: TaskId, options: FollowupOptions) -> Result<ExitCode, AppError> {
    let FollowupOptions {
        message,
        message_file,
        thread,
        name,
        dry_run,
        request_id,
        allow_other_thread,
    } = options;
    let client = Client::new(ctx.home.sock_path());
    let detail = client.get(&format!("/v1/tasks/{task}")).await?;
    let terminal = detail
        .get("status")
        .and_then(Value::as_str)
        .and_then(|status| ProcessStatus::from_storage(status).ok())
        .is_some_and(ProcessStatus::is_terminal);
    if !terminal {
        return Err(followup_unavailable(
            task,
            crate::error::FollowupBlocker::NotTerminal,
        ));
    }
    let FollowupMachines {
        local_machine,
        execution_machine,
        submit_target,
    } = followup_machines(&client, task, &detail).await?;
    if detail.get("availability").and_then(Value::as_str) != Some("available") {
        return Err(AppError::TaskUnavailable {
            task,
            machine: execution_machine,
        });
    }

    let source: TaskFollowupSource = serde_json::from_value(
        client
            .get(&format!("/v1/tasks/{task}/followup-source"))
            .await?,
    )
    .map_err(|error| AppError::Internal {
        message: format!("invalid task followup source: {error}"),
    })?;
    if source.api_version != crate::domain::API_VERSION {
        return Err(AppError::Internal {
            message: "task followup source uses an unsupported API version".into(),
        });
    }
    let resume_thread = detail
        .get("worker_thread")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<ThreadId>().ok())
        .ok_or_else(|| followup_unavailable(task, crate::error::FollowupBlocker::NoWorkerThread))?;

    let origin = SubmitOrigin::capture(&ctx.home)?;
    // inside a worker its own session variables name the worker, not the thread to report to
    let thread = select_thread(thread, origin.default_thread()?)?;
    let name = name.unwrap_or_else(|| followup_name(detail.get("name")));
    let prompt = read_followup_message(message, message_file)?;
    let cwd = detail
        .get("cwd")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Internal {
            message: "task detail has no working directory".into(),
        })?;
    let timeout_secs = detail
        .get("timeout_secs")
        .and_then(Value::as_u64)
        .ok_or_else(|| AppError::Internal {
            message: "task detail has no timeout".into(),
        })?;
    let mut submit_spec = json!({
        "api_version": crate::domain::API_VERSION,
        "thread": thread,
        "name": name,
        "cwd": cwd,
        "machine": submit_target,
        "timeout": format!("{timeout_secs}s"),
        "workload": {
            "type": "agent",
            "agent": source.agent,
            "model": source.model,
            "prompt": prompt,
            "extra_args": source.extra_args,
            "report_trailer": source.report_trailer,
            "resume_thread": resume_thread,
        },
    });
    // a saved Claude session stays resumable only if each follow-up saves its own fork
    if source.persist_session
        && let Some(workload) = submit_spec
            .get_mut("workload")
            .and_then(Value::as_object_mut)
    {
        workload.insert("persist_session".into(), Value::Bool(true));
    }
    if !source.gpu.is_hidden()
        && let Some(object) = submit_spec.as_object_mut()
    {
        object.insert("gpu".into(), json!(source.gpu));
    }
    if local_machine == execution_machine
        && let Some(object) = submit_spec.as_object_mut()
    {
        let _ = object.remove("machine");
    }
    let parsed = spec::parse_spec_value(&submit_spec)?;
    let submission = Submission {
        spec: spec::normalize(&parsed)?,
        after: None,
        machine_wait: None,
        mem_peak: None,
        priority: None,
    };
    submit_normalized(
        ctx,
        &origin,
        submission,
        dry_run,
        request_id,
        allow_other_thread,
    )
    .await
}

fn followup_unavailable(task: TaskId, reason: crate::error::FollowupBlocker) -> AppError {
    AppError::FollowupUnavailable { task, reason }
}

/// `explicit`, else `default`, which the caller picks for its context
pub(super) fn select_thread(
    explicit: Option<ThreadId>,
    default: Option<ThreadId>,
) -> Result<ThreadId, AppError> {
    explicit.or(default).ok_or_else(|| AppError::Usage {
        message:
            "pass --thread or set CODEX_THREAD_ID, CODEX_SESSION_ID, CLAUDE_CODE_SESSION_ID, or ANTIGRAVITY_CONVERSATION_ID"
                .into(),
    })
}

fn followup_name(name: Option<&Value>) -> String {
    let name = name.and_then(Value::as_str).unwrap_or("task");
    format!("follow up: {name}")
        .chars()
        .take(TASK_NAME_MAX_CHARS)
        .collect()
}

fn read_followup_message(
    message: Option<String>,
    message_file: Option<String>,
) -> Result<String, AppError> {
    match (message, message_file) {
        (Some(message), None) => Ok(message),
        (None, Some(path)) => {
            std::fs::read_to_string(&path).map_err(|error| AppError::FileNotFound {
                message: format!("read follow-up message {path}: {error}"),
            })
        }
        _ => Err(AppError::Usage {
            message: "exactly one of --message or --message-file is required".into(),
        }),
    }
}

struct FollowupMachines {
    local_machine: MachineId,
    execution_machine: MachineId,
    submit_target: Option<String>,
}

async fn followup_machines(
    client: &Client,
    task: TaskId,
    detail: &Value,
) -> Result<FollowupMachines, AppError> {
    let origin_machine = detail
        .get("origin_machine")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Usage {
            message: "task detail does not identify its origin machine".into(),
        })?
        .parse::<MachineId>()?;
    let execution_machine = detail
        .get("execution_machine")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Usage {
            message: "task detail does not identify its execution machine".into(),
        })?
        .parse::<MachineId>()?;
    let inventory: MachinesBody = serde_json::from_value(client.get("/v1/fleet/machines").await?)
        .map_err(|error| AppError::Internal {
        message: format!("invalid Fleet machine list: {error}"),
    })?;
    if inventory.local.machine != origin_machine && inventory.local.machine != execution_machine {
        return Err(AppError::FollowupWrongMachine {
            task,
            origin_machine,
            execution_machine,
        });
    }
    let submit_target = if inventory.local.machine == execution_machine {
        None
    } else {
        let peer = inventory
            .machines
            .iter()
            .find(|peer| peer.machine == execution_machine)
            .ok_or_else(|| AppError::MachineNotFound {
                machine: execution_machine.to_string(),
            })?;
        Some(peer.name.to_string())
    };
    Ok(FollowupMachines {
        local_machine: inventory.local.machine,
        execution_machine,
        submit_target,
    })
}

/// Post a submit, retrying a local one with the same request UUID while its outcome is unknown
///
/// The request UUID makes the retry safe: the daemon returns the task an earlier
/// attempt saved instead of creating another. A remote submit returns its
/// unknown outcome at once, because a slow peer can keep it unknown for much longer
async fn post_submit(
    client: &Client,
    body: &Value,
    remote: bool,
    on_retry: impl FnMut(&AppError, Duration),
) -> Result<Value, AppError> {
    let retry = if remote {
        BusyRetry::once()
    } else {
        BusyRetry::cli()
    };
    retry
        .run(retries_local_submit, on_retry, || {
            client.post("/v1/tasks", body)
        })
        .await
}

fn retries_local_submit(error: &AppError) -> bool {
    matches!(
        error,
        AppError::SubmissionOutcomeUnknown { .. } | AppError::DaemonBusy
    )
}

fn schema(ctx: &Ctx) -> Result<ExitCode, AppError> {
    let schema = spec::schema_json()?;
    match ctx.output {
        super::OutputMode::Quiet => println!(
            "{}",
            schema.get("$schema").and_then(Value::as_str).unwrap_or("")
        ),
        _ => {
            println!("{}", serde_json::to_string_pretty(&schema)?);
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn list(
    ctx: &Ctx,
    status: Vec<TaskStatus>,
    thread: Option<ThreadId>,
    limit: Option<usize>,
) -> Result<ExitCode, AppError> {
    let mut path = String::from("/v1/tasks?");
    if !status.is_empty() {
        path.push_str("status=");
        path.push_str(
            &status
                .iter()
                .map(TaskStatus::as_str)
                .collect::<Vec<_>>()
                .join(","),
        );
        path.push('&');
    }
    if let Some(thread) = thread {
        path.push_str("thread=");
        path.push_str(&thread.to_string());
        path.push('&');
    }
    if let Some(limit) = limit {
        path.push_str("limit=");
        path.push_str(&limit.to_string());
    }
    let client = Client::new(ctx.home.sock_path());
    let mut value = client
        .get(path.trim_end_matches('?').trim_end_matches('&'))
        .await?;
    // keep the newest `limit` tasks client-side too when talking to an older daemon
    if let Some(limit) = limit {
        let mut client_truncated = false;
        if let Some(tasks) = value.get_mut("tasks").and_then(Value::as_array_mut)
            && tasks.len() > limit
        {
            let drop_count = tasks.len() - limit;
            tasks.drain(..drop_count);
            client_truncated = true;
        }
        if let Some(obj) = value.as_object_mut() {
            if client_truncated {
                obj.insert("has_more".to_owned(), Value::Bool(true));
            } else {
                obj.entry("has_more".to_owned())
                    .or_insert(Value::Bool(false));
            }
        }
    }
    let has_more = value
        .get("has_more")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match ctx.output {
        super::OutputMode::Quiet => {
            if let Some(tasks) = value.get("tasks").and_then(Value::as_array) {
                for t in tasks {
                    if let Some(id) = t.get("id").and_then(Value::as_str) {
                        println!("{id}");
                    }
                }
            }
        }
        super::OutputMode::Json => ctx.print_json(value)?,
        super::OutputMode::Human => {
            if let Some(tasks) = value.get("tasks").and_then(Value::as_array) {
                for t in tasks {
                    println!(
                        "{}\t{}\t{}\t{}",
                        t.get("id").and_then(Value::as_str).unwrap_or("-"),
                        t.get("status").and_then(Value::as_str).unwrap_or("-"),
                        workload_label(t),
                        t.get("thread").and_then(Value::as_str).unwrap_or("-"),
                    );
                    if let Some(wait) = memory_wait_line(t) {
                        println!("  {wait}");
                    }
                }
            }
            if has_more && let Some(limit) = limit {
                eprintln!(
                    "showing newest {limit} matching tasks; omit --limit or pass a larger --limit to see older tasks"
                );
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn show(ctx: &Ctx, id: TaskId) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let value = client.get(&format!("/v1/tasks/{id}")).await?;
    match ctx.output {
        super::OutputMode::Quiet => println!("{id}"),
        super::OutputMode::Json => ctx.print_json(value)?,
        super::OutputMode::Human => {
            let check = value
                .get("check_timeout")
                .and_then(Value::as_str)
                .unwrap_or("-");
            println!(
                "{id}  {}  {}  check timeout {}",
                value.get("status").and_then(Value::as_str).unwrap_or("-"),
                workload_label(&value),
                check
            );
            if let Some(worker_thread) = value.get("worker_thread").and_then(Value::as_str) {
                println!("  worker thread {worker_thread}");
            }
            print_chain(&value);
            print_dependencies(&value);
            print_waiting_events(&value);
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// The chain of a run of parked work: whether the work runs, waits, or ended
fn print_chain(value: &Value) {
    let Some(chain) = value.get("chain") else {
        return;
    };
    let text = |key: &str| chain.get(key).and_then(Value::as_str).unwrap_or("-");
    let position = format!(
        "run {} of {}",
        chain.get("run").and_then(Value::as_u64).unwrap_or(0),
        chain.get("runs").and_then(Value::as_u64).unwrap_or(0)
    );
    match text("state") {
        "waiting" => {
            let on = chain
                .get("on")
                .and_then(Value::as_array)
                .map(|on| {
                    on.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            println!(
                "  chain {position}: waiting on {on}; continues as {}",
                text("continuation")
            );
        }
        "running" => println!("  chain {position}: running as {}", text("current")),
        state => println!("  chain {position}: {state} {}", text("outcome")),
    }
}

/// One `after` entry for people: `task <id> pending` or `job <id> ended failed`
pub(super) fn dependency_line(dependency: &Value) -> String {
    // a job entry keeps its UUID in `task` and adds `"kind": "job"`
    let kind = dependency
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("task");
    let named = dependency
        .get("task")
        .and_then(Value::as_str)
        .map(|id| format!("{kind} {id}"));
    let state = match dependency.get("outcome").and_then(Value::as_str) {
        Some(outcome) => format!("ended {outcome}"),
        None => "pending".to_owned(),
    };
    format!("{} {state}", named.as_deref().unwrap_or("-"))
}

/// One line per dependency in `after`: pending, or how it ended
fn print_dependencies(value: &Value) {
    if value.get("wait_for_machine").and_then(Value::as_bool) == Some(true) {
        match value.get("coalesce").and_then(Value::as_str) {
            Some(key) => println!("  waits for its machine, coalesce {key}"),
            None => println!("  waits for its machine"),
        }
    }
    if let Some(peak) = value
        .get("mem_peak")
        .and_then(|peak| serde_json::from_value::<MemPeak>(peak.clone()).ok())
    {
        match value.get("priority").and_then(Value::as_str) {
            Some(priority) => println!("  mem peak {peak}, priority {priority}"),
            None => println!("  mem peak {peak}"),
        }
    } else if let Some(priority) = value.get("priority").and_then(Value::as_str) {
        println!("  priority {priority}");
    }
    if let Some(wait) = memory_wait_line(value) {
        println!("  {wait}");
    }
    let Some(after) = value.get("after").and_then(Value::as_array) else {
        return;
    };
    for dependency in after {
        println!("  after {}", dependency_line(dependency));
    }
}

/// Why a held task waits for memory, for people
fn memory_wait_line(task: &Value) -> Option<String> {
    let wire = TaskMemoryWaitWire::deserialize(task).ok()?;
    let wait = Option::<TaskMemoryWait>::try_from(wire).ok()??;
    Some(wait.to_string())
}

/// One line per callback that waits for its origin thread and when the wait ends
fn print_waiting_events(value: &Value) {
    let Some(events) = value.get("waiting_events").and_then(Value::as_array) else {
        return;
    };
    for event in events {
        let field = |name| event.get(name).and_then(Value::as_str).unwrap_or("-");
        println!(
            "  callback seq {} waits for its thread since {}, gives up at {}: {}",
            event.get("seq").and_then(Value::as_u64).unwrap_or(0),
            field("since"),
            field("until"),
            field("reason"),
        );
    }
}

async fn log_cmd(
    ctx: &Ctx,
    id: TaskId,
    tail: Option<usize>,
    offset: Option<u64>,
    limit: Option<usize>,
) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    if let Some(tail) = tail {
        let value = client
            .get(&format!("/v1/tasks/{id}/log?tail={tail}"))
            .await?;
        return print_single_log_page(ctx, value, true);
    }
    if offset.is_some() || limit.is_some() {
        let requested_offset = offset.unwrap_or(0);
        let effective_limit = limit
            .unwrap_or(crate::home::MAX_LOG_CHUNK_BYTES)
            .min(crate::home::MAX_LOG_CHUNK_BYTES);
        let mut query = format!("/v1/tasks/{id}/log/page?offset={requested_offset}");
        if let Some(limit) = limit {
            query.push_str(&format!("&limit={limit}"));
        }
        let value = fetch_log_page(&client, &query).await?;
        validate_log_page(&value, requested_offset, effective_limit)?;
        // preserve exact byte slices when callers concatenate explicit pages
        return print_single_log_page(ctx, value, false);
    }
    if ctx.output == super::OutputMode::Json {
        let value = fetch_log_page(
            &client,
            &format!(
                "/v1/tasks/{id}/log/page?offset=0&limit={}",
                crate::home::MAX_LOG_CHUNK_BYTES
            ),
        )
        .await?;
        validate_log_page(&value, 0, crate::home::MAX_LOG_CHUNK_BYTES)?;
        ctx.print_json(value)?;
        return Ok(ExitCode::SUCCESS);
    }
    // stream full logs in bounded chunks so both daemon and CLI stay O(chunk_size)
    let mut cursor = 0_u64;
    let mut stdout = io::stdout().lock();
    let mut ends_with_newline = false;
    loop {
        let path = format!(
            "/v1/tasks/{id}/log/page?offset={cursor}&limit={}",
            crate::home::MAX_LOG_CHUNK_BYTES
        );
        let value = fetch_log_page(&client, &path).await?;
        let (next, has_more) = validate_log_page(&value, cursor, crate::home::MAX_LOG_CHUNK_BYTES)?;
        let text = value
            .get("log")
            .and_then(Value::as_str)
            .ok_or_else(|| AppError::Internal {
                message: "daemon returned no task log".into(),
            })?;
        if !text.is_empty() {
            stdout.write_all(text.as_bytes())?;
            ends_with_newline = text.ends_with('\n');
        }
        if !has_more {
            break;
        }
        cursor = next;
    }
    if !ends_with_newline {
        stdout.write_all(b"\n")?;
    }
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

/// Request a paged log slice from the dedicated `/log/page` route; an older local daemon
/// has no such route and returns 404 immediately without reading `output.log`
async fn fetch_log_page(client: &Client, path: &str) -> Result<Value, AppError> {
    client.get(path).await.map_err(|error| match error {
        AppError::Internal { ref message } if message.starts_with("http 404 ") => AppError::Usage {
            message: "local daemon is on an older release that does not support paged log reads; restart the daemon after updating, or use --tail".into(),
        },
        other => other,
    })
}

/// Verify required paging metadata, cursor bounds, and text length before writing a page
fn validate_log_page(
    value: &Value,
    expected_offset: u64,
    effective_limit: usize,
) -> Result<(u64, bool), AppError> {
    let text = value
        .get("log")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Internal {
            message: "daemon returned no task log".into(),
        })?;
    let offset = value.get("offset").and_then(Value::as_u64);
    let next_offset = value.get("next_offset").and_then(Value::as_u64);
    let total_bytes = value.get("total_bytes").and_then(Value::as_u64);
    let has_more = value.get("has_more").and_then(Value::as_bool);
    match (offset, next_offset, total_bytes, has_more) {
        (Some(got), Some(next), Some(total), Some(more))
            if crate::home::log_chunk_cursor_valid(
                expected_offset,
                effective_limit,
                got,
                next,
                total,
                more,
                text.len(),
            ) =>
        {
            Ok((next, more))
        }
        (Some(_), Some(_), Some(_), Some(_)) => Err(AppError::Internal {
            message: format!(
                "daemon returned an invalid log page cursor for offset {expected_offset}"
            ),
        }),
        _ => Err(AppError::Usage {
            message: "daemon response is missing log paging fields; restart the daemon after updating, or use --tail".into(),
        }),
    }
}

fn print_single_log_page(
    ctx: &Ctx,
    value: Value,
    ensure_trailing_newline: bool,
) -> Result<ExitCode, AppError> {
    let text = value
        .get("log")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Internal {
            message: "daemon returned no task log".into(),
        })?
        .to_string();
    match ctx.output {
        super::OutputMode::Json => ctx.print_json(value)?,
        _ => {
            let mut stdout = io::stdout().lock();
            stdout.write_all(text.as_bytes())?;
            if ensure_trailing_newline && !text.ends_with('\n') {
                stdout.write_all(b"\n")?;
            }
            stdout.flush()?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn set_priority(ctx: &Ctx, id: TaskId, level: Priority) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let value = client
        .post(
            &format!("/v1/tasks/{id}/priority"),
            &json!({ "priority": level }),
        )
        .await?;
    ctx.print_id(&id.to_string(), &format!("{id} waits at {level}"), value)?;
    Ok(ExitCode::SUCCESS)
}

async fn lower_peak(ctx: &Ctx, id: TaskId, peak: MemPeak) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let value = client
        .post(
            &format!("/v1/tasks/{id}/peak"),
            &json!({ "mem_peak": peak }),
        )
        .await?;
    ctx.print_id(
        &id.to_string(),
        &format!("{id} now has a {peak} peak"),
        value,
    )?;
    Ok(ExitCode::SUCCESS)
}

async fn cancel(ctx: &Ctx, id: TaskId) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let value = client
        .post(&format!("/v1/tasks/{id}/cancel"), &json!({}))
        .await?;
    let message = if value.get("delivery").is_some() {
        format!("cancellation accepted for {id}")
    } else {
        format!("cancelled {id}")
    };
    ctx.print_id(&id.to_string(), &message, value)?;
    Ok(ExitCode::SUCCESS)
}

/// Report arguments as given, before the outcome is built
struct ReportInput {
    outcome: ReportKind,
    summary: Option<String>,
    summary_file: Option<String>,
    on: Vec<DependencyId>,
    notes_file: Option<String>,
}

impl ReportInput {
    /// Read the summary and build the outcome with the data its kind needs
    ///
    /// `resolve` names each `--on` id as a task or a job
    fn read(
        self,
        resolve: impl FnOnce(Vec<DependencyId>) -> Result<WaitTargets, AppError>,
    ) -> Result<(ReportOutcome, String), AppError> {
        let usage = |message: &str| AppError::Usage {
            message: message.into(),
        };
        if self.summary_file.as_deref() == Some("-") && self.notes_file.as_deref() == Some("-") {
            return Err(usage(
                "only one of --summary-file and --notes-file can read stdin",
            ));
        }
        let summary = match (self.summary, self.summary_file) {
            (Some(text), None) => text,
            (None, Some(path)) => read_summary(&path)?,
            _ => {
                return Err(usage(
                    "exactly one of --summary or --summary-file is required",
                ));
            }
        };
        let outcome = match (self.outcome, self.on.is_empty(), self.notes_file) {
            (ReportKind::Waiting, _, None) => {
                return Err(usage(
                    "--outcome waiting requires --notes-file; use `--notes-file -` with a heredoc",
                ));
            }
            (ReportKind::Waiting, _, Some(path)) => {
                let on = resolve(self.on)?;
                let notes = WaitingNotes::new(read_summary(&path)?)
                    .map_err(|error| usage(&error.to_string()))?;
                ReportOutcome::Waiting(WaitingReport { on, notes })
            }
            (_, false, _) | (_, _, Some(_)) => {
                return Err(usage(
                    "--on and --notes-file are only for --outcome waiting",
                ));
            }
            (ReportKind::Succeeded, true, None) => ReportOutcome::Succeeded,
            (ReportKind::Failed, true, None) => ReportOutcome::Failed,
            (ReportKind::Blocked, true, None) => ReportOutcome::Blocked,
        };
        Ok((outcome, summary))
    }
}

fn report(
    ctx: &Ctx,
    id: Option<TaskId>,
    input: ReportInput,
    notify: bool,
) -> Result<ExitCode, AppError> {
    let id = match id {
        Some(id) => id,
        None => std::env::var(crate::run_env::TASK_ID)
            .map_err(|_| AppError::Usage {
                message: "missing --id and HOMEBASED_TASK_ID".into(),
            })?
            .parse()?,
    };
    let store = Store::open(&ctx.home.db_path())?;
    let (outcome, summary) = input.read(|ids| store.wait_targets(ids))?;
    let reports = store.append_report(id, &outcome, &summary, notify)?;
    let seq = reports.last().map_or(0, |r| r.seq);
    let row = store.require_task(id)?;
    let parking = store.parking(id)?;
    let last_event = match (notify, reports.last()) {
        (true, Some(report)) => Some(notify_event(&row, report, ctx.home.task_dir(id))),
        _ => last_event_for_row(&row, &reports, ctx.home.task_dir(id), parking.as_ref()),
    };
    ctx.print_id(
        &seq.to_string(),
        &format!("reported seq={seq}"),
        json!({
            "api_version": crate::domain::API_VERSION,
            "id": id,
            "seq": seq,
            "reports": reports,
            "last_event": last_event,
        }),
    )?;
    Ok(ExitCode::SUCCESS)
}

fn read_summary(path: &str) -> Result<String, AppError> {
    if path == "-" {
        let mut buf = String::new();
        io::stdin().read_to_string(&mut buf)?;
        Ok(buf)
    } else {
        std::fs::read_to_string(path).map_err(|err| AppError::Internal {
            message: format!("read {path}: {err}"),
        })
    }
}

fn workload_label(value: &Value) -> String {
    if let Some(name) = value.get("name").and_then(Value::as_str)
        && !name.is_empty()
    {
        return name.to_string();
    }
    let Some(workload) = value.get("workload") else {
        return "-".into();
    };
    match workload.get("type").and_then(Value::as_str) {
        Some("agent") => {
            let agent = workload.get("agent").and_then(Value::as_str).unwrap_or("?");
            match workload.get("model").and_then(Value::as_str) {
                Some(model) => format!("{agent}/{model}"),
                None => agent.to_string(),
            }
        }
        Some("task") => {
            let Some(command) = workload.get("command").and_then(Value::as_array) else {
                return "task".into();
            };
            let parts: Vec<&str> = command.iter().take(3).filter_map(Value::as_str).collect();
            if command.len() > 3 {
                format!("{}…", parts.join(" "))
            } else {
                parts.join(" ")
            }
        }
        Some("container") => match workload.get("image").and_then(Value::as_str) {
            Some(image) => format!("container {}", image.split('@').next().unwrap_or(image)),
            None => "container".into(),
        },
        _ => "-".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::{retries_local_submit, t3_wait_hint};
    use crate::domain::{TaskId, ThreadId};
    use crate::error::AppError;
    use crate::t3::test_support::{FakeT3Server, Fixture, SESSION_ID, T3_THREAD_ID, live_pid};

    #[test]
    fn t3_wait_hint_names_the_task_only_for_the_owning_claude_session() {
        if which::which("curl").is_err() {
            return;
        }
        let server = FakeT3Server::start(Some(2), vec![]);
        let fixture = Fixture::mapped(Some(&server), live_pid());
        let session: ThreadId = SESSION_ID.parse().unwrap();
        let other = ThreadId(uuid::Uuid::now_v7());

        let hint = t3_wait_hint(&fixture.env, "task-1", session, Some(session), false).unwrap();
        assert!(hint.contains("`homebased wait --next task-1`"), "{hint}");
        assert!(hint.contains("t3_background_wait"));
        assert!(hint.contains("timeout 7200000"), "{hint}");
        assert!(hint.contains("after 55 minutes"), "{hint}");
        // long work sleeps rather than waiting in a background command
        assert!(hint.contains("`homebased wait --long task-1`"), "{hint}");
        assert!(hint.contains("over an hour"), "{hint}");
        assert!(!hint.contains("compact"), "{hint}");
        assert!(!hint.contains("subagent"), "{hint}");

        // a worker parks with `waiting`, and another session cannot wait on the task
        assert_eq!(
            t3_wait_hint(&fixture.env, "task-1", session, Some(session), true),
            None
        );
        assert_eq!(
            t3_wait_hint(&fixture.env, "task-1", session, Some(other), false),
            None
        );
        assert_eq!(
            t3_wait_hint(&fixture.env, "task-1", other, Some(other), false),
            None
        );
    }

    #[test]
    fn t3_wait_hint_sends_a_subagent_s_long_work_to_a_child_thread() {
        if which::which("curl").is_err() {
            return;
        }
        let server = FakeT3Server::start(Some(2), vec![]);
        let fixture = Fixture::empty(Some(&server), live_pid());
        fixture
            .v2_state()
            .thread(T3_THREAD_ID, "Port the renderer", false)
            .native("claudeAgent", SESSION_ID, T3_THREAD_ID)
            .payload(
                T3_THREAD_ID,
                &serde_json::json!({ "lineage": { "parentThreadId": "root", "relationshipToParent": "subagent" } }),
            );
        let session: ThreadId = SESSION_ID.parse().unwrap();

        let hint = t3_wait_hint(&fixture.env, "task-1", session, Some(session), false).unwrap();

        // T3 reports a subagent done when its turn ends, so it cannot sleep
        assert!(
            hint.contains("`homebased wait --next --final-only task-1`"),
            "{hint}"
        );
        assert!(hint.contains("t3_background_wait"), "{hint}");
        assert!(!hint.contains("--long"), "{hint}");
        assert!(hint.contains("`homebased t3 launch --child`"), "{hint}");
    }

    #[test]
    fn local_submit_retries_only_unknown_outcomes() {
        let unknown = AppError::SubmissionOutcomeUnknown {
            request: crate::submission::RequestId::new(),
            task: TaskId::new(),
            message: "busy".into(),
        };
        assert!(retries_local_submit(&unknown));
        assert!(retries_local_submit(&AppError::DaemonBusy));
        assert!(!retries_local_submit(&AppError::Internal {
            message: "boom".into()
        }));
    }

    #[test]
    fn validate_log_page_rejects_mismatched_offset_and_stalled_cursor() {
        use super::validate_log_page;
        use serde_json::json;

        assert_eq!(
            validate_log_page(
                &json!({"log": "0123456789", "offset": 0, "next_offset": 10, "total_bytes": 20, "has_more": true}),
                0,
                64
            )
            .unwrap(),
            (10, true)
        );
        assert_eq!(
            validate_log_page(
                &json!({"log": "", "offset": 10, "next_offset": 10, "total_bytes": 10, "has_more": false}),
                10,
                64
            )
            .unwrap(),
            (10, false)
        );
        // UTF-8 lossy replacement can expand invalid bytes up to 3x
        assert_eq!(
            validate_log_page(
                &json!({"log": "\u{fffd}\u{fffd}", "offset": 0, "next_offset": 2, "total_bytes": 2, "has_more": false}),
                0,
                64
            )
            .unwrap(),
            (2, false)
        );
        // mismatched offset must fail
        assert!(
            validate_log_page(
                &json!({"log": "0123456789", "offset": 0, "next_offset": 10, "total_bytes": 10, "has_more": false}),
                10,
                64
            )
            .is_err()
        );
        // has_more with non-advancing cursor must fail rather than silently truncating
        assert!(
            validate_log_page(
                &json!({"log": "", "offset": 10, "next_offset": 10, "total_bytes": 20, "has_more": true}),
                10,
                64
            )
            .is_err()
        );
        // advancing cursor with empty text or beyond limit must fail rather than skipping bytes
        assert!(
            validate_log_page(
                &json!({"log": "", "offset": 0, "next_offset": 10, "total_bytes": 20, "has_more": true}),
                0,
                64
            )
            .is_err()
        );
        assert!(
            validate_log_page(
                &json!({"log": "a".repeat(80), "offset": 0, "next_offset": 80, "total_bytes": 100, "has_more": true}),
                0,
                64
            )
            .is_err()
        );
        // missing paging fields from an older daemon returns usage error
        let missing =
            validate_log_page(&json!({"log": "hi", "truncated": false}), 0, 64).unwrap_err();
        assert_eq!(missing.code(), "usage");
    }
}
