//! `homebased message` commands.

use std::path::PathBuf;
use std::process::ExitCode;

use chrono::{DateTime, Local, SecondsFormat, Utc};
use clap::{Args, Subcommand};
use uuid::Uuid;

use crate::busy_retry::{BusyRetry, busy};
use crate::client::Client;
use crate::domain::{API_VERSION, ActiveTurn, TaskId, ThreadId};
use crate::error::AppError;
use crate::machine::MachineId;
use crate::message::schedule::{
    ScheduleMessageRequest, ScheduledMessage, ScheduledMessageList, ScheduledMessageResponse,
    ScheduledState, parse_at, parse_in, parse_retry_at,
};
use crate::message::{
    MessageId, MessageSendRequest, MessageSendResponse, MessageSourceSelector, MessageTarget,
    Recipient,
};

use super::{Ctx, OutputMode};

/// Message commands.
#[derive(Debug, Subcommand)]
#[command(after_help = crate::cli::AFTER_HELP)]
pub enum MessageCommand {
    /// Send a direct message to a Claude Code session or Codex thread, now or
    /// at a set time.
    Send(Box<SendFlags>),
    /// List messages this machine's daemon holds for a set time.
    Scheduled {
        /// Include delivered, failed, and cancelled messages.
        #[arg(long)]
        all: bool,
    },
    /// Cancel a scheduled message that was not sent yet.
    Cancel {
        /// UUID the scheduled send printed.
        message_id: MessageId,
    },
}

/// Flags of `homebased message send`
#[derive(Debug, Args)]
pub struct SendFlags {
    /// Destination machine name or UUID. Required with `--thread` or `--cwd`.
    #[arg(long, conflicts_with_all = ["task", "worker", "self_thread"])]
    machine: Option<String>,
    /// Destination thread on `--machine`: a Claude Code session or Codex
    /// thread UUID, or any T3 reference (`thread_<id>`, chip text, a
    /// `t3-thread://` link), which names the session T3 runs for it.
    #[arg(long, alias = "to", conflicts_with_all = ["cwd", "task", "worker"])]
    thread: Option<String>,
    /// Destination working directory on the receiving machine. Selects Codex threads only.
    #[arg(long, conflicts_with_all = ["thread", "task", "worker"])]
    cwd: Option<PathBuf>,
    /// Send to this task's origin thread. Use alone, without `--machine`.
    #[arg(long, conflicts_with_all = ["machine", "thread", "cwd", "worker"])]
    task: Option<TaskId>,
    /// Send to this task's running worker. Use alone, without `--machine`.
    ///
    /// Running Claude workers only. The worker reads the message at its next
    /// turn boundary; a message sent after its final turn is never read.
    #[arg(long, conflicts_with_all = ["machine", "thread", "cwd", "task", "self_thread"])]
    worker: Option<TaskId>,
    /// Send to your own thread: a reminder that starts a turn later.
    /// Needs `--at` or `--in`.
    ///
    /// In T3 this is the T3 thread, so a new session T3 starts for it in
    /// the meantime still gets the message.
    #[arg(
        long = "self",
        conflicts_with_all = ["machine", "thread", "cwd", "task", "worker"]
    )]
    self_thread: bool,
    /// Send at this time instead of now: RFC 3339, a local
    /// `YYYY-MM-DD HH:MM`, or a local time such as `16:30` or `4:30pm`,
    /// which means its next occurrence.
    ///
    /// This machine's daemon holds the message and sends it then, looking
    /// the destination up at that time. If this machine is off at that
    /// time, it goes out once the daemon is back. With `--message-id`, a
    /// time that has passed is allowed, so a retry can name the time the
    /// first attempt asked for.
    #[arg(long, conflicts_with = "in_")]
    at: Option<String>,
    /// Send after this long instead of now, such as `20m` or `2h30m`.
    #[arg(long = "in", conflicts_with = "at")]
    in_: Option<String>,
    /// Message text.
    #[arg(long, required = true)]
    message: String,
    /// Stable UUID for an explicit retry after an unknown outcome.
    #[arg(long)]
    message_id: Option<MessageId>,
    /// UUID of the message this one answers.
    #[arg(long)]
    reply_to: Option<MessageId>,
    /// Shared conversation UUID. Defaults to the message UUID.
    #[arg(long)]
    conversation: Option<Uuid>,
    /// Deliver into the recipient's running turn instead of after it.
    ///
    /// By default a message to a busy thread waits until its turn ends.
    /// Steer only when the recipient must read it before that turn ends:
    /// a stop or a correction to the work in progress, or an answer the
    /// turn is blocked on. A `--worker` message always steers.
    #[arg(long)]
    steer: bool,
    /// Explicit source thread UUID. Overrides source environment variables.
    #[arg(long, conflicts_with = "source_task")]
    source_thread: Option<ThreadId>,
    /// Explicit source task UUID. Overrides source environment variables.
    #[arg(long, conflicts_with = "source_thread")]
    source_task: Option<TaskId>,
}

/// When a send happens, as the caller asked
enum When {
    Now,
    At(DateTime<Utc>),
}

struct SendArgs {
    machine: Option<String>,
    thread: Option<String>,
    cwd: Option<PathBuf>,
    task: Option<TaskId>,
    worker: Option<TaskId>,
    self_thread: bool,
    when: When,
    body: String,
    message_id: Option<MessageId>,
    reply_to: Option<MessageId>,
    conversation: Option<Uuid>,
    active_turn: ActiveTurn,
    source_thread: Option<ThreadId>,
    source_task: Option<TaskId>,
}

/// Run one message command.
pub async fn run(ctx: &Ctx, command: MessageCommand) -> Result<ExitCode, AppError> {
    match command {
        MessageCommand::Send(flags) => {
            let SendFlags {
                machine,
                thread,
                cwd,
                task,
                worker,
                self_thread,
                at,
                in_,
                message,
                message_id,
                reply_to,
                conversation,
                steer,
                source_thread,
                source_task,
            } = *flags;
            let when = when(at.as_deref(), in_.as_deref(), message_id.is_some())?;
            send(
                ctx,
                SendArgs {
                    machine,
                    thread,
                    cwd,
                    task,
                    worker,
                    self_thread,
                    when,
                    body: message,
                    message_id,
                    reply_to,
                    conversation,
                    active_turn: if steer {
                        ActiveTurn::Steer
                    } else {
                        ActiveTurn::Queue
                    },
                    source_thread,
                    source_task,
                },
            )
            .await
        }
        MessageCommand::Scheduled { all } => scheduled(ctx, all).await,
        MessageCommand::Cancel { message_id } => cancel(ctx, message_id).await,
    }
}

/// When to send; `retry` is an explicit retry under `--message-id`, whose
/// `--at` may have passed while the daemon was busy
fn when(at: Option<&str>, in_: Option<&str>, retry: bool) -> Result<When, AppError> {
    match (at, in_) {
        (None, None) => Ok(When::Now),
        (Some(at), None) if retry => Ok(When::At(parse_retry_at(at, &Local::now())?)),
        (Some(at), None) => Ok(When::At(parse_at(at, &Local::now())?)),
        (None, Some(after)) => Ok(When::At(parse_in(after, Utc::now())?)),
        (Some(_), Some(_)) => Err(AppError::Usage {
            message: "use only one of --at or --in".into(),
        }),
    }
}

async fn send(ctx: &Ctx, args: SendArgs) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    // the daemon looks the reference up once it has checked the message UUID,
    // so a retry keeps the thread the first attempt reached
    if args.machine.is_none() && args.thread.is_some() {
        return Err(AppError::Usage {
            message: "--thread needs --machine, the machine that runs the thread".into(),
        });
    }
    let target = target(Destination {
        machine: args.machine,
        thread: args.thread,
        cwd: args.cwd,
        task: args.task,
        worker: args.worker,
        self_thread: args.self_thread,
    })?;
    if matches!(target, MessageTarget::Caller { .. }) && matches!(args.when, When::Now) {
        return Err(AppError::Usage {
            message: "--self needs --at or --in".into(),
        });
    }
    let source = source(args.source_thread, args.source_task)?;
    let message_id = args.message_id.unwrap_or_default();
    let request = MessageSendRequest {
        api_version: API_VERSION,
        message_id,
        target,
        source,
        body: args.body,
        reply_to: args.reply_to,
        conversation_id: conversation_id(args.conversation, message_id),
        active_turn: args.active_turn,
    };
    request.validate()?;

    if let When::At(deliver_at) = args.when {
        return schedule(ctx, &client, request, deliver_at).await;
    }
    let retry = BusyRetry::cli();
    let response: MessageSendResponse = retry
        .run(busy, ctx.retry_notice(), || {
            client.post_json("/v1/messages/send", &request)
        })
        .await
        .map_err(|error| still_busy(error, &retry, request.message_id, None))?;
    validate_response(&request, &response)?;

    let value = serde_json::to_value(&response)?;
    let human = format!(
        "sent {} to machine {} thread {}",
        response.message_id, response.destination_machine, response.destination_thread
    );
    match ctx.output {
        OutputMode::Quiet => println!("{}", response.message_id),
        OutputMode::Json => ctx.print_json(value)?,
        OutputMode::Human => println!("{human}"),
    }
    Ok(ExitCode::SUCCESS)
}

/// Destination flags as the caller passed them
#[derive(Default)]
struct Destination {
    machine: Option<String>,
    thread: Option<String>,
    cwd: Option<PathBuf>,
    task: Option<TaskId>,
    worker: Option<TaskId>,
    self_thread: bool,
}

fn target(destination: Destination) -> Result<MessageTarget, AppError> {
    let Destination {
        machine,
        thread,
        cwd,
        task,
        worker,
        self_thread,
    } = destination;
    if self_thread {
        if machine.is_some()
            || thread.is_some()
            || cwd.is_some()
            || task.is_some()
            || worker.is_some()
        {
            return Err(AppError::Usage {
                message: "use --self alone, without another destination".into(),
            });
        }
        let caller = crate::thread_ref::Caller::from_env()?;
        if caller.selector().is_none() {
            return Err(AppError::Usage {
                message: format!(
                    "--self needs {} or a session variable such as CLAUDE_CODE_SESSION_ID or CODEX_THREAD_ID",
                    crate::thread_ref::T3_THREAD_ENV
                ),
            });
        }
        // `--self` always sends later, after the caller's turn
        if let Some(session) = caller.session {
            crate::callback::destination::refuse_waitless_subagent(
                &crate::t3::T3Env::from_env().userdata(),
                session,
            )?;
        }
        return Ok(MessageTarget::Caller { caller });
    }
    match (machine, thread, cwd, task, worker) {
        (None, None, None, Some(task), None) => Ok(MessageTarget::Task { task }),
        (None, None, None, None, Some(task)) => Ok(MessageTarget::Worker { task }),
        (Some(machine), Some(reference), None, None, None) => {
            Ok(MessageTarget::Reference {
                machine,
                reference,
                // a chip needs only the T3 thread, and a malformed session
                // variable must not stop a send that never reads it
                carried_by: crate::thread_ref::Caller::t3_thread_from_env(),
            })
        }
        (Some(machine), None, Some(cwd), None, None) => Ok(MessageTarget::Machine {
            machine,
            recipient: Recipient::Cwd { cwd },
        }),
        _ => Err(AppError::Usage {
            message: "use --task or --worker alone, or use --machine with exactly one of --thread or --cwd"
                .into(),
        }),
    }
}

fn source(
    source_thread: Option<ThreadId>,
    source_task: Option<TaskId>,
) -> Result<MessageSourceSelector, AppError> {
    match (source_thread, source_task) {
        (Some(thread), None) => return Ok(MessageSourceSelector::Thread { thread }),
        (None, Some(task)) => return Ok(MessageSourceSelector::Task { task }),
        (Some(_), Some(_)) => {
            return Err(AppError::Usage {
                message: "use only one of --source-thread or --source-task".into(),
            });
        }
        (None, None) => {}
    }

    if let Some(value) = std::env::var_os(crate::run_env::TASK_ID) {
        let value = value.to_str().ok_or_else(|| AppError::Usage {
            message: "HOMEBASED_TASK_ID must be a UUID".into(),
        })?;
        let task = value.parse().map_err(|error: AppError| AppError::Usage {
            message: format!("HOMEBASED_TASK_ID must be a task UUID: {error}"),
        })?;
        return Ok(MessageSourceSelector::Task { task });
    }

    if let Some(thread) = crate::t3::session_thread_from_env()? {
        return Ok(MessageSourceSelector::Thread { thread });
    }

    Err(AppError::Usage {
        message: "set HOMEBASED_TASK_ID, CODEX_THREAD_ID, CODEX_SESSION_ID, CLAUDE_CODE_SESSION_ID, ANTIGRAVITY_CONVERSATION_ID, or T3CODE_THREAD_ID, or pass an explicit source flag".into(),
    })
}

fn validate_response(
    request: &MessageSendRequest,
    response: &MessageSendResponse,
) -> Result<(), AppError> {
    let expected_machine = match &request.target {
        MessageTarget::Machine { machine, .. } | MessageTarget::Reference { machine, .. } => {
            machine.parse::<MachineId>().ok()
        }
        MessageTarget::Caller { .. }
        | MessageTarget::Task { .. }
        | MessageTarget::Worker { .. } => None,
    };
    let expected_thread = match &request.target {
        MessageTarget::Machine {
            recipient: Recipient::Thread { thread },
            ..
        } => Some(*thread),
        _ => None,
    };
    if response.api_version != API_VERSION
        || response.message_id != request.message_id
        || response.destination_machine.as_uuid().is_nil()
        || response.destination_thread.0.is_nil()
        || !response.destination_cwd.is_absolute()
        || response.receipt.api_version != API_VERSION
        || response.receipt.protocol_version == 0
        || response.receipt.message_id != response.message_id
        || response.receipt.destination_thread != response.destination_thread
        || response.receipt.destination_cwd != response.destination_cwd
        || expected_machine.is_some_and(|machine| machine != response.destination_machine)
        || expected_thread.is_some_and(|thread| thread != response.destination_thread)
    {
        return Err(AppError::Internal {
            message: "message sender returned a receipt that does not match the request".into(),
        });
    }
    if let MessageTarget::Machine {
        recipient: Recipient::Cwd { cwd },
        ..
    } = &request.target
        && cwd.is_absolute()
        && cwd != &response.destination_cwd
    {
        return Err(AppError::Internal {
            message: "message sender returned a different working directory".into(),
        });
    }
    Ok(())
}

async fn schedule(
    ctx: &Ctx,
    client: &Client,
    request: MessageSendRequest,
    deliver_at: DateTime<Utc>,
) -> Result<ExitCode, AppError> {
    let body = ScheduleMessageRequest {
        api_version: API_VERSION,
        deliver_at,
        request,
    };
    // the time is fixed before the first attempt, so a retry of `--in` asks
    // for the same message rather than a later one
    let retry = BusyRetry::cli();
    let response: ScheduledMessageResponse = retry
        .run(busy, ctx.retry_notice(), || {
            client.post_json("/v1/messages/schedule", &body)
        })
        .await
        .map_err(|error| still_busy(error, &retry, body.request.message_id, Some(deliver_at)))?;
    if response.api_version != API_VERSION || !response.message.same_request(&body) {
        return Err(AppError::Internal {
            message: "the daemon saved a scheduled message that does not match the request".into(),
        });
    }
    let message = &response.message;
    match ctx.output {
        OutputMode::Quiet => println!("{}", message.id()),
        OutputMode::Json => ctx.print_json(serde_json::to_value(&response)?)?,
        OutputMode::Human => println!(
            "scheduled {} for {} ({}); cancel with `homebased message cancel {}`",
            message.id(),
            local_time(message.deliver_at),
            describe_target(&message.request.target),
            message.id()
        ),
    }
    Ok(ExitCode::SUCCESS)
}

/// The error for a send or schedule the daemon stayed busy through, naming
/// the message UUID that an explicit retry must reuse, since the daemon may
/// still finish an earlier attempt
fn still_busy(
    error: AppError,
    retry: &BusyRetry,
    id: MessageId,
    deliver_at: Option<DateTime<Utc>>,
) -> AppError {
    if !busy(&error) {
        return error;
    }
    let again = match deliver_at {
        Some(at) => format!(
            "--message-id {id} --at {}",
            at.to_rfc3339_opts(SecondsFormat::Millis, true)
        ),
        None => format!("--message-id {id}"),
    };
    AppError::MessageDeliveryFailed {
        id,
        message: format!(
            "the daemon stayed busy through {} attempts and may still finish one; retry with {again}",
            retry.attempts()
        ),
    }
}

async fn scheduled(ctx: &Ctx, all: bool) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let path = if all {
        "/v1/messages/scheduled?all=true"
    } else {
        "/v1/messages/scheduled"
    };
    let value = client.get(path).await?;
    let list: ScheduledMessageList =
        serde_json::from_value(value).map_err(|error| AppError::Internal {
            message: format!("invalid daemon response: {error}"),
        })?;
    match ctx.output {
        OutputMode::Json => ctx.print_json(serde_json::to_value(&list)?)?,
        OutputMode::Quiet => {
            for message in &list.messages {
                println!("{}", message.id());
            }
        }
        OutputMode::Human => {
            if list.messages.is_empty() {
                println!("no scheduled messages");
            }
            for message in &list.messages {
                println!("{}", scheduled_line(message));
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn cancel(ctx: &Ctx, id: MessageId) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let response: ScheduledMessageResponse = client
        .post_json(
            &format!("/v1/messages/scheduled/{id}/cancel"),
            &serde_json::json!({}),
        )
        .await?;
    match ctx.output {
        OutputMode::Quiet => println!("{}", response.message.id()),
        OutputMode::Json => ctx.print_json(serde_json::to_value(&response)?)?,
        OutputMode::Human => println!("cancelled {id}"),
    }
    Ok(ExitCode::SUCCESS)
}

/// One human line for a scheduled message: id, state, time, destination, and
/// the start of its body
fn scheduled_line(message: &ScheduledMessage) -> String {
    let state = match &message.state {
        ScheduledState::Waiting {
            failed_attempts: 0, ..
        } => "waiting".to_owned(),
        ScheduledState::Waiting {
            next_attempt_at,
            last_error,
            ..
        } => format!(
            "retrying at {}{}",
            local_time(*next_attempt_at),
            last_error
                .as_ref()
                .map(|error| format!(" after {}", error.code))
                .unwrap_or_default()
        ),
        ScheduledState::Failed { error, .. } => format!("failed: {}", error.message),
        other => other.name().to_owned(),
    };
    let mut preview: String = message.request.body.chars().take(60).collect();
    if preview.len() < message.request.body.len() {
        preview.push('…');
    }
    format!(
        "{}  {}  {}  {}  {:?}",
        message.id(),
        local_time(message.deliver_at),
        describe_target(&message.request.target),
        state,
        preview.replace('\n', " ")
    )
}

fn local_time(at: DateTime<Utc>) -> String {
    at.with_timezone(&Local)
        .format("%a %b %-d %-I:%M %p (UTC%:z)")
        .to_string()
}

fn describe_target(target: &MessageTarget) -> String {
    match target {
        MessageTarget::Machine {
            machine,
            recipient: Recipient::Thread { thread },
        } => format!("to {thread} on {machine}"),
        MessageTarget::Machine {
            machine,
            recipient: Recipient::Cwd { cwd },
        } => format!("to the Codex thread in {} on {machine}", cwd.display()),
        MessageTarget::Reference {
            machine, reference, ..
        } => format!("to {reference} on {machine}"),
        MessageTarget::Caller { .. } => "to this thread".to_owned(),
        MessageTarget::Task { task } => format!("to the origin of task {task}"),
        MessageTarget::Worker { task } => format!("to the worker of task {task}"),
    }
}

fn conversation_id(conversation: Option<Uuid>, message_id: MessageId) -> Uuid {
    conversation.unwrap_or_else(|| message_id.as_uuid())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use super::*;
    use serde_json::json;

    #[test]
    fn target_requires_one_complete_destination_form() {
        let task = TaskId::new();
        assert!(matches!(
            target(Destination {
                task: Some(task),
                ..Destination::default()
            }),
            Ok(MessageTarget::Task { task: found }) if found == task
        ));
        assert!(matches!(
            target(Destination {
                worker: Some(task),
                ..Destination::default()
            }),
            Ok(MessageTarget::Worker { task: found }) if found == task
        ));
        assert!(
            target(Destination {
                task: Some(task),
                worker: Some(task),
                ..Destination::default()
            })
            .is_err()
        );
        assert!(
            target(Destination {
                machine: Some("code".into()),
                worker: Some(task),
                ..Destination::default()
            })
            .is_err()
        );
        assert!(
            target(Destination {
                machine: Some("code".into()),
                ..Destination::default()
            })
            .is_err()
        );
        assert!(
            target(Destination {
                thread: Some(Uuid::now_v7().to_string()),
                ..Destination::default()
            })
            .is_err()
        );
        assert!(
            target(Destination {
                machine: Some("code".into()),
                thread: Some(Uuid::now_v7().to_string()),
                cwd: Some(PathBuf::from("~/repo")),
                ..Destination::default()
            })
            .is_err()
        );
    }

    #[test]
    fn response_requires_a_versioned_receipt_for_the_selected_thread() {
        let message_id = MessageId::new();
        let machine = MachineId::new();
        let thread = ThreadId(Uuid::now_v7());
        let request = MessageSendRequest {
            api_version: API_VERSION,
            message_id,
            target: MessageTarget::Machine {
                machine: machine.to_string(),
                recipient: Recipient::Thread { thread },
            },
            source: MessageSourceSelector::Thread {
                thread: ThreadId(Uuid::now_v7()),
            },
            body: "Review this change".into(),
            reply_to: None,
            conversation_id: message_id.as_uuid(),
            active_turn: ActiveTurn::Queue,
        };
        let value = json!({
            "api_version": API_VERSION,
            "message_id": message_id,
            "destination_machine": machine,
            "destination_thread": thread,
            "destination_cwd": "/repo",
            "receipt": {
                "api_version": API_VERSION,
                "protocol_version": 1,
                "message_id": message_id,
                "destination_thread": thread,
                "destination_cwd": "/repo",
                "delivered_at": chrono::Utc::now(),
            }
        });
        let response: MessageSendResponse = serde_json::from_value(value).unwrap();
        assert!(validate_response(&request, &response).is_ok());

        let mut changed = response.clone();
        changed.destination_thread = ThreadId(Uuid::now_v7());
        assert!(validate_response(&request, &changed).is_err());

        let mut changed = response;
        changed.destination_machine = MachineId::new();
        assert!(validate_response(&request, &changed).is_err());
    }

    #[test]
    fn omitted_conversation_is_stable_for_an_explicit_message_id_retry() {
        let message_id = MessageId::new();
        let first = conversation_id(None, message_id);
        let retry = conversation_id(None, message_id);
        assert_eq!(first, retry);
        assert_eq!(first, message_id.as_uuid());
    }
}
