//! `homebased wait`

use std::io::Write;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Args;
use uuid::Uuid;

use crate::callback::destination::ThreadDestination;
use crate::cli::Ctx;
use crate::client::{Client, LineStream};
use crate::domain::ThreadId;
use crate::error::AppError;
use crate::t3::{ProviderThread, T3Env};
use crate::task_wait::{
    SLEEP_ROUTE, SleepRequest, SleepResponse, WAIT_ACK_ROUTE, WAIT_ROUTE, WaitAck, WaitFrame,
    WaitIds, WaitKey, WaitKeys, WaitRequest, WaitSet, WaiterId, wakes_final_only,
};
use crate::thread_ref::Caller;
use crate::thread_watch::line_ends_watch;

use super::task::{is_t3_claude_caller, select_thread};

// a daemon update restarts the socket within seconds; a longer outage is a failure
const RECONNECT_BUDGET: Duration = Duration::from_secs(5 * 60);

const BACKOFF_START: Duration = Duration::from_millis(250);
const BACKOFF_CAP: Duration = Duration::from_secs(5);

// the daemon pings every few seconds, so a longer silence means a stuck stream
const IDLE_LIMIT: Duration = Duration::from_secs(30);

// an ack that takes longer is dropped; the daemon then delivers the event normally
const ACK_TIMEOUT: Duration = Duration::from_secs(3);

// a stream that stayed up this long was healthy, so a later outage starts a fresh budget
const HEALTHY_AFTER: Duration = Duration::from_secs(10);

// with `--next`, events the daemon already holds arrive back to back, so a
// short pause after the first one gathers them into one wake of the agent
const NEXT_GATHER: Duration = Duration::from_secs(1);

/// How long a `--next` wait of a T3-owned Claude session runs with no event
///
/// T3 sessions cache their prompt for an hour. A wake-up inside that hour reads
/// a warm cache, while one after it rewrites the whole context, about $0.90 of
/// Opus input at 150K tokens, and starting the wait again costs about $0.13
pub(super) const CACHE_LIMIT: Duration = Duration::from_secs(55 * 60);

/// How long a `--long` wait of a T3 subagent runs with no event, under Claude
/// Code's 2-hour Bash timeout so the wait exits on its own first
///
/// T3 reports a subagent's task to its parent when its turn ends, so such a
/// thread cannot sleep, and waits in the turn instead
const LONG_LIMIT: Duration = Duration::from_secs(115 * 60);

/// Arguments of `homebased wait`
#[derive(Debug, Args)]
pub struct WaitArgs {
    /// Full task, GPU queue job, or thread watch UUIDs, 1 to 16
    #[arg(value_name = "ID", required = true)]
    ids: Vec<Uuid>,
    /// Thread that submitted the tasks and jobs or made the watches. Defaults
    /// to the session environment.
    #[arg(long)]
    thread: Option<ThreadId>,
    /// Exit 0 once the next events are printed, for a background command that
    /// reports only when it exits
    #[arg(long)]
    next: bool,
    /// With --next, exit only on an event that ends a target, or any watch
    /// event. Interim events are still printed and confirmed as they arrive
    #[arg(long, requires = "next")]
    final_only: bool,
    /// Exit 0 after this long with no event that wakes it, such as 30m. A
    /// Claude session that a T3 thread owns defaults to 55m, inside its
    /// hour-long prompt cache; elsewhere the wait has no limit
    #[arg(long, value_parser = humantime::parse_duration)]
    timeout: Option<Duration>,
    /// For work expected to take over an hour: hold the targets and exit at
    /// once, so the turn can end. The daemon then wakes this thread only with
    /// each target's final event, which lists the progress events it held, or
    /// with an alert. A Claude T3 subagent, which T3 reports done when its
    /// turn ends, waits up to 115m instead; a Codex or Antigravity one is
    /// refused
    #[arg(long, conflicts_with = "timeout")]
    long: bool,
}

/// What `--long` does for the calling thread
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LongWait {
    /// Hold the targets and exit, so the turn ends and the daemon wakes the
    /// thread for a final event or an alert
    Sleep,
    /// Wait in the turn for up to [`LONG_LIMIT`], as a Claude T3 subagent must
    Bounded,
}

impl LongWait {
    /// How `--long` waits for the caller, the session `thread`
    ///
    /// # Errors
    ///
    /// Refuses a homebased worker, whose run ends with its turn, and a Codex
    /// or Antigravity T3 subagent, which cannot wait in the turn
    fn of(thread: ThreadId) -> Result<Self, AppError> {
        Self::decide(
            &T3Env::from_env(),
            thread,
            std::env::var_os("HOMEBASED_TASK_ID").is_some(),
            Caller::t3_thread_from_env(),
        )
    }

    /// [`Self::of`] for a caller that is a homebased worker when `worker`,
    /// and that T3 runs as `t3_thread` when its environment says so
    fn decide(
        env: &T3Env,
        thread: ThreadId,
        worker: bool,
        t3_thread: Option<String>,
    ) -> Result<Self, AppError> {
        if worker {
            return Err(AppError::Usage {
                message: "--long ends the turn, which ends a homebased worker's run; park with `homebased task report --outcome waiting --on <id>` instead".into(),
            });
        }
        // neither provider can keep a wait running, so a subagent of theirs
        // could only end its turn, and T3 would report it to its parent first
        for (session, destination) in [
            (
                ProviderThread::Codex(thread),
                ThreadDestination::CodexThread,
            ),
            (
                ProviderThread::Antigravity(thread),
                ThreadDestination::AntigravitySession,
            ),
        ] {
            if crate::t3::runs_delegated_session(&env.userdata(), session) == Ok(true) {
                return Err(AppError::SubagentCannotWait {
                    thread,
                    destination,
                });
            }
        }
        let t3_thread = t3_thread.or_else(|| crate::t3::owning_thread(env, thread));
        let subagent =
            t3_thread.is_some_and(|t3_thread| crate::t3::runs_delegated_task(env, &t3_thread));
        Ok(if subagent { Self::Bounded } else { Self::Sleep })
    }
}

/// When a `--next` wait exits
#[derive(Debug, Clone, Copy)]
enum Wake {
    /// After any event
    Any,
    /// After an event that ends a target, or any watch event
    FinalOnly,
}

impl Wake {
    fn by(self, frame: &WaitFrame) -> bool {
        match self {
            // connection frames carry no event for the agent to read
            Self::Any => matches!(
                frame,
                WaitFrame::Event { .. } | WaitFrame::JobEvent { .. } | WaitFrame::WatchEvent { .. }
            ),
            Self::FinalOnly => wakes_final_only(frame),
        }
    }
}

/// What the wait follows
enum Targets {
    /// Ids the daemon has not yet said are tasks, jobs, or watches
    Named(WaitIds),
    /// Typed targets the daemon resolved, followed from then on
    Resolved(WaitSet),
}

impl Targets {
    fn request(&self, thread: ThreadId) -> WaitRequest {
        match self {
            Self::Named(ids) => WaitRequest::resolve(thread, ids),
            Self::Resolved(set) => WaitRequest::new(thread, set),
        }
    }

    /// Adopt what the daemon resolved the named ids to
    ///
    /// Only the first `Open` frame after the ids were named carries the
    /// resolution; once resolved, reconnects name typed targets and later
    /// frames change nothing
    fn adopt(&mut self, resolved: Option<Vec<WaitKey>>) -> Result<(), AppError> {
        let Self::Named(ids) = self else {
            return Ok(());
        };
        let internal = |message: String| AppError::Internal { message };
        let keys = resolved
            .ok_or_else(|| internal("the daemon did not say what each wait id names".into()))?;
        if !keys
            .iter()
            .map(|key| key.uuid())
            .eq(ids.ids().iter().copied())
        {
            return Err(internal(
                "the daemon resolved other ids than the ones named".into(),
            ));
        }
        let keys = WaitKeys::new(keys).map_err(|error| internal(error.to_string()))?;
        *self = Self::Resolved(WaitSet::new(&keys));
        Ok(())
    }

    fn set(&mut self) -> Result<&mut WaitSet, AppError> {
        match self {
            Self::Resolved(set) => Ok(set),
            Self::Named(_) => Err(AppError::Internal {
                message: "the daemon sent an event before it resolved the wait ids".into(),
            }),
        }
    }
}

impl Targets {
    /// Ids still to wait on, which is what a new wait names
    fn pending(&self) -> Vec<Uuid> {
        match self {
            Self::Named(ids) => ids.ids().to_vec(),
            Self::Resolved(set) => set.pending().iter().map(|key| key.uuid()).collect(),
        }
    }
}

/// How one connection to the daemon ended
enum StreamEnd {
    /// Every target reached its final outcome
    Done,
    /// The wait reached its limit with no event that wakes it
    Limit,
    /// The daemon is restarting
    Restart,
    /// The connection broke or went quiet
    Lost(String),
}

/// Run `homebased wait`
pub(super) async fn wait(ctx: &Ctx, args: WaitArgs) -> Result<ExitCode, AppError> {
    let ids = WaitIds::new(args.ids.clone()).map_err(|error| AppError::Usage {
        message: error.to_string(),
    })?;
    let thread = select_thread(args.thread, crate::domain::session_thread()?)?;
    let client = Client::new(ctx.home.sock_path());
    if args.long {
        match LongWait::of(thread)? {
            LongWait::Sleep => return sleep(&client, thread, &ids).await,
            LongWait::Bounded => eprintln!(
                "homebased wait: --long cannot sleep in a T3 subagent, which T3 reports done to its parent when the turn ends, so this waits up to {} minutes. Long work belongs in a child thread (`homebased t3 launch --child`), not a T3 subagent",
                LONG_LIMIT.as_secs() / 60
            ),
        }
    }
    let limit = limit(&args, thread);
    let deadline = limit.map(|limit| Instant::now() + limit);
    let mut targets = Targets::Named(ids);
    let next = args.next.then_some(if args.final_only {
        Wake::FinalOnly
    } else {
        Wake::Any
    });
    let mut outage: Option<Instant> = None;
    let mut backoff = BACKOFF_START;
    loop {
        let started = Instant::now();
        let mut seen = Seen::default();
        let end = match open(&client, &targets.request(thread)).await {
            Ok(mut stream) => {
                follow(
                    &client,
                    &mut stream,
                    &mut targets,
                    &mut seen,
                    next,
                    deadline,
                )
                .await?
            }
            Err(error) if is_outage(&error) => StreamEnd::Lost(error.to_string()),
            Err(error) => return Err(error),
        };
        let printed = seen.printed;
        // the agent has events to read, and reconnecting would only delay them
        if next.is_some() && seen.woke {
            return Ok(ExitCode::SUCCESS);
        }
        let reason = match end {
            StreamEnd::Done => return Ok(ExitCode::SUCCESS),
            StreamEnd::Limit => return Ok(reached_limit(&args, &targets, limit)),
            StreamEnd::Restart => "the daemon is restarting".to_owned(),
            StreamEnd::Lost(reason) => reason,
        };
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(reached_limit(&args, &targets, limit));
        }

        if printed || started.elapsed() >= HEALTHY_AFTER {
            outage = None;
            backoff = BACKOFF_START;
        }
        let since = *outage.get_or_insert_with(Instant::now);
        if since.elapsed() >= RECONNECT_BUDGET {
            return Err(AppError::DaemonUnavailable {
                message: format!(
                    "gave up waiting after {}s without the daemon: {reason}",
                    RECONNECT_BUDGET.as_secs()
                ),
            });
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_CAP);
    }
}

/// How long the wait may run with no event that wakes it, `None` for no limit
///
/// Only a T3 subagent reaches here with `--long`
fn limit(args: &WaitArgs, thread: ThreadId) -> Option<Duration> {
    if let Some(timeout) = args.timeout {
        return Some(timeout);
    }
    if args.long {
        return Some(LONG_LIMIT);
    }
    is_t3_claude_caller(thread).then_some(CACHE_LIMIT)
}

/// Hold `ids` for `thread` and exit, saying on stderr what each one became
///
/// Only event lines go to stdout, and nothing here is one
async fn sleep(client: &Client, thread: ThreadId, ids: &WaitIds) -> Result<ExitCode, AppError> {
    let request = SleepRequest::new(thread, ids);
    let response: SleepResponse = client.post_json(SLEEP_ROUTE, &request).await?;
    for target in &response.targets {
        eprintln!("homebased wait: {}: {}", target.target, target.outcome);
    }
    if response.holds_any() {
        eprintln!(
            "homebased wait: end the turn now. The daemon wakes this thread with each held target's final event, which lists the progress events it held under `held_events`, or with an alert: JOB_ATTENTION, JOB_BLOCKED, TASK_CHECK_DUE, TASK_MEMORY_REVIEW, JOB_CHECK_DUE, or the first JOB_GPU_IDLE of an idle episode. After an alert the hold stays, so end the turn again without starting another wait"
        );
    } else {
        eprintln!("homebased wait: every target already ended, so nothing is held");
    }
    Ok(ExitCode::SUCCESS)
}

/// End a wait that reached its limit, telling the agent on stderr how to wait again
///
/// Only event lines go to stdout, and this is not one
fn reached_limit(args: &WaitArgs, targets: &Targets, limit: Option<Duration>) -> ExitCode {
    let waited = limit.map_or_else(String::new, |limit| {
        format!(" after {}", humantime::format_duration(limit))
    });
    eprintln!(
        "homebased wait: stopped{waited} with no event that ends the wait; start it again with `{}`",
        again(args, &targets.pending())
    );
    ExitCode::SUCCESS
}

/// The command that starts the same wait again on `pending`
fn again(args: &WaitArgs, pending: &[Uuid]) -> String {
    let mut words = vec!["homebased wait".to_owned()];
    if args.next {
        words.push("--next".into());
    }
    if args.final_only {
        words.push("--final-only".into());
    }
    if args.long {
        words.push("--long".into());
    }
    if let Some(timeout) = args.timeout {
        // whole seconds stay one word, where `1h 30m` would split into two
        words.push(format!("--timeout {}s", timeout.as_secs()));
    }
    if let Some(thread) = args.thread {
        words.push(format!("--thread {thread}"));
    }
    words.extend(pending.iter().map(Uuid::to_string));
    words.join(" ")
}

fn is_outage(error: &AppError) -> bool {
    matches!(
        error,
        AppError::DaemonUnavailable { .. } | AppError::DaemonBusy
    )
}

async fn open(client: &Client, request: &WaitRequest) -> Result<LineStream, AppError> {
    let body = serde_json::to_value(request)?;
    match client.post_lines(WAIT_ROUTE, &body).await {
        // a daemon that predates bare ids refuses the request body before any
        // handler runs, which axum answers with a plain-text 422, and one that
        // predates waits has no route; retrying either would loop until the
        // reconnect budget runs out
        Err(AppError::Internal { message })
            if message.starts_with("http 422 ") || message.starts_with("http 404 ") =>
        {
            Err(AppError::Usage {
                message: format!(
                    "the running daemon is older than this binary and cannot run `homebased wait`; restart it with `homebased daemon restart`, or run `homebased update` ({message})"
                ),
            })
        }
        result => result,
    }
}

/// What one connection printed
#[derive(Debug, Default)]
struct Seen {
    /// Any event line
    printed: bool,
    /// An event that ends a `--next` wait
    woke: bool,
}

/// Print each event line as it arrives until the stream ends
///
/// Only event lines reach stdout, because every line wakes the agent that
/// armed the monitor. Each line is confirmed to the daemon once it is flushed,
/// which is what lets the daemon count the event as delivered. With `next`,
/// the stream ends shortly after the first event that wakes it, and at
/// `deadline` when none has
async fn follow(
    client: &Client,
    stream: &mut LineStream,
    targets: &mut Targets,
    seen: &mut Seen,
    next: Option<Wake>,
    deadline: Option<Instant>,
) -> Result<StreamEnd, AppError> {
    let mut waiter = None;
    let mut gather_until: Option<Instant> = None;
    loop {
        let now = Instant::now();
        let idle = gather_until.map_or(IDLE_LIMIT, |until| until.saturating_duration_since(now));
        let limit = deadline.map_or(idle, |deadline| {
            idle.min(deadline.saturating_duration_since(now))
        });
        let line = match tokio::time::timeout(limit, stream.next_line()).await {
            Err(_) if gather_until.is_some() => return Ok(StreamEnd::Done),
            Err(_) if deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                return Ok(StreamEnd::Limit);
            }
            Err(_) => return Ok(StreamEnd::Lost("the daemon went quiet".into())),
            Ok(Err(error)) if is_outage(&error) => {
                return Ok(StreamEnd::Lost(error.to_string()));
            }
            Ok(Err(error)) => return Err(error),
            Ok(Ok(None)) => return Ok(StreamEnd::Lost("the daemon closed the stream".into())),
            Ok(Ok(Some(line))) => line,
        };
        let frame: WaitFrame =
            serde_json::from_slice(&line).map_err(|error| AppError::Internal {
                message: format!("invalid wait frame: {error}"),
            })?;
        let wakes = next.is_some_and(|wake| wake.by(&frame));
        match frame {
            WaitFrame::Open {
                waiter: id,
                targets: resolved,
            } => {
                waiter = Some(id);
                targets.adopt(resolved)?;
            }
            WaitFrame::Ping => {}
            WaitFrame::Restart => return Ok(StreamEnd::Restart),
            WaitFrame::Done => return Ok(StreamEnd::Done),
            WaitFrame::Event {
                task,
                seq,
                kind,
                continuation,
                line,
            } => {
                let set = targets.set()?;
                print_line(&line)?;
                seen.printed = true;
                if let Some(waiter) = waiter {
                    confirm(client, waiter, WaitKey::Task(task), seq).await;
                }
                set.apply(task, kind, continuation);
            }
            WaitFrame::JobEvent {
                job,
                seq,
                kind,
                line,
            } => {
                let set = targets.set()?;
                print_line(&line)?;
                seen.printed = true;
                if let Some(waiter) = waiter {
                    confirm(client, waiter, WaitKey::Job(job), seq).await;
                }
                set.apply_job(job, kind);
            }
            WaitFrame::WatchEvent {
                watch,
                seq,
                kind,
                line,
            } => {
                let set = targets.set()?;
                print_line(&line)?;
                seen.printed = true;
                if let Some(waiter) = waiter {
                    confirm(client, waiter, WaitKey::Watch(watch), seq).await;
                }
                set.apply_watch(watch, line_ends_watch(kind, &line));
            }
        }
        seen.woke |= wakes;
        if matches!(targets, Targets::Resolved(set) if set.is_done()) {
            return Ok(StreamEnd::Done);
        }
        if seen.woke && gather_until.is_none() {
            gather_until = Some(Instant::now() + NEXT_GATHER);
        }
    }
}

fn print_line(line: &str) -> Result<(), AppError> {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}")?;
    stdout.flush()?;
    Ok(())
}

/// Tell the daemon the event reached stdout
///
/// A failed ack is not an error: the daemon times out and delivers the event
/// normally, which agents already dedupe by `(task, seq)`, `(job, seq)`, or
/// `(watch, seq)`
async fn confirm(client: &Client, waiter: WaiterId, key: WaitKey, seq: u64) {
    let ack = WaitAck::new(waiter, key, seq);
    let Ok(body) = serde_json::to_value(&ack) else {
        return;
    };
    let _ = tokio::time::timeout(ACK_TIMEOUT, client.post(WAIT_ACK_ROUTE, &body)).await;
}

#[cfg(test)]
mod tests {
    use super::LongWait;
    use crate::domain::ThreadId;
    use crate::t3::test_support::{Fixture, live_pid};

    #[test]
    fn long_wait_sleeps_waits_in_the_turn_or_refuses_by_caller() {
        const CODEX_SUB: &str = "7d0b5f43-8e6a-4b12-ad94-3f5a6b7c8d9e";
        const CODEX_TOP: &str = "8e1c6054-9f7b-4c23-be05-4a6b7c8d9eaf";
        const CLAUDE_SUB: &str = "9f2d7165-a08c-4d34-8f16-5b7c8d9eafb0";
        let fixture = Fixture::empty(None, live_pid());
        let subagent = serde_json::json!({
            "lineage": { "parentThreadId": "root", "relationshipToParent": "subagent" }
        });
        fixture
            .v2_state()
            .thread("t3-codex-sub", "Review the change", false)
            .payload("t3-codex-sub", &subagent)
            .instance("codexProxy", "codex", CODEX_SUB, "t3-codex-sub")
            .thread("t3-codex-top", "Fix the build", false)
            .native("codex", CODEX_TOP, "t3-codex-top")
            .thread("t3-claude-sub", "Port the renderer", false)
            .payload("t3-claude-sub", &subagent)
            .native("claudeAgent", CLAUDE_SUB, "t3-claude-sub");
        let decide = |thread: &str, worker: bool| {
            LongWait::decide(
                &fixture.env,
                thread.parse::<ThreadId>().unwrap(),
                worker,
                None,
            )
        };

        let refused = decide(CODEX_SUB, false).unwrap_err();
        assert_eq!(refused.code(), "subagent_cannot_wait");
        assert_eq!(refused.input()["destination"], "codex_thread");
        assert_eq!(decide(CODEX_TOP, false).unwrap(), LongWait::Sleep);
        assert_eq!(decide(CLAUDE_SUB, false).unwrap(), LongWait::Bounded);
        assert_eq!(decide(CODEX_TOP, true).unwrap_err().code(), "usage");
    }
}
