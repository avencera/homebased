# Send a direct message to a session or thread

`homebased message send` sends one `HOMEBASED_MESSAGE` (max 16 KiB) to a Claude Code session, Codex thread, T3-owned Antigravity conversation, or T3-owned Cursor session on any Fleet machine, or to a running Claude worker.

## Choose the destination

Pick exactly one destination form:

```bash
# By machine + thread reference
homebased --json message send --machine forge --thread <thread-ref> --message "..."

# By machine + Codex working directory
homebased --json message send --machine forge --cwd '~/code/homebased' --message "..."

# By task origin thread (no --machine)
homebased --json message send --task <task-uuid> --message "..."

# By running Claude worker (no --machine; always steers)
homebased --json message send --worker <task-uuid> --message "..."
```

- **`--machine <name|uuid>` + `--thread <ref>`**: accepts any reference from [threads.md](threads.md#thread-references) (Claude session id, Codex thread UUID, Antigravity conversation UUID, Cursor session UUID or `agent-<uuid>`, T3 chip text, `thread_<id>`, `t3-thread://` or `t3code://` link). Never use a Claude session display name (it changes on restart). A T3 thread with no session yet is a `usage` error; multiple matches fail with `thread_ref_ambiguous`. If lookup cannot run (e.g. older peer), a UUID is sent directly for the receiver to resolve.
- **`--machine` + `--cwd <abs-or-~/>`**: expands `~/` on the receiver and picks the most recently active **Codex** session with that exact `cwd` (never selects Claude sessions — use `--thread` or `--task`). No match returns `agent_thread_not_found`.
- **`--task <uuid>`**: finds the task's origin thread across Fleet (`cluster_lookup_incomplete` if a peer cannot be checked). Targets the origin thread, not the worker; sending to yourself fails with `message_to_self`.

### Send to a running worker

`--worker <task-uuid>` resolves the execution machine and `worker_thread` across Fleet and always steers into the running Claude worker's next turn boundary. If the worker finishes its final turn before reading it, the sender cannot tell — confirm from its reports.

Errors: `worker_message_unavailable` (`reason: no_worker_thread` for held/queued tasks or running Codex workers, which record their thread only at exit; `reason: terminal` for finished tasks — use `task followup`), `task_not_found`, `cluster_lookup_incomplete`, `message_to_self`.

## Send at a set time

Add `--at <time>` or `--in <duration>` to any destination form to send later instead of now. `--self` sends to your own thread, and needs one of them: use it as a reminder that starts a turn at that time.

```bash
# Wake this thread at 4:30 PM local time
homebased message send --self --at '4:30pm' --message "Check whether the deploy finished."

# Remind another thread in 2 hours
homebased --json message send --machine forge --thread <ref> --in 2h --message "..."

homebased message scheduled          # waiting and in-flight messages on this machine
homebased message scheduled --all    # also delivered, failed, and cancelled
homebased message cancel <message-uuid>
```

- `--at` takes RFC 3339, a local `YYYY-MM-DD HH:MM` (or `YYYY-MM-DD 4:30 PM`), or a local time alone (`16:30`, `4:30pm`, `5pm`), which means its next occurrence. A date and time in the past is a `usage` error. `--in` takes a duration such as `90s`, `20m`, or `2h30m`.
- `--self` is the T3 thread when T3 runs you (`T3CODE_THREAD_ID`), so a new session T3 starts for it meanwhile still gets the message; otherwise it is your Claude Code session or Codex thread. A message to your own thread is allowed only when scheduled.
- **This machine's daemon holds the message** and sends it then through the same path as an immediate send, looking up the destination at that time (no more than about a second late). If this machine is off or its daemon is stopped at that time, the message goes out once the daemon is back.
- The destination is also looked up when you schedule, so a wrong machine or thread fails right away. A lookup that a retry could fix, such as a peer that is asleep, does not stop the schedule.
- The CLI retries a schedule that gets `daemon_busy` for ~90 s with the same time; if the daemon stays busy it fails with `message_delivery_failed`, whose message gives the exact `--message-id <uuid> --at <time>` to retry with (a fresh `--in` would ask for a different time and fail with `message_conflict`). With `--message-id`, a past `--at` is accepted for this retry; one never saved then goes out at once.
- At the due time a `daemon_busy` send is retried within seconds (1, 2, 4 s). A send that still fails with `daemon_busy` or another retryable error (`message_outcome_unknown`, `message_delivery_failed`, an unreachable machine) is retried under the same message UUID after 30 s, doubling to at most 15 min, until 24 h after the due time; then it, like any other failure, is `failed`. Nothing tells the sender about a failure; check `message scheduled --all`.
- The JSON response is `{api_version, message}`; `message.state.state` is `waiting`, `sending`, `delivered`, `failed`, or `cancelled`. Cancel works only while `waiting` (`scheduled_message_closed` otherwise; `scheduled_message_not_found` for an unknown UUID).
- Scheduling with the same `--message-id` and identical content returns the saved message; different content fails with `message_conflict`.
- `--steer` still applies at delivery: by default a message to a busy thread waits for its turn to end.

## Queue or steer

Messages to a thread running a turn **queue** by default (start a new turn after the running one finishes). Pass `--steer` only when the recipient must read it mid-turn (stop, correction, or blocking answer). Do not steer routine updates, reports, or questions.

- Idle threads start a turn immediately either way.
- `--worker` always steers; standalone Codex (`codex queue`) always queues.
- T3 holds a thread's queue after a run fails or is stopped. The next homebased message or event to that thread resumes it, except while the active run is still being stopped (a later one resumes it) or when a person typed a held message (they must send a message or press Send now). Without another send, the daemon resumes it within about a minute of a later run completing.

## Source, conversation, and delivery

Default source: `HOMEBASED_TASK_ID`, else `CODEX_THREAD_ID`, `CODEX_SESSION_ID`, `CLAUDE_CODE_SESSION_ID`, or `ANTIGRAVITY_CONVERSATION_ID`. Override with mutually exclusive `--source-thread <uuid>` or `--source-task <uuid>`. Optional `--reply-to <message-uuid>` and `--conversation <uuid>` (defaults to `message_id`).

Receiver delivery path:
1. T3-owned Claude session -> T3 turn (live Claude socket fallback).
2. Unowned live Claude session -> Claude messaging socket (no live process -> `message_delivery_failed`).
3. T3-owned Antigravity conversation or Cursor session -> T3 turn.
4. Codex thread -> T3 turn if T3-owned, else `codex queue`.

## T3 delivery and compaction

Deleted T3 threads are refused; archived T3 threads are unarchived before the turn. Homebased saves a retry marker before calling T3 so retries with the same `--message-id` go only through T3 (preventing duplicate delivery through a fallback if T3's reply was lost).

T3 Claude and Codex threads may compact while idle ([threads.md](threads.md#idle-compaction)), and a message to a cold-cache thread at >=175K tokens compacts first. Messages and events arriving during compaction wait behind it (task/job events wait up to 12 minutes).

## Child-thread reports

- **Report** (`homebased thread report`): arrives at the parent as a queued `HOMEBASED_MESSAGE` whose body starts `Report from child thread thread_<id>:\n\n...` (or `Follow-up report from child thread thread_<id>:\n\n...` from a reopened turn). Message UUID derives from `(link, seq)`, so retries never duplicate. Reply with `message send --reply-to <message-uuid>` to start a new turn in the child.
- **Detach** (`homebased thread detach`): unless run by the parent, arrives as a queued `HOMEBASED_MESSAGE` starting `Child thread thread_<id> detached from this thread.`.

## Child-thread request alerts

When a linked child waits on a question or approval, its machine sends the parent one **steering** `HOMEBASED_MESSAGE` within a minute (wakes a sleeping parent):

- Body starts `Child thread thread_<id> is waiting on a question (request <request-id>).` or `on a <kind> approval`, followed by the T3 link, question/options or approval detail, and the exact `homebased thread answer` command (answer approvals in T3 Code; stop unwanted children with `homebased thread interrupt --stop`).
- Message UUID derives from `(link, request)` so repeated scans do not duplicate.

## Retry safely

An immediate send is synchronous and at-least-once (no offline mailbox or background retries; only a [scheduled](#send-at-a-set-time) message is retried by the daemon). Pass `--message-id <uuid>` up front if you may need to retry:

```bash
message_id="$(uuidgen)"
homebased --json message send --machine forge --thread <ref> --message "..." --message-id "$message_id"
```

- `daemon_busy` from the local daemon is retried by the CLI itself for ~90 s under the same message UUID. If it persists, the send fails with `message_delivery_failed` whose `input.message_id` (and message text) names the UUID to retry with; it may still have been delivered.
- Retry `message_outcome_unknown` or `message_delivery_failed` with the **exact same** `--message-id`, destination, source, body, and options. The sender pins the resolved machine UUID and destination thread so retries cannot drift; a saved receipt suppresses duplicates.
- Reusing `--message-id` with changed content fails with `message_conflict`.
- Deduplicate incoming messages by `message_id` in case the receiver stopped after accepting but before saving the receipt.
