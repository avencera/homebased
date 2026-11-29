# Send a direct message to a session or thread

`homebased message send` sends one message to a Claude Code session, a Codex
thread, or a T3-owned Antigravity conversation on this or another Fleet
machine, or to the running Claude worker of a Homebased task.

## Choose the destination

Use `--machine` with exactly one destination selector:

```bash
homebased --json message send \
  --machine code \
  --thread <thread-ref> \
  --message "Please review the cluster design."
```

Or select a thread by its working directory on the receiving machine:

```bash
homebased --json message send \
  --machine code \
  --cwd '~/code/homebased' \
  --message "Please review the cluster design."
```

`--machine` accepts a known machine name or stable machine UUID, and stays
required with `--thread`. `--thread` accepts any thread reference that
[threads.md](threads.md#thread-references) lists: a Claude Code session id
(`$CLAUDE_CODE_SESSION_ID`), a Codex thread UUID, an Antigravity conversation
UUID (`$ANTIGRAVITY_CONVERSATION_ID`), T3 chip text, `thread_<id>`, or a
`t3-thread://` link. The sender looks it up on that machine and sends to
the thread's session; a T3 thread that has not started a session yet is a
usage error, and a reference that names several threads fails with
`thread_ref_ambiguous`. When the lookup finds nothing or cannot run, such as
against a peer that predates it, a UUID is sent as given and the receiver
decides, as before; any other reference fails with that lookup's error. Do not use a Claude session display
name such as `homebased-82`; it changes each time the session process
restarts, but the session id does not. `--cwd` must be an absolute path or start with `~/`. The receiving daemon
expands `~/` with its own home directory and picks the most recently active
Codex session with that exact working directory. `--cwd` never selects a
Claude session, because headless Claude workers share their owner's directory;
use `--thread` or `--task` for a Claude session. The receipt includes the
resolved thread UUID and working directory. No match returns
`agent_thread_not_found`.

You can also send to the origin thread of a known task. Use `--task` alone,
without `--machine`, `--thread`, or `--cwd`:

```bash
homebased --json message send \
  --task <task-uuid> \
  --message "The build is ready for review."
```

The local daemon finds the task route in the known Fleet and sends to its
origin machine and original thread. If it cannot check a peer that may hold the
route, it returns `cluster_lookup_incomplete` instead of claiming no route
exists.

`--task` targets the task's origin thread, not the worker's thread. If the
source thread is also the destination, the send fails with `message_to_self`.
Use `homebased task followup <task-id> --message "..."` to resume a finished
Codex worker, or a Claude worker that saved its session, with new information. See [submit.md](submit.md).

## Send to a running worker

Use `--worker` alone, without `--machine`, `--thread`, `--cwd`, or `--task`, to
give a running Claude worker new instructions:

```bash
homebased --json message send \
  --worker <task-uuid> \
  --message "Also update the changelog before you report."
```

The local daemon finds the task in the known Fleet and sends to its execution
machine and its `worker_thread`. A Claude worker records `worker_thread` when it
starts running. The message always steers, so the worker reads it at its next turn boundary. If it
finishes its final turn first, the message is never read, and the sender cannot
tell. Send while the worker still has work left, and confirm from its reports
that it acted on the message.

`--worker` returns:

- `worker_message_unavailable` with `reason: no_worker_thread` for a held or queued
  task, or a running task whose agent records no thread while it runs. A Codex
  worker records its thread only when it finishes, so it cannot take a live
  message.
- `worker_message_unavailable` with `reason: terminal` once the task has ended.
  Use `homebased task followup` to resume a finished Codex worker or a Claude
  worker that saved its session.
- `task_not_found` or `cluster_lookup_incomplete` when no checked machine has
  the task.
- `message_to_self` when the source task is the worker's own task.

## Choose the source and conversation

By default, the CLI uses `HOMEBASED_TASK_ID` as the source task. Otherwise, it
uses `CODEX_THREAD_ID`, then `CODEX_SESSION_ID`, then `CLAUDE_CODE_SESSION_ID`,
then `ANTIGRAVITY_CONVERSATION_ID`, as the source thread. Pass one
explicit source when these values are not set or when you need a different
reply route:

```bash
--source-thread <thread-uuid>
--source-task <task-uuid>
```

The flags are mutually exclusive. The queued `HOMEBASED_MESSAGE` JSON has a
`source` route with the source machine and thread or task. A recipient can use
the source route to reply.

The receiver delivers the line in one of four ways:

- A live Claude Code session gets it as its next user turn through its
  messaging socket. When a T3 Code thread owns the session, T3 takes the
  message instead so the thread shows it, and the socket is the fallback.
- A Claude Code session with no live process gets it as a new turn in the T3
  Code thread that owns the session. If no T3 thread owns the session, the
  send fails with `message_delivery_failed`.
- An Antigravity conversation owned by a T3 Code thread gets it as a new turn
  in that T3 thread.
- A Codex thread that a T3 Code thread owns gets it as a new turn in that
  thread, so T3 shows it. If T3 cannot take it, or no T3 thread owns the Codex
  thread, it goes through `codex queue`.

## Queue or steer

A message to a thread that is running a turn waits by default: T3 starts it
as a new turn once the running one ends, and a live Claude Code session takes
it after its turn. Pass `--steer` to deliver it into the running turn instead,
where the agent reads it at its next tool call:

```bash
homebased --json message send \
  --machine code \
  --thread <thread-ref> \
  --message "Stop: the rebase targets the wrong branch." \
  --steer
```

Steer only when the recipient must read the message before its turn ends: a
stop or a correction to the work in progress, or an answer the running turn is
blocked on. Status updates, reports, questions, and anything that can wait for
the recipient to finish should queue, so they do not interrupt its work. A
`--worker` message always steers, since a worker exits when its final turn
ends. A Codex thread that no T3 thread owns gets every message through
`codex queue`, which always waits. A receiver on a release before the queue
default steers every message, `--steer` or not.

A message to an idle thread starts a turn at once either way.

## T3 delivery and compaction

A deleted T3 thread is refused without a change. An archived T3 thread is unarchived before the turn. Before a T3 send, Homebased saves the retry route. If it cannot save that route, the send fails without sending the message. If T3 may have taken the
message but its reply was lost, the send fails with `message_delivery_failed`,
and a retry with the same `--message-id` goes only through T3, which drops the
repeat. With T3 unreachable, that retry keeps failing instead of sending a
second copy another way.

A Claude session or Codex thread that a T3 thread owns may be compacted while it idles.
When it is not archived, runs no turn, and will likely run again (a task or queue job still runs
for it, T3 owes it a T3 subagent's report, a child thread owes it a report,
or it is unsettled and not a finished T3 subagent), the daemon sends `/compact` to that thread after 55 idle minutes
if the context has at least 175,000 tokens, while the prompt cache is still warm,
or 60,000 tokens for a thread that sleeps on work with `homebased wait --long`. A
message for such a session whose cache already lapsed, with at least 175,000 context
tokens, sends `/compact` first.
A message that arrives during a compaction waits behind it, so the agent reads
it with a compacted summary instead of its full history. A task or queue job
event waits in the homebased inbox until the compaction finishes, for at most
12 minutes, so it can arrive a few minutes late.

`--reply-to <message-uuid>` links a reply to an earlier message. Use
`--conversation <uuid>` to set a shared conversation UUID. By default, the
conversation UUID is the message UUID.

## Child-thread reports

A child thread launched with `homebased t3 launch --child` reports with `homebased thread report`, not `message send` ([threads.md](threads.md#thread-report)). The report reaches the parent's T3 thread as one `HOMEBASED_MESSAGE` from the child's session. Its body starts `Report from child thread thread_<id>:` and a blank line, then the report text, so the parent finds the child under `thread context --children` by that id. Like any message without `--steer`, it waits for the parent's running turn to end. A follow-up report, sent from a later turn after the child was reopened, starts `Follow-up report from child thread thread_<id>:` instead. Its message UUID comes from the link between the two threads and the report's number, so every attempt, from a retry or the daemon after a restart, sends the same UUID, and its conversation UUID is the message UUID. Answer it with `message send --reply-to <message-uuid>` like any message; that starts a new turn in the child.

A child that detaches with `homebased thread detach` ([threads.md](threads.md#thread-detach)) sends its parent one `HOMEBASED_MESSAGE` instead of a report, unless the parent ran the detach. Its body starts `Child thread thread_<id> detached from this thread.`; the child will not report, and the parent no longer waits on it or lists it. It waits for the parent's running turn to end, and its message UUID comes from the link.

## Child-thread request alerts

When a linked child thread waits on a person, for a question its agent asked or an approval of a command or file change, the child's machine sends the parent's T3 thread one `HOMEBASED_MESSAGE` from the child's session, within a minute. Unlike a report, it steers into the parent's running turn, and it wakes a parent that sleeps with `homebased wait --long`. Its body starts `Child thread thread_<id> is waiting on a question (request <request-id>).`, or `on a <kind> approval`, then the child's T3 link, each question with its header and options, or what the approval asks for, and the command to answer it: `homebased thread answer thread_<id> --request <request-id> --answer "<text>"`, one `--answer` per question, in order ([threads.md](threads.md#thread-answer)). Answer an approval in T3 Code. Its message UUID comes from the link and the request, so every check, and a daemon restart, sends the same UUID, and the parent gets one alert per request, except that a restart between delivery and the receipt can deliver it again, as for any message ([Retry safely](#retry-safely)).

## Retry safely

Delivery is synchronous. The sender saves the message identity and request
content before it resolves the destination. After resolution, it saves the
destination before it delivers the line. After delivery succeeds, it saves a
receipt before it returns success. It does not keep an offline mailbox or
resume an unfinished message attempt after restart. The sender also saves the
selected machine UUID before delivery. A retry with the same message UUID
cannot move to another machine if a name changes owners.

The CLI creates a message UUID unless you pass `--message-id <uuid>`. Choose
the UUID before the first send if you may need to retry after a lost response.
Retry with the same message UUID, destination, source, body, and other options.
The receiver returns a saved receipt without another queue call when it has
one. It uses the saved thread when it retries a `--cwd` or `--thread`
destination: the sender saves the reference as you passed it and looks it up
only after it checks the saved binding, so a retry reaches the thread the
first attempt chose even after that thread moved to a new session or was
deleted. Reusing a
message UUID with different request content returns `message_conflict`.
If target resolution fails, the UUID stays reserved for that request. Retrying
with the same content resolves again; changing the content returns
`message_conflict`. A rejected self-send stays unbound, so the same retry
returns `message_to_self` again.

```bash
message_id="$(uuidgen)"
homebased --json message send \
  --machine code \
  --thread <thread-ref> \
  --source-thread <source-thread-uuid> \
  --message "Please review the cluster design." \
  --message-id "$message_id"
```

Delivery is at-least-once, not exactly-once. If the destination accepts a
message and the receiver stops before it saves the receipt, an explicit retry
can deliver the same message again. Include the message UUID in the conversation
handling and ignore a duplicate. The destination must be reachable for each
attempt. A failed attempt returns a typed error; Homebased does not retry a
message in the background.

`message_outcome_unknown` means the receiver may have queued the message. Retry
with the same message UUID and request. The sender uses the saved machine UUID
and recipient, even if the original machine name now resolves elsewhere.
`message_delivery_failed`
means the receiver did not return a success receipt. Its message gives the
reason. Retry explicitly with the same request identity. A saved receipt suppresses a repeat after a lost HTTP
response.
