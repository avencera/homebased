# Direct messages

Send a message to a Claude Code session, Codex thread, T3-owned Antigravity
conversation, or T3-owned Cursor session on a known machine.
`--thread` takes any thread reference that `homebased thread` takes, looked up
on that machine; a UUID the lookup cannot find is sent as given. The daemon
looks it up after it checks the message's saved binding, so a retry with the
same `--message-id` reaches the thread the first attempt chose:

```sh
homebased --json message send \
  --machine forge \
  --thread <thread-ref> \
  --source-thread <source-thread-uuid> \
  --message "Please review this change."
```

The CLI can also select a Codex thread by receiver-side `--cwd`, or send to
the origin thread for a task with `--task <task-uuid>` alone. This is the
origin thread, not the task worker. A send to its own source thread returns
`message_to_self`; use `task followup` for a finished worker. A Claude
session with no live process gets the message as a new turn in the T3 Code
thread that owns it, and so does a live session that a T3 thread owns. An Antigravity conversation or Cursor session owned by T3 also gets it as a T3
turn. A Codex thread that T3 owns also gets it as a T3 turn, and any other
Codex thread gets it through `codex queue`. A message to a thread that is running a turn
waits for that turn to end; `--steer` delivers it into the running turn
instead, for a stop, a correction, or an answer the turn is blocked on. Pass the same
`--message-id <uuid>` to retry after a lost response. When the local daemon
answers `daemon_busy`, the CLI sends the same request again, with the same
message UUID, for about 90 seconds; a daemon that stays busy fails the send
with `message_delivery_failed`, whose text names the `--message-id` to retry
with. Delivery is synchronous
and at-least-once. A receiver crash before it stores the receipt can lead to a
duplicate message. Read [messages.md](../.agents/skills/homebased/references/messages.md)
for source, reply, and retry rules.

Use `--worker <task-uuid>` alone to send new instructions to a running Claude
worker. The daemon sends to the task's execution machine and `worker_thread`.
A worker message always steers, and the worker reads it at its next turn boundary; if it finishes its final
turn first, the message is never read, and the sender cannot tell. A held or queued
task, or a running Codex worker, which records its thread only at exit, returns
`worker_message_unavailable` with `reason: no_worker_thread`. A finished task
returns `reason: terminal`.

## Send at a set time

Add `--at <time>` or `--in <duration>` to send later instead of now. `--self`
sends to the caller's own thread, which is allowed only for a scheduled
message, so a thread can set itself a reminder:

```sh
homebased message send --self --at '4:30pm' --message "Check whether the deploy finished."
homebased message send --machine forge --thread <thread-ref> --in 2h --message "..."
homebased message scheduled [--all]
homebased message cancel <message-uuid>
```

`--at` takes RFC 3339, a local `YYYY-MM-DD HH:MM`, or a local time alone such
as `16:30` or `4:30pm`, which means its next occurrence. The sending machine's
daemon keeps the message in its database and sends it through the same path as
an immediate send once it is due, looking the destination up then; under T3,
`--self` names the T3 thread, so a new session T3 starts for it still gets the
message. The destination is also checked when the message is scheduled. The
CLI retries a schedule the daemon answers `daemon_busy` with the same time, and
one it stays busy through fails with `message_delivery_failed`, naming the
`--message-id` and exact `--at` to retry with; with `--message-id`, an `--at`
that has passed is accepted, and a message that was never saved then goes out
at once. At the due time a `daemon_busy`
send is tried again within seconds; a send that still fails with
`daemon_busy` or another retryable error is retried under the same message
UUID with backoff from 30 seconds to 15 minutes, for up to 24 hours after the
due time. If the daemon is
down at the due time, the message goes out when it starts again.
`homebased message scheduled` lists waiting messages, `--all` adds delivered,
failed, and cancelled ones, and `homebased message cancel` cancels one that has
not been sent.

The operator skill [`.agents/skills/homebased/SKILL.md`](../.agents/skills/homebased/SKILL.md) is the contract for submit, events, inspect, errors, and worker sessions.
