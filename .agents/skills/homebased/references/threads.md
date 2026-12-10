# Thread context, messages, compaction, watches, and controls

`homebased thread` inspects and controls agent threads across the Fleet. Pass `--json` and parse the result.

```bash
homebased --json thread context                         # this thread
homebased --json thread context --children [--live]     # this thread's T3 subagents & child threads
homebased --json thread context 'thread_3f2a…' 9c1e     # multiple refs; 9c1e is a >=4-char UUID prefix
homebased --json thread read 'thread_3f2a…' [--before <pos> | --after <pos> | --oldest]
homebased --json thread compact 'thread_3f2a…'
homebased --json thread watch <ref> --context-above <limit> [--action compact] [--once]
homebased --json thread watch --children --stalled-after 20m
homebased --json thread watches [--all]
homebased --json thread unwatch <watch-id>
homebased --json thread interrupt <ref> [--stop]
homebased --json thread answer <ref> --request <id> --answer "<text>"
homebased --json thread report --summary "<report>" [--file report.md]   # in a child thread
homebased --json thread detach [<ref>]
```

## Thread references

| Form | Example |
| --- | --- |
| T3 chip text, copied whole | `[Thread: Fix upload; ref=910af7b5-…]` |
| T3 thread id | `thread_3f2a…`, bare id, or `threadId: …` from `<t3_context>` |
| T3 link | `t3-thread://v2/<env>/<id>` or `t3code://threads/<env>/<id>` (picks machine) |
| Session/conversation UUID | Claude session, Codex thread, Antigravity conversation, or Cursor session UUID (or `agent-<uuid>`) |
| Omitted | Calling thread (`T3CODE_THREAD_ID`, `CODEX_THREAD_ID`, `CODEX_SESSION_ID`, `CLAUDE_CODE_SESSION_ID`, `ANTIGRAVITY_CONVERSATION_ID`) |
| `--task <id>` / `--worker <id>` | Origin thread or worker session of a task (`--machine` naming a different machine fails with `usage`) |

- Searches this machine first, then all reachable Fleet machines (`--machine <name>` restricts search; with `--children`, limits listed machine).
- UUID prefixes (>=4 chars) work only for `thread context` and `thread read` (not `compact`, `watch`, `interrupt`, `answer`, or `detach`).
- Multiple matches fail with `thread_ref_ambiguous` (pass `exact_reference`); no match fails with `thread_not_found`; unreadable T3 state fails with retryable `t3_unavailable`.
- A chip's `ref` is a per-message context-record id, not a thread id (resolved from local T3 records, preferring the caller's messages). If pasted from another machine with a non-`thread_<id>` ref, pass the `threadId` from `<t3_context>`.
- A T3 thread's session is its active provider session (none immediately after a provider switch until its first turn).

## `thread context`

Fields per entry: `machine_name`, `host` (`t3`, `worker`, `terminal`), `provider` (`claude`, `codex`, `antigravity`, `cursor`), `session`, `session_exists`, `t3_thread`, `t3_link`, `title`, `state`, `task_finished`, `settled`, `tokens`, `tokens_estimated` (`true` right after compaction until next request), `context_window` and `percent` (`null` for Claude), `last_active`, `cache_warm` (1h prompt cache for Claude/Codex; `null` for Antigravity and Cursor), `compacted_at` (within last 4 MiB of transcript/rollout, or latest T3 compaction item for Antigravity and Cursor), optional `model`, `effort`, `project`, `branch`, `workspace`, `parent_title`, `pull_request`, and `child_thread` (`link`, `parent`, `reported`, `report`, `closed`). Human output formats times in US Central.

- `state`: `running`, `idle`, `waiting` (owed homebased events, a T3 subagent report, or a child thread report; non-homebased `t3_background_wait` does not count), `settled`, `archived`, or `unknown`.
- `task_finished`: `true` when T3 recorded the delegated task ended and no run remains (human output prints `finished` when idle).
- `settled`: read this flag, not `state`, to check if T3 settled a thread (a settled thread with pending homebased events shows `state: "waiting"`).
- A thread counts as **done** when `settled`, `task_finished`, or `child_thread.closed` is `true` and no turn is running.

### Children ledger (`--children`)

Lists every T3 subagent (`delegate_task`) and child thread (`t3 launch --child`, on any machine) of the calling thread, finished ones included (never forks; grandchildren appear only under their own parent). Add `--live` to exclude archived or done children. Use this after compaction instead of memory.

If any reachable Fleet machine did not answer, JSON includes `children_complete: false` and `unanswered` (retry before relying on the list). Offline peers are skipped.

## `thread read`

Reads a T3 thread's user and assistant messages (oldest first, no tool calls/reasoning — use `t3_thread_read` with `view: "activity"` on the thread's own machine for those):

```bash
homebased --json thread read <ref> --limit 20 --max-chars 4000
homebased --json thread read <ref> --before <position>
homebased --json thread read <ref> --after <position>
homebased --json thread read <ref> --oldest
homebased --json thread read <ref> --item <position> --offset <next_offset>
```

- Returns `thread`, `messages`, `earlier`, and `later` (`null` when none). `position` matches `t3_thread_read` item numbers (positions skip tool items).
- Limits: `--limit` 1–100 (default 20), `--max-chars` 1–20000 (default 4000; truncated items include `next_offset`).
- Each message has `position`, `role` (`user`|`assistant`), `status`, `at`, `text`, `chars`, plus `created_by`, `source` (`web`, `mobile`, `server`, `mcp`), `sender_thread`, and `inherited_from` (for forks). A `running` message keeps growing — re-read with `--item <position>`.
- Non-T3 threads fail with `read_unsupported_host` (exit 5).

## `thread compact`

Compacts a T3 thread anywhere in Fleet. `outcome`: `started`, `queued` (running turn — compacts when turn ends, including on yourself; duplicate mid-turn calls are ignored), `not_found`, `refused`, or `unavailable`.

- Queued compaction does not wake the thread when done; to resume right after compacting yourself, set `thread watch --context-above <limit> --action compact --once` and end the turn.
- Non-T3 threads fail with `compact_unsupported_host` (exit 5); T3 threads without a session yet fail with `thread_not_found` (exit 3).

### Idle compaction

Separate from `thread watch`: after ~55 idle minutes (while the 1h prompt cache is warm), the daemon automatically compacts non-archived idle/waiting **Claude and Codex** T3 threads that will likely resume (owed a task/job/subagent/child report, or unsettled and not a finished T3 subagent) at **>=175K tokens**, or **>=60K tokens** if sleeping via `homebased wait --long`. Events arriving during compaction wait behind it (up to 12 minutes).

## `thread interrupt`

`homebased --json thread interrupt <ref> [--stop] [--task <id>] [--machine <name>]` (exact reference; no prefixes):

- Without `--stop`: interrupts the active run (`outcome`: `interrupted` with `run`, or `idle`); queued messages still run.
- With `--stop`: ends the active run, holds queued messages, stops T3 subagents, and first stops unreported child threads across Fleet (`outcome`: `stopped`). A stopped child thread marks `child_thread.closed: true` so its parent stops waiting on it.
- Homebased tasks and jobs keep running — cancel them first with `homebased task cancel` or `homebased resource job cancel` if work should stop. Workers are not T3 threads; stop them with `homebased task cancel`.
- Refusals return `thread_control_refused` (exit 5); non-T3 threads return `read_unsupported_host`.

## `thread answer`

`homebased --json thread answer <ref> --request <id> --answer "<text>" [--answer "<text>"...] [--machine <name>]`

- Pass one `--answer` per question in order (case-insensitive option text matches that option; other text is sent verbatim).
- Stale request, wrong answer count, or approval requests fail with `thread_control_refused` (exit 5, listing still-pending requests). Approvals stay with a human in T3 Code.

## `thread watch`

Watches live on the calling machine and poll ~once a minute across Fleet. One condition per watch:

- **`--context-above <limit>`**: tokens (`150000`, `150k`, `1.2m`) or percent (`80%`, refused for Claude; a percent watch on a thread that later switches to Claude ends with `no_context_window`). Fires `THREAD_CONTEXT_OVER` once when idle/waiting above limit; re-arms only after dropping below limit. Never fires on done threads.
  - `--action compact` (T3 only): compacts on fire and sends the event with `compaction`. A `started` compaction on another thread (or on yourself while a subagent/task/job is still due to wake you) never wakes the caller (only an active `homebased wait` prints it); failures (`refused`, `unavailable`, `not_found`) wake normally.
- **`--stalled-after <grace>`**: `5m` to `24h` (`20m`, `20`, `1h`, `1h30m`). Notify-only (`--action compact` refused). Fires `THREAD_STALLED` once per idle stretch while not done and owed no events/subagent/child reports (not on reported child threads). Non-homebased `t3_background_wait` is invisible and may read as stalled. Unwatch non-child top-level threads (e.g., `t3_thread_launch`) once they report.
- **`--children`**: watches live children at invocation time (re-run after adding more). `t3 launch --child` already arms a 20m stall watch (and a 250k compact watch on a Claude child), which this reuses. Use for `--stalled-after` only — never `--context-above` (no model filter, and different limits stack as duplicate watches). Incomplete Fleet lookup fails with retryable `thread_lookup_incomplete` without saving.
- **`--once`**: ends on its firing event (`watch_ended: true`, `end_reason: "once"`), with no `THREAD_WATCH_ENDED`.
- **Identity & cleanup**: keyed by `(caller, thread, condition, action)` — repeating updates `--once`/callback (`created: false`); another limit/condition adds a second watch. `THREAD_WATCH_ENDED` reasons: `unwatched`, `archived`, `deleted` / `session_gone` (2 consecutive misses), `no_context_window`, `finished` (reported & settled child immediately, or done T3 thread quiet for 1h), `caller_gone` (caller archived, deleted, or done 1h). `unwatched`, `finished`, and `caller_gone` never wake the caller (only `homebased wait` sees them). Watch delivery retries up to 3 times (or waits up to 3 days for a stopped Claude session).
- List with `homebased --json thread watches [--all]`; remove with `homebased --json thread unwatch <id>`. See [events.md](events.md#thread-watch-events) for payload keys.

## Child threads

Launched with `homebased t3 launch --child` ([t3.md](t3.md#child-thread-recipe)). While unreported, the parent stays `waiting` (excluded from stall watches; covered by idle compaction) until the child reports, detaches, or is archived/deleted/settled/stopped. Pending questions or approvals alert the parent within 1 minute ([messages.md](messages.md#child-thread-request-alerts)).

### `thread report`

Run inside a child thread's turn as its last step:

```bash
homebased --json thread report --summary "<report>" [--file report.md] [--stop-children]
```

- `--file` appends a file (or `-` for stdin) after a blank line; max 16 KiB total.
- Refused (`thread_report_refused`, exit 5) if open work remains (`input.open` kinds: `task`, `job`, `owed_events`, `hold`, `subagent`, `child`, `unconfirmed`). `--stop-children` stops unreported children if they are the only open work (stopping nothing if the report itself fails validation).
- Saved before sending so retries/restarts finish the same report (`resumed: true`); after `message_delivery_failed`, `daemon_busy`, or a `sending` stage, run the same command again. The CLI already retries `daemon_busy` for ~90 s with the same text before failing. Max one report per T3 run; different text in the same run (`same_run`) or while previous report is `undelivered` fails with `thread_report_conflict` (exit 5). A later reopened turn can send a follow-up report (`seq` 1, 2, ...).
- Result `report`: `link`, `parent`, `child`, `seq`, `message_id`, `created_at`, `sent_at`, `stage` (`sending`, `settle_pending`, `sent`, `settled`). After the turn ends, homebased settles the child unless a newer run/message intervened.
- Fails with `not_child_thread` (exit 5) outside a linked child thread, or `usage` outside a turn / before a session exists.

### `thread detach`

`homebased --json thread detach [<ref>] [--machine <name>]` (default: calling thread; exact ref, no prefixes; never edit SQLite). Ends the parent-child link on both machines (both must answer; retry on `machine_unavailable`). Parent stops waiting/listing/stopping the child; child's own children stay linked to it; `thread report` then fails with `not_child_thread`. Unless the parent ran the detach, it receives one detach `HOMEBASED_MESSAGE` ([messages.md](messages.md#child-thread-reports)). Result: `link`, `parent`, `child`, `notice` (`outcome`: `sent` + `message_id`, `skipped`, or `failed` + `message`; a failed notice still leaves the detach in place).

If the detach `notice.outcome` is `failed`, tell the parent with `homebased message send`.

Archiving or settling a parent does not stop its children: stop the ones whose work is no longer wanted first.

For coordinating child threads and T3 subagents from a root thread, see [t3.md](t3.md#orchestrator-recipe).
