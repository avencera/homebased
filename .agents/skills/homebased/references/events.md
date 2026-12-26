# Handle a HOMEBASED_EVENT

An event arrives as one line: `HOMEBASED_EVENT ` followed by one JSON object. Strip the prefix and parse JSON without relying on key order.

## Task event fields

| Key | Meaning |
| --- | --- |
| `api_version` | `1` |
| `event` | Event name (see table below) |
| `task` | Task UUID (`task show`, `task log`, deduplication) |
| `seq` | Per-task sequence (present on new events; pair with `task` to deduplicate; separate from report `seq`) |
| `origin_machine`, `execution_machine` | Stable UUIDs of the thread-owning origin and executing machine |
| `name`, `thread`, `cwd` | Submitted name, target thread, child working directory |
| `workload` | `{"type":"agent","agent":"…","model":null\|string,"reasoning"?:string}`, `{"type":"task","command":[…]}`, or `{"type":"container","image":"…","args":[…],"entrypoint"?:[…],"gpus"?:…}` |
| `evidence` | Absolute task directory on the execution machine (`output.log`, `exit.json`, prompt files for agents, `container.cid` for containers) |
| `reports` | Worker reports in `seq` order: `{"seq", "outcome", "summary"}` (`succeeded`, `failed`, `blocked`, `waiting`); `[]` if none |
| `process` | `null` for interim events, else `{"kind":"exit","code":n}`, `{"kind":"signal","signal":n}`, `{"kind":"cancelled"}`, `{"kind":"spawn_failed","message":"…"}`, or `{"kind":"runner_lost"}` |
| `timeout_secs` | Present on `TASK_CHECK_DUE`: configured output-inactivity timeout |
| `next_action` | Suggested step; follow unless reports say otherwise |
| `waiting_on`, `continuation` | Present on `TASK_WAITING`: targets (`{"task":"…"}` or `{"job":"…"}`) and the held continuation task UUID |
| `reason` | Present when needed: `"no_report"` on `TASK_FAILED` when an agent with `report_trailer: true` exited 0 without reporting |
| `memory_review` | Present on `TASK_MEMORY_REVIEW`: `{"mem_peak", "held_bytes", "waiting_task", "waiting_peak", "blocked_secs"}` |
| `usage` | Present on terminal events of local Claude workers: per-model tokens and list-price cost (`complete: false` if stopped before final accounting; see [inspect.md](inspect.md#usage)) |
| `held_events` | Present on final events of tasks/jobs held by `homebased wait --long` (see [Held events](#held-events)) |
| `cancel_reason` | Present when a held task was cancelled before start: `{"type":"dependency_ended","dependency":"<uuid>","outcome":"failed\|blocked\|cancelled\|lost\|unknown"}`, `{"type":"requested"}`, or `{"type":"superseded","by":"<uuid>"}` |

## Busy threads

If the target thread is running a turn, delivery depends on event urgency (idle threads start a new turn immediately for all events):

- **Steers into the running turn** (read at next tool call): alerts (`TASK_CHECK_DUE`, `TASK_MEMORY_REVIEW`, `JOB_ATTENTION`, `JOB_BLOCKED`, `JOB_CHECK_DUE`, first `JOB_GPU_IDLE` of an episode), `--notify` `TASK_REPORTED`, `THREAD_CONTEXT_OVER`, `THREAD_STALLED`, and `SERVICE_EXITED`.
- **Queues until the turn ends**: final events, `TASK_WAITING`, `JOB_PREEMPTED`, `JOB_GPU_IDLE` reminders, and `THREAD_WATCH_ENDED`.

On T3 Code 0.1.17 or later, a turn started by a Homebased event can also receive consecutive events from the front of the queue. The daemon checks once a minute. Handle each event in order. A message ends the group.

## Event table

| `event` | `next_action` | What happened | Do this |
| --- | --- | --- | --- |
| `TASK_REPORTED` | `read_report` | Interim `--notify` report while still running (`process: null`). | Read the report. If `blocked`, prepare the answer but wait for the exit event before resubmitting. |
| `TASK_CHECK_DUE` | `inspect_task` | No output for `timeout_secs`; process still live (`process: null`). | Inspect `task show` and recent `task log`. Leave running if state is uncertain and tell the user; cancel only with clear evidence. |
| `TASK_MEMORY_REVIEW` | `review_memory_peak` | Unallocated `mem_peak` alone blocked the first waiting task for 10m (sent once; task keeps running). | Check whether remaining phases still need the declared peak. If yes or unsure, leave running and tell the user. If clearly not, lower in place with `homebased --json task peak <task> <GiB>` (remaining need + ~10%) — do not cancel and resubmit. Work submitted `--after` it still waits for it to succeed, and a final event still follows. |
| `TASK_WAITING` | `none` | Worker parked on `waiting_on` and exited 0; `continuation` starts automatically when all targets end. | Nothing; tell the user it is parked. Do not act on events of `waiting_on` targets — the continuation handles them. |
| `TASK_SUCCEEDED` | `review_output` | Exit 0 + `succeeded` report (or exit 0 for task/container/`report_trailer: false`). | Read summary; if `reports: []`, inspect `output.log`. Verify work in `cwd` before telling the user it is done. |
| `TASK_BLOCKED` | `answer_and_resubmit` | Last report was `blocked`; process exited. | Answer the question (ask the user if needed), then follow up or submit a new task ([submit.md](submit.md)). |
| `TASK_FAILED` | `inspect_log` | `failed` report, non-zero exit, signal, spawn failure, `reason: "no_report"`, or non-zero exit after `waiting`. | Run `homebased task log <id> --tail 200` (held launch refusals have `spawn_failed` and no log). Fix and resubmit, adjust timeout/env, or report to user. |
| `TASK_CANCELLED` | `none` | `task cancel`, `daemon stop --yes`, or held task cancelled (`cancel_reason`). `reports: []`. | Nothing unless rerunning. For a failed dependency, handle that dependency's event first, then submit the held work again. |
| `TASK_LOST` | `inspect_log` | Worker vanished without `exit.json` (reboot, `kill -9`). | Check `daemon status`, `output.log`, and `worker.log` in `evidence`; resubmit if incomplete. |

## Job, service, and watch events

- **Job events** (`JOB_SUCCEEDED`, `JOB_FAILED`, `JOB_CANCELLED`, `JOB_PREEMPTED`, `JOB_ATTENTION`, `JOB_BLOCKED`, `JOB_CHECK_DUE`, `JOB_GPU_IDLE`): deduplicate by `(job, seq)`. See [resource-queue.md](resource-queue.md#job-events) for GPU jobs, [ci-queue.md](ci-queue.md#events) for CI `timeout`, and [pools.md](pools.md#outputs) for `machine_released` / `machine_lost`. Run tasks have no task callback route (`TASK_PREEMPTED` appears only in task inspection data).
- **Service events** (`SERVICE_EXITED`): deduplicate by `service`. See [services.md](services.md#service_exited).

### Thread watch events

From `homebased thread watch` ([threads.md](threads.md#thread-watch)). Deduplicate by `(watch, seq)`.

Silent events (never wake the caller; only printed by an active `homebased wait`): `THREAD_CONTEXT_OVER` with `compaction.outcome: "started"` on another thread (or on your own thread while a T3 subagent, task, or job is still due to wake it), and `THREAD_WATCH_ENDED` with `reason` `unwatched`, `finished`, or `caller_gone`. No watch event is delivered to an archived/deleted caller. A `--once` watch ends on its firing event (`watch_ended: true`, `end_reason: "once"`) with no `THREAD_WATCH_ENDED`.

Fields: `watch`, `seq`, `thread`, `machine`, `target` (`reference`, `exact_reference`, `machine`, `machine_name`, `host`, `t3_thread`, `t3_link`, `session`, `provider`, `title`), `condition` (`context_above` + `limit`, or `stalled_after`), `action` (`notify` | `compact`), `context` (`tokens`, `tokens_estimated`, `context_window`, `percent`, `state`, `task_finished`, `settled`, `last_active`, `cache_warm`, `compacted_at`, or `null`), `compaction` (`{"outcome":"started|not_found|refused|unavailable","detail":...}` or `null`), `reason` (on `THREAD_WATCH_ENDED`: `unwatched`, `archived`, `deleted`, `session_gone`, `no_context_window`, `finished`, `caller_gone`; else `null`), `watch_ended`, `end_reason`, `next_action`.

| `event` | Action |
| --- | --- |
| `THREAD_CONTEXT_OVER` | If `compaction.outcome` is `started`, do nothing: the thread is already compacting (on your own thread, carry on with the work). Otherwise compact with `homebased thread compact <target.exact_reference>`, hand off to a fresh thread, or ask a non-T3 session to run `/compact`. |
| `THREAD_STALLED` | Read the last turn (`homebased thread read <target.exact_reference>` or `t3_thread_read`). Prompt it to continue/report, hand off to a fresh thread, or `homebased thread unwatch <watch>` if it already reported. |
| `THREAD_WATCH_ENDED` | Nothing unless `reason` is `archived`/`deleted`/`session_gone` and the thread still matters (watch its replacement), or `no_context_window` (re-watch with a token count such as `--context-above 150k`). |

## Parked workers

When an agent worker parks (`TASK_WAITING`), its run status is `succeeded` (exit 0), but `task show` carries a `chain` object (`state: "waiting"`, `on`, `continuation`). The continuation (`<name> (continued)`) runs automatically once every waited target ends (however it ended). Leave waited targets to the continuation — do not fix or resubmit them yourself unless the user asks. A task `after` any run in the chain waits for the final run to succeed; `task cancel` on any run cancels the active/held owner of the chain.

## Held events

With `homebased wait --long` ([t3.md](t3.md#sleeping-on-long-work)), progress events settle without waking the thread: `TASK_REPORTED`, `TASK_WAITING`, `JOB_PREEMPTED`, and `JOB_GPU_IDLE` reminders. Alerts (`JOB_ATTENTION`, `JOB_BLOCKED`, `TASK_CHECK_DUE`, `TASK_MEMORY_REVIEW`, `JOB_CHECK_DUE`, first `JOB_GPU_IDLE`) still wake it while keeping the hold. When a held worker parks, the hold moves to its continuation and also holds the progress and final events of the tasks/jobs it parked on (alerts still wake).

The final event ends the hold and carries `held_events` (oldest first): each entry has `event`, `seq`, `at`, `summary`, plus `task` or `job`. `[]` means nothing was held. Read `held_events` before acting on the final event.

## Duplicates and delivery

The origin sends task callbacks to a given thread one at a time. Each task keeps its own event order. Tasks that share a thread have no guaranteed order relative to each other.

- **Deduplication:** Delivery is at-least-once. Deduplicate by `(task, seq)`, `(job, seq)`, or `(watch, seq)` (fall back to `(task, event)` on legacy events without `seq`). Acknowledge redeliveries and take no new action. Sequences can skip because state updates and non-notifying reports consume sequence numbers.
- **Origin vs executor:** The execution machine owns the process, logs, reports, and outbox (retrying transport to origin without affecting the process). Only the origin delivers callbacks — through T3 Code when a T3 thread owns the session, else the live Claude Code messaging socket or `codex queue` using the saved origin context ([messages.md](messages.md#t3-delivery-and-compaction)). After a permanent error or 3 failed attempts, the event is marked `delivery_failed` (listed in `task show`'s `failed_events`) and appended to `callback-fallback.log`; process status is unchanged.
- **Recovery:** `homebased --json task show <id>` returns `last_event` (same JSON object) and `homebased task log <id> --tail 200` fetches the executor's log over Fleet.
