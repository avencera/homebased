# Handle a HOMEBASED_EVENT

The message is one line: the literal prefix `HOMEBASED_EVENT ` followed by one JSON object. Strip the prefix and parse the rest. Do not depend on JSON key order.

| Key | Meaning |
| --- | --- |
| `api_version` | Always `1`. |
| `event` | One of the names in the table below. |
| `task` | Task UUID. Use it for `task show`, `task log`, and de-duplication. |
| `seq` | Per-task event sequence. Present on new events. Use with `task` as the event identity. It is separate from the `seq` on each worker report. |
| `origin_machine` | Stable UUID of the machine that owns the Codex thread and sends the callback. Present on new events. |
| `execution_machine` | Stable UUID of the machine that ran the child. Present on new events. |
| `name` | Submitted task name. |
| `workload` | Discriminated union: `{"type":"agent","agent":"…","model":null\|string}`, `{"type":"task","command":[…]}`, or `{"type":"container","image":"…","args":[…]}` with optional `entrypoint` and `gpus`. |
| `thread` | The thread the event was addressed to. |
| `cwd` | The child's working directory. |
| `evidence` | Absolute task directory on the execution machine. Agent tasks contain prompt evidence, `output.log`, and `exit.json`. Task workloads omit prompt files. Container tasks also contain `container.cid`, the container ID that Docker wrote. Origin callback logs stay on the origin machine. |
| `reports` | Worker reports in `seq` order, each `{"seq", "outcome", "summary"}`. `outcome` is `succeeded`, `failed`, `blocked`, or `waiting`. `[]` when the worker never reported. |
| `process` | Tagged exit payload, or `null` for interim events. |
| `timeout_secs` | Present on `TASK_CHECK_DUE`: the configured output-inactivity timeout. |
| `next_action` | Suggested step. Follow it unless the reports say otherwise. |
| `waiting_on` | Present only on `TASK_WAITING`: the tasks and GPU queue jobs the worker waits on, in its order, each as `{"task": "<uuid>"}` or `{"job": "<uuid>"}`. |
| `continuation` | Present only on `TASK_WAITING`: the held task that continues the work once every `waiting_on` task ended and every job sent its final event. |
| `reason` | Present only when the event alone does not say why: `"no_report"` on a `TASK_FAILED` for an agent that exited 0 without reporting. |
| `memory_review` | Present only on `TASK_MEMORY_REVIEW`: `{"mem_peak", "held_bytes", "waiting_task", "waiting_peak", "blocked_secs"}`, the task's peak in GiB, the bytes its process tree held, the waiting task its unallocated peak keeps out and that task's peak in GiB, and the seconds the wait has lasted. |
| `usage` | Present only on the terminal event of a Claude worker that ran on the machine that submitted it: the tokens and list-price cost it spent, per model, as in `task usage` ([inspect.md](inspect.md)). `complete: false` marks a worker stopped before Claude Code's final accounting. |
| `held_events` | Present only on the final event of a task or job that this thread sleeps on with `homebased wait --long`: what the sleep held instead of waking the thread, as described in [Held events](#held-events). |
| `cancel_reason` | Present only when the origin cancelled a held task before it started: `{"type":"dependency_ended","dependency":"<uuid>","outcome":"failed"}`, `{"type":"requested"}` after `task cancel`, or `{"type":"superseded","by":"<uuid>"}` when a newer task with the same `coalesce` key and machine replaced it. `dependency` is a task or GPU queue job UUID. `outcome` is `failed`, `blocked`, `cancelled`, `lost`, or `unknown` when the dependency ended but no record says how. |

`process` values: `{"kind":"exit","code":n}`, `{"kind":"signal","signal":n}`, `{"kind":"cancelled"}`, `{"kind":"spawn_failed","message":"…"}`, `{"kind":"runner_lost"}`. Output inactivity never appears as a process result.

## Busy threads

An event for a thread that is running a turn waits for that turn to end, unless it needs action first. These steer into the running turn, so the agent reads them at its next tool call: the alerts `TASK_CHECK_DUE`, `TASK_MEMORY_REVIEW`, `JOB_ATTENTION`, `JOB_BLOCKED`, `JOB_CHECK_DUE`, and the first `JOB_GPU_IDLE` of an idle episode, plus a `--notify` report's `TASK_REPORTED`, `THREAD_CONTEXT_OVER`, `THREAD_STALLED`, and `SERVICE_EXITED`. Final events, `TASK_WAITING`, `JOB_PREEMPTED`, GPU idle reminders, and `THREAD_WATCH_ENDED` wait. An idle thread gets either kind at once, as a new turn.

## Job events

For `JOB_SUCCEEDED`, `JOB_FAILED`, `JOB_CANCELLED`, `JOB_PREEMPTED`, `JOB_ATTENTION`, `JOB_BLOCKED`, `JOB_CHECK_DUE`, and `JOB_GPU_IDLE`, use [resource-queue.md](resource-queue.md), or [ci-queue.md](ci-queue.md) for a CI job. These events identify a job. Deduplicate by `(job, seq)`. Their flat run fields are explicit nulls when no run exists. Final job events carry `gpu_summaries`, each attempt's GPU use with a one-line `brief`, and `JOB_PREEMPTED` carries the attempt it ended; read them before resubmitting. A job submitted with `after` that ended before it queued has `held_ending`, and its origin sent the event itself. A CI job's `JOB_FAILED` has `timeout` when the queue killed it at its `kill_after`, and `machine_released` when cloudlease deleted its temporary machine before it ended; see [pools.md](pools.md#outputs). A CI job's `JOB_PREEMPTED` has `machine_lost`, and no run, when its temporary machine was interrupted and its origin queued it again; see [pools.md](pools.md#interrupted-machines). Queue runs have no ordinary task callback route. `TASK_PREEMPTED` can appear in task inspection event data for a preempted run; handle the job through `JOB_PREEMPTED`.

## Service events

`SERVICE_EXITED` comes from `homebased service start` ([services.md](services.md#service_exited)): a service that was ready exited on its own, or its worker was lost. It identifies a service, not a task, and each service sends at most one, so deduplicate by `service`. Read its `output_tail` and restart the service only if the work still needs it.

## Thread watch events

`THREAD_CONTEXT_OVER`, `THREAD_STALLED`, and `THREAD_WATCH_ENDED` come from `homebased thread watch` ([threads.md](threads.md)). They identify a watch, not a task. Deduplicate by `(watch, seq)`. Events that ask nothing of the caller never wake it, and only a running `homebased wait` prints them: a `THREAD_CONTEXT_OVER` whose `compaction.outcome` is `started` on a thread other than the caller, one that started on the caller itself while a T3 subagent's report, or a homebased task or job, is still due to wake it, and a `THREAD_WATCH_ENDED` whose `reason` is `unwatched`, `finished`, or `caller_gone`. A `--once` watch ends with its `THREAD_CONTEXT_OVER` or `THREAD_STALLED`, which has `watch_ended: true`, and sends no `THREAD_WATCH_ENDED`.

| Key | Meaning |
| --- | --- |
| `watch` | Watch UUID. Use it for `thread unwatch`, `homebased wait --next`, and de-duplication. |
| `seq` | Per-watch event sequence. |
| `thread` | The thread the event was addressed to. |
| `machine` | UUID of the machine that keeps the watch. |
| `target` | The watched thread: `reference` as given, `exact_reference` for later commands, `machine`, `machine_name`, `host`, `t3_thread`, `t3_link`, `session`, `provider`, `title`. |
| `condition` | For a context watch, `context_above` as given and `limit` in tokens. For a stall watch, `stalled_after` as given, such as `20m`; `context.last_active` says when the thread last did anything. |
| `action` | `notify` or `compact`. |
| `context` | `tokens`, `tokens_estimated`, `context_window`, `percent`, `state`, `task_finished`, `settled`, `last_active`, `cache_warm`, `compacted_at`, or `null` when the thread is gone. |
| `compaction` | With `--action compact`: `outcome` (`started`, `not_found`, `refused`, `unavailable`) and `detail`. Otherwise `null`. |
| `reason` | On `THREAD_WATCH_ENDED`: `unwatched`, `archived`, `deleted`, `session_gone`, `no_context_window` (a percent watch whose thread runs Claude Code, which records no context window), `finished` (the T3 thread stayed done, settled or finished with its delegated task and running no turn, for an hour without activity, even while it showed `waiting`), or `caller_gone` (the T3 thread the events go to was archived or deleted, or stayed done for an hour without activity). Otherwise `null`. |
| `watch_ended` | Whether this event ends the watch: `true` on `THREAD_WATCH_ENDED` and on the firing event of a `--once` watch, `false` otherwise. Nothing more arrives for a watch after an event with `true`. |
| `end_reason` | Why the watch ended with this event: `once` on a `--once` watch's firing event, the same as `reason` on `THREAD_WATCH_ENDED`, otherwise `null`. |
| `next_action` | Suggested step, as a sentence. |

| `event` | What happened | Do this |
| --- | --- | --- |
| `THREAD_CONTEXT_OVER` | The context climbed over the limit while the thread was not running a turn and was not done (settled, or finished with its delegated task, even while it showed `waiting`). It fires again only after a reading shows the context below the limit and it climbs back. With `watch_ended: true`, a `--once` watch fired and ended. | With `compaction.outcome: "started"`, nothing; on another thread only a running `homebased wait` sees this one, and on your own thread it arrives after the compaction only when nothing else is due to wake you, so pick the work back up. Otherwise compact a T3 thread with `homebased thread compact <target.exact_reference>`, or hand its work to a fresh thread. Ask a session outside T3 to run `/compact`. |
| `THREAD_STALLED` | The watched thread sat `idle` past `condition.stalled_after`: no turn running, nothing due to wake it, and not done. It fires once per idle stretch, and again only after the thread is active and stalls again. With `watch_ended: true`, a `--once` watch fired and ended. | Read the thread's last turn (`t3_thread_read`, or `homebased thread context <target.exact_reference>`). If it ended without its report, send it a message to carry on or report, or hand its work to a fresh thread. If it already reported, run `homebased thread unwatch <watch>`. |
| `THREAD_WATCH_ENDED` | The watch's last event, except after a `--once` watch fired. | Nothing, unless `reason` is `archived`, `deleted`, or `session_gone` and the thread still matters; then watch its replacement. `unwatched` and `finished` reach only a running `homebased wait`; for `finished`, watch the thread again only if it takes new work. For `no_context_window`, watch the thread again with a token count such as `--context-above 150k`. `caller_gone` reaches only a running `homebased wait`; nothing to do. No watch event of a caller whose T3 thread is archived or deleted is delivered; only a running wait gets it. |

## Event table

| `event` | `next_action` | What happened | Do this |
| --- | --- | --- | --- |
| `TASK_REPORTED` | `read_report` | Worker sent an interim report with `--notify`. The process is still running; `process` is `null`. | Read the single report. If it is `blocked`, prepare the answer, but do not resubmit yet: the exit event still follows and the worker may have continued. |
| `TASK_CHECK_DUE` | `inspect_task` | The child was still live after it wrote no output for the full inactivity timeout. `process` is `null`, and status is unchanged. | Inspect current status and recent logs because output can resume after the event. If the evidence does not show whether the task can make progress, tell the user that the state is uncertain and leave it running. Cancel or intervene only when evidence requires it. A terminal event still follows later. |
| `TASK_MEMORY_REVIEW` | `review_memory_peak` | For ten minutes, the part of the task's `mem_peak` it has not allocated alone kept the first task waiting for memory from starting. Sent once per task. `process` is `null`; the task keeps running and keeps its peak. | Decide from evidence whether a later phase of the task, such as a join or a final write, still needs the declared peak: a comparable run's high water, the work left, and every child it starts. If it does, or you cannot tell, leave it running and tell the user that it holds `waiting_task` back. If it clearly does not, lower it in place with `homebased --json task peak <task> <GiB>` to what the remaining phases need plus about 10%; the task keeps running, work submitted `--after` it still waits for it to succeed, and its claim drops to the new peak, or to what it already holds if that is more, which gives `waiting_task` the difference. Do not cancel and resubmit for this. A terminal event still follows later. `task show` gives the review as `last_event` until a later event replaces it. |
| `TASK_WAITING` | `none` | An agent worker reported `waiting` and exited 0. It submitted the long tasks and jobs in `waiting_on`; `continuation` starts on its own once every one of them ended, however it ended. | Nothing. Tell the user the work is parked on `waiting_on`. Do not act on the events of the `waiting_on` tasks and jobs yourself: they still arrive here with their own `next_action`, but the continuation reads and handles them. Act on the continuation's own events. |
| `TASK_SUCCEEDED` | `review_output` | Exit 0 and the last report was `succeeded`. For a task, a container, or an agent with `report_trailer: false`, exit 0 with no reports. | Read the last summary. With `reports: []` (normal for task workloads) read `output.log` before trusting the result. Verify the work in `cwd` before telling the user it is done. |
| `TASK_BLOCKED` | `answer_and_resubmit` | The last report was `blocked`. The process has exited. | Answer the question. If it needs the user, ask them. Then submit a new task whose prompt contains the answer (see submit.md). |
| `TASK_FAILED` | `inspect_log` | Last report `failed`, non-zero exit, signal, or spawn failure. Also an agent with the report trailer that exited 0 without any report (`reason: "no_report"`), and one that reported `waiting` and then exited non-zero, which parks nothing. | Run `homebased task log <id> --tail 200`. Decide: fix the prompt and resubmit, raise the check timeout, fix the environment for `spawn_failed`, or report to the user. A held task whose start was refused, for example because its `cwd` no longer exists, has a `spawn_failed` message and no log. |
| `TASK_CANCELLED` | `none` | `task cancel` or `daemon stop --yes` ended it. With `cancel_reason`, the task never started: a dependency in its `after` list ended without success, it was cancelled while held, or a newer task with its `coalesce` key replaced it. `reports` is `[]`. | Nothing unless the user wants it rerun. For a failed dependency, handle that task's or job's own event first, then submit the held work again. |
| `TASK_LOST` | `inspect_log` | The worker process disappeared without writing `exit.json`, for example after a machine reboot or a `kill -9`. | Check `homebased --json daemon status`, the log, and `worker.log` in the evidence directory. Resubmit if the work is incomplete. |

## Held tasks

A task submitted with `after` stays on its origin until each dependency succeeds, a job dependency at `JOB_SUCCEEDED`; the origin sends its events like any other task. When it cannot start, the origin sends its only event itself: `TASK_CANCELLED` with `cancel_reason`, or `TASK_FAILED` with `spawn_failed`. Tasks held on a cancelled task are cancelled in turn, each with a `cancel_reason` that names the task it waited on.

## Parked workers

A worker that needs a long command submits it as its own task or GPU queue job, reports `waiting` on it, and exits; you get `TASK_WAITING`. Its run task is finished, and its status reads `succeeded` because the process exited 0, but the work is not: `task show` has a `chain` object whose `state` is `waiting`, with `on` and `continuation`. The continuation is a held task named after the worker with ` (continued)`. It starts once every waited task ended and every waited job sent its final event, and gets the worker's notes. A Codex continuation resumes the run's thread when one is known and receives only the continuation block. Otherwise it starts a fresh session with the original prompt plus the block. Other agents always start a fresh session with the original prompt plus the block. The continuation's events come to this thread like any task's, and it can park again.

- Leave the waited tasks and jobs to the continuation. Their final events still arrive, but do not resubmit or fix them yourself unless the user asks. A thread that sleeps on the worker gets them only in the chain's `held_events` ([Held events](#held-events)).
- The runs of one unit of work form a chain. A task held `after` any of its runs waits for the chain's last run and starts only if that run succeeds; parking is not an outcome.
- `task cancel` on any run of a chain cancels the run that owns the work now: the held continuation, or the running one. The response names that run.

## Held events

After `homebased wait --long` ([t3.md](t3.md#sleeping-on-long-work)), progress events of the held tasks and jobs settle without waking the thread: `TASK_REPORTED`, `TASK_WAITING`, `JOB_PREEMPTED`, and `JOB_GPU_IDLE` reminders. Alerts still wake it: `JOB_ATTENTION`, `JOB_BLOCKED`, `TASK_CHECK_DUE`, `TASK_MEMORY_REVIEW`, `JOB_CHECK_DUE`, and the first `JOB_GPU_IDLE` of an idle episode. The task's or job's final event, a `TASK_*` terminal event or `JOB_SUCCEEDED`, `JOB_FAILED`, or `JOB_CANCELLED`, wakes it and ends the sleep, and its line carries `held_events`: one entry per held event, oldest first, each `{"event", "seq", "at", "summary"}`, where `at` is when a job event happened or when the daemon held a task event. A held task event also has `task`, and a held job event `job`, since one list can span several runs and targets.

When a held worker parks, the hold moves to its continuation, and the tasks and jobs it parked on are held with it when their events come to this thread, as a worker's own submissions do. Their progress events and their final events join the chain's list, and only their alerts wake the thread; the continuation reports on them. So the chain's last final event lists, in order, each `TASK_WAITING` of the chain, the reports of its runs, and the events of what each run parked on.

`summary` is one short line, such as `report 2 (succeeded): tests pass`, `parked on task <uuid>, job <uuid>; continues as task <uuid>`, or `run 3 preempted on gpu0; requeued`. `[]` means nothing was held. A connected `homebased wait` that printed the final event prints the same line.

Read `held_events` before acting on the final event: the reports, parks, preemptions, and parked-on outcomes it lists are the progress you did not see. A final event carries the whole `reports` list as usual.

## Duplicates

Delivery is at-least-once. For new events, use `(task, seq)` as the identity. If the same pair arrives again, it is a redelivery; acknowledge it and take no new action. Do not use the event name alone: one task can have several `TASK_REPORTED` callbacks. New callback sequence values can skip because state changes and non-notifying reports also use the per-task sequence.

Older events do not have `seq`. For those messages, use `(task, event)` as the fallback identity. A `TASK_CHECK_DUE` or `TASK_REPORTED` followed by a different exit event for the same task is the normal multi-message case, not a duplicate. The exit event carries the full `reports` list.

## Origin and execution machines

The execution machine owns the child process, reports, logs, and event outbox. The origin machine owns the task route, the Codex thread, and callback delivery. Only the origin machine delivers events. When the thread id is a live Claude Code session on the origin, it writes the event to that session's messaging socket. Otherwise it runs `codex queue`. It uses the `PATH`, `HOME`, current directory, and resolved Codex path saved at submission. It does not use the executor's environment or `cwd`.

The executor keeps an event until the origin confirms that it stored the event. It retries when the origin is not reachable. A transport outage does not change process status or stop the child. The origin also saves each callback before it tries `codex queue`, and resumes pending delivery after restart.

Callback delivery is at-least-once. The origin reserves up to three queue-command attempts per callback event. A crash after Codex accepts a message but before Homebased records success can cause a duplicate. After a permanent error or three failed attempts, Homebased records that event as `delivery_failed` and continues with later events. Callback failure does not change the process result. `task show` reports failed event sequences in `failed_events`.

## Reading the evidence

```bash
homebased --json task show <id>          # status, workload, check timeout, exit_reason, reports, output_log, last_event
homebased task log <id> --tail 200       # reads the executor log through the local daemon
```

`task show --json` needs the local daemon socket. It returns `last_event` with the same object as the message, so you can recover an event you missed. For a remote task, the daemon asks the executor for the log. See [inspect.md](inspect.md) for offline behavior.
