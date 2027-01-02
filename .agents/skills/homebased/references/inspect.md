# Inspect and cancel tasks

Inspection commands use the local daemon socket. Only `task report` (writes SQLite directly) and `daemon status` work while the socket is down.

## List

```bash
homebased --json task list --thread <thread-uuid>          # this thread's tasks
homebased --json task list --active                        # in flight (held,queued,running)
homebased --json task list --running --limit 20            # newest 20 running tasks
homebased --json task list --status running,queued         # explicit status list
homebased --quiet task list --status running               # bare ids, one per line
```

`--status` (repeatable or comma-separated): `held`, `queued`, `running`, `succeeded`, `failed`, `cancelled`, `lost`, `preempted`. `--active` expands to `held,queued,running`; `--running` expands to `running` (the three filter flags are mutually exclusive). `--limit <n>` picks at most the `n` newest matching tasks, prints them oldest first, and sets `"has_more": true` (plus a stderr notice in plain-text mode) when older matches were omitted. `held` covers tasks waiting on `after`, `wait_for_machine`, `mem_peak`, or a parked worker's continuation. A parked worker itself reads `succeeded` (exit 0) with a `chain` object showing `waiting`.

`task list` reads this machine only (including remote tasks held here), in creation order (UUID v7). Entry fields: `id`, `name`, `status`, `workload`, `thread`, `worker_thread` (omitted when unknown), `cwd`, `project_root`, `origin_machine`, `execution_machine`, `pid`, `callback`, `timeout_secs`, `check_timeout`, `exit_reason`, `cancel_requested_at`, `created_at`, `updated_at`, plus optional `after`, `chain`, `mem_peak`, `priority`, and `memory_wait`.

## Show

```bash
homebased --json task show <id>
```

| Field | Meaning |
| --- | --- |
| `name`, `status` | Goal label and status (above) |
| `wait_for_machine`, `coalesce` | Present on origin for tasks submitted with `wait_for_machine` |
| `after` | Dependencies as `{"task": "<uuid>", "state": "pending"\|"ended", "outcome"?: ...}` (job entries add `"kind": "job"`) |
| `chain` | Parked-worker chain: `id` (first run), `run`, `runs`, `state` (`running` + `current`; `waiting` + `current`, `on`, `continuation`; `ended` + `outcome`) |
| `workload` | `agent` (`agent`, `model`, optional `reasoning`), `task` (`command`), or `container` (`image`, `args`, optional `entrypoint`, `gpus`; `env` omitted) |
| `worker_thread` | Claude session id (set at start; target of `message send --worker`) or Codex thread id (extracted from first 64 KiB of `output.log` at exit) |
| `exit_reason` | `null` while running, else tagged `exit`, `signal`, `cancelled`, or `spawn_failed` |
| `callback` | Terminal delivery state: `pending`, `sending`, `waiting`, `sent`, `held` (settled into `wait --long` without waking), `failed`, or `null` (executor of remote task or GPU queue run) |
| `reports` | `seq`, `outcome`, `summary`, `reported_at`, optional `notified_at`; `waiting` adds `waiting_on` and `notes` |
| `evidence`, `output_log` | Execution task dir and combined stdout/stderr path (`output_pruned_at` set if retention pruned them) |
| `last_event` | Last callback event object (`null` while running with no interim event) |
| `pid`, `timeout_secs`, `check_timeout` | Display pid (liveness is `runner.lock`), inactivity timeout, `pending`\|`sent` |
| `mem_peak`, `priority`, `memory_wait` | Memory admission: `mem_peak` when submitted with one, `priority` on local tasks, `memory_wait` while held at the memory gate (`room` or `unreadable`), or `gpu_job_wait` (`job`, `priority`) while held behind a GPU job |
| `container` | Container tasks only: `name`, `image`, `container_id`, `started_at`, `exit_evidence` |
| `created_at`, `updated_at` | Insert time and last update (finish time once terminal) |

Fleet-aware `task show` checks known Fleet machines in parallel when not local and adds `origin_machine`, `execution_machine`, `found_on`, `availability` (`held`/`not_started`/unavailable marker), `submission`, `last_accepted_seq`, `last_settled_seq`, `last_update`, and `failed_events`. If an origin route's executor is offline, returns cached state rather than `task_not_found`. If any peer fails to answer definitively, returns retryable `cluster_lookup_incomplete` (never `task_not_found`).

## Log and retention

```bash
homebased task log <id> --tail 100
homebased task log <id>                                # streams full log in bounded chunks
homebased --json task log <id>                         # first bounded chunk: {"id", "log", "truncated", "offset", "next_offset", "total_bytes", "has_more"}
homebased --json task log <id> --offset <n> --limit <m>
```

Fetches `output.log` from the execution machine (over Fleet if remote). `--tail` caps at 5000 lines and 1 MiB (`truncated: true` if anything was dropped). Omitting `--tail` streams the full log in 128 KiB chunks in plain-text mode; `--json` returns one bounded page (4 B to 128 KiB, page forward with `--offset <next_offset>` while `has_more` is true). Direct HTTP reads to `/v1/tasks/{id}/log` without `tail`, `offset`, or `limit` cap at 1 MiB. Returns `task_unavailable` if executor is offline or log missing, `task_not_started` for unstarted/held tasks, and `output_pruned` if pruned by retention.

Retention prunes finished task/job/message dirs older than `max_age` (default 14d; CI clones 7d) once events settle and nothing references them, keeping each thread's newest few (3 tasks, 1 job). Ended service runs older than 14d lose their row and `services/<id>` log too (`service_not_found` afterward), keeping 3 per owner thread and each standing service's newest 32 runs. Append-only logs (`compactions.jsonl`, `callback-fallback.log`) rotate to a single `.1` backup at 10 MiB. Terminal, settled, unreferenced SQLite history rows older than `retention.history_max_age` (default 90d; `"off"` disables) are pruned in bounded batches across tasks, jobs, routes, receipts, messages, watches, and lineage, and each pass runs bounded incremental vacuum, passive WAL checkpoint, and `PRAGMA optimize` (`homebased gc --vacuum` also upgrades legacy DBs to `auto_vacuum = INCREMENTAL`). Size caps (`max_size_gib`, off by default) can prune disk dirs sooner, never before `retention.min_age` (min 3d). Copy needed files out of `evidence` promptly. `homebased gc --dry-run` previews pruning; `homebased gc [--vacuum]` prunes now.

Retention also soft-deletes T3 Code threads idle longer than `[retention.t3] max_age` (default 7d, at most `batch_limit` = 100 per pass) through T3's own `thread.delete`, so T3 purges their history from `statev2.sqlite`. It never deletes pinned, snoozed, scheduled, running, waiting, or recent threads, threads with background work (command, monitor, provider background task, PR watch), an undelivered subagent result, or an unconsumed merge-back, threads homebased still uses (open child-thread link, live watch or one whose last event is undelivered, sleeping thread, live service, unfinished task or job here or on another Fleet machine), or a thread whose subagent or side chat is kept. A deleted thread is gone from T3; to keep an old thread, pin it. `[retention.t3] enabled = false` turns this off. The `gc` report's T3 part shows what was deleted, what was kept and why, and points to `t3 doctor --fix` when the file cannot shrink on its own. `gc` exits non-zero when `statev2.sqlite` is unreadable, T3 is unreachable or older than 0.1.12 (which deletes without purging) with threads to delete, or T3 refuses a delete; a machine without T3 does not fail it.

## Wait

```bash
homebased wait [--next] [--final-only] [--timeout <dur>] <id> [<id> ...]   # 1–16 task, job, or watch ids
homebased wait --long <id> [<id> ...]                                      # sleep: hold targets and exit 0 at once
```

Streams `HOMEBASED_EVENT` lines for tasks, GPU/CI jobs, and thread watches submitted/created by this session on this machine (following `TASK_WAITING` to continuations), taking events in place of normal delivery while connected (unprinted events fall back after ~5s; reconnects across daemon restarts for up to 5m). Errors: `wait_unavailable` (wrong thread/machine, detached, run task, unconfirmed/refused job), `wait_target_not_found`, `wait_target_ambiguous`. See [t3.md](t3.md#waiting-in-a-claude-thread) for T3 usage and `--long` sleep rules, and [events.md](events.md#held-events) for `held_events`.

## Usage

Homebased extracts Claude Code token accounting from finished local Claude workers' `output.log` (their sessions aren't persisted unless `persist_session: true`, so worker tokens never duplicate `~/.claude/projects` transcripts):

```bash
homebased --json task usage --since 7d                   # totals, by_model, by_day, by_thread, tasks
homebased --json task usage --since 24h --thread <uuid>  # one submitting thread
homebased task usage --by thread                         # human table: model (default), day, thread, task
```

- Counts by submission time. `cost_usd` is Claude Code's reported list-price cost.
- `complete: false` (counted in `partial_tasks`) marks cancelled/failed/lost runs lacking final accounting (token counts are lower bounds; cost omitted).
- Local Claude workers only — run on each executing machine. A Claude worker's session id equals its task id, so a `thread` matching another task's id came from that worker. The same `usage` object appears on local Claude terminal events.

## Dashboard HTTP API

Served only when `--web-listen` / `HOMEBASED_WEB_LISTEN` is an `ip:port` ([setup.md](setup.md#dashboard-listener)). Check URL via `homebased --json daemon status` (`web` field).

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/status` | Daemon version, pid, socket, `web`, `in_flight` |
| `GET /v1/tasks`, `GET /v1/tasks/<id>`, `GET /v1/tasks/<id>/log?tail=<n>` | Local tasks (`status`, `thread`, `limit`) and log tail (`POST /v1/tasks` returns 405; socket-only) |
| `GET /v1/fleet/roster`, `GET /v1/fleet/tasks`, `GET /v1/fleet/queues` | Fleet roster, tasks (`status`, `thread`, `limit`, `machine` -> `has_more`, `machines`), and queues (`machine`) |
| `GET /v1/usage?since=<RFC3339>&thread=<uuid>` | Same JSON as `task usage` |
| `GET /v1/files/origin` | Content origin `port` and `https_port` |
| `POST /v1/tasks/<id>/cancel` | Cancel task (requires same-origin JSON) |
| `POST /v1/resource/jobs/<id>/{move,cancel,preempt,gpu-idle}`, `POST /v1/resource/{release,label}` | Queue controls (same-origin JSON; job submit and resource register are socket-only) |

## Task directory

`evidence` is `<home>/tasks/<id>/` on the execution machine (`<home>` is `--home`, `HOMEBASED_HOME`, `$XDG_STATE_HOME/homebased`, or `~/.local/state/homebased`; SQLite DB is `homebased_v1.sqlite` — never edit it).

| File | Content |
| --- | --- |
| `prompt.txt`, `prompt.trailer.txt`, `prompt.feed.txt` | Agent only: submitted prompt, trailer, and actual fed prompt |
| `output.log`, `exit.json` | Combined child stdout/stderr; exit record (`exit.json` absent for `lost`) |
| `callback.log`, `delivery.lock` | Origin only: last T3 / Claude socket / `codex queue` delivery attempt and lock |
| `runner.lock`, `worker.log` | Execution liveness lock and worker parent stderr |

## Cancel

```bash
homebased --json task cancel <id>
homebased --json cancel <id>   # any task, GPU/CI job, or service id
```

`homebased cancel` does what `task cancel`, `resource job cancel`, or `service stop` does for the kind the id names (local services and jobs first, then the task lookup below).

- Sends SIGTERM to the worker -> child process group, then SIGKILL after 10s. For `agent` tasks, also stops out-of-group processes carrying `HOMEBASED_TASK_ID` and tracked descendants (never homebased itself); plain `task` runs leave out-of-group processes alone.
- Idempotent on terminal tasks (exits 0, preserves actual result).
- On any run of a parked chain, cancels the active or held run that owns the work (`id` in response names it).
- On a held task on its origin, cancels before start (`cancel_reason: {"type":"requested"}`) and cascades to dependents (running on another machine returns `usage`).
- For remote tasks, stores a local cancel request and retries delivery (`delivery.state`: `pending` or `delivered`; check `task show` to confirm exit). Returns `cluster_lookup_incomplete` if Fleet lookup cannot verify the task.
