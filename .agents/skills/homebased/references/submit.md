# Submit a task

For GPU work, use [resource-queue.md](resource-queue.md). `after` accepts both task UUIDs and GPU queue job UUIDs (never a job's run task UUID).

## 1. Thread and machine

Leave `thread` out of the spec. `task submit`, `task run`, and `resource job submit` fill it in:

- Inside a worker (`HOMEBASED_TASK_ID` set): the parent task's thread (none if the parent's origin is another machine).
- Otherwise: the calling Codex thread, Claude Code session, Antigravity conversation, or Cursor session from `CODEX_THREAD_ID`, `CODEX_SESSION_ID`, `CLAUDE_CODE_SESSION_ID`, `ANTIGRAVITY_CONVERSATION_ID`, or the active session of `T3CODE_THREAD_ID` in local T3 state.
- Plain terminal: none (`task` and `container` run detached and `homebased wait` cannot follow them; `agent` requires a thread).

Set `thread` only to target another known session, or `null` for a detached `task`/`container` (nil UUID is refused). Unknown ids fail with `unknown_thread` ([errors.md](errors.md)).

If a session has no live process, a T3 Code thread owning it gets the event as a new turn; otherwise the event waits until a process returns, failing to `callback-fallback.log` after 3 days. Chain phases with `after` instead of depending on a live session.

Always submit on the machine that owns the thread. Set `machine` (or `task run --machine`) to execute on another Fleet machine.

## Run a command

For a `task` workload, skip writing a spec:

```bash
homebased task run --name "release build" --timeout 2h -- cargo build --release
homebased task run --name "eval on forge" --machine forge --cwd ~/code/project -- just eval
```

Runs in the current directory (`--cwd` overrides; with `--machine`, paths under `$HOME` are sent as `~/...`). Arguments after `--` are an argv array with no shell (use `-- sh -lc '...'` for pipes or `&&`). Supports `--after`, `--wait-for-machine`, `--dry-run`, `--request-id`, `--allow-other-thread`, `--mem-peak <GiB>`, `--priority high|medium|low`, `--gpu-visible` (`"gpu": "visible"`), and `--no-envrc` (`"envrc": "ignore"`). Without `--name`, the command line is used. `--timeout` (default `1h`, min `30m`) sets the output-inactivity check (`TASK_CHECK_DUE`); it never kills the child.

## 2. Choose the workload

| Work | `workload.type` |
| --- | --- |
| Long commands (`cargo build`, tests, renders) or CI watches (`gh pr checks … --watch`) | `task` |
| Model must reason and produce a report | `agent` |
| Pinned Docker image (e.g., checkpoint evaluation) | `container` |

- `task` runs an argv array with no shell (use `["sh", "-lc", "..."]` if needed).
- `container` runs a pinned image directly under Homebased (create, save ID, start, stream logs, wait, remove; task exit code = container exit code). Never submit `docker run` as a `task`.

## 3. Write the prompt file (agent only)

Write the prompt to a file (temp dir is fine — homebased copies it to `prompt.txt`):

```bash
dir=$(mktemp -d)
cat > "$dir/prompt.md" <<'PROMPT'
...
PROMPT
```

The prompt must stand alone (workers have no conversation history):

- State the goal, definition of done, constraints, verification steps, and key files (absolute or relative to `cwd`).
- Say what to do if blocked: report `blocked` with the exact question (workers cannot ask mid-task).
- Omit reporting instructions and do not ask for `RESUME.md`: `report_trailer` (default `true`) appends `task report` and parking (`waiting`) instructions.
- Claude workers run with `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1` (no `run_in_background`; timed-out foreground commands are killed).

## 4. Write the spec

Examples:

```json
{
  "api_version": 1,
  "name": "implement file browser",
  "cwd": "/home/praveen/code/project",
  "timeout": "1h",
  "workload": {
    "type": "agent",
    "agent": "claude",
    "model": "fable",
    "prompt_file": "/tmp/tmp.abc/prompt.md"
  }
}
```

```json
{
  "api_version": 1,
  "name": "evaluate checkpoint 12",
  "cwd": "/shared/project",
  "timeout": "2h",
  "workload": {
    "type": "container",
    "image": "registry.example/eval@sha256:<64-hex-digest>",
    "entrypoint": ["/usr/bin/python3", "-m", "eval"],
    "args": ["--checkpoint", "/data/checkpoints/12"],
    "gpus": "all",
    "memory": "24g",
    "network": "none",
    "read_only": true,
    "shm_size": "4g",
    "mounts": [
      { "source": "/shared/checkpoints", "target": "/data/checkpoints", "read_only": true },
      { "source": "/shared/eval-output", "target": "/out" }
    ],
    "env": { "HF_HOME": "/out/cache" }
  }
}
```

Top-level fields (run `homebased task schema` for full JSON Schema; unknown/cross-variant fields fail with `invalid_spec` and a JSON pointer):

| Field | Req | Notes |
| --- | --- | --- |
| `api_version` | yes | `1` |
| `thread` | no | Filled in by submit; set only for another session or `null` (nil UUID refused) |
| `name` | yes | Short goal label (trimmed, 1–120 Unicode scalars, no line breaks or control chars) |
| `cwd` | yes | Existing accessible host directory on the execution machine (`~/` allowed for remote; other relative paths invalid remotely). For `container`, still a host path — use `workload.workdir` for the in-container dir |
| `machine` | no | Remote Fleet machine to execute on; origin stays here |
| `timeout` | no | Humantime output-inactivity check (default `1h`, min `30m`). Writes to `output.log` reset it; expiry sends `TASK_CHECK_DUE` and never kills |
| `after` | no | 1–16 unique task or GPU queue job UUIDs submitted through this daemon |
| `wait_for_machine` | no | `true` holds a remote task here until `machine` accepts it (requires `machine`) |
| `coalesce` | no | With `wait_for_machine`: 1–64 chars `[A-Za-z0-9._:-]`; cancels older waiting tasks with the same key and machine |
| `mem_peak` | no | Peak host memory in GiB (`> 0`, `<= 1024`), local Linux only, not with `machine` |
| `priority` | no | `high`, `medium` (default), or `low` at this machine's memory gate; not with `machine` |
| `gpu` | no | `"hidden"` (default, sets `CUDA_VISIBLE_DEVICES=""`) or `"visible"` (unset) for `task`/`agent` |
| `workload` | yes | Tagged by `type`: `agent`, `task`, or `container` |

Agent workload fields (`type: "agent"`):

| Field | Req | Notes |
| --- | --- | --- |
| `agent` | yes | `codex`, `claude`, `grok`, or `opencode` |
| `prompt` / `prompt_file` | one | Prefer `prompt_file`. Relative paths resolve against `cwd` locally; use absolute paths on origin for remote tasks (CLI sends prompt text) |
| `model` | no | Passed unchanged (`-m` for codex/grok, `--model` for claude/opencode, e.g. `provider/model#variant` for opencode). No allowlist |
| `extra_args` | no | Appended after unattended flags. Homebased deduplicates exact managed standalone flags and drops conflicting value flags: Codex `-C`/`--cd`/`-s`/`--sandbox` (always full access), Grok `--cwd`, and Codex/Grok `-m`/`--model` when `model` is set. Claude defaults to `--output-format stream-json --verbose` (overridable via `--output-format`; `stream-json` adds `--verbose`), sets `--autocompact 100k` for `haiku`/`claude-haiku-*` unless overridden, and refuses `--session-id`, `--resume`, `-r`, `--continue`, `-c`, `--fork-session`, `--from-pr` (`invalid_spec`; use `resume_thread`). OpenCode defaults to `--format json` and reserves agent/cwd/model/prompt/session/server/standalone flags |
| `report_trailer` | no | Default `true`. With `true`, exit 0 without reporting ends `TASK_FAILED` (`reason: "no_report"`); with `false`, exit 0 succeeds |
| `resume_thread` | no | `codex` or `claude` only (`null` ignored). Codex resumes the thread on stdin (one active resume at a time); Claude forks the saved session into the new task's session id |
| `persist_session` | no | Claude only, default `false`. `true` keeps the session under `~/.claude/projects` so `task followup` can resume it |

Task workload fields (`type: "task"`):

| Field | Req | Notes |
| --- | --- | --- |
| `command` | yes | Non-empty argv (`command[0]` non-empty, no NUL bytes, no shell) |
| `envrc` | no | `"load"` (default: loads direnv-allowed `.envrc` for `cwd`; never runs `direnv allow`) or `"ignore"` |

Container workload fields (`type: "container"`, Linux Docker Engine; `docker` must be on executor `PATH`):

| Field | Req | Notes |
| --- | --- | --- |
| `image` | yes | Digest-pinned (`sha256:<64 hex>` or `name@sha256:<64 hex>`); tags refused; must already exist locally (no pull) |
| `memory` | yes | Bytes or binary unit (`512m`, `24g`), min 6 MiB; also sets swap limit. Docker runs outside the daemon's cgroup, so this is the container's only memory limit |
| `shm_size` | no | Size of `/dev/shm` in bytes or binary units (`64m`, `4g`). Must be positive and cannot exceed `memory`. Omit for Docker's default. |
| `network` | no | Only `"none"` is accepted. This leaves only loopback. Omit for Docker's default network. |
| `read_only` | no | Set to `true` for a read-only root filesystem. Defaults to `false`. Each bind mount keeps its own setting. |
| `entrypoint`, `args` | no | Argv arrays (not shell strings) |
| `gpus` | no | `"all"` or array of device indices |
| `user` | no | Numeric `uid:gid` (default: daemon user) |
| `workdir` | no | Absolute working dir inside the container |
| `mounts` | no | `[{source, target, read_only}]` (`read_only` default `false`). `source` must exist on execution machine; Docker/containerd sockets and parent dirs refused |
| `env` | no | Explicit key/value map; nothing passes from host |

Both sizes have a maximum of 8 PiB (9,007,199,254,740,992 bytes). For remote tasks and jobs, `"network": "none"`, `"read_only": true`, or an explicit `shm_size` requires cluster protocol 13 or later. Older peers can inspect jobs but do not see these fields.

If a reachable executor lacks protocol support, Homebased refuses the task before it can replace older waiting work. If the executor is offline, Homebased checks at launch. A waiting task that fails this check gets a `TASK_FAILED` event. Use `task show` to see the reason.

Unmodeled Docker options (privileged, host PID/IPC, extra devices, capabilities, restart policies) are unsupported; containers always run with `--init` and no restart policy. If the watching worker stops, the daemon adopts the container (`homebased-<task-uuid>`) and resumes watching; unreadable exit codes end `lost`. `task show` adds a `container` object.

**Origin vs executor environment:** Local tasks inherit the submitter's `PATH` and `HOME`. Remote tasks use the executor daemon's environment, `HOME`, agents, and toolchain (expanding `~/` on the executor). The origin retains the submitter's `PATH`, `HOME`, `cwd`, and resolved `codex` path solely for callback delivery. Children receive `HOMEBASED_TASK_ID` and `HOMEBASED_HOME` (and for OpenCode, child-only `OPENCODE_PERMISSION={"*":"allow"}`, `OPENCODE_CONFIG_CONTENT`, and `PWD`).

## 5. Dry run, then submit

```bash
request_id="$(uuidgen)"
homebased --json task submit --spec "$dir/spec.json" --request-id "$request_id" --dry-run
homebased --json task submit --spec "$dir/spec.json" --request-id "$request_id"
```

- `--dry-run` validates the spec, checks `thread` and `cwd`, resolves the executable (asking the remote executor when `machine` is set), and prints normalized spec, child argv (with `<task-id>` placeholder for Grok and `docker container create` preview for containers), and stdin policy. Stores nothing.
- Pass `--request-id <uuid>` to retry safely after a lost response or `submission_outcome_unknown` with the unchanged spec (changed content returns `submission_conflict`). Local submits auto-retry `submission_outcome_unknown` and `daemon_busy` for ~90s; remote submits return `submission_outcome_unknown` immediately while the origin daemon polls the executor about once a minute (after 1m old, and at startup) without resending.
- Submit returns `{"api_version": 1, "id": "...", "task_id": "...", "request_id": "...", "status": "queued"|"held"}`.

### Start after other tasks

Set `after` (or `--after`) to hold a task on its origin until every dependency succeeds (`TASK_SUCCEEDED` or `JOB_SUCCEEDED`):

- A parked worker (`TASK_WAITING`) is not finished; a task `after` any run of its chain waits for the chain's last run to succeed.
- Every dependency must be submitted through this daemon (`unknown_dependency` otherwise; run task UUIDs fail with `usage`; already-unsuccessful dependencies fail with `dependency_failed`).
- If all dependencies already succeeded, the task starts immediately (`queued`); otherwise `held` with final task id.
- If a dependency ends without success (or `unknown`), the held task is cancelled (`TASK_CANCELLED` with `cancel_reason`), cascading to tasks held on it. `JOB_PREEMPTED` keeps it held.
- A remote held task waits while its executor is unreachable and starts when it returns.
- `after` is part of request identity for retries. `task followup` has no `--after` flag — write a spec instead.

### Wait for an offline machine

Set `wait_for_machine: true` with `machine` for machines that sleep (e.g., laptops). The daemon probes readiness before sending, returning `queued` if ready or `held` otherwise and retrying whenever the machine answers. A battery-powered Mac answers ready after 2 minutes of unbroken user activity (avoiding dark wakes); desktop Macs and Linux answer ready immediately (`power.waiting_tasks = "always"|"when_in_use"` in executor config overrides).

Add `coalesce` when only the newest request matters. Older tasks with the same key and machine keep waiting until the replacement is accepted or refused. Acceptance cancels them (`cancel_reason: {"type":"superseded","by":"<newer>"}`). Refusal lets them proceed through the usual launch checks. Both `wait_for_machine` and `coalesce` stay on the origin, appear in `task show`, and are part of request identity.

### Wait for host memory

Memory admission is opt-in: leave `mem_peak` off by default (builds, tests, CI watchers, waiting tasks) so they start immediately. Set `mem_peak` (or `--mem-peak`) on Linux only when an OOM kill would waste significant time (long ML/indexing runs or large jobs that must not overlap), instead of writing shell gates.

- **Admission:** The daemon holds the task as `held` until current cgroup memory (daemon cgroup + sibling `run-*.scope`s, excluding reclaimable file cache but keeping shmem/unevictable) + promised unallocated room of started/ahead items + this peak fits under the bar (default `40 GiB`). Order: tasks by `priority` (`high` > `medium` > `low`) and submit order, with each GPU queue job (serving order) ahead of tasks at its level or lower, so a `high` task goes ahead of a `medium` job. Waiting items reserve their room so smaller items behind cannot jump ahead. A GPU job with `--hold-room` waiting on a busy GPU reserves the difference against tasks.
- **Sizing:** Use a comparable completed run's high water (all children, largest phase) + ~10%. Never copy a self-imposed cap (a started task reserves its full peak until it ends). Without evidence, state your estimate and lower it once high water is clear:
  - `homebased --json task peak <id> <GiB>`: lowers peak in place on the submitting machine (task keeps running; peak only goes down; a task that then outgrows it is not stopped, so lower only when no later phase needs the room; answers `TASK_MEMORY_REVIEW` after 10m if remaining phases don't need the room).
  - `homebased --json task priority <id> high|medium|low`: changes level while still waiting for memory.
- **Producer/consumer:** If a consumer needs its peak only after a producer writes output, avoid deadlock by running a no-peak gate task that waits for first output and chaining the consumer `--after` the gate. If producer + consumer peaks exceed the bar together, chain the consumer `--after` the producer.
- **Limits:** Peaks over the bar or on non-cgroup-v2 daemons (macOS) fail with `invalid_spec`; `mem_peak` with `machine` fails with `usage`. `mem_peak` is part of request identity (retries send the original submitted peak even after `task peak`); `priority` is not. Tasks run with OOM score +300 above the daemon (`OOMPolicy=continue`), so tasks are killed before the daemon if the cgroup hits `MemoryMax`.
- **GPU jobs waiting for memory:** while a GPU job waits for memory on a free GPU, tasks and CI jobs at its level or lower without `mem_peak` stay `held` until it starts (never killed if already running), and tasks with a peak at those levels start only if they fit beside it. The order runs one way: a `high` task waiting for room does not stop a `medium` GPU job that fits. Submit urgent work with `--priority high`. A helper task that a running task submits and waits on in-process should be `--priority high` or chained with `--after`, or it can wait behind the GPU job.
- `task list` and `task show` display memory wait status and include `mem_peak`, `priority`, and `memory_wait` (`reason: "room"` with `peak`, `free`, `bar` in bytes, or `"unreadable"` with `error`), or `gpu_job_wait` with `job` and `priority` for a task held behind a GPU job, in `--json`; `priority` appears on every local task.

## 6. End the turn

Tell the user the task id, workload, inactivity timeout, and that results arrive as `HOMEBASED_EVENT` messages. Do not wait, sleep, or poll. Keep concurrent task counts sensible for the execution machine.

## Resubmitting after a blocked or failed task

To steer a running Claude worker, use `homebased message send --worker <task-id>` ([messages.md](messages.md#send-to-a-running-worker)).

To resume a finished Codex worker (with recorded `worker_thread`) or a finished Claude worker submitted with `persist_session: true`:

```bash
homebased --json task followup <task-id> \
  --message "The missing detail is X. Continue the task and report the result."
```

Run on the task's origin or execution machine. Keeps `cwd`, timeout, model, `extra_args`, `gpu`, and `report_trailer` (Claude follow-ups fork the saved session and also persist). Supports `--message-file`, `--thread`, `--name`, `--request-id`, `--allow-other-thread`, and `--dry-run`. Codex allows only one active resume per thread (`resume_thread_busy`). For other agents or non-persisted Claude runs, submit a new task pointing at the previous `evidence` directory.
