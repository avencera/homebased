# Submit a task

For GPU work, use [resource-queue.md](resource-queue.md) instead of `task submit`. `after` takes a job UUID as well as a task UUID, so a CPU task can wait for a GPU job; run task UUIDs from jobs cannot be used in `after`.

## 1. Thread and machine

Leave `thread` out of the spec. `task submit`, `task run`, and `resource job submit` fill it in:

- In a worker (`HOMEBASED_TASK_ID` is set), the parent task's thread. A worker whose parent lives on another machine gets none.
- Otherwise the calling Codex thread, Claude Code session, or Antigravity conversation, from `CODEX_THREAD_ID`, `CODEX_SESSION_ID`, `CLAUDE_CODE_SESSION_ID`, or `ANTIGRAVITY_CONVERSATION_ID`.
- In a plain terminal, none: a `task` or `container` then runs without a thread, and `homebased wait` cannot follow it. An `agent` needs a thread.

Set `thread` only to send events to a different session, as a UUID copied from the user or the harness, or to `null` to submit a `task` or `container` without one. An unknown id fails with `unknown_thread`, which suggests a likely typo match; see [errors.md](errors.md).

When the session has no live process, a T3 Code thread that owns it gets the event as a new turn. Otherwise the event waits until a process for the session starts again; after 3 days it is marked failed and written to `callback-fallback.log`. To chain work without depending on this, submit the next phase now with `after`; see [Start after other tasks](#start-after-other-tasks).

Submit through the daemon on the machine that owns the thread. Set `machine` (or `task run --machine`) to execute the child on another Fleet machine.

## Run a command

For a `task` workload, skip the spec:

```bash
homebased task run --name "release build" --timeout 2h -- cargo build --release
homebased task run --name "eval on code" --machine code --cwd ~/code/project -- just eval
```

It runs in the current directory (`--cwd` overrides; with `--machine`, a path under your home is sent as `~/...`). The command after `--` is an argv with no shell; use `-- sh -lc '...'` for pipes or `&&`. `--after`, `--wait-for-machine`, `--dry-run`, and `--request-id` work as for `task submit`; `--mem-peak <GiB>` sets `mem_peak`, `--gpu-visible` sets `"gpu": "visible"`, and `--no-envrc` sets `"envrc": "ignore"`. Without `--name`, the command line becomes the name. Set `--timeout` to match the work (default 1h, min 30m): quiet output for that long sends `TASK_CHECK_DUE` and never kills the child.

## 2. Choose the workload

| Work | `workload.type` |
| --- | --- |
| Long commands: `cargo build`, test suites, render jobs | `task` |
| GitHub CI watch: `gh pr checks … --watch` | `task` |
| A model must reason and produce a report | `agent` |
| Work in a pinned Docker image, such as checkpoint evaluation | `container` |

A `task` runs an argv array with no shell. A caller that needs shell syntax must request it explicitly, for example `["sh", "-lc", "..."]`.

A `container` runs a pinned image. Do not submit a `docker run` command as a `task`: its client can exit while the container keeps running. For a `container`, Homebased creates the container, saves its ID, starts it, streams its logs to `output.log`, waits for it, and then removes it. The task exit code is the container exit code.

## 3. Write the prompt file (agent only)

For an `agent` workload, write the prompt to a file, not inline JSON. `homebased` copies it into the task directory as `prompt.txt`, so a temp directory is fine:

```bash
dir=$(mktemp -d)
cat > "$dir/prompt.md" <<'PROMPT'
...
PROMPT
```

The prompt must stand alone. The worker has no access to this conversation.

- State the goal, the definition of done, the constraints, and the verification the worker must run.
- Give paths relative to `cwd` or absolute. Name the files the worker should read first.
- Say what to do if blocked: report `blocked` with the exact question. The worker cannot ask you mid-task.
- Do not add reporting instructions. `homebased` appends a fixed trailer that tells the worker how to call `homebased task report`. Leave `report_trailer` at its default `true`.
- Do not tell the worker how to wait for long commands, and do not ask for a `RESUME.md`. The trailer tells it to submit a long command as its own task, report `waiting` with notes, and exit. Homebased then continues the work in a new run once those tasks end, and you get `TASK_WAITING` meanwhile. See [worker.md](worker.md#long-commands-submit-and-wait).
- Claude workers run with `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1`, because `claude -p` ends with its turn and would kill Claude-managed background work. Their Bash and Agent tools have no `run_in_background`, and a foreground command that reaches its timeout is killed. Shell detachment such as `&` or `nohup` is not blocked; the trailer forbids it.

Task workloads do not create prompt evidence files.

## 4. Write the spec

Agent example:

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

Task example:

```json
{
  "api_version": 1,
  "name": "cargo release build",
  "cwd": "/home/praveen/code/project",
  "timeout": "2h",
  "workload": {
    "type": "task",
    "command": ["cargo", "build", "--release"]
  }
}
```

Container example:

```json
{
  "api_version": 1,
  "name": "evaluate checkpoint 12",
  "cwd": "/home/praveen/code/project",
  "timeout": "2h",
  "workload": {
    "type": "container",
    "image": "registry.example/eval@sha256:<64-hex-digest>",
    "entrypoint": ["/usr/bin/python3", "-m", "eval"],
    "args": ["--checkpoint", "/data/checkpoints/12"],
    "gpus": "all",
    "memory": "24g",
    "mounts": [
      { "source": "/shared/checkpoints", "target": "/data/checkpoints", "read_only": true },
      { "source": "/shared/eval-output", "target": "/out" }
    ],
    "env": { "HF_HOME": "/data/hf" }
  }
}
```

GitHub CI watcher as a normal task:

```json
"workload": {
  "type": "task",
  "command": ["gh", "pr", "checks", "123", "--watch", "--interval", "30"]
}
```

| Field | Required | Notes |
| --- | --- | --- |
| `api_version` | yes | Always `1`. |
| `thread` | no | Filled in by submit; see [Thread and machine](#1-thread-and-machine). Set it only to send events to another session, or to `null` for no thread. The nil UUID is refused. |
| `name` | yes | Short goal label for the dashboard and events. Name the work, not the agent or the CLI. Trimmed. Rejects blank names, line breaks, control characters, and names longer than 120 Unicode scalar values. Non-unique; task id remains the identity. |
| `cwd` | yes | A host directory that already exists and is accessible on the machine that runs the task. For local tasks, a directory on this machine. For remote tasks, an absolute path or `~/` path on the execution machine. The child runs there. Other relative paths are invalid for remote tasks. For a `container`, `cwd` is still a host path, never a path inside the container: use a mount `source` or another host directory, and set `workdir` for the directory inside the container. A missing `cwd` fails the submit with `invalid_cwd`. |
| `machine` | no | Another Fleet machine that runs the child. Omit it to run locally. The field selects execution; the origin stays on the machine that accepted the submit. |
| `timeout` | no | Attention check. Humantime. Default `1h`, min `30m`. Set an amount that matches the work. Writes to `output.log` restart it; expiry sends `TASK_CHECK_DUE` and does not kill the child. |
| `after` | no | Array of task or GPU queue job UUIDs that must succeed before this task starts. 1 to 16 entries, no duplicates. Each must be a task or job submitted through this daemon, local or remote, including one that is itself held. See [Start after other tasks](#start-after-other-tasks). |
| `wait_for_machine` | no | `true` holds a remote task on this daemon until `machine` answers and takes it, instead of failing with `machine_unavailable`. Needs `machine`. See [Wait for an offline machine](#wait-for-an-offline-machine). |
| `coalesce` | no | With `wait_for_machine`: a key of 1 to 64 ASCII letters, digits, `.`, `_`, `-`, or `:`. Once this task is accepted, older tasks with the same key and machine that still wait on this daemon are cancelled. |
| `mem_peak` | no | Most host memory the task holds, in GiB (`17`, `2.5`): its expected peak, not a cap it enforces on itself. Holds the task on this daemon until memory in use plus this peak fits under the memory bar (40 GiB by default). Local tasks on Linux only; not with `machine`. See [Wait for host memory](#wait-for-host-memory). |
| `priority` | no | `high`, `medium` (default), or `low`: the level among tasks waiting for memory. Needs `mem_peak`. |
| `gpu` | no | `"hidden"` (default) runs `task` and `agent` workloads with `CUDA_VISIBLE_DEVICES` empty, so CPU work never takes GPU memory. `"visible"` leaves `CUDA_VISIBLE_DEVICES` unset, so the child sees every GPU. Put GPU work in the [resource queue](resource-queue.md) instead. |
| `workload` | yes | Internally tagged enum: `type` is `agent`, `task`, or `container`. |

Agent-only fields under `workload`:

| Field | Required | Notes |
| --- | --- | --- |
| `agent` | yes | `codex`, `claude`, `grok`, or `opencode`. |
| `prompt` or `prompt_file` | exactly one | For local tasks, a relative `prompt_file` resolves against `cwd`. For remote tasks, use an absolute path on the origin machine. The CLI reads that file and sends its text; the executor never receives the origin path. Prefer `prompt_file`. |
| `model` | no | Passed through unchanged: `-m` for codex and grok, `--model` for claude and opencode. OpenCode accepts provider-qualified values such as `provider/model#variant`; Homebased does not maintain a model allowlist. |
| `extra_args` | no | Array of strings added after the unattended flags. Exact spellings of Homebased-managed standalone switches are reserved tokens: Homebased treats every exact match as that switch, not as another option's value, and emits each at most once. Other tokens keep their order and spelling. Homebased drops, with their values, options that the agent would reject because Homebased already sets them: Codex `-C`/`--cd` and `-s`/`--sandbox` (Codex always runs with full access), Grok `--cwd`, and Codex or Grok `-m`/`--model` when the task sets `model`. Claude defaults to `--output-format stream-json --verbose`. Claude runs under a session id that Homebased assigns, so its `extra_args` cannot contain `--session-id`, `--resume`, `-r`, `--continue`, `-c`, `--fork-session`, or `--from-pr` (`invalid_spec`); use `resume_thread` instead. An explicit `--output-format` in either `--output-format VALUE` or `--output-format=VALUE` form replaces the format default; `stream-json` still gets `--verbose` unless `extra_args` already has it. OpenCode defaults to `--format json` and allows an explicit format, but reserves the agent, `cwd`, model, prompt, session, server, and standalone controls. |
| `report_trailer` | no | Default `true`. Set `false` only when the worker must not be told to report. With the trailer, an agent that exits 0 without reporting ends `TASK_FAILED` with `reason: "no_report"`; without it, exit 0 alone is success. |
| `resume_thread` | no | A non-null value is valid only for `codex` and `claude`. Null is treated as absent for any agent. Codex resumes this thread and gets the prompt on stdin; only one follow-up can resume a Codex thread at a time. Claude forks this saved session into the new task's session id, so the source transcript is unchanged and several follow-ups can branch from it. Use `task followup` for a terminal worker. |
| `persist_session` | no | Claude-only, default `false`. `true` saves the worker's session under `~/.claude/projects` so `task followup` can resume it after it ends. It also lists the session in `claude --resume` for that `cwd`. Without it, the session is discarded at exit. |

Claude streams JSON output by default; set `--output-format` in `extra_args` only when the task needs another format. Claude with model `haiku` or a `claude-haiku-*` id uses `--autocompact 100k` unless `extra_args` sets `--autocompact`. OpenCode runs standalone with JSON output, gets the prompt on stdin, and its child-only full permissions do not change persistent OpenCode configuration.

Task-only fields under `workload`:

| Field | Required | Notes |
| --- | --- | --- |
| `command` | yes | Non-empty argv. Index 0 is a non-empty program. Later args may be empty. No NUL bytes. No shell. |
| `envrc` | no | `load` (default) adds the environment of the `.envrc` that direnv already allows for `cwd`; `output.log` names the variables loaded, or why none were. `ignore` runs without it. Homebased never runs `direnv allow`. |

Container-only fields under `workload`:

| Field | Required | Notes |
| --- | --- | --- |
| `image` | yes | Pinned by digest: `sha256:<64 hex>` image ID or `name@sha256:<64 hex>`. A tag is refused. The image must already be on the execution machine; Homebased does not pull it. |
| `entrypoint` | no | Argv array that replaces the image entrypoint. |
| `args` | no | Argv array after the image. Passed unchanged; not a shell string. |
| `gpus` | no | `"all"` or an array of device indices. |
| `memory` | yes | Byte count, or a size such as `512m` or `24g` (binary units). Also the swap limit. At least 6 MiB. |
| `user` | no | Numeric `uid:gid`. Defaults to the daemon's user. |
| `workdir` | no | Absolute working directory in the container. Put a container path here, not in `cwd`. |
| `mounts` | no | Array of `{source, target, read_only}`. `source` is an absolute path that must exist on the execution machine. `read_only` defaults to `false`. Docker and containerd sockets, and directories that contain them, are refused. |
| `env` | no | Object of explicit values. Nothing passes through from the host. |

Docker options that these fields do not model are refused, for example privileged mode, host PID or IPC namespaces, added capabilities, extra devices, and restart policies. The container always runs with `--init` and no restart policy. Container work needs the `docker` CLI on the execution machine's `PATH` and Docker Engine. Version 1 targets Docker Engine on Linux.

If the worker that watches a container stops, the container keeps running and the task stays `running`. The daemon starts a new worker that finds the container by its saved ID, its ID file, or its fixed name `homebased-<task-uuid>` and task label. If Homebased cannot read the container's exit code, the task becomes `lost`. `task cancel` stops the container, kills it after a grace period, and removes it. `task show` includes a `container` object with the container ID and its exit evidence.

Unknown fields and cross-variant fields fail with `invalid_spec` and a JSON pointer. Run `homebased task schema` to print the JSON Schema when in doubt.

The origin and executor have different roles. For a local task, the child uses the submitter's captured `PATH` and `HOME`. For a remote task, the execution machine uses its own daemon environment, `HOME`, installed agents, and toolchain. The executor checks its own `cwd` and expands `~/` using its own home directory. It receives prompt text, not the origin's prompt-file path.

The origin stores the callback context before it sends remote work: the submitter's `PATH` and `HOME`, its absolute current directory, and the resolved local `codex` path. Only the origin uses this context to run `codex queue` for the original thread. The executor does not receive this context. If the saved origin directory or Codex executable later becomes unavailable, callback delivery fails under the event policy in [events.md](events.md); Homebased does not switch to the executor's environment.

The child receives `HOMEBASED_TASK_ID` and `HOMEBASED_HOME` from the execution machine. OpenCode also gets child-only `OPENCODE_PERMISSION={"*":"allow"}`, a generated primary agent through `OPENCODE_CONFIG_CONTENT`, and `PWD` equal to the execution `cwd`. These values do not change persistent configuration or other workloads. For local tasks, submit from a shell where the program and toolchain are on `PATH`. Local `gh` authentication remains available through `HOME`.

## 5. Dry run, then submit

```bash
homebased --json task submit --spec "$dir/spec.json" --dry-run
homebased --json task submit --spec "$dir/spec.json"
```

The dry run validates the spec, checks the callback `thread` as the real submit does, resolves the executable and `cwd`, and prints the normalized spec, child argv, and stdin policy. For a `container`, the argv is the `docker container create` call that Homebased makes, with `<task-dir>` and a nil task UUID as placeholders. A remote dry run asks the selected executor to validate and expand its invocation. It returns the executor's `execution_cwd`. It spawns nothing and creates no task or request record. Task argv is exact. Agent argv may contain a documented `<task-id>` evidence-path placeholder for Grok. OpenCode dry runs include only a safe `managed_environment` policy and generated-agent description; they do not include inherited configuration or credentials.

Every submission has a request UUID. The CLI makes a new one for each submit by default. Pass `--request-id <uuid>` to choose and retain the identity before the first request, so the caller can retry after it loses the response.

```bash
request_id="$(uuidgen)"
homebased --json task submit --spec "$dir/spec.json" --request-id "$request_id" --dry-run
homebased --json task submit --spec "$dir/spec.json" --request-id "$request_id"
```

The dry run does not store the request UUID. The real submit saves one request-to-task mapping with the task. If the response is lost or has `submission_outcome_unknown`, retry with the same request UUID and unchanged spec. Homebased returns the saved task, and starts it if its launch stopped; it does not create a second task. Changed content with the same request UUID returns `submission_conflict`. Use a new UUID only for a new submission after a definitive rejection. A local submit retries `submission_outcome_unknown` and `daemon_busy` by itself with the same request UUID for about 90 seconds before it returns the error. A remote submit returns `submission_outcome_unknown` at once. The origin daemon keeps asking the executor about such a submission, at startup and then about once a minute while the submission is at least a minute old, and never resends it: it records the acceptance, or, when the executor never got the task or cancelled it first, a rejection. A rejected submission no longer counts as open work for `thread report`.

The real submit returns after acceptance, before the child finishes:

```json
{"api_version": 1, "id": "01a0b06f-306c-749e-aa9e-9e1a619ee915", "task_id": "01a0b06f-306c-749e-aa9e-9e1a619ee915", "request_id": "01a0b06f-306c-749e-aa9e-9e1a619ee916", "status": "queued"}
```

A task with a pending `after` dependency returns `"status": "held"`.

### Start after other tasks

Set `after` to start a task only when other tasks or GPU queue jobs succeed. The daemon holds the task and starts it itself, so the orchestrator does not need to be running when the last dependency finishes.

```json
{
  "api_version": 1,
  "name": "phase b2: integrate",
  "cwd": "/home/praveen/code/project",
  "after": ["01a0b06f-306c-749e-aa9e-9e1a619ee915"],
  "workload": { "type": "task", "command": ["cargo", "test"] }
}
```

- Success means `TASK_SUCCEEDED`: exit 0 and a last report of `succeeded`, or exit 0 with no report for a task, a container, or an agent with `report_trailer: false`. An agent told to report that exits 0 without a report fails. Any other ending cancels the held task before it starts, and so does an `unknown` outcome: a task that ended with no record of how.
- An agent worker that parks on its own long tasks or jobs (`TASK_WAITING`) is not done. A task held after it, or after any later run of the same work, waits for the last run and starts only if that run succeeds. The worker's continuation itself is held until each task and job it waits on ended in any way; that rule is internal and `after` never uses it.
- A job dependency succeeds at `JOB_SUCCEEDED`. `JOB_FAILED` or `JOB_CANCELLED` cancels the held task; `JOB_PREEMPTED` does not, because the job queues again. A job's events come back to the machine that submitted it, so a job queued on another Fleet machine can release a task here.
- Every dependency must be a task or job submitted through this daemon. Anything else fails with `unknown_dependency`, and a run task UUID with `usage`. A dependency that already ended without success fails with `dependency_failed`.
- If every dependency already succeeded, the task starts at once and the response status is `queued`. Otherwise the response status is `held` and the task id is final.
- A held task starts with the environment, `cwd`, and callback context saved at submit. A remote held task waits while its execution machine is unreachable and starts when it is back.
- When a dependency ends without success, the held task gets `TASK_CANCELLED` with a `cancel_reason` that names the dependency. Tasks held on it are cancelled the same way. `homebased task cancel` on a held task cancels it before it starts.
- `after` is part of the request identity: a retry with the same request UUID and a different `after` returns `submission_conflict`. A dry run checks the dependencies and stores nothing.
- `task followup` has no `after`. Write a spec to chain a follow-up.

### Wait for an offline machine

Set `wait_for_machine: true` with `machine` for a machine that is often asleep, such as a laptop. Before each send, this daemon asks the machine whether it takes the task now. The submit returns `"status": "queued"` when it does, and `"held"` otherwise; this daemon keeps a held task, asks again each time the machine answers, and sends it once the machine says yes. A Mac with a battery says yes only after someone has used it for two minutes without a break, so a dark wake never starts the task; a Mac without a battery, or Linux, says yes at once. `power.waiting_tasks` (`"always"` or `"when_in_use"`) in the executor's config overrides that.

Add `coalesce` when only the newest request matters, such as an update. Once a submit with a key is accepted, every older task with the same key and machine that still waits here is cancelled with `cancel_reason` `{"type":"superseded","by":"<newer task>"}`. A task whose launch already began is left alone.

- `wait_for_machine` and `coalesce` stay on this daemon, like `after`, and are part of the request identity: a retry with the same request UUID must repeat them.
- A waiting task shows as `held` in `task list` here; `task show` adds `wait_for_machine` and `coalesce`. `task cancel` cancels it before it starts.
- Only this daemon knows the task, so the same key submitted through two daemons sends both tasks.

### Wait for host memory

Waiting for memory is opt-in. Leave `mem_peak` off by default, including builds, tests, CI watchers, and tasks that only wait: they start at once and accept the occasional out-of-memory kill. Set `mem_peak` (or `task run --mem-peak`) only on work where such a kill would waste a lot of time, such as a long ML or indexing run, or large jobs that must not run together, instead of a shell gate that polls free memory. The daemon holds the task as `held` and starts it once memory in use, plus room promised to work started or waiting ahead of it, plus its peak fits under the bar. Memory in use is the daemon's cgroup plus each `run-*.scope` beside it, each `memory.current` less its file pages other than shmem and unevictable pages: page cache, active or inactive, is reclaimed under the cap, and tmpfs and mlocked pages are not. Started work counts at its declared peak until it grows that large; small growth is counted up to 30 seconds late, which only keeps more room promised. GPU queue jobs with `mem_peak` come first, in serving order, then tasks by `priority` and in submit order within a level, and a waiting item keeps its room, so smaller work behind it cannot start ahead of it. A GPU job whose GPU is busy holds room from tasks only when it was submitted with `--hold-room`, so expect less room for tasks while such a job waits.

- Size `mem_peak` from evidence: the high water of a comparable completed run, counting every child process and the largest phase, plus about 10%. Do not copy a memory cap the command enforces on itself: a task capped at 28G that holds 3.5G still keeps the other 24.5G from every task behind it until it ends. When there is no evidence, declare your best estimate and say so, then lower it once the run shows its high water.
- `homebased --json task peak <id> <GiB>` lowers the peak of a task that waits for memory or runs, on the machine that accepted the submit. The task keeps running and the room above the new peak goes to waiting work at once. A peak only goes down: a higher one fails with `usage`, as do a task without `mem_peak` and one that ended. Lower it only when no later phase needs the room; a task that outgrows it is not stopped.
- When the unallocated part of a running task's peak alone keeps the first waiting task out for ten minutes, the task's thread gets one `TASK_MEMORY_REVIEW` alert ([events.md](events.md)). The gate keeps the peak until the task ends or its owner lowers it.
- `task list` and `task show` print `waiting for memory: peak 17.0G, 9.2G free under the 40.0G bar`, and `task show` prints the peak and priority of every task submitted with one, also after it starts; `--json` gives `mem_peak` (the lowered peak once `task peak` set one), `priority`, and the wait as `memory_wait` with `reason` `room` (`peak`, `free`, `bar`, the last two in bytes) or `unreadable` (`error`).
- Submit refuses a peak over the bar, and `mem_peak` on a daemon outside a cgroup v2 memory controller, such as on a Mac, with `invalid_spec`; `mem_peak` with `machine` fails with `usage`.
- Work without `mem_peak` is never held for memory.
- `mem_peak` is part of the request identity, like `after`. `priority` is not: a retry may leave it out. A retry still sends the submitted peak after `task peak` lowered it.
- `homebased --json task priority <id> high|medium|low` changes the level of a task still waiting for memory, on the machine that accepted the submit. It fails with `usage` once the task has started, or for a task without `mem_peak`. A started task keeps its room, and no task goes ahead of a GPU job.
- A consumer that needs a large peak only once its producer has output must not take that room first: if the producer then waits for memory, neither runs. Submit a gate task without `mem_peak`, which starts at once and holds no room, that waits for the producer's first output, and submit the consumer `--after` the gate. The producer keeps its claim while the consumer runs, so their peaks must fit under the bar together; when they cannot, submit the consumer `--after` the producer instead.
- A task's command runs with an OOM score 300 above the daemon's, so if the cgroup reaches its cap the kernel prefers to kill a task over the daemon. The daemon's unit sets `OOMPolicy=continue`, so that kill does not stop the daemon either.

## 6. End the turn

Tell the user the task id, the workload, the inactivity timeout, and that results arrive as `HOMEBASED_EVENT` messages in the submitting thread. Do not wait, sleep, or poll. On `TASK_CHECK_DUE`, inspect status and recent logs. If the task is still live but the evidence does not show whether it can make progress, tell the user that the state is uncertain and leave the task running. Cancel or intervene only when evidence requires it. Several tasks may run at once; there is no concurrency bound, so keep the count sensible for the execution machine.

## Resubmitting after a blocked or failed task

To change course while a Claude worker is still running, send it new instructions with `homebased message send --worker <task-id>` instead; see [messages.md](messages.md).

Use `task followup` to resume a finished Codex worker, or a finished Claude worker that saved its session, with its prior context:

```bash
homebased --json task followup <task-id> \
  --message "The missing detail is X. Continue the task and report the result."
```

The source must be a terminal Codex task with a recorded `worker_thread`, or a
terminal Claude task submitted with `persist_session: true`. A Codex thread is
recorded when the task printed a session header, whether it succeeds, fails, is
cancelled, or is lost. A Claude follow-up forks the saved session into its own
session, which it also saves, so it can be followed up in turn. Run follow-up
on the task's origin or execution machine, where the session is stored.
Followup keeps its working directory, timeout, model, extra arguments, and
report-trailer setting. Use `--thread <uuid>` to choose the thread that receives
the new task's events, and `--name <name>` to set its task name.
`--request-id <uuid>` sets a stable retry identity. Use
`--allow-other-thread` only when a worker must send events to a thread other
than its parent task's thread. `--dry-run` prints the normal submit preview
without starting the worker. A running task cannot be resumed because that
would put two writers on one thread. `resume_thread_busy` names the active
Codex task; wait for its event before trying again. For other agents, or a
Claude task that did not save its session, write a new
prompt that includes the answer or fix and points to the previous task's
`evidence` directory.
