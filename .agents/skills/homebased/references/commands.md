# Submitting work

- **Delivery belongs to `homebased`.** Never run `codex queue` or write to a Claude Code messaging socket yourself, and never tell a worker to do either.
- **Leave `thread` out.** Submit fills in a worker's parent task thread, or the calling session (`CODEX_THREAD_ID`, `CODEX_SESSION_ID`, `CLAUDE_CODE_SESSION_ID`, `ANTIGRAVITY_CONVERSATION_ID`, or the active session of `T3CODE_THREAD_ID`, such as Cursor). A plain terminal submits detached work whose events reach no session.
- **Pick the right workload.** Prefer `homebased task run --name "<goal>" -- <program> <args...>` for long commands and CI watchers; use a JSON spec with `task submit` only for `agent`, `container`, or fields `task run` lacks. Use `agent` only when a model must reason and report.
- **Set `name` to a short goal label**, not the agent or CLI. Pass `--json` on data commands and parse the result.
- **Do not poll in a loop.** Submit, tell the user the id, end the turn, and wait for events. Event delivery is at-least-once: deduplicate by `(task, seq)`, `(job, seq)`, or `(watch, seq)`.
- **Chain phases upfront with `--after <id>`** (or `after` in the spec) rather than waiting for events to submit the next phase.
- **Inside T3 Code** (`t3-code` MCP tools present), read [t3.md](t3.md) before submitting: it defines runner choice (in-session subagent, T3 subagent via `delegate_task`, child thread via `homebased t3 launch --child`, worker), `homebased wait --next`, and `homebased wait --long` (sleep on >1h work). Follow the `T3:` wait line printed on stderr. Launch child threads only with `homebased t3 launch --child` (never `t3_thread_launch`).
- **Submit on the thread's machine.** To run elsewhere, pass `--machine` (and `--wait-for-machine` for machines that sleep; see [submit.md](submit.md#wait-for-an-offline-machine)).
- **Send all GPU work through the resource queue**, and keep GPU jobs to GPU work only: chain builds, data prep, CPU eval, reports, and uploads as CPU tasks with `--after`. Act on `JOB_GPU_IDLE`, read `gpu_summaries` before resubmitting, and follow the 20-minute idle-cancel and macOS memory rules in [resource-queue.md](resource-queue.md).
- **Send offloaded builds and tests through the CI queue:** `homebased ci run --class <class> --git -- <command...>` ([ci-queue.md](ci-queue.md)). For batch work needing cloud machines, use a pool (`homebased pool create`, then one `ci run --class <pool>` per unit; [pools.md](pools.md)) — never create cloud machines or write a dispatcher yourself.
- **Host memory admission (`--mem-peak`) is opt-in.** Run memory-heavy work as a task so the daemon's cgroup cap applies, but leave `--mem-peak` off by default (including builds, tests, CI watchers, and waiting tasks). Opt in on Linux only when an OOM kill would waste significant work, sized from a comparable run's high water + ~10%; see [submit.md](submit.md#wait-for-host-memory). While a GPU job waits for memory, peak-less tasks and CI jobs at its level or lower wait too; submit urgent work with `--priority high`. Tasks hide GPUs (`CUDA_VISIBLE_DEVICES=""`) unless `--gpu-visible` is passed.
- **`.envrc` loads automatically for `task` workloads** when direnv already allows it in `cwd` (variable names or skip reason appear at the top of `output.log`; fix a skipped load with the user rather than wrapping the command). Pass `--no-envrc` (`"envrc": "ignore"`) to disable. Agent and container workloads never load `.envrc`.

## Minimal flow

```bash
homebased task run --name "release build" --timeout 2h -- cargo build --release
homebased task run --name "CI for #123" -- gh pr checks 123 --watch --interval 30
homebased --json task submit --spec spec.json --dry-run   # agent or container: validate first
homebased --json task submit --spec spec.json
```

Each prints the task id. End the turn; events arrive later as one line: `HOMEBASED_EVENT {...}`.

## Status and services

- **Quick overview & daemon lifecycle:** `homebased status` summarizes this machine and warns about missing Fleet routes in either direction; `homebased ls` (`list`, `ps`) lists active tasks, jobs, services, and standing services; `homebased queue` is `resource jobs`. Use `homebased daemon stop` or `homebased daemon restart`, never raw `systemctl` or `launchctl`.

```bash
id=$(homebased --quiet service start --name api --port 8787 -- pnpm wrangler dev --port 8787)
# ... use the service ...
homebased service stop "$id"
```
