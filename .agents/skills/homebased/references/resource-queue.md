# Run GPU work through the queue

Send all GPU work through the resource queue — never run GPU work outside the queue on a machine that has one. Jobs run `task` or `container` steps only (no `agent` workloads).

## Priority and preemption

| `priority` | Use when |
| --- | --- |
| `high` | A decision or person is blocked on the result now |
| `medium` | Needed soon |
| `low` | Nice to have; can wait |

New jobs join the back of their level. Only a strictly higher level preempts (equal levels never preempt); preempted jobs keep their queue slot. Each machine has one queue and one exclusive lane per resource.

Every run is preemptible by higher-priority work at any age unless its job sets `"hold": true`, which protects the run once it is 30 minutes old (set `hold` only on `low`/`medium` jobs whose step would lose too much work if stopped late; `high` jobs are never preempted). If a person or decision is blocked behind a held run, use `resource job preempt` instead of waiting or cancelling.

Choose preemption in this order:
1. Split work into `steps` (each completed step is a checkpoint; preemption repeats only the current step).
2. Use `{"mode": "yield"}` when the command polls `HOMEBASED_YIELD_FILE` between units, saves progress, and exits 75. Never label a step `yield` if it does not poll the file — use `restart`.
3. Use `{"mode": "restart"}` for everything else (killed and current step restarts from scratch).
4. Add `"hold": true` only when needed to keep the GPU after 30 minutes.

Legacy specs with `"mode": "wait"` or `restart_within` still run (`wait` behaves like `restart`, `restart_within` is ignored, submit warns). CI jobs use `{"mode": "wait"}` and are never preempted.

## Checkpoint contract

Each attempt gets a new task UUID and run dir; `HOMEBASED_JOB_DIR` persists across attempts and steps. Completed steps never rerun; `yield` resumes the current step with `HOMEBASED_RESUME=1`.

| Variable | Value |
| --- | --- |
| `HOMEBASED_TASK_ID`, `HOMEBASED_JOB_ID` | Attempt task UUID; stable job UUID |
| `HOMEBASED_JOB_DIR` | Writable checkpoint dir (`<home>/jobs/<job>/state` on host; `/homebased/job` in container) |
| `HOMEBASED_RUN_NUMBER`, `HOMEBASED_STEP_INDEX` | Attempt count (from 1); zero-based step index |
| `HOMEBASED_RESUME` | `1` after a yield of this step, else `0` |
| `HOMEBASED_YIELD_FILE` | Appears when the run must yield (`<home>/tasks/<task>/control/yield` on host; `/homebased/run/yield` in container) |
| `HOMEBASED_RESOURCE` | Assigned resource name |
| `CUDA_VISIBLE_DEVICES` | Assigned GPU index on host; `0` in containers (unset if resource has no index) |
| `CUDA_DEVICE_ORDER` | `PCI_BUS_ID` whenever `CUDA_VISIBLE_DEVICES` is set |

Container steps support the [container fields](submit.md), including `network`, `read_only`, and `shm_size`. Do not set `gpus`, mount under `/homebased`, or set `HOMEBASED_*` in container specs. Even with a read-only root filesystem, `/homebased/job` stays writable and `/homebased/run` stays read-only.

When `HOMEBASED_YIELD_FILE` appears, finish the current unit, save atomically, clean up child work, and exit 75. Exit 0 finishes the step. Exit 75 without a yield request fails the job. Scheduler yield requests have no kill deadline; lease-guard yield requests cancel the job after 10 minutes.

```python
import os
from pathlib import Path

state = Path(os.environ["HOMEBASED_JOB_DIR"])
checkpoint = state / "next"
next_unit = int(checkpoint.read_text()) if checkpoint.exists() else 0
for unit in range(next_unit, 3):
    print(unit, flush=True)  # replace with one finite unit of GPU work
    tmp = state / "next.tmp"
    tmp.write_text(str(unit + 1))
    tmp.replace(checkpoint)
    if Path(os.environ["HOMEBASED_YIELD_FILE"]).exists():
        raise SystemExit(75)
```

```sh
next=0
[ -f "$HOMEBASED_JOB_DIR/next" ] && next=$(cat "$HOMEBASED_JOB_DIR/next")
while [ "$next" -lt 3 ]; do
  echo "$next"
  next=$((next + 1))
  printf '%s\n' "$next" > "$HOMEBASED_JOB_DIR/next.tmp"
  mv "$HOMEBASED_JOB_DIR/next.tmp" "$HOMEBASED_JOB_DIR/next"
  [ -f "$HOMEBASED_YIELD_FILE" ] && exit 75
done
```

## Target and submit a job

Omit `machine` for local, or set a Fleet name/UUID; paths and executables must exist there, and the run uses that machine's environment. Omit `resource` to use any GPU; set a name/UUID only when pinning a specific GPU. Leave `thread` out (submit fills it in; `--allow-other-thread` overrides inside a worker). Save `--job-id` before first submit and retry unchanged after a lost reply.

```json
{
  "api_version": 1,
  "name": "Checkpoint example",
  "cwd": "/tmp",
  "timeout": "1h",
  "priority": "low",
  "preempt": {"mode": "restart"},
  "steps": [
    {"type": "task", "command": ["sh", "-c", "printf 'first\\n' > \"$HOMEBASED_JOB_DIR/result\""]},
    {"type": "task", "command": ["sh", "-c", "cat \"$HOMEBASED_JOB_DIR/result\""]}
  ]
}
```

| Field | Rule |
| --- | --- |
| `api_version` | Required: `1` |
| `name`, `cwd` | Required: non-blank label; existing host directory on target machine (shared across steps). `thread` is filled by submit |
| `priority`, `preempt` | Required (see above) |
| `timeout` | Optional output-inactivity notice per run (default `1h`, min `30m`; never stops work) |
| `machine`, `resource` | Optional target selectors |
| `workload` or `steps` | Exactly one: single workload or 1–32 ordered `task`/`container` steps |
| `gpu_idle` | Optional: `"off"`, or `{"after": "10m", "util_below": 5}` (positive duration, 1–100%). Omit for machine defaults |
| `after` | Optional: 1–16 task or job UUIDs submitted here (merged with `--after`; never run task UUIDs) |
| `mem_peak` | Optional: peak host memory in GiB (Linux queue machines only; same as `--mem-peak`; refused if over bar or for CI jobs). Size it from the last run's observed host memory peak (`resource job show`) + ~10%, and keep it well under the bar: a peak equal to the whole bar starts only when nothing else holds memory. While the job waits for memory on a free GPU, peak-less tasks and CI jobs at its level or lower wait too |
| `hold_room` | Optional (default `false`, requires `mem_peak`, same as `--hold-room`): while next in line for a busy GPU, reserves the delta above the running job's `mem_peak` from CPU tasks (full peak once that run ends). Shown as `memory_holds` in `resource jobs` |

Task steps are argv arrays (no shell; use `sh -c` explicitly). Container fields match [submit.md](submit.md). Specs using newer options (`hold`, `gpu_idle`, `mem_peak`, `hold_room`, `"network": "none"`, `"read_only": true`, `shm_size`) fail with `cluster_protocol_incompatible` on outdated queue machines.

## GPU jobs contain only GPU work

Never put CPU-only work in a GPU job (builds, `cargo test --no-run`, PTX/cubin compiles, `pip install`, data prep/tokenizing/packing, CPU eval/scoring, plots, reports, uploads). Short checkpoint saves (~minutes) are fine. Chain phases with `--after`:

```bash
job="$(uuidgen)"
prep="$(homebased --quiet task run --name "build trainer and pack data" -- ./prep.sh)"
homebased --json resource job submit --job-id "$job" --after "$prep" --spec job.json
homebased --json task run --name "score checkpoint" --after "$job" -- ./eval.sh
```

- Origin holds the job until every `--after` entry succeeds (`resource job show` reports `held`; `homebased wait --next "$job"` works immediately). If a dependency fails or is cancelled, the job ends `JOB_CANCELLED` (`held_ending`) without using GPU time.
- Add `--place-front`, `--place-before <job>`, or `--place-after <job>` to set queue entry position on release (resolved at release: beside anchor if still queued/running, front of its level if ended, back of own level if never queued) instead of polling and calling `resource job move`.
- Evaluation tasks chained `--after "$job"` start at `JOB_SUCCEEDED`, cancel on `JOB_FAILED`/`JOB_CANCELLED`, and stay held across `JOB_PREEMPTED`.
- Submit refuses steps running build tools unless `--allow-build` is passed (use only when the build itself needs the GPU, e.g., kernel autotuning). The check does not inspect wrapper scripts — split CPU work out yourself.

### The lease guard

Every 5 seconds the queue checks whether any process of a running GPU task step holds a CUDA context (`nvidia-smi` compute apps; container steps are not watched). After 5 minutes without one, it releases the lease: `yield` jobs are asked to yield (cancelled if still running 10m later); `restart`/`wait` jobs are killed and requeued. A job's second trip always cancels it. Ending events carry `lease_idle` (with `reason`). Move the CPU work into a `task run` and chain with `--after`.

`resource jobs` flags yield requests pending >=10 minutes (step is not polling `HOMEBASED_YIELD_FILE` — fix or resubmit as `restart`).

### Handle a `JOB_GPU_IDLE` alert

Sent when GPU utilization stays `<10%` for 5 minutes after being busy, or for the first 10 minutes if never busy; reminders follow at +15m, +30m, then hourly. Never stops the job.

1. Check `homebased task log <task> --tail 50`, `gpu_idle.process` (busiest process, state, CPU%), and `gpu_idle.last_output_at`.
2. Stuck/broken -> `homebased --json resource job cancel <job>`.
3. CPU work inside the lease -> cancel and resubmit as a chain with `--after`.
4. Short expected gap (e.g., large checkpoint write) -> `homebased --json resource job gpu-idle <job> --snooze 15m --reason "..."`. Genuinely low-utilization GPU work -> `--off --reason "..."`. Do not snooze to hide CPU work.

### Cancel a job that leaves its GPU idle

Any agent may cancel a GPU job (own or another thread's) sitting near 0% utilization for >=20 minutes with no snooze or off switch. Verify all three first:

1. `homebased --json resource job show <job>`: `gpu_idle.silence` is `watching` (respect snoozes until they expire and `--off` unless its reason no longer holds); check `gpu_uuid` and `gpu_idle.attempts` bucket counts.
2. `nvidia-smi` (or Netdata GPU charts) on the queue machine confirms ~0% utilization for 20+ minutes on that GPU.
3. `homebased task log <run-task> --tail 50` shows CPU work or a hang.

Then run `resource job cancel <job>`. Checkpoints in `<home>/jobs/<job>/state/` remain intact on disk (a resubmitted job gets a fresh `HOMEBASED_JOB_DIR` and can read/copy from the old path).

### Read the GPU summary

`JOB_SUCCEEDED`, `JOB_FAILED`, and `JOB_CANCELLED` carry `gpu_summaries` (one per GPU attempt); `JOB_PREEMPTED` carries the attempt it ended; `resource job show` includes them per run. Read `brief` first, then inspect before resubmitting or reporting:

- Low `util_avg` + low `idle_pct` -> bursty GPU use / input pipeline bottleneck (add workers, prefetch, pin memory, increase batch size).
- High `idle_pct` -> CPU work inside the lease; split into `--after` tasks.
- Large `first_busy_after_secs` -> slow startup (data loading/tokenizing); move prep to a CPU task.
- `mem_peak_mib` vs `mem_total_mib` -> headroom for larger batch size, or cause of OOM.
- Check each metric's `coverage_pct` (treat low coverage as partial) and `status: "unavailable"` (`reason`). Numbers are device-level.
- `brief` ends with the run's observed host memory peak (`runs[].host_memory` in `resource job show --json`: `observed_bytes`, `declared`, `over_declared`); `WARNING ... raise mem_peak` means it passed `mem_peak` by more than 15%, so raise `mem_peak` before resubmitting. It is sampled every 10s, so treat it as a floor.

### Act on a GPU stall message

With `[resource.gpu_stall]` set in the queue machine's config (`thread`, optional `machine`, `after` default `5m`, `cooldown` default `30m`), the daemon messages that thread (a direct message, never a push notification) when a GPU has had no run for `after` while queued jobs could use it, then at most once per `cooldown`. The message names the GPU, the first job in line, and why it waits. For `waiting for memory`, check `homebased queue` and `homebased ls` on that machine for what holds the memory; lower an oversized `mem_peak` by cancelling and resubmitting the job (a peak equal to the bar rarely starts), or move it with `resource job move`. Do not cancel other people's running work to make room without asking. Reply to the user or your parent only if you cannot resolve it.

## Run GPU work on a Mac

Apple silicon shares system memory; homebased serializes jobs on a single unindexed `gpu0` lane without memory limits, `mem_peak` (refused), lease guard, idle alerts, or GPU summaries (so the 20m idle-cancel rule does not apply):

- Submit every Metal/MPS run as a job on `--machine <mac>`, never as a task or a direct command, so large runs never overlap.
- Cap memory inside the job, leaving >=16 GB for the system: `mx.set_memory_limit(<bytes>)` in MLX before first allocation, or prefix PyTorch MPS argv with `env PYTORCH_MPS_HIGH_WATERMARK_RATIO=0.6` (or lower). A run past the cap fails out of memory instead of swapping; lower the batch size and resubmit.
- Chain memory-heavy CPU work (data packing, large eval, model conversion) with `--after`, or submit it on `gpu0` if it cannot be ordered (macOS-only exception to the GPU-only rule).
- Optional memory-pressure gate as step 0 (holds the lane while waiting; 1=normal, 2=warn, 4=critical): `["sh", "-c", "while [ \"$(sysctl -n kern.memorystatus_vm_pressure_level)\" != 1 ]; do sleep 30; done"]`.

## Command reference

Pass `--json` before subcommands; full UUIDs required. Read/release commands default to local; job commands (`show`, `move`, `preempt`, `cancel`, `gpu-idle`) use the saved route when `--machine` is omitted. For scripts, save `--operation-id <uuid>` before mutations and reuse it on retries.

| Command (`homebased --json ...`) | Flags and purpose |
| --- | --- |
| `resource register --name <name> [--device <idx>]` | Register a local resource (one lane per physical GPU) |
| `resource label <resource> (<label>\|--clear) [--machine <m>]` | Set/clear 1–40 char display nickname (specs keep using name) |
| `resource list [--machine <m>]` | Resources, active phases, labels, and `gpu_uuid` |
| `resource jobs [--machine <m>]` | Non-terminal jobs in serving order (alias: `homebased queue`) |
| `resource schema` | Print JobSpec JSON Schema (offline) |
| `resource job submit --job-id <uuid> --spec <file\|->` | Optional `--allow-other-thread`, `--allow-build`, `--after <id>` (repeatable), `--mem-peak <GiB>`, `--hold-room`, `--place-front` \| `--place-before <job>` \| `--place-after <job>`. No `--dry-run` |
| `resource job show <job> [--machine <m>]` | Job state, slot, runs (with `gpu_uuid` and `gpu_summaries`), `resources`, or `held` state/`after`/`reason` |
| `resource job move <job> <placement> [--operation-id <uuid>] [--machine <m>]` | One of `--front`, `--back`, `--priority <low\|medium\|high>`, `--before <job>`, `--after <job>` (`--front`/`--back` may combine with `--priority`; `--before`/`--after` take target's level) |
| `resource job preempt <job> [--operation-id <uuid>] [--machine <m>]` | Kill running attempt (even `hold`) and requeue at front of its level when a higher-priority job can start; refuses with `preempt_refused` (`not_running`, `launching`, `preemption_pending`, `cancelling`, `ci`, `nothing_waiting`, `no_memory`) |
| `resource job cancel <job> [--operation-id <uuid>] [--machine <m>]` | Cancel held/queued job or stop and clean up active run |
| `resource job gpu-idle <job> (--snooze <dur>\|--off\|--clear) [--reason <text>]` | Silence or restore GPU idle alerts (`--reason` required for `--snooze`/`--off`); optional `--operation-id`, `--machine` |
| `resource release --attention <uuid> [--operation-id <uuid>] [--machine <m>]` | Release an Attention hold after checking the machine |

## Job events

When reporting to the user, refer to GPUs by label (or just the machine name if it has one GPU); keep `gpu0` for specs/commands.

Deduplicate by `(job, seq)` (starts at 1; ordered, at-least-once). Intermediate step completions send no event. In a Claude T3 thread, sleep on >1h jobs with `homebased wait --long "$job"` or wait on shorter ones with `homebased wait --next "$job"` ([t3.md](t3.md)).

| Event | Action |
| --- | --- |
| `JOB_SUCCEEDED` | Read `gpu_summaries` and run logs; verify output |
| `JOB_FAILED` | Inspect run log, `process`, `gpu_summaries`, and any `timeout`/`machine_released`/`held_ending` |
| `JOB_CANCELLED` | Cancellation took effect; check `held_ending` if never queued |
| `JOB_PREEMPTED` | Requeued automatically; do not resubmit (check `lease_idle` or `machine_lost` if present) |
| `JOB_ATTENTION` | Cleanup could not finish safely; inspect machine and release exact Attention UUID |
| `JOB_BLOCKED` | Blocked past threshold (default 15m behind yield, 30m behind lower held run or Attention); inspect `blocked.blockers` |
| `JOB_CHECK_DUE` | Output inactive; inspect current run log (does not stop the run) |
| `JOB_GPU_IDLE` | Follow [Handle a `JOB_GPU_IDLE` alert](#handle-a-job_gpu_idle-alert) |

Callback fields: `api_version` (1), `event`, `job`, `seq`, `at`, `thread`, `name`, `machine`, flat run fields `resource`, `resource_name`, `resource_label`, `task`, `run_number`, `step` (explicit `null` when no run exists), optional `run` object, `process`, `attention`, `blocked` (`episode`, `blocked_since`, `blockers` with `kind: "run"|"attention"`), `gpu_idle` (`attempt`, `episode`, `reminder`, `never_busy`, `gpu_uuid`, `idle_since`, `idle_secs`, `window_secs`, `idle_buckets`, `known_buckets`, `util_below`, `util_peak_pct`, `power_peak_watts`, `power_peak_pct`, `memory_used_mib`, `memory_total_mib`, `last_output_at`, `process` `{pid, command, state, cpu_pct, marked}`, `source` `netdata|nvidia_smi`, `next_steps`), `lease_idle` (`attempt`, `gpu_uuid`, `idle_since`, `tripped_at`, `idle_after_secs`, `action`, `trip`, optional `escalated_at`, `reason`), `gpu_summaries` (`attempt`, `run_number`, `step`, `status`, optional `reason`, `gpu_uuid`, `source` `netdata|nvidia-smi|mixed`, `attempt_secs`, metrics `{value, covered_secs, coverage_pct, source}` for `util_avg`/`power_pct_avg`/`mem_peak_mib`/`mem_total_mib`/`idle_pct`, `first_busy_after_secs`, `idle_alerts`, `snoozes`, `brief`), `held_ending` (`reason`: `dependency` with `task`/`job` + `outcome`, `requested`, or `refused` with `code` + `message`), and CI-only `timeout` / `machine_released` / `machine_lost`.

## Attention and cleanup limits

After each run, homebased cleans up its process group, marked processes, and container before serving new work. If cleanup cannot confirm the resource is clear (e.g., an orphaned or unreadable suspect process), the resource enters `Attention` while other resources keep serving:

- Inspect the authority machine yourself using the PIDs/commands in the Attention message and `nvidia-smi`.
- Stop any process remaining from the run, then release the exact Attention UUID with `resource release --attention <uuid>`.
- A suspect the run did not start, with no GPU processes left in `nvidia-smi` (such as an ssh session or a sandboxed browser whose readable ancestor lacks the run marker), does not block a release.
- Never release solely because time passed or the job exited. Ask the user only if you cannot tell whether a remaining process belongs to the run. Report the processes you checked and why they were unrelated.
- Never escape the run's marker/process group: do not hand work to `tmux`, `screen`, `launchctl`, `systemd-run`, `docker`, `podman`, `nerdctl`, `ssh`, or `mosh` (entry points with these names/symlinks are refused; do not call them from scripts either). Use `container` workloads instead of `docker run`.

## Errors

See [errors.md](errors.md#queue-errors) for queue error codes and exit codes. After an uncertain submit, retry with the same `--job-id` and unchanged spec; after an uncertain mutation, retry with the same `--operation-id` and flags. Run task UUIDs in `after` return `usage` (exit 2) — name the job UUID instead.
