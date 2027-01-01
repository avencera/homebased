# Operate the GPU resource queue

Use the resource queue for all GPU work on a machine that has it. Each machine has one queue. Each resource runs one attempt at a time. Work outside the queue can use a GPU that Homebased considers free.

## Keep GPU jobs to GPU work

A job holds its GPU from its first step to its last, so any CPU step idles the GPU while other jobs wait. Run builds, data prep (downloads, tokenizing, packing, shards), CPU evaluation and scoring, reports, and uploads as ordinary tasks, and chain them to the job with `--after`. A checkpoint save of a few minutes can stay in the job.

```sh
job="$(uuidgen)"
prep="$(homebased --quiet task run --name "build trainer and pack data" -- ./prep.sh)"
homebased --json resource job submit --job-id "$job" --after "$prep" --spec job.json
homebased --json task run --name "score checkpoint" --after "$job" -- ./eval.sh
```

The job stays out of the queue until the prep task succeeds, and the evaluation starts at `JOB_SUCCEEDED`. Submit refuses a step whose argv or `sh -c` script runs a build tool (`cargo build`, `cargo test`, `cargo oxide`, `nvcc`, `ptxas`, `build-ptx.sh`, `sass_mix.sh`, `make`, `pip install`, and the like). `--allow-build` submits it anyway, with a warning, for the rare build that needs the GPU itself, such as an autotuner that times kernels. A wrapper script that builds slips past this check; the [lease guard](#gpu-lease-guard) catches it at run time.

Homebased watches each running attempt's GPU and sends the job's thread a `JOB_GPU_IDLE` alert when the GPU stays near idle for 5 minutes (see [GPU idle alerts](#gpu-idle-alerts)). The alert only notifies. The owner decides whether to cancel, split the CPU work out, or snooze. Any agent or operator may cancel a GPU job whose GPU has stayed near 0% utilization for 20 minutes or more with no snooze or off switch. Confirm it first: `resource job show` names the active run's resource and `gpu_uuid`, and its `gpu_idle` section shows any snooze or off switch with its reason; `nvidia-smi` or the machine's Netdata GPU charts show that GPU's utilization over the last 20 minutes; and `task log <run-task> --tail 50` shows what the job is doing. Cancelling removes no checkpoints, and `<home>/jobs/<job>/state/` stays on the queue machine. The owner then moves the CPU part into its own task and resubmits the GPU part, pointing it at the old checkpoint, since the new job starts with an empty `HOMEBASED_JOB_DIR`.

## Check resources and jobs

At daemon startup, Linux detects NVIDIA GPU indices with `nvidia-smi -L` and creates `gpu0`, `gpu1`, and so on. macOS gets `gpu0` without a device index. If `nvidia-smi` is not installed, Linux gets an unindexed `gpu0`. If an installed probe fails or returns no usable devices, Homebased logs a warning and waits until a later start to detect resources. This exclusive lane does not prove that a physical GPU is available. A later successful detection assigns the first device to a detected fallback and keeps its UUID. Detection waits if that fallback has a run in any phase, including cleanup or Attention. Manual registrations keep their names and indices.

The same `nvidia-smi -L` output names each GPU's UUID, such as `GPU-6f3c1d2e-…`. Each detection that lists devices gives every indexed resource, manual ones included, the UUID listed at its index, or none when the index is not listed. A resource registered later takes the UUID from the last listing. A machine that never had `nvidia-smi` has no UUIDs. A start without `nvidia-smi` and a probe that fails list no devices, so both keep the saved ones. Each run attempt keeps the UUID its resource had when it launched, so a later card swap does not rewrite history.

```sh
homebased --json resource list
homebased --json resource jobs
```

`homebased queue` is the same as `resource jobs`, and takes the same `--machine`.

CI slots and CI jobs share the queue machinery but not these views: `resource list`, `resource jobs`, and the GPU queue dashboard leave them out. Use `homebased ci slots`; see [CI queue](ci-queue.md).

Use human output for a quick view. Use `--json` for scripts and Attention IDs.

| Output | Meaning |
| --- | --- |
| Resource `ID`, `NAME`, `DEVICE` | Resource UUID, machine-local name, optional CUDA device index. |
| Resource `STATE`, `RUN / YIELD AGE` | Active run phase, task UUID, and elapsed seconds since a yield request. No run means idle. |
| Resource `GPU UUID` | UUID of the GPU at the device index from the last detection, or `-`. |
| Resource `LABEL` | Optional nickname, or `-`. |
| Job `PRIORITY`, `POSITION` | Level and slot within that level. High serves before medium, then low. |
| Job `STATE`, `TARGET / NAME` | Job state, pinned resource or `any`, and submitted label. |

New jobs join the back of their level, unless `resource job submit` names an entry placement (see [Entry placement](#entry-placement)). Only higher-priority work can preempt. Equal-priority work waits. Any run is preempted for a waiting job of a higher level, at any age, unless its job sets `"hold": true` in `preempt`; a held run keeps its resource once it is 30 minutes old. `resource job preempt` stops a held run by hand. A spec from an earlier release that says `"mode": "wait"` stops like `restart`, and its `restart_within` is ignored. A pinned job waiting for a busy resource does not stop other jobs from using free resources.

Registration is local and socket-only. Add a lane only for a separate exclusive resource. Do not register another lane for a GPU that already has one. Names and device indices must be unique.

```sh
homebased --json resource register --name auxiliary
```

For an indexed GPU, add `--device <index>`. Homebased exports that index as `CUDA_VISIBLE_DEVICES` for host steps, with `CUDA_DEVICE_ORDER=PCI_BUS_ID` so CUDA numbers GPUs the way `nvidia-smi` and Docker do; CUDA's default order puts the fastest GPU first, which can select a different card on a host with mixed GPUs. For containers, Docker selects that host device with `--gpus device=<index>` and `CUDA_VISIBLE_DEVICES=0` selects the one exposed GPU inside the container. An unindexed resource removes `CUDA_VISIBLE_DEVICES`. Registration does not test the physical device.

## Give a resource a nickname

A label is a display nickname, such as `RTX 5090` for `gpu0`. `resource list` and the queue page show it next to the name. The dashboard's GPU queues panel shows only the label, and only on a machine with more than one resource. Job callbacks carry the run's `resource_name` and `resource_label` as they were when the event was recorded, and `resource job show` lists the job's resources with their labels, so agents can name a GPU the way you labeled it. Specs, pins, and commands keep using the name, so relabeling never touches queued or running work. A label has 1 to 40 characters with no control characters. Surrounding spaces are trimmed. Labels need not be unique.

```sh
homebased resource label gpu0 "RTX 5090"
homebased resource label gpu0 --clear
```

Name the resource by name or UUID. Add `--machine <Fleet-name-or-UUID>` to label a resource on another machine. A peer on an older release refuses the request. In the dashboard, hover a resource name on the queue page and click the pencil. Press Enter to save or Escape to cancel. Saving an empty field clears the label.

## Inspect, move, preempt, or cancel

Set `job` to the full job UUID. Job show lists every run task UUID, with the GPU UUID each attempt launched on (`gpu_uuid` in `--json`). Set `task` to one of these to read its output. Set `move`, `preempt`, and `cancel` to separate new UUIDs before the first action. Save them for retries.

```sh
homebased --json resource job show "$job"
homebased task log "$task" --tail 200
homebased --json resource job move "$job" --priority high --front --operation-id "$move"
homebased --json resource job preempt "$job" --operation-id "$preempt"
homebased --json resource job cancel "$job" --operation-id "$cancel"
```

Retry an action with the same operation UUID and unchanged arguments after a lost reply. A new action needs a new UUID. Without `--operation-id`, each CLI invocation creates its own UUID.

Use `--front` or `--back` within a level. Add `--priority low`, `medium`, or `high` to change levels. Priority alone joins the new level's back. `--before <job>` and `--after <job>` take the target's level. Do not combine placement flags. Moving a job does not let equal-priority work preempt.

Preempt kills a running job's run, even a held one, and moves the job to the front of its level. It sends `JOB_PREEMPTED`, and the waiting higher-priority job takes the freed resource once cleanup finishes. The preempted job runs next at its level, ahead of jobs that were in front of it. Its current step runs again from the start, and completed steps do not. Preempt is refused with `preempt_refused` (exit 5) when the job is not executing, is being cancelled, is a CI job, another run is already stopping for higher-priority work, or no waiting job of a higher level can start on its resource; the job would only take the resource straight back. A waiting job with `mem_peak` counts only when its peak fits once this run stops (see [Host memory](#host-memory)); when none fits, the reason is `no_memory`. A job already asked to yield for higher-priority work keeps yielding at its checkpoint and still moves to the front. To let a same-level job go first, raise that job's priority, then preempt. The dashboard offers Preempt in a running job's menu.

A job submitted with `--after <task-or-job>`, or with `after` in its spec, waits on the machine that submitted it until each of those tasks and jobs succeeds; a job succeeds at `JOB_SUCCEEDED`, and `JOB_PREEMPTED` does not end it. Only then does it reach the queue. Until then, `resource jobs` and the dashboard queue page do not list it. `resource job show` on the submitting machine reports it as `held`, with each dependency's state. If a dependency ends any other way, the job is cancelled with a `JOB_CANCELLED` event, and it never takes a resource. A task's `after` takes job UUIDs too, so a CPU task can wait for a GPU job. Only jobs this machine submitted count: their events come back here from whichever machine queued them. Cancelling a held job ends it on the submitting machine. Run `show` and `cancel` there; a `--machine` that names that machine or the job's queue machine still finds the held job.

Cancellation stops queued work directly. For an active job, it requests a stop and cleanup. The response does not prove that cleanup has finished. Check job show and resource list.

### Container steps on different releases

The [container isolation options](tasks.md) require cluster protocol 13 or later on the queue machine. An older queue machine causes `cluster_protocol_incompatible`. For a job with dependencies, Homebased checks the queue machine at submission if it is reachable. Otherwise, it checks when it sends the job.

Machines on earlier protocols can still list and inspect jobs. Their replies omit the container fields `network`, `read_only`, and `shm_size`. The queue keeps the original settings for execution.

### Entry placement

`resource job submit` takes `--place-front`, `--place-before <job>`, or `--place-after <job>`, or `placement` in the submit body, to choose where the job enters its queue instead of the back of its level. The placement applies once, when the queue machine stores the job: at submit, or, for a job held by `--after`, when its dependencies succeed. So a held evaluation can enter just after a job that is still queued when its prep ends, without a coordinator that polls and moves it. `--place-before` and `--place-after` take the anchor's level, as `move` does. When the job enters, an anchor that is queued or running places it beside the anchor. An anchor that already ended places it at the front of the anchor's level, the slot the anchor left when it started. An anchor that this queue never held, such as one still held on its own origin or on another machine's queue, leaves the job at the back of its own level. The submit result's `entered` says which one applied for an immediate submit; for a held job the submitting daemon logs it when it sends the job. A CI job takes no placement, and a queue machine on an older release refuses a placement with `cluster_protocol_incompatible`.

### Host memory

`resource job submit --mem-peak <GiB>`, or `mem_peak` in the spec, declares the most host memory the job's steps hold. A job whose resource is free starts only when memory in use, plus the room held for work started or waiting ahead of it, plus its peak fits under the queue machine's memory bar, 40 GiB by default. Until then it keeps its place and its resource, and `resource jobs` prints `waiting for memory: ...` under it (`memory_waits` by job id in `--json`). A waiting job holds its peak back from every task on that machine at its level or lower, and from jobs behind it in serving order; tasks and CI jobs at those levels without a peak wait until it starts, so a stream of small work cannot starve it (see [GPU jobs waiting for memory](memory.md#gpu-jobs-waiting-for-memory)); a job whose resource is busy holds nothing, unless it was submitted with `--hold-room` (`"hold_room": true`, which needs `mem_peak`). Such a job, for the busy resources it is the first waiting job for, holds back from tasks at its level or lower its peak less the `mem_peak` of the job running there (the least of them when it is first for several, and nothing for a job without one or a run already cleaning up), so tasks cannot take the memory it needs before that job ends; once any of those jobs stops claiming its peak, the whole peak is held. A job first for no busy resource holds nothing. It holds nothing from other jobs, and `resource jobs` prints `holding ... from tasks until its resource is free` under it (`memory_holds` by job id in `--json`, with `peak` in GiB and `held` in bytes). A job waiting for memory preempts nothing, since stopping a run frees a GPU, not memory, and it does not count as blocked for `notify_blocked_after`. A job with `mem_peak` whose resources are all busy preempts a run only when its peak fits the room left at its place in serving order, after jobs behind it that start, plus that run's job's `mem_peak`; a job behind it that only waits for memory holds nothing back from it, and a run whose job has no `mem_peak` frees an unknown amount and counts nothing. Otherwise the stop would leave the GPU idle while the job waits for memory. The queue machine's daemon refuses a peak over the bar at submit, or, for a job held for `after` whose queue is another machine, when the job is sent there. A job without `mem_peak` starts as before. See [Wait for host memory](memory.md) for how memory in use is measured and how to set the bar. A queue machine on an older release cannot take a spec with `mem_peak` or `hold_room`, so the origin refuses it with `cluster_protocol_incompatible`.

Add `--machine <Fleet-name-or-UUID>` to inspect another machine. Show, move, preempt, cancel, and gpu-idle use the saved job authority when machine is absent. For a job submitted from another origin, specify its authority. Resource list, resource jobs, and release default to local.

The web listener serves queue reads and move, preempt, cancel, gpu-idle, and release. `GET /v1/fleet/queues` and the dashboard's `/queue` page show the resources and jobs of every Fleet machine. Job submit and resource registration require the socket. Read the [agent queue guide](../.agents/skills/homebased/references/resource-queue.md) for specs, submission, events, and all CLI flags.

## Clear Attention after a machine check

`Attention` means Homebased could not finish cleanup safely. The resource stays held until an agent or person checks the machine and releases that exact Attention UUID. Other resources can continue to serve work. A job result does not prove that its resource is clear.

If a same-user process started at or after the run's recorded workload start and its environment cannot be read, cleanup judges it by its ancestry. Environments are inherited, so cleanup walks up its parents to the nearest one whose environment it can read. If that ancestor does not carry the run marker, the process is not run work and is ignored. A sandboxed browser such as headless Chrome shows this pattern: its zygote and renderers hide their environment, while the browser process above them is readable. An ancestor that started before the run also clears it. The process stays a suspect when that ancestor carries the marker. It also stays a suspect when the walk reaches init, the daemon, a worker, or one of the daemon's same-user ancestors such as `systemd --user` first, since those adopt orphaned run work. The same holds when an ancestor's process entry cannot be read, or when it started after its child, which means its PID was reused. An ancestor whose environment cannot be read, or reads as empty, as Apple platform binaries do, is climbed past. A suspect is never signalled without a readable run marker. Its scan is not empty. If it remains at the cleanup bound, the resource enters `Attention`. The cleanup message names each suspect's PID, command name, and kernel start time, and names its process tree once: the marked ancestor, the root of the orphaned tree and what adopted it, or where the walk stopped. Check those processes on the authority machine. Unreadable processes that started before the run and unreadable processes under another user are ignored, as are processes under another user's daemon that predates the run. That last rule covers ssh logins: an `sshd-session` hides its environment, but its root `sshd` parents are not run work. If the workload start was not recorded, unreadable processes are ignored as before.

Cleanup cannot reliably find work that cleared its environment or dropped the run marker, or the sandboxed processes under it, work under another user, or Apple platform binaries in a new session. Work handed to an unrelated daemon, such as a browser automation server started outside the run, is not attributed either. A successful cleanup does not prove that these processes are absent.

1. Read resource list with `--json`. Save the resource, task, and Attention UUID from the active run phase. Read job show for cleanup details and the last stop cause.
2. On the authority machine, inspect processes and GPU use. On Linux, read `nvidia-smi` output. On macOS, use Activity Monitor and inspect the run's processes. Inspect Docker containers for container runs.
3. Read the run logs. Find and stop remaining work from the run. Check for work passed to another user, session, server, service manager, or remote machine. Homebased cannot reliably attribute these escapes.
4. Confirm that the resource can safely run another job. Set `attention` to the exact UUID you checked. Set `release` to a saved new operation UUID. Release on that machine.

```sh
homebased --json resource release --attention "$attention" --operation-id "$release"
homebased --json resource list
```

A stale UUID cannot release a newer Attention. If `attention_not_found` occurs, refresh state. Check the machine again before releasing a different hold. Do not edit the database or release only because a notice arrived.

## Configure blocked notices

The first blocked queued job gets one `JOB_BLOCKED` notice per blocking episode, but only when a run of a lower level or an Attention holds it up. Waiting behind runs of its own level or higher is normal queue order and sends nothing. The default delay is 15 minutes behind a requested yield, or 30 minutes behind other blockers, including lower held runs and Attention, counted from the start of the episode. The notice goes to the blocked job's thread. It never stops a run.

Put this table in `~/.config/homebased/config.toml`, or the file selected by `--config` or `HOMEBASED_CONFIG`. Values must be positive duration strings.

```toml
[resource.notify_blocked_after]
yield = "15m"
wait = "30m"
```

```sh
homebased --json config validate
```

Use `homebased daemon restart` to load changed settings. Let active jobs finish first. Do not use a raw service-manager stop. Output-inactivity notices are separate. Each job spec has `timeout`, default `1h`, minimum `30m`. `JOB_CHECK_DUE` also leaves the run alive.

## GPU lease guard

On Linux with NVIDIA GPUs, the queue machine checks every 5 seconds whether any process of each running GPU task step holds a CUDA context on the attempt's GPU. It reads NVML's compute processes with `nvidia-smi --query-compute-apps=gpu_uuid,pid` and matches their PIDs against the run's `HOMEBASED_TASK_ID` marker, its child process group, and parent-process ancestry back to the run, so children that overwrite or clear `/proc/<pid>/environ` (such as `setproctitle` in vLLM) still count. A context is seen only when it overlaps a probe, so a process that holds one for less than about the interval can be missed. Container steps are not watched, since their processes run under `dockerd` outside the run's process tree and marker; the GPU idle alerts below still cover them. Utilization plays no part. An attempt that holds no context for 5 minutes trips the guard. A fresh process that compiles and loads for a minute or two before it opens a context stays well under that. A failed probe, or a run whose processes cannot be read, restarts the clock, and so does a daemon restart, so a trip always follows a full threshold of observed idle time.

A trip releases the lease by the job's preemption mode:

| Mode | First trip | Why |
| --- | --- | --- |
| `yield` | asked to yield; the job queues again and resumes | the step stops cleanly at its next checkpoint. If it is still running after `yield_grace` (10 minutes), it never reads `HOMEBASED_YIELD_FILE`, and the job is cancelled |
| `restart` | killed and queued again | the spec declared the step safe to repeat, and a later attempt may get past a stall |
| `wait` (from an earlier release) | killed and queued again | it stops like `restart` |

A job that already tripped once is cancelled on its next trip, whatever its mode, so CPU work in a lease cannot loop. The trip is stored on the queue machine. The event that ends the attempt (`JOB_PREEMPTED` or `JOB_CANCELLED`) carries it as `lease_idle`, with a `reason` that says what to do instead. Each step runs as its own attempt, so a step that tripped and then finished ends with no event; the job's final event carries its latest trip instead. `resource jobs` prints the reason under the job, `resource job show` lists every trip, and the web UI marks the job. Origins on an older release get the event without `lease_idle`.

`resource jobs` also flags a yield request that has been pending for 10 minutes or more while the step keeps running. Homebased cannot see whether a step reads the yield file, so the flag says the step may not poll it: fix the step, or submit it as `restart`.

```toml
[resource.lease_guard]
enabled = true
idle_after = "5m"     # time with no CUDA context before a trip
interval = "5s"       # probe interval
yield_grace = "10m"   # time a guard yield may stay pending before a cancel
```

## GPU idle alerts

On Linux with NVIDIA GPUs, the queue machine samples the GPU of each attempt that is executing, or that was asked to yield and is still running. It reads the machine's Netdata agent first and falls back to `nvidia-smi`. Resources without a device index or a saved GPU UUID are not watched. macOS is not watched.

- Netdata charts come from the go.d `nvidia_smi` collector. They are found by context (`nvidia_smi.gpu_utilization`, `nvidia_smi.gpu_power_draw`, `nvidia_smi.gpu_frame_buffer_memory_usage`) and matched to the GPU by its `uuid` label, or by the UUID in the chart id. A GPU with no charts is looked for again at most once a minute. When a GPU's data goes stale, its charts are listed again, at most once a minute, before falling back. A listing changes only the charts of the GPUs it looked for. The power limit comes from `nvidia-smi` when sampling starts, then hourly.
- The `nvidia-smi` fallback runs once per interval, only while some attempt needs it. A failed probe or an `[N/A]` reading leaves the time unknown, never idle.
- Time is counted in 10-second buckets from the attempt's start, so an earlier attempt's busy tail never counts. A bucket is idle when its peak utilization stays below 10%, and unknown when it has too few samples. Unknown buckets never count as idle, and an alert needs at least half the window readable.

The first alert comes when at least 90% of the known buckets in the last 5 minutes are idle, after the attempt was busy at least once. An attempt that is never busy alerts 10 minutes in, when every known bucket is idle. Reminders follow 15 and 30 minutes after the first alert, then hourly, while the GPU stays idle. One minute of continuous busy ends the episode; a bucket without enough samples breaks that minute, so it starts over. A later idle stretch is a new episode with its own alert. Each alert names the attempt, idle time, utilization, power and memory peaks, last log output, and the busiest process of the run with its CPU use. An alert whose attempt ended, whose episode ended, or whose job was silenced since it was recorded is dropped before delivery.

The owner, or any agent, controls a job's alerts. Homebased never caps or overrides these choices:

```sh
homebased --json resource job gpu-idle "$job" --snooze 15m --reason "writing a 30 GB checkpoint" --operation-id "$op"
homebased --json resource job gpu-idle "$job" --off --reason "known CPU phase, splitting it out next run"
homebased --json resource job gpu-idle "$job" --clear
```

`--snooze` takes any positive duration, and `--off` silences alerts for the rest of the job. Both need a reason, which `resource job show` lists with each control. The latest control wins. `--clear` drops both, so the spec's setting applies again. Controls are stored on the job's queue machine and routed like move and cancel. A job still held for its `after` entries refuses them. A peer on an older release refuses them too, and jobs submitted from such a peer get no alerts. A job spec can turn alerts off with `"gpu_idle": "off"`, or set its own window and threshold with `"gpu_idle": {"after": "10m", "util_below": 5}`. A queue machine on an older release cannot take a spec with `gpu_idle`, so the origin refuses such a submit with `cluster_protocol_incompatible` instead of sending it. A job held for its `after` entries is checked when it is submitted, if its queue machine is reachable then, so it fails before its dependencies run rather than after. One held while its queue machine was unreachable is checked when it is sent, and the origin keeps retrying until that machine updates.

Machine defaults go in the same config file as blocked notices. Durations must be positive.

```toml
[resource.gpu_idle]
source = "auto"            # auto, netdata, nvidia-smi, or off
netdata_url = "http://127.0.0.1:19999"
after = "5m"               # idle window before the first alert
util_below = 10            # percent, 1 to 100
interval = "10s"           # bucket length and sampling interval
never_busy_after = "10m"   # default twice after
recover_after = "1m"       # continuous busy that ends an episode
remind_after = "15m"       # first reminder; then 2x, then every 4x
```

With `source = "netdata"`, a GPU without Netdata charts has unknown buckets and gets no alerts. `off` stops sampling on the machine. A spec's `after` also sets that job's never-busy point to twice its value.

## GPU stall alerts

A GPU with no run while a queued job could use it is a stall: the job may wait
for host memory, or something keeps failing to start. To hear about it, name
an orchestrator thread in the queue machine's config:

```toml
[resource.gpu_stall]
thread = "thread_<id>"  # any `message send --thread` reference
machine = "forge"     # the thread's Fleet machine; this machine when absent
after = "5m"          # stall length before the first alert
cooldown = "30m"      # least time between two alerts about one GPU
```

Without `thread` there are no stall alerts, and a section that sets other keys
without it fails to load, as does a blank `thread`, one over 4096 bytes, or a
`machine` that is neither a machine name nor a machine UUID. An alert is a direct message to that thread, queued
behind its running turn like `homebased message send`, never a push
notification. It names the GPU, how long it stalled, how many jobs wait for it,
and the first in line with its level, `mem_peak`, and why it waits, such as
`waiting for memory: peak 40.0G, 33.0G free under the 40.0G bar`, and it
points out a peak that equals the whole bar. After the first alert, a GPU that
stays stalled alerts again once per cooldown; the cooldown also spans a stall
that clears and comes back. A daemon restart forgets stall tracking, so a stall
that outlives it alerts again once `after` passes. The message comes from the
daemon, not from a session, so a reply reaches no one.

## GPU summaries

Each attempt on a resource with a device index gets a GPU summary when it ends, whether it finished a step, failed, was cancelled, or was preempted. `JOB_SUCCEEDED`, `JOB_FAILED`, and `JOB_CANCELLED` carry the summaries of every attempt of the job in `gpu_summaries`, and `JOB_PREEMPTED` carries the attempt it ended. A job submitted from a machine on the previous release gets no `gpu_summaries` in its events, since that origin would drop the field when storing an event and then refuse a retry that still carried it. `resource job show` on the queue machine prints each run's summary on a `gpu:` line, and `--json` puts it in `runs[].gpu_summary`. Below it comes the run's observed host memory peak, with a `WARNING` when it passed the job's `mem_peak` by more than 15% (`runs[].host_memory` in `--json`, and appended to each summary's `brief`). Events sent to an origin on a release before host memory tracking leave `host_memory` out of their summaries, for the same reason; the queue machine keeps it; see [Observed host memory peaks](memory.md#observed-host-memory-peaks).

The idle sampler keeps running totals for each attempt while it samples, from whichever source answered at the time. When the attempt's child exits, its worker reads the whole attempt from Netdata, using the charts the sampler last found, in at most 2 seconds. Each point of that read counts for the spacing Netdata returned, which is wider than the one asked for when the collector or an older tier is coarser. Memory size is the averaged sum of the framebuffer's free, used, and reserved memory, which stays the physical size, and only the memory in use is a peak. That read replaces a sampled field when it covers more of the attempt. If Netdata is slow, down, or never had the GPU's charts, the sampled totals stand, including the `nvidia-smi` ones. The worker saves that read in the same commit that ends the attempt, and the summary is computed once, in that commit, so every delivery of an event carries the same numbers. A summary ends when the child exited, as its worker recorded it, even when the daemon applies that exit later, such as at its next start; only a run lost with no exit record ends when it was found lost. The read delays the end of an attempt by at most 2 seconds, and it adds no write of its own that the exit commit could wait behind.

| Field | Meaning |
| --- | --- |
| `util_avg` | Average utilization, in percent. |
| `power_pct_avg` | Average power draw over the enforced power limit, in percent. The sampler uses the limit it read at the time; the end read uses the latest one. |
| `mem_peak_mib`, `mem_total_mib` | Highest framebuffer memory in use, and the memory size, in MiB. |
| `idle_pct` | Share of the sampler's 10-second buckets that were idle, out of those with enough samples. Always from the live buckets, never from Netdata's coarser history. |
| `first_busy_after_secs` | Seconds from the child's start to its first busy bucket; absent when it never got busy. |
| `idle_alerts`, `snoozes` | `JOB_GPU_IDLE` alerts produced for the attempt, and each snooze, off switch, and clear in force during it, with its reason and time. |

Each measured field is an object with `value`, `covered_secs`, `coverage_pct` (the share of the attempt's `attempt_secs` it covers), and `source`, `netdata` or `nvidia-smi`. A field with no samples is absent. The summary's own `source` is `mixed` when its fields, or parts of one field, came from both. `status` is `ok`, or `unavailable` with a `reason` when no field has samples, such as an attempt that ended before its child started, a machine with `source = "off"`, or a source that never answered. Callbacks add a one-line `brief` to each summary.

The numbers are device-level. Anything else on the same physical GPU, such as a process started outside the queue, is included. Without the end read, the last 10 to 20 seconds of an attempt are not covered, and coverage below 100% says so.

## Find checkpoints and logs

`<home>` is `--home`, then `HOMEBASED_HOME`, then `$XDG_STATE_HOME/homebased`, then `~/.local/state/homebased`.

| Path | Content |
| --- | --- |
| `<home>/jobs/<job>/state/` | Checkpoints shared by steps and attempts. Container path: `/homebased/job`. |
| `<home>/tasks/<task>/output.log` | Combined stdout and stderr. Read with `task log`. |
| `<home>/tasks/<task>/exit.json` | Exit evidence when the worker writes it. |
| `<home>/tasks/<task>/worker.log` | Worker errors. |
| `<home>/tasks/<task>/control/yield` | Request for this exact run. Container path: `/homebased/run/yield`. |
| `<home>/jobs/<job>/delivery/` | Callback logs and delivery lock on the origin. |

Run directories and checkpoints live on the authority machine. Callback evidence lives on the origin. Each attempt has a new task UUID. A run task can be `preempted` while its job waits to resume. Use job show to inspect the whole job. Do not resubmit because one attempt was preempted.
