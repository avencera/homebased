# Wait for host memory

Waiting for memory is opt-in. Work without a peak starts at once, and on a
machine that runs out of memory the kernel kills a task (see the end of this
page), which costs that task's progress. Most work, such as builds, tests,
watchers, and short commands, is cheap to rerun, so it takes that risk rather
than wait.

Opt in when an out-of-memory kill would waste a lot of time, such as a
long ML or indexing run, or two large jobs that must not run together: set
`mem_peak` to the most host memory, in GiB, that the task will hold, or pass
`task run --mem-peak 17`. The daemon holds the task until memory in use plus
this peak fits under the machine's memory bar, 40 GiB by default. GPU queue
jobs take the same field and `resource job submit --mem-peak`.

Memory in use is the daemon's cgroup (`homebased.service`) plus each
`run-*.scope` beside it, such as commands started with `systemd-run`, each
less its page cache, active or inactive, which the kernel reclaims under the
cgroup's cap; shmem (tmpfs) and unevictable (mlocked) pages stay counted, and
a configured cgroup that is itself a scope counts once. Work already started counts at its
declared peak until it grows that large, so two items that each fit alone
cannot both start into the same room. Growth is read from each process's
proportional share (`smaps_rollup`), read again when its resident count moves
by 64 MiB or a sixteenth, whichever is larger, when its process tree forks or
loses a process, and every 30 seconds; growth smaller than that counts at the
next read, so the room a task leaves promised is never understated. Items wait in a fixed order: GPU queue jobs in
serving order, then tasks by `priority`, and in submit order within a level. A
waiting item keeps its room, so smaller work behind it cannot start ahead of it
and keep it waiting. A job whose GPU is busy keeps no room until the GPU is
free, unless it was submitted with `--hold-room` (`hold_room` in the spec):
then, while it is the first job waiting for a busy GPU, it holds back from
tasks its peak less the peak of the job running there, which that job frees
when it ends. Once that job stops claiming its peak, such as while its run
cleans up, the whole peak is held. A trace of 28G queued behind a predict of 4G holds 24G, so
tasks cannot take the memory the trace needs before the predict ends, at the
cost of that room for as long as the predict runs. `resource jobs` prints
`holding 24.0G of its 28.0G peak from tasks until its resource is free` under
the job, and `--json` gives it under `memory_holds` by job id, with `peak` in GiB
and `held` in bytes. When the job ahead frees the whole peak, it prints `holds its 28.0G peak from tasks once the
job ahead of it ends`. A job ahead of it without `mem_peak` frees an unknown amount,
so the whole peak is held. Work without `mem_peak` starts as before and is
counted only through memory in use.

A task's `priority` is `high`, `medium` (the default), or `low`, set with
`task run --priority` or `priority` in the spec, and needs `mem_peak`. Change
it while the task waits, on the machine that accepted the submit:

```sh
homebased --json task priority <task-id> high
```

A task that already started keeps the room it was granted; priority only
orders tasks that still wait, and never puts a task ahead of a GPU job.

## Lower a peak

The owner of a task that waits for memory or runs can lower its peak in place,
on the machine that accepted the submit:

```sh
homebased --json task peak <task-id> 4
```

The task keeps running, and its claim drops at once to the new peak, or to
what it already holds if that is more; waiting work gets the difference. A peak only goes down: the room it gave back may already be granted,
so raising it again could overcommit the bar. The same peak again is no change.
`task show` and `task list` give the lowered peak as `mem_peak`. The submitted
peak stays part of the request identity, so a submit retry still sends it.
Lower a peak only when no later phase, such as a join or a final write, needs
the room; a task that then outgrows it is not stopped, and the bar no longer
covers it.

## Producers and consumers

A consumer that needs a large peak only once its producer has output should
not hold that room while the producer waits for memory itself. Submit a gate
task without a peak, which starts at once and holds no room, that waits for
the producer's first output, and submit the consumer `--after` the gate:

```sh
gate="$(homebased --quiet task run -- ./wait-for-first-output.sh)"
homebased task run --mem-peak 33 --after "$gate" -- ./consume.sh
```

The producer keeps its claim while the consumer runs, so their peaks must fit
under the bar together. When they cannot, submit the consumer `--after` the
producer, so it starts once the producer succeeds.

Declare the most the work will hold, measured from a comparable run and
including every child process and the largest phase, plus about 10%. A memory
cap the command enforces on itself is an upper bound, not a peak: a task that
caps itself at 28G but holds 3.5G still keeps the other 24.5G from every task
behind it for as long as it runs. A started task keeps its whole peak until it
ends or its owner lowers it, since a later phase, such as a join after a light
load, may need it. With no comparable run, declare your best estimate, and
lower it with `task peak` once the run shows its high water.

When the part of one running task's peak that it has not allocated is, alone,
what keeps the first task waiting for memory from starting, and that lasts ten
minutes, the running task's thread gets one `TASK_MEMORY_REVIEW`. Its
`memory_review` gives the task's `mem_peak`, the bytes its process tree held
(`held_bytes`), the waiting task and its peak, and how long the wait has lasted
(`blocked_secs`). It is an alert, so it wakes a thread sleeping with `wait
--long`, and it changes nothing by itself: the owner keeps the peak when a
later phase needs the room, or lowers it with `task peak`, which keeps the task
running. GPU queue job
runs, and tasks submitted from another machine, are not reviewed.

`task show` and `task list --json` give the `mem_peak` and `priority` of every
task submitted with one, also after it starts.

`task list`, `task show`, and `resource jobs` print why an item waits, such as
`waiting for memory: peak 17.0G, 9.2G free under the 40.0G bar`; `--json`
gives it as `memory_wait` on a task and under `memory_waits` by job id. When
memory in use cannot be read, items with a peak wait and say why. Submit
refuses a peak over the bar, a `mem_peak` on a machine whose daemon runs
outside a cgroup v2 memory controller, and `mem_peak` together with
`machine` on a task, since only the local daemon measures its own memory. A
GPU job's queue machine checks its peak; for a job held for `after` whose
queue is another machine, that happens when the job is sent. Set the bar, or
the cgroup to read, in the daemon's config:

```toml
[memory]
bar_gib = 40
# cgroup = "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/homebased.service"
```

The `require_peak` setting is gone, since waiting for memory is opt-in. A
config that still sets it fails to load, so delete the line before updating.

Each task's command runs with an OOM score 300 above the daemon's, up to the
kernel's maximum, so when the cgroup reaches its cap the kernel prefers to kill
a task over the daemon. The Linux unit sets `OOMPolicy=continue`, so a task killed
for memory does not make systemd stop the daemon. Under systemd's default,
`OOMPolicy=stop`, each such kill stops the daemon, and since the tasks it
started keep the cgroup at its cap, the restarted daemon is stopped again at the
next kill. `homebased update` keeps the unit it finds, so the daemon checks
its unit each time it starts, when the installed unit serves its home. If
neither the unit nor any drop-in sets `OOMPolicy` in `[Service]`, it adds
`~/.config/systemd/user/homebased.service.d/homebased-oom-policy.conf` setting
`OOMPolicy=continue` and reloads systemd, which applies it to the running
unit. Once the unit or another drop-in sets a policy, the daemon removes its
drop-in at the next start and keeps that policy, with a warning in its log
when it is not `continue`. It never replaces a file at that path that it did
not write. `daemon install` rewrites the whole unit, so
keep settings of your own, such as `MemoryMax`, in a drop-in like
`~/.config/systemd/user/homebased.service.d/memory-cap.conf`, which it leaves
alone.
