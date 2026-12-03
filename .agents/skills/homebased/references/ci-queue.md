# Run builds and tests through the CI queue

The CI queue spreads build and test jobs across Fleet machines by class (such as `rust`, `android`, `xcode`, or `sim`). Homebased picks a machine with a free slot that admits the run (not drained, load per core and free disk within limits). Use it instead of manual lock files.

## Submit

```sh
job="$(uuidgen)"
homebased --json ci run --class rust --job-id "$job" --git -- cargo test --workspace
homebased wait --next "$job"
```

- `--git` runs at this checkout's HEAD in the same subdirectory, fetched from the branch's upstream remote (or `--remote <name>`, else `origin`). Push first: submit refuses a HEAD no remote branch contains.
- `--repo <url> --commit <sha> [--workdir <dir>]` names the commit directly.
- Without `--git` or `--repo`, the job runs in the current directory, which must exist at that path on the execution machine; pass `--machine <name>`.
- `--machine <name>` pins the job; otherwise any machine offering the class may run it.
- `--kill-after` (default `1h`, range `1s` to `24h`) is a hard limit; past it the queue kills the process group and fails the job.
- `--priority high|medium|low` (default `medium`) orders waiting jobs. CI jobs never preempt each other.
- `--after <task-or-job>` holds the job until those dependencies succeed.
- `--keep <path>` keeps an untracked path across the pre-run clean. Ignored files such as `target/` are always kept so slot clones stay warm.
- `--submodules` (with `--git`/`--repo`) checks out every pinned submodule recursively at its pinned commit before the command; without it, Fleet slots leave submodule directories empty and pools refuse the commit.

Submit fails with `class_not_offered` (exit 3) when no reachable eligible machine offers the class, unless it is an open pool's class ([pools.md](pools.md)). A stopped or releasing pool fails its class with `pool_ended` (exit 5), naming why, even if another machine offers it. `homebased ci slots` lists what each machine offers.

Runs receive `HOMEBASED_RESOURCE` (the slot name, such as `rust-3`) and `HOMEBASED_JOB_ID`. Use `HOMEBASED_RESOURCE` to isolate per-slot ports or emulators.

## Events

A CI job is a queue job and sends one final event: `JOB_SUCCEEDED`, `JOB_FAILED`, or `JOB_CANCELLED`. A `JOB_FAILED` with a `timeout` object (`limit`, `ran_secs`, `at`) hit `--kill-after`. Inspect with `homebased --json resource job show <job>` (which names the run task) and `homebased task log <run-task> --tail 100`, then fix the hang or raise `--kill-after` before resubmitting.

## While waiting

- `homebased --json resource job show <job>` reports `held` while waiting on this machine for a slot.
- `homebased --json ci move <job>` with `--machine <name>`, `--any`, or `--priority <level>` updates a waiting job. Once sent to a machine, `ci move` is refused: use `resource job move <job> --priority <level>` to reorder on that machine, or cancel and resubmit to run elsewhere.
- `homebased --json resource job cancel <job>` cancels a waiting or running job.

## Operate

| Command | Effect |
| --- | --- |
| `ci capacity <class> <n> [--machine <name>]` | Set concurrent slots (`0`–`32`; `0` stops taking the class). A cut lets running jobs finish |
| `ci drain --reason <why> [--machine <name>]` | Stop starting new CI jobs there; running jobs finish |
| `ci undrain [--machine <name>]` | Reopen the machine |
| `ci slots [--machine <name>]` | Admission, load, disk, classes, and slots per machine |
| `ci stats [--since 24h] [--machine <name>] [--class <class>]` | p50/p90 queue wait, run time, and timeouts per machine and class |

Change capacity or drain a machine only when the user asks or the machine's runbook requires it. Admission settings are in `docs/ci-queue.md`.
