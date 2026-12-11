# Run batch jobs on temporary cloud machines (pools)

A pool is a CI class whose cloud machines cloudlease creates on demand and deletes when idle, stalled, or past deadline. Use it for batch work exceeding Fleet capacity. cloudlease alone controls machine existence — never create cloud machines yourself, never hold or ask for a provider token, and never write a dispatcher loop.

## Create, submit, release

Run pool commands and pool `ci run` submits on the coordinator (the daemon with `[pools]` and `[fleet.iroh]` config, `code` today): only it reaches pool machines. Ask the user before creating a pool (it costs money) and for any `--spend-cap`.

```sh
homebased --json pool create afv --machine-class do-c16 --max 16 --deadline 6h --env-file ~/.config/afv/pool.env
job="$(uuidgen)"
homebased --json ci run --class afv --job-id "$job" --git --kill-after 2h -- ./clean_scroll.sh PHerc-0172
homebased wait --next "$job"
homebased --json pool show afv
homebased --json pool release afv
```

- **Pool name = CI class.** Submit one `ci run --class <pool>` per unit of work; the coordinator requests machines up to `--max` (1–64) whenever ready jobs have no free slot. `pool create` refuses a class a Fleet machine already offers (`class_offered`, exit 5). Once released, the class returns to the Fleet.
- **`--deadline`** (fixed at create, max `24h`): a job only runs on a machine that outlives its `--kill-after`. A job out of reach at submit fails with `pool_deadline_too_close` (the message gives the max `--kill-after` available now); one that falls out of reach while waiting (e.g. behind `--after`) fails with `JOB_FAILED` carrying that code in `held_ending`.
- **Private relay**: a coordinator with `[fleet.iroh.private_relay]` writes its relay token into each machine's boot data (`/etc/homebased/relay-token`, 0600). Boot data is readable on the machine through the metadata service, so jobs there can read that token. For AWS pools from a coordinator behind NAT, set the coordinator's `qad = "n0"` and `pool_qad = "n0"` in its `[fleet.iroh.private_relay]` table (`[pools] private_relay_qad` is rejected now; move it); measured: a coordinator at `"off"` stayed relayed to AWS machines whatever their mode, and `"n0"` on both ends went direct.
- **`--env-file`**: `NAME=value` secrets on the coordinator, sent to machines over the link after join. Never put secrets in command args or git. A `PATH` in `--env-file` applies inside the run only, not to program resolution: invoke non-default programs by full path or from a `--git` script.
- **`--spend-cap`**: US dollars (`25`, `12.50`); cloudlease's per-run cap applies when omitted, and exceeding it ends the pool with `invalid_request`.
- **`--slots`** (default `1`), **`--idle-limit`** (default `10m`), **`--stall-after`** (default `30m`), **`--min-free-disk`** (GiB, default `1`; set to what one job needs within the class's post-boot free disk so full machines stop taking work and idle out), **`--job-retries`** (default `2`, max `10`; pass `0` for jobs that are not safe to rerun).
- **Code delivery & private repos:** Fresh machines have only what boot installs. Use `--git` or `--repo`/`--commit`. At submit the coordinator fetches the commit with its own credentials and builds a shallow one-commit bundle (no history or tags); machines download it over the link (3 retries on broken downloads, failures logged). Add `--submodules` for a commit that pins submodules: the coordinator bundles each pinned commit too (relative urls resolved against the pinning repo's remote; local-path urls need `protocol.file.allow=always` in its git config) and the machine checks them out recursively. Refusals at submit: `commit_unavailable`, `submodules_not_requested` (pins submodules, no `--submodules`), `too_many_submodules` (>64 submodule paths at all levels, or >8 deep), `bundle_too_large` (>2 GiB, all bundles together).
- **`--setup-script <file>`** (and `--setup-timeout`, default `30m`, max `2h`): a script on the coordinator each machine runs once as root after join and before taking jobs (toolchain installs, caches). It gets the `--env-file` variables; `NAME=value` lines it appends to `$HOMEBASED_SETUP_ENV` (e.g. `PATH=/root/.cargo/bin:$PATH`, `CARGO_HOME=/var/cache/ci/cargo`) reach every later run. A machine sets up once and keeps its lease while the setup runs, quiet or not; edits reach only machines that join later. A failed or timed-out setup releases that machine (`setup_failed`); 3 in a row stop the pool with code `setup_failed` and the script's output tail in `pool show`. Fix the script rather than resubmitting. Disk (installs, caches, slot clones with `target/`) persists across jobs on one machine, never across machines.

## Lifetime rules

- A machine renews its lease while a run wrote output within `--stall-after`, jobs wait in its queue, or events remain undelivered. Silent runs past `--stall-after` lose their machine when cloudlease's heartbeat window ends (3m default). A machine that fails to join within cloudlease's boot grace (8m default, 20m on phoenixNAP) is deleted with `heartbeat_lapsed`, and the pool requests another if jobs wait.
- An idle machine stops offering the class and releases itself after `--idle-limit`. On hourly-billed providers (phoenixNAP, Latitude.sh), it stays until ~10m before its paid hour ends (still taking jobs, never starting a new paid hour or passing the pool deadline).
- At the pool deadline or `pool release`, every machine is deleted immediately, running or not.
- A machine whose lease cloudlease ended (`410 lease_ended`, e.g. spend cap) stops taking jobs at once and ends running work with `machine_released` on deletion.

## Interrupted machines

When a provider reclaims a machine (`reason: "interrupted"`, e.g. AWS Spot), cloudlease detects it within ~1m and the coordinator requeues its jobs automatically up to `--job-retries` times — do nothing. Each rerun sends `JOB_PREEMPTED` with `machine_lost` (`pool`, `machine`, `reason`, `attempt` now queued, `max_attempts`), a progress event that does not wake a sleeping thread.

Jobs on pools with `--job-retries > 0` must be idempotent: derive output names from inputs, upload atomically (write then rename/put whole), and skip already-uploaded work.

If a rerun cannot happen, the job ends `JOB_FAILED` with `machine_released` and `not_rerun.cause`: `retries_exhausted` (`max_attempts`), `out_of_reach`, `pool_ended`, `pinned`, or `cancelled`. If replacement hits the spend cap, the pool stops and the queued job fails with `spend_cap_reached` in `held_ending`. `heartbeat_lapsed` is never rerun. Report repeatedly interrupted jobs to the user instead of resubmitting in a loop.

## Outputs

Jobs must upload their results before exiting. When a machine is deleted under a running job, it ends `JOB_FAILED` with `machine_released` (`pool`, `machine`, `reason`, `hard_deadline_at`, `gone_at`, `output_lost`, `attempt`, optional `not_rerun`). `reason` is `hard_deadline`, `heartbeat_lapsed`, `requested`, `interrupted`, or another cloudlease reason. Anything not uploaded — including the run's log — is lost. A `--machine`-pinned job that never reached a deleted machine fails with `held_ending` code `machine_released`. `resource job show <job>` on the coordinator still returns the `ended` state and saved final `event` after deletion.

## Inspect and pool stops

`pool show <name>` shows pool state (`open`, `stopped`, `releasing`, `released`), `last_error`, and each machine's state (`requested`, `booting`, `joined`, `releasing`, `released` + `reason`). `ci slots` shows joined machines' slots and `ends_at`. It also gives `cost` (`accrued_usd` at the ceiling price the spend cap counts, `actual_cost_usd` when every billed machine was priced, and `actual_cost_final`) and, per AWS Spot machine, `spot` (`instance_type`, `availability_zone`, `spot_price_per_hour_usd`, `overhead_per_hour_usd`, `actual_cost_usd`, `finalized`). A released pool keeps reading cloudlease up to an hour until the cost is final; an absent actual cost means AWS prices were unavailable, never a partial sum.

- **Stopped pool:** cloudlease refused a machine (`run_ended`, `spend_cap_reached`), 3 consecutive `create_failed` machines occurred, or the setup script failed on 3 machines in a row (`setup_failed`). It requests no more machines, rejects new jobs, fails waiting jobs with `JOB_FAILED` (`held_ending` carries the code), lets running jobs finish, and releases once they exit. Report the code to the user (needs a cloudlease or budget fix, not a retry).
- **Released pool:** cloudlease lost the run (`run_not_found`) or ended it externally (`run_ended`, cause `spend_cap` or `released`), or the pool hit its deadline or `pool release` (`pool_deadline` / `pool_released`). Waiting jobs fail with that code; machines drop as cloudlease confirms deletion.

See `docs/temporary-machines.md` for coordinator config and cloudlease contract.
