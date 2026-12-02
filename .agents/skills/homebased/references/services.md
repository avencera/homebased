# Services

Use `homebased service start` for processes that stay running and that nothing waits on to finish: dev servers, proxies, emulators, device test runners. Never start these as background shell commands (they die with the shell/turn, keep T3 threads listed as running, and leak after the thread ends). Use `homebased task run` for commands whose completion you wait on.

## Start

```bash
homebased service start --name api --port 8787 -- pnpm wrangler dev --port 8787
homebased service start --name fixtures --ready-line 'listening on' -- python3 server.py 8765
homebased service start --name emulator --ready-line 'boot completed' --ready-timeout 5m -- emulator -avd Pixel_8
homebased service start --name watcher --max 2h -- sh -c 'cargo watch -x check'
```

- Runs locally under the daemon, detached from your shell, in `cwd` (default: current directory). No shell: use `-- sh -c '...'` for pipes, `&&`, or redirection.
- Inherits your shell's full environment in memory (never written to disk) and sets `PYTHONUNBUFFERED=1` if unset.
- Returns once ready and prints the service id (bare with `--quiet`, full object with `--json`):
  - `--port <n>`: ready when `127.0.0.1:<n>` or `[::1]:<n>` accepts TCP. Fails immediately if the port already accepts connections.
  - `--ready-line <regex>`: ready when a line of combined stdout/stderr matches (ANSI codes stripped; partial lines count).
  - Neither: ready after staying alive for 1 second.
- `--ready-timeout` (default `2m`): if it exits, fails to spawn, or misses readiness, homebased kills its process group, prints its last 20 lines to stderr, and exits with `service_not_ready` (no `SERVICE_EXITED`).
- `--max` (default `12h`): hard lifetime limit; stopped silently when elapsed. Pick the shortest lifetime needed.
- Services have no output-inactivity check and never send check-due reminders.

## Ownership and cleanup

A service belongs to the calling thread (same env resolution as `task run`: worker's parent thread, else `CODEX_THREAD_ID`, `CODEX_SESSION_ID`, `CLAUDE_CODE_SESSION_ID`, `ANTIGRAVITY_CONVERSATION_ID`). It ends on whichever happens first:

- `homebased service stop <id>` — SIGTERM then SIGKILL after 10s to the process group; idempotent on ended services.
- Owner's T3 thread is archived, settled, finished with its delegated task, or deleted (checked ~every minute; missing threads must stay missing for several checks). Owners outside T3 are not tracked — stop their services yourself.
- `--max` elapses.
- The process exits on its own.

Only the last sends `SERVICE_EXITED`. Stop services yourself when done rather than relying on cleanup. A service started inside a homebased worker belongs to the parent task's thread and outlives the worker, so stop it before reporting. `daemon stop` and `daemon restart` leave services running.

## Inspect

```bash
homebased --json service list                      # this thread's live services
homebased --json service list --ended --all-threads
homebased service log <id> --tail 100              # default --tail 200; works after exit
homebased --json service stop <id>
```

`state` is `starting`, `ready`, `stopping`, or `ended`. Ended services include `end` (`stopped`, `owner_done`, `max_elapsed`, `not_ready`, `exited`, `lost`, or `reconciled`), `exit`, and `detail`.

## Standing services

Always-on programs with no owning thread belong in `~/.config/homebased/config.toml` (read at daemon start), not `service start`:

```toml
[services.agy-watch]
command = ["~/.local/bin/cmd", "agy", "watch"]   # required argv, no shell; `~/` expanded, bare names on PATH
cwd = "~"                                        # optional, absolute or `~/`, default home dir
env = { RUST_LOG = "info" }                      # optional, overlaid on daemon env
```

- Names: 1–64 lowercase ASCII letters, digits, and dashes (not starting with `-`). `env` cannot set homebased run vars (`HOMEBASED_TASK_ID`, `CUDA_VISIBLE_DEVICES`, etc.); `config validate --json` prints `env` names only. Validate with `homebased --json config validate`, then `homebased daemon restart`.
- The daemon restarts exited standing services with backoff (30s doubling to 10m, reset after 10m uptime), replaces them if their declaration or executable file changes (even mid-backoff), and stops removed ones.
- `homebased status` and `homebased ls` show `standing` entries (`starting`, `running`, `stopping`, `backing_off`, `pending`, pid, consecutive restarts, next restart). `service list --all-threads` shows their runs; `service log <id>` reads them.
- `service stop` refuses standing services (`usage`): remove from `config.toml` and restart. Never sends `SERVICE_EXITED`; with `[notify.ntfy]`, pushes on 3 consecutive short failures and on recovery.

## SERVICE_EXITED

Sent once if a ready service exits on its own or its worker is lost, via normal callback delivery (never via `homebased wait`). Steers into a running turn. Suppressed for archived/deleted T3 owners. Never sent for `service stop`, owner cleanup, `--max`, or readiness failure.

| Key | Meaning |
| --- | --- |
| `service` | Service UUID (deduplicate by this; use with `service log`) |
| `name`, `thread`, `machine`, `cwd`, `command` | Label, owner, machine UUID, working dir, argv |
| `end` | `exited` or `lost` |
| `exit` | `{"kind":"exit","code":n}`, `{"kind":"signal","signal":n}`, or `null` |
| `detail` | Sentence on how it ended, or `null` |
| `started_at`, `ready_at`, `ended_at` | RFC 3339 timestamps |
| `output_tail` | Last output lines (at most 20) |
| `next_action` | Suggested step |

Read `output_tail` (or `service log <service> --tail 200`), restart with `service start` only if still needed, and tell the user why it died if relevant.
