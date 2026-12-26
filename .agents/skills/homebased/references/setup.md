# Setup and daemon lifecycle

## Build and install the binary

```bash
just web-build                                    # required before cargo install to embed dashboard assets
cargo install --path /home/praveen/code/homebased # installs to ~/.cargo/bin/homebased (must be on PATH)
homebased --json version
```

Without `just web-build`, the binary still works and serves a "dashboard is not built" page.

## Install the daemon

```bash
HOMEBASED_WEB_LISTEN=0.0.0.0:7677 homebased daemon install --dry-run
HOMEBASED_WEB_LISTEN=0.0.0.0:7677 homebased daemon install
homebased --json daemon status   # {"socket": "up", "in_flight": 0, "home": "...", "web": "http://0.0.0.0:7677"}
```

- On Praveen's machines, the first install sets `HOMEBASED_WEB_LISTEN=0.0.0.0:7677` (the `main:7677` dashboard depends on this LAN bind; never replace with loopback; verify `http://main:7677/` and `/v1/status` after install).
- Run `daemon install` as the installed `homebased` (not `target/debug/homebased`) from a shell with `codex`, `claude`, `grok`, `opencode`, and project toolchains on `PATH`. Install is idempotent and bakes into the host unit: `PATH`, resolved agent paths (`HOMEBASED_CODEX`, `HOMEBASED_CLAUDE`, `HOMEBASED_GROK`, `HOMEBASED_OPENCODE` — any agent missing from `PATH` is omitted), `HOMEBASED_WEB_LISTEN` (preserving the unit's existing bind if unset in the shell; set `HOMEBASED_WEB_LISTEN=off` to disable), and an explicit `--config`/`HOMEBASED_CONFIG` path (validated before install). Re-run after `PATH` changes.
- Reinstalling the unit keeps only the web listener. Pass the same `--config` (or set `HOMEBASED_CONFIG`) again; without it the unit uses the default config path.
- Without a host unit, pass `--config <path>` or set `HOMEBASED_CONFIG` on each `daemon restart` or `update`. The replacement checks this file before stopping the old daemon. An installed unit uses its saved path.
- **Linux:** `~/.config/systemd/user/homebased.service` (`KillMode=process`, `OOMPolicy=continue`, `Restart=on-failure`). Run `loginctl enable-linger $USER` if install warns lingering is off. Each daemon start rewrites a stale unit for its home from the running release's template (keeping `ExecStart` and `Environment=` lines) and runs `daemon-reload`, so an upgrade needs no reinstall for template changes; it shares a lock (`.homebased.service.lock` beside the unit) with `daemon install`, so the two never overwrite each other. Hand edits to the unit file itself are dropped (and logged); put custom settings such as `MemoryMax` in `homebased.service.d/*.conf`, which homebased never touches.
- **macOS:** `~/Library/LaunchAgents/dev.praveen.homebased.plist` (`KeepAlive`, `AbandonProcessGroup`, plus `CLAUDE_CONFIG_DIR`).
- **State dir:** `--home`, `HOMEBASED_HOME`, `$XDG_STATE_HOME/homebased`, or `~/.local/state/homebased` (holds `homebased_v1.sqlite`, `homebased.sock`, `daemon.lock`, `tasks/<id>/`, `callback-fallback.log`).
- **OpenCode:** runs `opencode run --standalone`; keep credentials in the user environment and run `HOMEBASED_OPENCODE="$HOME/.opencode/bin/opencode" just smoke-cli` after OpenCode upgrades.

## Dashboard listener

`daemon serve` keeps the HTTP listener off unless `--web-listen` / `HOMEBASED_WEB_LISTEN` is an `ip:port` (hostnames are rejected as `usage`):

```bash
homebased daemon serve                                         # socket only; dashboard/Fleet HTTP off
homebased daemon serve --web-listen 127.0.0.1:7677             # loopback listener
HOMEBASED_WEB_LISTEN=100.x.y.z:7677 homebased daemon install   # Tailscale IP bind
HOMEBASED_WEB_LISTEN=0.0.0.0:7677 homebased daemon install     # all interfaces
```

- **Security:** No application login or token. Any reachable peer can access Fleet routes and read any regular file accessible to the daemon user via the file browser. Bind non-loopback only on a trusted LAN/tailnet. A separate content-origin port serves raw previews without cross-origin access to the dashboard. Accepted `Host` headers: `localhost`, single-label LAN names, `*.local`, `*.ts.net`, local/Tailscale IPs, and the bind IP.
- If the port is busy, the daemon logs a warning, continues on the Unix socket, and reports `"web": null`.
- **HTTPS via `tailscale serve`:** Pin the content origin port in `~/.config/homebased/config.toml` and proxy both listeners on separate ports (since `0.0.0.0:7677` holds that port on all interfaces), then validate and restart:

```toml
[dashboard]
https_url = "https://<machine>.<tailnet>.ts.net:7678"   # peers link here from https pages
content_port = 7679         # plain-HTTP content origin (non-zero)
content_https_port = 7680   # proxied content origin (requires content_port, must differ)
```

```bash
tailscale serve --bg --https=7678 http://127.0.0.1:7677
tailscale serve --bg --https=7680 http://127.0.0.1:7679
homebased --json config validate && homebased daemon restart
```

A busy `content_port` disables file previews without picking another port. `GET /v1/files/origin` reports `port` and `https_port`.

## Upgrade

From GitHub releases (replaces binary and restarts daemon/dashboard):

```bash
homebased --json update                 # latest release
homebased --json update --tag v0.40.5   # pin tag
homebased --json update --dry-run       # inspect without installing
homebased --json update --fleet         # this machine, then every Fleet machine
homebased --json update --machine mba   # only that Fleet machine (repeatable)
```

`--fleet` and `--machine` resolve one tag (latest unless `--tag`) and send each Fleet machine a task running `homebased update --tag <tag>` there, with `wait_for_machine` and coalesce key `homebased-update`: an asleep machine updates when it comes back, and a newer send replaces one still waiting. The JSON `fleet` array has one entry per machine, `outcome` `submitted` (with `task` and `status`, `held` while away), `skipped` (`reason`: `already_on_tag`, `protocol_incompatible`, `duplicate_machine_identity`, `name_conflict`), `would_send` (dry run), or `failed` (with `error`); any `failed` exits 1. Machines skipped as `protocol_incompatible` need a manual `homebased update` there. `--fleet` updates this machine first; `--machine` leaves it alone.

From a local rebuild: `just web-build && cargo install --path /home/praveen/code/homebased && homebased --json daemon restart`.

`update` and `daemon restart` restart only `serve`: running workers and services survive and are reconciled on startup. Never use raw `systemctl restart`. Opening a DB from a newer schema fails with `schema_too_new`. (Upgrading from legacy builds that used `homebased.sqlite` instead of `homebased_v1.sqlite` starts a fresh DB; upgrade only with nothing in flight.)

## Stop, uninstall, and foreground debugging

```bash
homebased --json daemon stop            # exits 5 (tasks_in_flight) if tasks are queued/running
homebased --json daemon stop --yes      # cancels in-flight tasks, waits for events, then stops (confirm with user first)
homebased --json daemon uninstall       # removes host unit only (keeps DB/logs); same --yes rule
homebased daemon serve --home /tmp/hb-test   # isolated foreground run; second serve on same home exits 5
```

`stop`, `restart`, and `uninstall` use the host supervisor (`systemctl`/`launchctl`) only when the installed unit's `--home` matches the selected home. `uninstall` refuses with `host_unit_home_mismatch` if the unit belongs to another home, or `unit_invalid` if unparseable.
