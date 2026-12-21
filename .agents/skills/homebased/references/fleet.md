# Configure Fleet and find machines

Run `homebased --json status` to check `fleet.warnings` before remote work. A route warning names the source (`from`) and destination (`to`). A missing return route can block results. An unchecked machine did not supply its peer list. Run `homebased fleet discover` on the affected machines and check both configurations.

Local task events use separate workers from remote deliveries. A Fleet warning alone does not explain a pending local callback. Compare `origin_machine` and `execution_machine` in `homebased --json task show <id>`.

## Config file

Default: `~/.config/homebased/config.toml` (optional; if absent, Fleet is disabled). Override with `--config <path>` or `HOMEBASED_CONFIG` (explicit paths must exist and pass validation). Read at daemon startup.

```toml
[fleet]
enabled = true
machine_name = "forge"

[fleet.discovery]
mdns = true
tailscale = true
tailscale_port = 7677

[[fleet.machines]]
address = "http://main:7677"

[[fleet.machines]]
address = "http://training:7677"
```

- `machine_name`: optional (defaults to hostname); must be unique across live machines.
- Discovery defaults: `mdns = true`, `tailscale = false`, `tailscale_port = 7677` (setting `tailscale_port` requires `tailscale = true`).
- `address`: HTTP base URL only (no HTTPS, path, query, or userinfo; default port `7677`). Accepted HTTP `Host` headers: `localhost`, single-label LAN names, `*.local`, `*.ts.net`, LAN/tailnet IPs, and the bind IP.
- Every plain HTTP Fleet machine needs `HOMEBASED_WEB_LISTEN` set ([setup.md](setup.md#dashboard-listener)). Plain Fleet HTTP has no authentication (exposes Fleet routes and the dashboard file browser) — use only on a trusted LAN/tailnet, or use the iroh link below (which does not require a TCP listener).

Validate and apply changes:

```bash
homebased --json config validate
homebased daemon restart
```

`config validate --json` outputs the chosen path, existence, machine-name source, and effective settings (`config_invalid` exit 2 on bad TOML or missing explicit file).

## iroh link

`[fleet.iroh]` runs an authenticated iroh endpoint (authenticated by endpoint id). `[[fleet.machines]]` entries specify peer `iroh` ids and transport order:

```toml
[fleet.iroh]
relays = "n0"                 # or ["https://relay.example.com"], or "disabled"
port = 7679                   # UDP (0 picks a port at start)
peers = ["<endpoint id>"]     # optional: extra ids allowed the full Fleet API

[[fleet.machines]]
address = "http://main:7677"
iroh = "<main's endpoint id>"
transports = ["http", "iroh"] # omitted: entry's configured transports, HTTP first
# iroh_addrs = ["192.168.1.10:7679"]        # needed unless relays = "n0"
# iroh_relay = "https://relay.example.com"  # or this, with custom relays
```

- `homebased --json fleet endpoint-id` prints this installation's id (works with daemon down; generates key on first use).
- Every `transports` entry requires its matching key (`address` or `iroh`) and vice versa (`config validate` enforces this).
- Verify endpoint IDs. On a new machine, add one existing peer. On that peer, add the new machine with `homebased fleet add --iroh <endpoint-id> [--relay <url>]`. Permanent peers on protocol 12 or later share these changes over authenticated iroh links. Older peers need local configuration.
- `homebased fleet remove <name|machine-uuid|endpoint-id|http-url>` revokes a known iroh endpoint across the Fleet. If online or offline machines share a name, use the machine UUID or endpoint ID. Use the endpoint ID before the first successful probe. `--local-only` forgets local cache data and permits rediscovery. Plain HTTP additions stay local.
- `homebased --json fleet roster` shows active and removed IDs. `[[fleet.machines]]` seeds absent IDs at startup. Removal takes precedence over stale seeds and extra inbound grants in `[fleet.iroh].peers`. Add the ID again to restore it. Roster changes need no restart. Sleeping machines catch up on reconnect.
- If removal reports a directory sync error, retry with the same machine UUID or HTTP URL. Access over iroh is already revoked. Configured HTTP access stays available.
- Roster sync accepts any clock difference between peers. Older peers support clocks through `u64::MAX - 1`. At `u64::MAX` and above, update all peers.
- A pool endpoint belongs to one machine. The coordinator grants access only after it saves the join. A retry cannot restore revoked access. After a restart, the coordinator checks the lease before it restores access.
- An entry without `http` is link-only once a probe confirms its `iroh` id (`fleet machines`); confirm with both transports before dropping `http`.
- To disable LAN HTTP on a link-only machine, set `HOMEBASED_WEB_LISTEN=off` (link streams are served directly without a TCP listener; temporary pool machines still bind `127.0.0.1:7677` automatically), or `HOMEBASED_WEB_LISTEN=127.0.0.1:7677` to keep only the local dashboard.
- `fleet machines` shows `local.iroh` and each peer's confirmed `iroh` id. Restart the daemon after config edits.

### Private relay

With `relays = "n0"`, `[fleet.iroh.private_relay]` adds one token-gated relay to n0's relays (n0 lookup stays):

```toml
[fleet.iroh.private_relay]
url = "https://relay.example.com/"
token_file = "/home/me/.config/homebased/relay-token"   # absolute path, mode 0600, token on one line
```

- The token is read at daemon start; a missing/empty/malformed file stops the daemon (error names the path, never the token). It never appears in `config validate`, `fleet machines`, logs or errors.
- The private relay usually becomes the home relay, so every machine that dials this one needs the same token; a dialer without it is refused by the relay. A pools coordinator passes it to its pool machines in boot data (`/etc/homebased/relay-token`, 0600).
- `fleet machines` (daemon route `?link=full`; peers get the v1 fields only) → `local.iroh.private_relay` (URL; `dropped` once given up), `local.iroh.home_relays` (URL, `connected`, `error`), and per peer `connection.paths` (`via.relay` URL or `via.direct` address, `selected`, `rtt_ms`). Verify relay use with `home_relays[].url` and a `selected` relay path.
- One relay map on every machine: the private relay borrows QUIC address discovery (QAD) from n0's `use1-1.relay.n0.iroh.link` (`fleet machines` → `local.iroh.private_relay.qad_host`), n0's relays keep QAD off. So the private relay stays home and the machine still learns its public address, going direct to AWS/NAT peers. Needs the `avencera/iroh` fork (patched in `Cargo.toml`). If the relay stops answering `/ping`, home moves to n0 within ~1 min and returns when it answers. Older `qad`/`pool_qad` keys are ignored; delete them. Private relay-only throughput ~3 MiB/s vs n0 0.11 MiB/s. Details in `docs/fleet.md` (Home relay and public address).
- If the private relay stays home with a failed connection for 90 s (stale token, or `/ping` answers but relaying fails), the endpoint drops it and uses n0 (QAD back on) until restart. A plainly down relay loses home through net reports first (~1 min) and returns on its own.
- `url` must be https (http only to loopback) and not an n0 relay.
- Rotate: add the new token to the relay, write it to every machine's token file, `homebased daemon restart` each, then remove the old token from the relay once every pool open at the coordinator's restart has ended (pool machines and retried creates keep the boot-time token). Let open pools end before first enabling a private relay on a coordinator. Remove the table and restart to go back to n0 only.

## Machine commands

All `fleet` commands use the local socket (`fleet machines` works with Fleet disabled; others require Fleet enabled). Config holds static peers; `fleet add`, UUIDs, and discovery cache live in daemon state (`fleet add` does not edit `config.toml`).

```bash
homebased --json fleet machines
homebased --json fleet discover
homebased --json fleet probe forge
homebased --json fleet probe http://training:7677
homebased --json fleet add http://training:7677
homebased --json fleet remove http://training:7677
homebased --json fleet remove <machine-uuid>
```

- `machines`: local identity, known peers, and unverified addresses.
- `discover`: probes all known addresses now.
- `probe`: probes a machine name, UUID, or HTTP address and reports protocol compatibility.
- `add`: stores an explicit address and starts a probe.
- `remove`: removes an explicit address or forgets a machine (configured addresses remain in `config.toml` until edited out and restarted).

Machine UUIDs identify installations, not addresses — never copy a Homebased state directory when cloning a machine. Duplicate live UUIDs or names block routing until fixed.

## Remote tasks

Submit on the machine that owns the submitting thread and set `machine` in the spec (or `--machine` on `task run`); see [submit.md](submit.md) for spec/dry-run/env rules and [inspect.md](inspect.md) for cross-Fleet `task show`, `task log`, and `task cancel`. Machines must run the same homebased version to read held tasks across Fleet.
