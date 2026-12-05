# Fleet

Fleet is off by default. Add this config to each machine that should join the
same Fleet. Each `address` is the HTTP base address of another Homebased
listener. The port defaults to `7677` when it is not in the address.

```toml
[fleet]
enabled = true
machine_name = "code"

[fleet.discovery]
mdns = true
tailscale = true
tailscale_port = 7677

[[fleet.machines]]
address = "http://main:7677"

[[fleet.machines]]
address = "http://training:7677"
```

Use a different unique `machine_name` on each installation. `mdns` is on by
default. Tailscale discovery is optional. Plain Fleet HTTP has no
authentication: use it only on a trusted LAN or tailnet. A peer reached over
the [iroh link](#iroh-link) is authenticated, and works off the LAN without
Tailscale.

Validate the file, then restart the daemon so it loads the changes:

```sh
homebased --json config validate
homebased daemon restart
```

Use the Fleet commands to check discovery and manage addresses:

```sh
homebased --json fleet machines
homebased --json fleet discover
homebased --json fleet probe code
homebased --json fleet add http://training:7677
homebased --json fleet remove http://training:7677
```

`fleet add` saves an explicit address in Homebased state. It does not edit
`config.toml`. A configured address stays managed by the config file.
`fleet remove <machine-uuid>` forgets a known machine, but a configured address
will be probed again.

## iroh link

A machine can also run an [iroh](https://www.iroh.computer) endpoint, the Fleet
link, next to its HTTP listener:

```toml
[fleet.iroh]
relays = "n0"   # or ["https://relay.example.com"], or "disabled"
port = 7679     # UDP port; 0 picks a free one
# peers = ["<endpoint id>"]   # more ids allowed the whole Fleet API
```

The link authenticates both ends by endpoint id. Each daemon keeps its key in
`iroh/secret.key` in its state directory, and `homebased fleet endpoint-id`
prints the id, making the key first if needed. It reads the state directory,
not the daemon, so you can collect every machine's id before you turn the link
on anywhere.

A daemon serves an endpoint id only what it granted that id. A Fleet peer gets
the whole Fleet API, the same as over HTTP; a pool machine gets only its member
routes. A pools coordinator also lets an unknown id call the pool join route,
and nothing else. Any other daemon closes connections from ids it has not
granted. Fleet calls over the link are plain HTTP/1 over QUIC streams, served
directly by the daemon's API router without needing a TCP listener, so the Fleet
API is the same over both.

### Private relay

With `relays = "n0"`, a machine can also use one relay that admits only
bearers of its token, such as a self-hosted relay that should carry only your
own traffic:

```toml
[fleet.iroh]
relays = "n0"

[fleet.iroh.private_relay]
url = "https://relay.example.com/"
token_file = "/home/me/.config/homebased/relay-token"   # absolute, mode 0600
# qad = "off"   # default; or "n0", see below
# pool_qad = "n0"   # pools coordinators only; default: qad
```

The URL must be `https` (plain `http` only to a loopback relay, for tests),
so the token never travels in cleartext, and must not be one of n0's relays.
The endpoint's relay map is then n0's relays plus this one, and n0's DNS
lookup stays. iroh sends the token in the private relay's `Authorization:
Bearer` header. Without the table the endpoint is exactly the plain `"n0"`
one. A private relay needs `relays = "n0"`.

`qad` picks which relays run QUIC address discovery (QAD), which decides the
home relay. iroh probes every relay over HTTPS only in a full network report,
every five minutes; the reports in between measure only relays that run QAD
and keep the home relay among them. The private relay runs no QAD.

| `qad` | Home relay | Tradeoff |
| --- | --- | --- |
| `"off"` (default) | Stays on the relay that won the last full report, usually the private one | No relay tells the endpoint its public address and port, so NAT traversal relies on LAN and Tailscale addresses, port mapping, and the addresses peers observe on a connection |
| `"n0"` | Moves to an n0 relay at the next report | n0's relays keep discovering the public address; the token only lets this machine reach peers homed on the private relay |

#### Choosing `qad` per machine

A machine behind NAT with `qad = "off"` never learns its public address, so
it gives up direct paths to peers that are also behind NAT or a stateful
firewall: neither end can offer the other an address that gets through, and
the link stays on the relay. Direct paths on the LAN, and to peers with a
public address on their own interface, still work. A relayed link through a
private relay can still be much faster than n0's shared relays, so the choice
is per machine:

- `qad = "off"` for machines that mostly talk to each other on the LAN or to
  peers with public addresses, so the links that do fall back to a relay use
  the private one.
- `qad = "n0"` for a machine that must reach peers behind NAT or a cloud
  firewall directly, such as a pools coordinator whose machines run on AWS,
  with `pool_qad = "n0"` in its `[fleet.iroh.private_relay]` table for its
  pool machines. Both ends need it: the override on the pool machines alone
  does not help when the coordinator is the end behind NAT.

`pool_qad` (`"off"` or `"n0"`, default the table's `qad`) sets the mode a
pools coordinator gives its pool machines. It lives in the private relay's
table, so a config without that table has no pool QAD to get wrong: pool
machines then boot on n0's relays alone. Older releases read it as
`[pools] private_relay_qad`; that key is now rejected with a message
naming `pool_qad`, so move it when upgrading.

Measured with iroh 1.5 against a Cloudflare Worker relay, a coordinator at
home behind NAT, and n0's production relays (time from daemon start or from
the connection appearing to the first direct path; "relayed" means it never
went direct in the 150 s watched):

| Link | `qad` on each end | Result |
| --- | --- | --- |
| Two Linux machines on one LAN | stock iroh (no private relay), 3 runs | direct at 3.7-3.9 s |
| Two Linux machines on one LAN | `"off"` / `"off"`, 3 runs | both homed on the private relay; direct at 1.6-5.1 s |
| Two Linux machines on one LAN | `"n0"` / `"n0"`, 2 runs | homed on n0; direct at 1.8-6.1 s |
| Home machine to a DigitalOcean droplet (public IP on its interface) | `"off"` / `"off"` | direct as soon as the connection appeared |
| Home machine to an AWS EC2 spot instance (private IP, security group) | `"off"` / `"off"` | relayed through the private relay |
| Home machine to an AWS EC2 spot instance | `"off"` / `"n0"` (pool override only) | relayed through the private relay |
| Home machine to an AWS EC2 spot instance | `"n0"` / `"n0"` | direct as soon as the connection appeared |
| Same instance, plain iroh endpoints | stock / stock, 10 dials | direct at 3.1 s |

Relay-only throughput in the same setup, 10 MiB each way: 2.65-3.82 MiB/s
through the private relay, 0.11 MiB/s through n0's relays.


The daemon reads the token file when it starts: the file holds the token on
one line, and a missing, empty, or malformed file stops the daemon with an
error that names the file but never the token. A file others can read gets a
warning. The token never appears in `config validate`, `fleet machines`, logs,
or errors; they show the relay's URL and the file's path.

An endpoint has one home relay, the one that answered its latency probes
fastest, and a peer reaches it only through that relay. A private relay
answers those probes without a token, so it usually wins, and then **every
machine that dials this one needs the token too**: a dialer without it is
refused by the relay and can reach this machine only on a direct path. Give
the token to every machine on the link that dials or is dialed by one that has
it. A pools coordinator passes its token to its pool's
machines; see [temporary machines](temporary-machines.md#private-relay).

If the private relay stays this endpoint's home relay with a failed connection
for 30 seconds, because it refuses the token or is down, the endpoint drops it
and uses n0's relays until the daemon restarts. `fleet machines` then shows
`private_relay.dropped` with the time and the connection's last error, and
the daemon logs a warning.

To rotate the token: add the new token to the relay's admitted list, write
it to every machine's token file, run `homebased daemon restart` on each, then
remove the old token from the relay. A machine still holding the old token
when the relay stops admitting it drops the relay as above and stays
reachable through n0's relays and direct paths; restart it once its file
holds the new token. Pool machines keep the token from their boot data for
their whole life, and a create the coordinator retries after its restart
sends the boot data it saved before, so keep the old token admitted until
every pool that was open when the coordinator restarted has ended, at the
latest its deadline; a pool machine whose token the relay refuses cannot
reach a coordinator homed on that relay except on a direct path. For the
same reason, let open pools end before you first give a coordinator a private
relay. To stop using the relay on a machine, delete its
`[fleet.iroh.private_relay]` table and restart.

### Fleet machines over the link

Each `[[fleet.machines]]` entry can name a peer's endpoint id next to, or
instead of, its HTTP address, and the order to try them in:

```toml
[[fleet.machines]]
address = "http://main:7677"          # plain HTTP
iroh = "<main's endpoint id>"         # the Fleet link
transports = ["http", "iroh"]         # try in this order
# iroh_addrs = ["192.168.1.10:7679"]  # direct UDP addresses, optional
# iroh_relay = "https://relay.example.com"  # the peer's home relay, optional
```

| Key | Meaning |
| --- | --- |
| `address` | The peer's HTTP base address |
| `iroh` | The peer's endpoint id. Needs `[fleet.iroh]` here. This daemon grants the id the whole Fleet API and keeps a connection to it |
| `transports` | `"http"` and `"iroh"` in the order to try them. Each one listed needs its key, and each key needs its transport listed. Omitted, it is the transports the entry has, HTTP first |
| `iroh_addrs`, `iroh_relay` | Where to dial the peer. With `relays = "n0"` the id alone finds it; with custom relays, set one of them; with `"disabled"`, set `iroh_addrs` |

A call to a peer tries its addresses in order and moves on when one does not
answer: the entry's transports in their order, then addresses that mDNS,
Tailscale, or earlier probes found. The choice is made when an identity probe
answers: a request that then fails on that address is not retried on the next
transport, and the caller's next try probes again.

An entry without `http` is link-only: the peer is reached over the link and
never at an HTTP address, even one that answers with its machine UUID, because
plain HTTP cannot prove who answered.
This takes hold once a link probe has confirmed the peer's machine at that
endpoint id, which the directory saves at once and keeps across restarts; until then, an HTTP
address cached for the machine can still be tried. To turn an HTTP peer
link-only, first list it with both transports and check that `fleet machines`
shows its `iroh` id.

`[fleet.iroh] peers` allows ids this daemon does not dial, such as a machine
that lists this one but that this one does not list. To reach a peer over the
link and get its events back, each side lists the other.

Each pair of machines keeps one connection. A daemon dials a listed peer only
while it has no connection to it, backing off to one try a minute while the
peer stays unreachable or closes the link at once, as a peer that has not yet
allowed this daemon's id does. When both dial at once, both keep the connection the
smaller endpoint id opened.

`homebased --json fleet machines` shows the link (it asks the daemon for
`GET /v1/fleet/machines?link=full`; without `?link=full`, as peers ask, only
the endpoint id, relays, and grants appear): `local.iroh` has this
daemon's endpoint id, relays, its private relay (`private_relay`, by URL), its
home relays (`home_relays`: URL, whether it is connected, and its last error),
and each allowed id with its grant and, when connected, who dialed, since
when, and the connection's open paths (`paths`: each one `via` a relay URL or
a `direct` address, whether it is `selected`, and its `rtt_ms`). Each peer shows the endpoint id a link
probe confirmed (`iroh`), and a link address carries the endpoint id it
forwards to. A link address is a loopback port this daemon opens at each start;
it is not saved.

### HTTP off

Once every peer reaches a machine over the link, you can turn off the HTTP
listener completely or bind it to loopback so nothing unauthenticated is
reachable from the network:

```sh
HOMEBASED_WEB_LISTEN=off homebased daemon install
homebased daemon restart
```

Or bind to loopback if you want to keep the local dashboard reachable on the
machine itself or through `tailscale serve` (see
[install](install.md#dashboard-over-https-tailscale)):

```sh
HOMEBASED_WEB_LISTEN=127.0.0.1:7677 homebased daemon install
homebased daemon restart
```

A systemd drop-in that sets `HOMEBASED_WEB_LISTEN` overrides the unit, so
change it there too.

Link streams from Fleet peers are served directly in-process and do not require
`HOMEBASED_WEB_LISTEN` to be on (temporary pool machines are the exception and
still bind loopback `127.0.0.1:7677`, configured automatically by their boot
data). The CLI uses the daemon's Unix socket and does not need it either. A
loopback or disabled listener is not announced over mDNS, so peers reach the
machine only over the link.

Cloud machines join the Fleet for a while as
[temporary machines](temporary-machines.md): they reach only their pool's
coordinator, over the link, and only the routes they need. Their boot data
writes their config, with `[fleet.iroh]` and `[temporary]` sections, so never
add a `[temporary]` section by hand.

The full operator workflow is in [the Homebased skill](../.agents/skills/homebased/SKILL.md).
