# Fleet

Fleet is off by default. Add this config to each machine that should join the
same Fleet. Each `address` is the HTTP base address of another Homebased
listener. The port defaults to `7677` when it is not in the address.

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
homebased --json fleet probe forge
homebased --json fleet add http://training:7677
homebased --json fleet remove http://training:7677
```

An HTTP address added this way is local to this daemon. A configured HTTP
address stays in the config file and can be found again. For permanent iroh
peers, use the [shared roster](#shared-iroh-roster).

The machine that submitted a task owns its callbacks. Run `homebased --json task show <id>` there to check `waiting_events`. If another machine omits this field, it does not know which events are waiting.

## Check connections in both directions

Run `homebased status` before you send work to another machine. A warning such as
`Fleet beta -> alpha: no entry for this machine` means beta has no route back
to alpha. Results can stay on beta. Run `homebased fleet discover` on both
machines and check that each lists the other. For iroh, check the endpoint IDs
on both machines.

Status reads recent probe results from the local daemon and its reachable peers.
It compares routes by machine ID, including routes between peers. The remote
reads share a two-second limit. An unchecked machine did not return a usable
inventory. A successful check does not confirm delivery to an agent thread.
`homebased --json status` includes `fleet.checked_machines` and `fleet.warnings`,
or a Fleet error if the local inventory could not be read. Quiet mode skips the check.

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
the whole Fleet API, including roster sync. A pool machine gets only its member
routes. A pools coordinator also lets an unknown id call the pool join route,
and nothing else. Any other daemon closes connections from ids it has not
granted. Fleet calls over the link are plain HTTP/1 over QUIC streams, served
directly by the daemon's API router without needing a TCP listener.

### Shared iroh roster

Enable `[fleet.iroh]` and run `homebased fleet endpoint-id` on the new machine
and one existing peer. Verify the two IDs. On the new machine, add the
existing peer as its first contact. On the existing peer, add the new ID.

```sh
homebased fleet add --iroh <endpoint-id>
homebased fleet add --iroh <endpoint-id> --relay https://relay.example.com
homebased fleet roster
homebased fleet remove <name-or-id>
```

Use the second form when the peer needs a relay hint. Direct UDP addresses
and transport order stay local. With relays disabled, supply direct addresses
in the config file where needed. The daemon keeps using a local `iroh_relay`
hint even when the shared entry has no relay.

Each permanent peer can add or remove other peers. Changes go to connected
peers at once. A machine that was offline catches up on reconnect. Peers
compare roster digests on ordinary probes. Only authenticated iroh peers
with cluster protocol 12 or later exchange rosters. Older peers still work
with their own configuration. Pool members and plain HTTP callers cannot sync.
A coordinator reserves pool endpoint IDs across restarts. If a roster lists
one as a permanent peer, the coordinator marks that entry removed. The pool
still controls the machine's temporary access. Each endpoint can belong to
only one pool machine. A new machine gets access only after the coordinator
saves its join. A cancelled join that never reaches the store leaves no grant.
A join retry cannot restore revoked access. After a restart, the coordinator
checks that the lease is running before it restores access.

Each roster edit advances a logical clock by one. The clock has no ceiling
or limit on the difference between peers. A new peer can accept a removal
even after a long partition. The HTTP message size limits still apply.

Older peers accept clocks through `u64::MAX - 1` (18,446,744,073,709,551,614).
Through that value, the JSON number and digest match the old format.
At `u64::MAX`, the clock is still a JSON number, but the digest changes
and all peers need the update. Larger clocks use an array of 32-bit words,
least significant first, with a nonzero last word.

`fleet remove` accepts a name, machine UUID, endpoint ID or HTTP URL. When
the target has a known iroh ID, removal revokes its link across the Fleet.
Names must be unique across online and offline machines. If a replacement
uses the old machine's name, specify the machine UUID or endpoint ID.
Use the endpoint ID for a peer that has never answered. Use `--local-only`
to forget a cached machine or explicit HTTP address on this daemon alone.
A later probe can find it again. Removing an iroh peer does not disable
independent HTTP access or discovery. If the daemon reports a directory
sync error after removal, the link is already revoked. Retry with the same
machine UUID or HTTP URL to finish saving the removal.

The daemon stores membership in `fleet-roster.json` in its state directory.
`fleet roster` shows active entries and permanent removal records. A removed
ID stays removed even if an old `[[fleet.machines]]` entry is still present.
Delete that entry when convenient. To admit the peer again, use
`fleet add --iroh`. The commands take effect without a restart and leave
`config.toml` unchanged.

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
```

The URL must be `https` (plain `http` only to a loopback relay, for tests),
so the token never travels in cleartext, and must not be one of n0's relays.
The endpoint's relay map is then n0's relays plus this one, and n0's DNS
lookup stays. iroh sends the token in the private relay's `Authorization:
Bearer` header. Without the table the endpoint is exactly the plain `"n0"`
one. A private relay needs `relays = "n0"`.

#### Home relay and public address

Every machine uses the same relay map: the private relay, which borrows
QUIC address discovery (QAD) from n0's North America east relay
(`use1-1.relay.n0.iroh.link`), and n0's relays with QAD off, kept for
dialing peers homed there. The borrowed QAD gives the endpoint its public
address and port behind NAT, so it can go direct to peers behind NAT or a
cloud firewall such as AWS, and its latency keeps the private relay the home
relay: between iroh's full reports, every five minutes, only relays that run
QAD are measured, and the private relay is the only one. Each report also
sends the private relay one HTTPS `/ping`, and its QAD latency counts only
when that answers, so a private relay that is down loses home to an n0 relay
within about a minute and wins it back once it answers again. `/ping` is
answered by the relay's front end, so a relay that answers it but cannot
relay is caught by the 90-second guard below instead.

This needs the borrowed-QAD field from homebased's iroh fork
(`avencera/iroh`, on iroh 1.7). Stock iroh runs QAD against only the first
five relays in URL order, and the map has exactly five, n0's four and the
private one.

Measured with a Cloudflare Worker as the private relay and a machine at home
behind NAT:

| Check | Result |
| --- | --- |
| Home relay over 95 s: one full report, then three incremental reports | The private relay was home in every sample, and every report found the public address |
| Home machine and an AWS EC2 spot instance (private address on its interface, 1:1 NAT, security group) | Direct to the instance's public address at the first sample, 3 s after its daemon started; both ends stayed homed on the private relay |
| Two home machines, 3 runs | Direct at 1-6 s, over the LAN or Tailscale |
| Relay unreachable, its packets dropped or refused | Home moved to n0 in 30-38 s and back within 21 s of the relay answering again; the relay was never dropped |

With QAD off on both ends, as older releases allowed, the same EC2 link stayed
relayed for the whole 150 s watched.

Older releases chose QAD per machine with `qad` and `pool_qad` in
this table, trading the home relay for the public address. Those keys are
now read and ignored, so delete them when convenient.

Relay-only throughput from a home machine through a Cloudflare Worker relay,
10 MiB each way: 2.65-3.82 MiB/s through the private relay, 0.11 MiB/s
through n0's relays.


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
for 90 seconds, because it refuses the token or answers `/ping` but cannot
relay, the endpoint drops it
and uses n0's relays, with their own QAD back on so it keeps learning its
public address, until the daemon restarts. `fleet machines` then shows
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

Each `[[fleet.machines]]` entry can seed a peer's endpoint id next to, or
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
| `iroh` | The peer's endpoint id. Needs `[fleet.iroh]` here. Seeds the roster on first use. The roster controls access after that |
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
that lists this one but that this one does not list. These extra grants
stay local. A roster removal overrides them.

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
