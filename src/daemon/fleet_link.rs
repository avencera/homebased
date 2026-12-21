//! The Fleet over iroh: one endpoint per daemon, peers allowed by endpoint id
//!
//! A daemon with `[fleet.iroh]` runs one iroh endpoint keyed by
//! `iroh/secret.key`, which is its identity on the link. It serves a
//! connection only from an endpoint id on its allowlist, and what that id may
//! call depends on its [`Grant`]. Which side dials is separate from what it
//! may do: a temporary machine dials its coordinator and grants it
//! [`Grant::Peer`] on that same connection.
//!
//! Each Fleet call is one HTTP/1 exchange on its own QUIC bi-stream, so the
//! Fleet API does not change. Each side's Fleet knows a link peer at a
//! loopback address, where a forwarder turns each TCP connection into a
//! stream on the link. A [`Grant::Peer`] stream reaches this daemon's own API
//! as a plain HTTP peer would; a [`Grant::PoolMember`] stream reaches only
//! the member routes. An id with no grant reaches the pool join route when
//! this daemon coordinates pools; a failed join closes its connection.
//!
//! A daemon keeps one connection to each active roster peer. A temporary
//! machine keeps one connection to its
//! coordinator. Both ends of a pair may dial at once; [`replaces`] picks the
//! connection both ends keep, so they never close each other's in turn

mod roster;
pub(crate) use roster::{PoolAdmission, SYNC_PATH};

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::{Extension, Router};
use chrono::{DateTime, Utc};
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use iroh::endpoint::{Connection, QuicTransportConfig, RecvStream, SendStream, Side, presets};
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey, TransportAddr, Watcher,
};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use super::AppState;
use crate::config::IrohConfig;
use crate::error::AppError;
use crate::fleet::address::MachineAddress;
use crate::fleet::iroh::{FLEET_ALPN, LinkAddr, LinkRelays, PrivateRelay, Relays};
use crate::home::Home;
use crate::machine::MachineId;

/// How long the private relay may stay this endpoint's home relay with a
/// failed connection before the endpoint drops it for n0's relays. The
/// relay answers latency probes without the token, so a token it no longer
/// admits would otherwise keep the endpoint homed where it cannot connect.
/// A relay that is down loses home through net reports within about a
/// minute, two reports 20-26 s apart plus a probe timeout each, and comes
/// back when it answers again; the grace outlasts that, so an outage moves
/// home without dropping the relay until restart
const PRIVATE_RELAY_GRACE: Duration = Duration::from_secs(90);

/// Seconds instead of [`PRIVATE_RELAY_GRACE`], so integration tests see the
/// fallback without waiting a minute and a half
const PRIVATE_RELAY_GRACE_ENV: &str = "HOMEBASED_TEST_PRIVATE_RELAY_GRACE_SECS";

/// How long a daemon waits for an ungranted id's enrollment stream
const ENROLL_WINDOW: Duration = Duration::from_secs(30);

/// Cap on concurrent unauthenticated connections awaiting enrollment
const MAX_ENROLLMENT_CONNS: usize = 64;

/// Pause after a loopback forwarder accept error (such as EMFILE) so the loop
/// does not spin CPU while descriptors recover
const FORWARD_ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// How long [`FleetLink::addr`] waits to reach a relay before it answers
/// anyway; with n0's relays the id alone still finds the endpoint
const ONLINE_WAIT: Duration = Duration::from_secs(10);

/// How long a forwarded TCP connection waits for its peer's connection
const LINK_WAIT: Duration = Duration::from_secs(10);

/// Wait between attempts to reach a peer this daemon dials
pub(super) const RECONNECT: Duration = Duration::from_secs(2);

/// Longest wait between dials of a declared Fleet peer that stays
/// unreachable, such as a machine asleep for the night; each dial through
/// n0's rate-limited relays counts against them
const FLEET_REDIAL: Duration = Duration::from_secs(60);

/// How long a refused peer has to read its answer before the connection closes
const REFUSAL_GRACE: Duration = Duration::from_secs(5);

/// A connection with no packet for this long is dead; iroh's keep-alives
/// every 5 seconds hold a healthy one open. Shorter than QUIC's default 30
/// seconds so a temporary machine notices a coordinator that died,
/// reconnects, and delivers what it owes while its lease still runs
const IDLE_TIMEOUT: Duration = Duration::from_secs(12);

/// How long shutdown waits to tell peers the endpoint is closing
const CLOSE_WAIT: Duration = Duration::from_secs(2);

/// QUIC close code for an id this daemon does not serve
const REFUSED: u32 = 1;

/// QUIC close code for a connection another one to the same peer replaced
const SUPERSEDED: u32 = 2;

/// How long after a connection attaches a second one from the other end
/// counts as a simultaneous dial rather than a peer that lost the first;
/// both dials complete within a handshake of each other, a few round trips
/// even through a relay
const SETTLE: Duration = Duration::from_secs(10);

impl Attached {
    fn now(connection: &Connection) -> Self {
        Self {
            connection: connection.clone(),
            since: Utc::now(),
            at: Instant::now(),
        }
    }
}

/// What an endpoint id on the allowlist may do
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "grant", rename_all = "snake_case")]
pub enum Grant {
    /// The whole Fleet API, including authenticated roster sync
    Peer,
    /// A temporary machine of a pool this daemon coordinates: the member
    /// routes only, and events only for its own work
    PoolMember {
        /// The machine the join bound to this id
        machine: MachineId,
    },
}

/// The peer of one stream on the link, as this daemon's handlers see it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkPeer {
    /// The authenticated endpoint id of the connection
    pub endpoint: EndpointId,
    /// What the id may do; `None` while it enrolls
    pub grant: Option<Grant>,
}

impl LinkPeer {
    /// Refuse unless the stream comes from the pool member `machine`, which
    /// runs the work the request is about
    pub fn require_member(&self, machine: MachineId) -> Result<(), AppError> {
        if self.grant == Some(Grant::PoolMember { machine }) {
            return Ok(());
        }
        Err(AppError::Permission {
            message: format!(
                "link peer {} may only reach its own work",
                self.endpoint.fmt_short()
            ),
        })
    }
}

/// Aborts its task when dropped, so revoking an id stops its forwarder
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One id on the allowlist
struct Allowed {
    grant: Grant,
    connection: Option<Attached>,
    forwarder: Option<(MachineAddress, AbortOnDrop)>,
    dialer: Option<(watch::Sender<EndpointAddr>, AbortOnDrop)>,
}

impl Allowed {
    fn new(grant: Grant) -> Self {
        Self {
            grant,
            connection: None,
            forwarder: None,
            dialer: None,
        }
    }
}

impl Drop for Allowed {
    fn drop(&mut self) {
        if let Some(attached) = &self.connection {
            attached.connection.close(REFUSED.into(), b"access revoked");
        }
    }
}

/// The connection forwarders to one id use
struct Attached {
    connection: Connection,
    since: DateTime<Utc>,
    at: Instant,
}

/// Which end opened a connection
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Dialer {
    /// This daemon
    Local,
    /// The peer
    Peer,
}

impl Dialer {
    fn of(connection: &Connection) -> Self {
        match connection.side() {
            Side::Client => Self::Local,
            Side::Server => Self::Peer,
        }
    }
}

/// Whether a new connection to `peer`, opened by `new`, replaces the one
/// attached now, opened by `attached`; `settled` says the attached one is
/// older than [`SETTLE`]
///
/// Each end dials only while it has no connection attached, so a peer that
/// dials again, or dials once the attached connection has settled, has lost
/// that connection (it restarted, or saw it time out first) and the newer
/// one wins. Two fresh connections opened by different ends mean both ends
/// dialed at once: each keeps the one the smaller endpoint id opened. Both
/// ends compute the same answer, so each closes the same connection, and the
/// dialer that lost finds a connection attached and does not dial again
#[must_use]
pub fn replaces(
    local: EndpointId,
    peer: EndpointId,
    attached: Dialer,
    new: Dialer,
    settled: bool,
) -> bool {
    if attached == new || settled {
        return true;
    }
    let preferred = if local < peer {
        Dialer::Local
    } else {
        Dialer::Peer
    };
    new == preferred
}

/// One id on the allowlist, as `homebased fleet machines` shows it
// no `deny_unknown_fields`: serde does not support it with `flatten`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkPeerView {
    /// The peer's endpoint id
    pub endpoint: EndpointId,
    /// What it may do
    #[serde(flatten)]
    pub grant: Grant,
    /// The connection in use, when there is one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<LinkConnectionView>,
}

/// The connection to one peer
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkConnectionView {
    /// Which end opened it
    pub dialed_by: Dialer,
    /// When this daemon started using it
    pub since: DateTime<Utc>,
    /// Its open network paths; the selected one carries its traffic
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<LinkPathView>,
}

/// One open network path of a link connection
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkPathView {
    /// Where it goes
    pub via: PathVia,
    /// Whether the connection sends on it now
    pub selected: bool,
    /// Its round-trip time, in milliseconds
    pub rtt_ms: u64,
}

/// Where a path of a link connection goes
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PathVia {
    /// Through this relay, the peer's home relay
    Relay(RelayUrl),
    /// Straight to the peer's UDP address
    Direct(SocketAddr),
    /// A transport this daemon does not configure
    Other(String),
}

impl LinkPathView {
    fn of(path: &iroh::endpoint::Path<'_>) -> Self {
        let via = match path.remote_addr() {
            TransportAddr::Relay(url) => PathVia::Relay(url.clone()),
            TransportAddr::Ip(addr) => PathVia::Direct(*addr),
            other => PathVia::Other(format!("{other:?}")),
        };
        Self {
            via,
            selected: path.is_selected(),
            rtt_ms: u64::try_from(path.rtt().as_millis()).unwrap_or(u64::MAX),
        }
    }
}

/// The private relay, as `homebased fleet machines` shows it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateRelayView {
    /// Its URL
    pub url: RelayUrl,
    /// The host its QUIC address discovery runs against, the map's only
    /// entry that runs it
    pub qad_host: crate::fleet::iroh::QadHost,
    /// Set once the endpoint stopped using it, until the daemon restarts;
    /// absent while it is in the endpoint's relay map
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped: Option<DroppedRelay>,
}

/// Why the endpoint stopped using its private relay
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DroppedRelay {
    /// When
    pub at: DateTime<Utc>,
    /// The relay connection's last error
    pub error: String,
}

/// One home relay of this endpoint, where peers reach it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HomeRelayView {
    /// The relay
    pub url: RelayUrl,
    /// Whether the endpoint is connected to it
    pub connected: bool,
    /// The connection's last error, while it is not connected
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// This daemon's end of the Fleet link
#[derive(Clone)]
pub struct FleetLink(Arc<Shared>);

/// The private relay of an endpoint, and whether the endpoint dropped it
struct PrivateLink {
    relay: PrivateRelay,
    // set at most once: a dropped relay stays out of the map until restart
    dropped: OnceLock<DroppedRelay>,
}

/// Tracks one in-flight stream handler so [`FleetLink::close`] can let active
/// requests finish before closing the QUIC endpoint
struct InFlightGuard(watch::Sender<usize>);

impl InFlightGuard {
    fn enter(in_flight: &watch::Sender<usize>) -> Self {
        in_flight.send_modify(|count| *count += 1);
        Self(in_flight.clone())
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count = count.saturating_sub(1));
    }
}

struct Shared {
    endpoint: Endpoint,
    roster: OnceLock<roster::Membership>,
    relays: LinkRelays<PrivateLink>,
    /// Whether ids with no grant may enroll through the pool join route
    enroll: bool,
    // a watch rather than a lock, since the daemon holds no shared lock;
    // grants, revocations, and connection changes write it
    allowed: watch::Sender<HashMap<EndpointId, Allowed>>,
    /// Active HTTP exchanges currently running on inbound QUIC streams
    in_flight: watch::Sender<usize>,
    /// Bounded permits for concurrent ungranted connections awaiting enrollment
    enrollment_slots: Arc<Semaphore>,
}

impl FleetLink {
    /// Bind this daemon's endpoint with its kept key; `enroll` lets ids with
    /// no grant reach the pool join route
    pub async fn start(home: &Home, config: &IrohConfig, enroll: bool) -> Result<Self, AppError> {
        Self::start_with_enrollment_cap(home, config, enroll, MAX_ENROLLMENT_CONNS).await
    }

    async fn start_with_enrollment_cap(
        home: &Home,
        config: &IrohConfig,
        enroll: bool,
        max_enrollment_conns: usize,
    ) -> Result<Self, AppError> {
        let key = load_key(home)?;
        let relays = config
            .relays
            .try_map_private(crate::fleet::iroh::PrivateRelaySource::load)
            .map_err(|message| AppError::Internal {
                message: format!("fleet.iroh.private_relay: {message}"),
            })?;
        let endpoint = bind_endpoint(key, config.port, &relays).await?;
        let private_relay = relays
            .private()
            .map_or_else(|| "none".to_owned(), |private| private.url().to_string());
        let qad_host = relays
            .private()
            .map_or_else(|| "n0".to_owned(), |private| private.qad_host().to_string());
        info!(
            endpoint = %endpoint.id(),
            relays = %relays.setting(),
            private_relay,
            qad_host,
            "fleet link listening"
        );
        let link = Self(Arc::new(Shared {
            endpoint,
            roster: OnceLock::new(),
            relays: relays.map_private(|relay| PrivateLink {
                relay: relay.clone(),
                dropped: OnceLock::new(),
            }),
            enroll,
            allowed: watch::Sender::new(HashMap::new()),
            in_flight: watch::Sender::new(0),
            enrollment_slots: Arc::new(Semaphore::new(max_enrollment_conns)),
        }));
        if link.0.relays.private().is_some() {
            let grace = std::env::var(PRIVATE_RELAY_GRACE_ENV)
                .ok()
                .and_then(|secs| secs.trim().parse().ok())
                .map_or(PRIVATE_RELAY_GRACE, Duration::from_secs);
            tokio::spawn(link.clone().guard_private_relay(grace));
        }
        Ok(link)
    }

    /// Drop the private relay once it has stayed this endpoint's home relay
    /// with a failed connection for `grace`, so a token the relay no longer
    /// admits, or a relay that answers its `/ping` but cannot relay, leaves
    /// the endpoint on n0's relays rather than unreachable by relay. iroh picks the home relay by probe
    /// latency alone and keeps retrying a home relay that refuses it
    async fn guard_private_relay(self, grace: Duration) {
        use futures_util::StreamExt;

        let Some(private) = self.0.relays.private() else {
            return;
        };
        let url = private.relay.url();
        let endpoint = &self.0.endpoint;
        let mut statuses = endpoint.home_relay_status().stream();
        let closed = endpoint.closed();
        tokio::pin!(closed);
        // when the private relay, as home relay, first failed, and its latest error
        let mut failing: Option<(tokio::time::Instant, String)> = None;
        loop {
            let deadline = failing.as_ref().map(|(since, _)| *since + grace);
            tokio::select! {
                () = &mut closed => return,
                update = statuses.next() => {
                    let Some(statuses) = update else {
                        return;
                    };
                    let home = statuses.iter().find(|status| status.url() == url);
                    failing = match home {
                        Some(status) if !status.is_connected() => match status.last_error() {
                            Some(error) => Some((
                                failing.map_or_else(tokio::time::Instant::now, |(since, _)| since),
                                private.relay.redact(&format!("{error:#}")),
                            )),
                            // still on its first attempt
                            None => failing,
                        },
                        // connected, or no longer the home relay
                        _ => None,
                    };
                }
                () = tokio::time::sleep_until(deadline.unwrap_or_else(tokio::time::Instant::now)),
                    if deadline.is_some() =>
                {
                    let error = failing.take().map(|(_, error)| error).unwrap_or_default();
                    endpoint.remove_relay(url).await;
                    // n0's entries ran no QAD beside the borrowing one, so
                    // give them theirs back to keep finding the public address
                    for relay in PrivateRelay::fallback_relays() {
                        endpoint.insert_relay(relay.url.clone(), relay).await;
                    }
                    warn!(
                        relay = %url,
                        %error,
                        "fleet link: the private relay stayed unreachable as home relay; using n0's relays until restart (check its token)"
                    );
                    let _ = private.dropped.set(DroppedRelay {
                        at: Utc::now(),
                        error,
                    });
                    return;
                }
            }
        }
    }

    /// Where peers dial this daemon
    pub async fn addr(&self) -> LinkAddr {
        if !matches!(self.0.relays, LinkRelays::Disabled) {
            let _ = tokio::time::timeout(ONLINE_WAIT, self.0.endpoint.online()).await;
        }
        LinkAddr::of(&self.0.endpoint.addr())
    }

    /// The `relays` setting of this endpoint
    pub fn relays(&self) -> Relays {
        self.0.relays.setting()
    }

    /// The relays, private relay and token included, that this endpoint's
    /// pool machines use, so they can reach it through its home relay
    pub fn member_relays(&self) -> LinkRelays<PrivateRelay> {
        self.0.relays.map_private(|private| private.relay.clone())
    }

    /// The private relay and whether the endpoint dropped it
    pub fn private_relay(&self) -> Option<PrivateRelayView> {
        self.0.relays.private().map(|private| PrivateRelayView {
            url: private.relay.url().clone(),
            qad_host: private.relay.qad_host().clone(),
            dropped: private.dropped.get().cloned(),
        })
    }

    /// This endpoint's home relays and its connection to each
    pub fn home_relays(&self) -> Vec<HomeRelayView> {
        let redact = |text: String| match self.0.relays.private() {
            Some(private) => private.relay.redact(&text),
            None => text,
        };
        self.0
            .endpoint
            .home_relay_status()
            .get()
            .into_iter()
            .map(|status| HomeRelayView {
                url: status.url().clone(),
                connected: status.is_connected(),
                error: status
                    .last_error()
                    .map(|error| redact(format!("{error:#}"))),
            })
            .collect()
    }

    /// This daemon's endpoint id
    pub fn id(&self) -> EndpointId {
        self.0.endpoint.id()
    }

    /// The allowlist and each id's connection, sorted by endpoint id; the
    /// connections' paths only for [`LinkDetail::Full`]
    ///
    /// [`LinkDetail::Full`]: super::fleet_api::LinkDetail::Full
    pub fn peers(&self, detail: super::fleet_api::LinkDetail) -> Vec<LinkPeerView> {
        let mut peers: Vec<LinkPeerView> = self
            .0
            .allowed
            .borrow()
            .iter()
            .map(|(endpoint, allowed)| LinkPeerView {
                endpoint: *endpoint,
                grant: allowed.grant,
                connection: allowed
                    .connection
                    .as_ref()
                    .map(|attached| LinkConnectionView {
                        dialed_by: Dialer::of(&attached.connection),
                        since: attached.since,
                        paths: match detail {
                            super::fleet_api::LinkDetail::Basic => Vec::new(),
                            super::fleet_api::LinkDetail::Full => attached
                                .connection
                                .paths()
                                .iter()
                                .map(|path| LinkPathView::of(&path))
                                .collect(),
                        },
                    }),
            })
            .collect();
        peers.sort_by_key(|peer| peer.endpoint);
        peers
    }

    /// A temporary machine serves its coordinator on their existing connection
    pub(super) fn grant_coordinator(&self, endpoint: EndpointId) {
        self.grant(endpoint, Grant::Peer);
    }

    fn grant(&self, endpoint: EndpointId, grant: Grant) {
        self.0.allowed.send_if_modified(|allowed| {
            if allowed
                .get(&endpoint)
                .is_some_and(|entry| entry.grant == grant)
            {
                return false;
            }
            allowed.insert(endpoint, Allowed::new(grant));
            true
        });
    }

    /// Drop the grant, its connection, forwarder and redial loop together
    pub fn revoke(&self, endpoint: EndpointId) {
        self.0
            .allowed
            .send_if_modified(|allowed| allowed.remove(&endpoint).is_some());
    }

    /// The loopback address where this daemon's Fleet reaches `endpoint`,
    /// listening at `listen` on first use; the same address while it stays
    /// allowed
    pub async fn forward_to(
        &self,
        endpoint: EndpointId,
        listen: SocketAddr,
    ) -> Result<MachineAddress, AppError> {
        if let Some(address) = self.forwarder_address(endpoint) {
            return Ok(address);
        }

        let (mut address, task) = self.bind_forwarder(endpoint, listen).await?;
        let mut missing = false;
        self.0.allowed.send_modify(|allowed| {
            let Some(entry) = allowed.get_mut(&endpoint) else {
                missing = true;
                return;
            };
            // a call that won the race keeps its forwarder
            match &entry.forwarder {
                Some((existing, _)) => address = existing.clone(),
                None => entry.forwarder = Some((address.clone(), task)),
            }
        });
        if missing {
            return Err(AppError::Internal {
                message: format!("endpoint {} is not allowed", endpoint.fmt_short()),
            });
        }
        Ok(address)
    }

    async fn bind_forwarder(
        &self,
        endpoint: EndpointId,
        listen: SocketAddr,
    ) -> Result<(MachineAddress, AbortOnDrop), AppError> {
        let listener = TcpListener::bind(listen).await?;
        let address = MachineAddress::from_socket(listener.local_addr()?);
        let link = self.clone();
        let task = AbortOnDrop(tokio::spawn(async move {
            forward(listener, move || {
                let link = link.clone();
                async move { link.wait_for_connection(endpoint).await }
            })
            .await;
        }));
        Ok((address, task))
    }

    /// Keep a connection to `peer` open, dialing whenever none is attached,
    /// such as after it drops; the peer's streams on it are served by its
    /// grant like any other. A connection the peer opened counts, so two
    /// daemons that dial each other settle on one
    ///
    /// A failed dial is retried after [`RECONNECT`], doubling up to
    /// `longest_wait` while the peer stays unreachable
    pub fn dial(&self, state: &AppState, peer: EndpointAddr, longest_wait: Duration) {
        if peer.id == self.id() {
            return;
        }
        self.0.allowed.send_modify(|allowed| {
            let Some(entry) = allowed.get_mut(&peer.id) else {
                return;
            };
            if let Some((target, _)) = &entry.dialer {
                target.send_if_modified(|old| {
                    if *old == peer {
                        return false;
                    }
                    *old = peer;
                    true
                });
                return;
            }
            let (target, updates) = watch::channel(peer);
            let task = tokio::spawn(self.clone().redial(state.clone(), updates, longest_wait));
            entry.dialer = Some((target, AbortOnDrop(task)));
        });
    }

    async fn redial(
        self,
        state: AppState,
        mut updates: watch::Receiver<EndpointAddr>,
        longest_wait: Duration,
    ) {
        let link = self;
        let mut shutdown = state.shutdown.clone();
        let mut wait = RECONNECT;
        loop {
            let peer = updates.borrow_and_update().clone();
            if *shutdown.borrow() {
                return;
            }
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|requested| *requested) => return,
                () = link.wait_until_unconnected(peer.id) => {}
            }
            let connect = link.0.endpoint.connect(peer.clone(), FLEET_ALPN);
            // a handshake begun while the peer was down can finish long
            // after the peer dialed in; once its connection is attached
            // this dial is only a second connection to settle
            let attempt = tokio::select! {
                biased;
                _ = shutdown.wait_for(|requested| *requested) => return,
                _ = updates.changed() => continue,
                attempt = connect => attempt,
                () = link.wait_until_connected(peer.id) => continue,
            };
            match attempt {
                Ok(connection) => {
                    // a peer that has not allowed this endpoint yet takes
                    // the handshake and closes at once, so only a link
                    // that held resets the backoff
                    let opened = Instant::now();
                    serve_connection(&state, &link, connection.clone()).await;
                    if *shutdown.borrow() {
                        return;
                    }
                    if opened.elapsed() >= SETTLE {
                        wait = RECONNECT;
                    }
                    warn!(reason = ?connection.close_reason(), "fleet link to {} closed", peer.id.fmt_short());
                }
                // a peer that is off for hours fails every dial, so only
                // the first failure in a row is a warning
                Err(error) if wait == RECONNECT => {
                    warn!("fleet link to {}: {error}", peer.id.fmt_short());
                }
                Err(error) => debug!("fleet link to {}: {error}", peer.id.fmt_short()),
            }
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|requested| *requested) => return,
                _ = updates.changed() => continue,
                () = tokio::time::sleep(wait) => {}
            }
            if link.connected(peer.id) {
                wait = RECONNECT;
            } else {
                wait = (wait * 2).min(longest_wait.max(RECONNECT));
            }
        }
    }

    /// Drain active stream replies and tell connected peers this endpoint is
    /// going away, so in-flight requests finish and peers reconnect promptly
    pub(super) async fn close(&self) {
        let deadline = tokio::time::Instant::now() + CLOSE_WAIT;
        let mut in_flight = self.0.in_flight.subscribe();
        let _ = tokio::time::timeout_at(deadline, in_flight.wait_for(|count| *count == 0)).await;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        // always leave a brief window to emit the QUIC close frame
        let close_wait = remaining.max(Duration::from_millis(250));
        let _ = tokio::time::timeout(close_wait, self.0.endpoint.close()).await;
        self.0.allowed.send_modify(HashMap::clear);
    }

    fn try_acquire_enrollment_slot(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.0.enrollment_slots)
            .try_acquire_owned()
            .ok()
    }

    fn grant_of(&self, endpoint: EndpointId) -> Option<Grant> {
        self.0
            .allowed
            .borrow()
            .get(&endpoint)
            .map(|entry| entry.grant)
    }

    fn forwarder_address(&self, endpoint: EndpointId) -> Option<MachineAddress> {
        self.0
            .allowed
            .borrow()
            .get(&endpoint)
            .and_then(|entry| entry.forwarder.as_ref().map(|(address, _)| address.clone()))
    }

    async fn wait_for_connection(&self, endpoint: EndpointId) -> Option<Connection> {
        let mut allowed = self.0.allowed.subscribe();
        let ready = allowed.wait_for(|allowed| {
            allowed
                .get(&endpoint)
                .is_none_or(|entry| entry.connection.is_some())
        });
        let allowed = tokio::time::timeout(LINK_WAIT, ready).await.ok()?.ok()?;
        let attached = allowed.get(&endpoint)?.connection.as_ref()?;
        Some(attached.connection.clone())
    }

    fn connected(&self, endpoint: EndpointId) -> bool {
        self.0
            .allowed
            .borrow()
            .get(&endpoint)
            .is_some_and(|entry| entry.connection.is_some())
    }

    /// Wait until no connection to `endpoint` is attached
    async fn wait_until_unconnected(&self, endpoint: EndpointId) {
        self.wait_for_attached(endpoint, false).await;
    }

    /// Wait until a connection to `endpoint` is attached
    async fn wait_until_connected(&self, endpoint: EndpointId) {
        self.wait_for_attached(endpoint, true).await;
    }

    async fn wait_for_attached(&self, endpoint: EndpointId, attached: bool) {
        let mut allowed = self.0.allowed.subscribe();
        // the sender lives as long as `self`, so the wait cannot fail
        let _ = allowed
            .wait_for(|allowed| {
                let connected = allowed
                    .get(&endpoint)
                    .is_some_and(|entry| entry.connection.is_some());
                connected == attached
            })
            .await;
    }

    /// Make `connection` the one forwarders to its id use, unless the one
    /// attached now wins the tie-break; the loser is closed. Returns whether
    /// `connection` is attached
    fn attach(&self, connection: &Connection) -> bool {
        let endpoint = connection.remote_id();
        let local = self.id();
        let mut kept = true;
        self.0.allowed.send_if_modified(|allowed| {
            let Some(entry) = allowed.get_mut(&endpoint) else {
                return false;
            };
            // a connection the tie-break already closed must not come back
            // when its stream loop goes round once more
            if connection.close_reason().is_some() {
                kept = false;
                return false;
            }
            let Some(current) = &entry.connection else {
                entry.connection = Some(Attached::now(connection));
                return true;
            };
            if current.connection.stable_id() == connection.stable_id() {
                return false;
            }
            let current_live = current.connection.close_reason().is_none();
            let new_wins = !current_live
                || replaces(
                    local,
                    endpoint,
                    Dialer::of(&current.connection),
                    Dialer::of(connection),
                    current.at.elapsed() >= SETTLE,
                );
            if !new_wins {
                kept = false;
                connection.close(SUPERSEDED.into(), b"superseded");
                return false;
            }
            // a peer keeps one connection, and a revoke closes only the one
            // tracked here, so an older one must not stay open beside it
            if let Some(superseded) = entry.connection.replace(Attached::now(connection)) {
                superseded
                    .connection
                    .close(SUPERSEDED.into(), b"superseded");
            }
            true
        });
        kept
    }

    fn detach(&self, connection: &Connection) {
        let endpoint = connection.remote_id();
        self.0.allowed.send_if_modified(|allowed| {
            let Some(entry) = allowed.get_mut(&endpoint) else {
                return false;
            };
            let current = entry
                .connection
                .as_ref()
                .map(|attached| attached.connection.stable_id());
            if current != Some(connection.stable_id()) {
                return false;
            }
            entry.connection = None;
            true
        });
    }
}

/// This installation's endpoint id on the Fleet link, making its key when
/// it has none yet, so peers can allow the id before the link is turned on
pub fn endpoint_id(home: &Home) -> Result<EndpointId, AppError> {
    Ok(load_key(home)?.public())
}

/// Load this daemon's iroh key, making one on first use
///
/// The key outlives restarts, so a daemon keeps the endpoint id its peers
/// allow and the addresses they hold
fn load_key(home: &Home) -> Result<SecretKey, AppError> {
    let path = home.iroh_key_path();
    if let Some(key) = read_key(&path)? {
        return Ok(key);
    }

    let key = SecretKey::generate();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    match write_new_private(&path, &key.to_bytes()) {
        Ok(()) => Ok(key),
        // `fleet endpoint-id` and a starting daemon made one at once; both
        // use the one that was written
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => read_key(&path)?
            .ok_or_else(|| AppError::Internal {
                message: format!("{} vanished while it was written", path.display()),
            }),
        Err(error) => Err(error.into()),
    }
}

fn read_key(path: &std::path::Path) -> Result<Option<SecretKey>, AppError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| AppError::Internal {
        message: format!("{} is not a 32-byte iroh key", path.display()),
    })?;
    Ok(Some(SecretKey::from_bytes(&bytes)))
}

/// Write `bytes` to a new owner-only file at `path`, failing with
/// `AlreadyExists` when it is there. The file appears only once complete,
/// so a concurrent reader never sees it half written
fn write_new_private(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    // unique per call, so two callers never write through one staging file
    let staging = path.with_extension(format!("new.{}", uuid::Uuid::now_v7()));
    let written = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&staging)
        .and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()
        })
        // a hard link, unlike a rename, refuses to replace a key another
        // process published first
        .and_then(|()| std::fs::hard_link(&staging, path));
    // the staging name is this call's alone, so removing it is always safe
    let _ = std::fs::remove_file(&staging);
    written
}

async fn bind_endpoint(
    key: SecretKey,
    port: u16,
    relays: &LinkRelays<PrivateRelay>,
) -> Result<Endpoint, AppError> {
    let builder = match relays {
        LinkRelays::N0(None) => Endpoint::builder(presets::N0),
        // the preset's lookup stays; only its relay map gains the private relay
        LinkRelays::N0(Some(private)) => {
            Endpoint::builder(presets::N0).relay_mode(RelayMode::Custom(private.relay_map()))
        }
        LinkRelays::Custom(urls) => {
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom(urls.iter().cloned()))
        }
        LinkRelays::Disabled => Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled),
    };
    let idle = IDLE_TIMEOUT
        .try_into()
        .map_err(|error| AppError::Internal {
            message: format!("iroh idle timeout: {error}"),
        })?;
    let transport = QuicTransportConfig::builder()
        .max_idle_timeout(Some(idle))
        .build();
    builder
        .transport_config(transport)
        .bind_addr(SocketAddr::from(([0, 0, 0, 0], port)))
        .map_err(|error| AppError::Internal {
            message: format!("iroh bind address: {error}"),
        })?
        .secret_key(key)
        .alpns(vec![FLEET_ALPN.to_vec()])
        .bind()
        .await
        .map_err(|error| AppError::Internal {
            message: format!("bind iroh endpoint: {error}"),
        })
}

/// Accept connections until shutdown or the endpoint closes
pub(super) async fn serve(state: AppState, link: FleetLink) {
    let mut shutdown = state.shutdown.clone();
    loop {
        let incoming = tokio::select! {
            biased;
            _ = shutdown.wait_for(|requested| *requested) => break,
            incoming = link.0.endpoint.accept() => incoming,
        };
        let Some(incoming) = incoming else {
            break;
        };
        let (state, link) = (state.clone(), link.clone());
        tokio::spawn(async move {
            match incoming.await {
                Ok(connection) => serve_connection(&state, &link, connection).await,
                Err(error) => debug!("fleet link handshake: {error}"),
            }
        });
    }
}

async fn accept_stream(
    connection: &Connection,
    grant: Option<Grant>,
) -> Option<(SendStream, RecvStream)> {
    match grant {
        Some(_) => connection.accept_bi().await.ok(),
        None => tokio::time::timeout(ENROLL_WINDOW, connection.accept_bi())
            .await
            .ok()
            .and_then(Result::ok),
    }
}

/// Serve the streams a peer opens on `connection`, each by the peer's grant
/// at the time it arrives
async fn serve_connection(state: &AppState, link: &FleetLink, connection: Connection) {
    let endpoint = connection.remote_id();
    let mut peer_api: Option<Router> = None;
    let mut probed = false;
    let mut shutdown = state.shutdown.clone();
    loop {
        if *shutdown.borrow() {
            break;
        }
        let grant = link.grant_of(endpoint);
        let _enroll_permit = if grant.is_some() {
            if !link.attach(&connection) {
                break;
            }
            if !probed && grant == Some(Grant::Peer) {
                link.probe_peer(state, endpoint);
                probed = true;
            }
            None
        } else if !link.0.enroll {
            connection.close(REFUSED.into(), b"not allowed");
            break;
        } else {
            // bound concurrent unauthenticated connections so an enrollment
            // flood cannot hold unbounded ENROLL_WINDOW tasks open
            match link.try_acquire_enrollment_slot() {
                Some(permit) => Some(permit),
                None => {
                    debug!(
                        endpoint = %endpoint.fmt_short(),
                        "fleet link enrollment concurrency cap reached"
                    );
                    connection.close(REFUSED.into(), b"enrollment busy");
                    break;
                }
            }
        };

        // stop admitting new streams as soon as daemon shutdown begins
        let next = tokio::select! {
            biased;
            _ = shutdown.wait_for(|requested| *requested) => break,
            accepted = accept_stream(&connection, grant) => accepted,
        };
        let Some((send, recv)) = next else {
            break;
        };
        if *shutdown.borrow() {
            break;
        }
        // the grant may have been revoked while this connection waited
        let current = link.grant_of(endpoint);
        if grant.is_some() && current.is_none() {
            connection.close(REFUSED.into(), b"revoked");
            break;
        }
        let grant = current;

        let peer = LinkPeer { endpoint, grant };
        match grant {
            Some(Grant::Peer) => {
                let router = peer_api
                    .get_or_insert_with(|| own_api_router(state, peer))
                    .clone();
                let guard = InFlightGuard::enter(&link.0.in_flight);
                tokio::spawn(serve_stream(
                    router,
                    send,
                    recv,
                    state.shutdown.clone(),
                    guard,
                ));
                continue;
            }
            Some(Grant::PoolMember { .. }) => {
                let router = routes(super::pools::member_routes(state), state, peer);
                let guard = InFlightGuard::enter(&link.0.in_flight);
                tokio::spawn(serve_stream(
                    router,
                    send,
                    recv,
                    state.shutdown.clone(),
                    guard,
                ));
                continue;
            }
            None => {}
        }

        // an unknown peer must not hold a stream open by sending a request slowly
        let router = routes(super::pools::enrollment_routes(), state, peer);
        let guard = InFlightGuard::enter(&link.0.in_flight);
        let _ = tokio::time::timeout(
            ENROLL_WINDOW,
            serve_stream(router, send, recv, state.shutdown.clone(), guard),
        )
        .await;
        if link.grant_of(endpoint).is_none() {
            // a close drops answer bytes the peer has not acknowledged, so
            // give it time to read the refusal and close first
            let _ = tokio::time::timeout(REFUSAL_GRACE, connection.closed()).await;
            connection.close(REFUSED.into(), b"enrollment refused");
            break;
        }
    }
    link.detach(&connection);
}

fn routes(routes: Router<AppState>, state: &AppState, peer: LinkPeer) -> Router {
    routes.layer(Extension(peer)).with_state(state.clone())
}

/// Router serving this daemon's Fleet API directly on a [`Grant::Peer`] stream,
/// avoiding a loopback TCP hop and working even when `--web-listen` is off
fn own_api_router(state: &AppState, peer: LinkPeer) -> Router {
    let bind = state
        .web
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
    super::web::router(state.clone(), bind).layer(Extension(peer))
}

async fn serve_stream(
    router: Router,
    send: SendStream,
    recv: RecvStream,
    mut shutdown: watch::Receiver<bool>,
    _guard: InFlightGuard,
) {
    // created before moving `send` into hyper; resolves once the peer
    // acknowledges all queued reply bytes or the stream is reset/lost
    let acked = send.stopped();
    let served = {
        let io = TokioIo::new(tokio::io::join(recv, send));
        let service = TowerToHyperService::new(router);
        // a forwarded client may finish its side once the request is sent, and
        // still waits for the answer
        let conn = http1::Builder::new()
            .half_close(true)
            .serve_connection(io, service);
        tokio::pin!(conn);
        let wait_shutdown = async { shutdown.wait_for(|requested| *requested).await.is_ok() };
        tokio::select! {
            biased;
            shutting_down = wait_shutdown => {
                if shutting_down {
                    conn.as_mut().graceful_shutdown();
                }
                conn.await
            }
            result = &mut conn => result,
        }
    };
    match served {
        Ok(()) => {
            // keep `_guard` alive until the peer acknowledges the queued reply
            // bytes so `FleetLink::close` cannot discard an unread answer
            let _ = tokio::time::timeout(CLOSE_WAIT, acked).await;
        }
        Err(error) => debug!("fleet link stream: {error}"),
    }
}

/// Turn each TCP connection to `listener` into a bi-stream on the
/// connection `current` gives, or drop it when there is none
async fn forward<F, Fut>(listener: TcpListener, current: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = Option<Connection>> + Send + 'static,
{
    loop {
        let tcp = match listener.accept().await {
            Ok((tcp, _)) => tcp,
            Err(error) => {
                warn!("fleet link forwarder: {error}");
                tokio::time::sleep(FORWARD_ACCEPT_BACKOFF).await;
                continue;
            }
        };
        let connection = current();
        tokio::spawn(async move {
            if let Some(connection) = connection.await {
                pipe(tcp, &connection).await;
            }
        });
    }
}

async fn pipe(mut tcp: TcpStream, connection: &Connection) {
    let (send, recv) = match connection.open_bi().await {
        Ok(streams) => streams,
        Err(error) => {
            debug!("fleet link open stream: {error}");
            return;
        }
    };
    let mut stream = tokio::io::join(recv, send);
    if let Err(error) = tokio::io::copy_bidirectional(&mut tcp, &mut stream).await {
        debug!("fleet link stream: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::{Dialer, replaces};

    /// The connection one end keeps after seeing both, in either order:
    /// `true` for the one `a` dialed
    fn kept_at(local: iroh::EndpointId, peer: iroh::EndpointId, a_first: bool) -> bool {
        // the connection `a` dialed, as `local` sees it
        let by_a = |a: iroh::EndpointId| {
            if a == local {
                Dialer::Local
            } else {
                Dialer::Peer
            }
        };
        let (first, second) = if a_first {
            (by_a(local), by_a(peer))
        } else {
            (by_a(peer), by_a(local))
        };
        let kept = if replaces(local, peer, first, second, false) {
            second
        } else {
            first
        };
        kept == by_a(local)
    }

    #[test]
    fn both_ends_of_a_simultaneous_dial_keep_the_same_connection() {
        for _ in 0..16 {
            let a = iroh::SecretKey::generate().public();
            let b = iroh::SecretKey::generate().public();
            // whichever connection each end saw first, both keep the one the
            // smaller id dialed
            for a_first in [true, false] {
                for b_first in [true, false] {
                    let at_a = kept_at(a, b, a_first);
                    let at_b = !kept_at(b, a, b_first);
                    assert_eq!(at_a, at_b);
                    assert_eq!(at_a, a < b);
                }
            }
        }
        // a peer that dials again replaces its own earlier connection
        let (a, b) = (
            iroh::SecretKey::generate().public(),
            iroh::SecretKey::generate().public(),
        );
        assert!(replaces(a, b, Dialer::Peer, Dialer::Peer, false));
        assert!(replaces(a, b, Dialer::Local, Dialer::Local, false));
        // and once the attached connection settled, a dial from the other
        // end means that end lost it
        assert!(replaces(a, b, Dialer::Local, Dialer::Peer, true));
        assert!(replaces(a, b, Dialer::Peer, Dialer::Local, true));
    }

    mod roster_sync;

    pub(super) async fn test_state(
        dir: &std::path::Path,
    ) -> (
        crate::daemon::AppState,
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<()>,
    ) {
        use crate::config::MemoryConfig;
        use crate::daemon::actors::memory::MemoryLimits;
        use crate::daemon::actors::{SupervisorActor, SupervisorArgs, SupervisorMsg, call};
        use crate::daemon::{
            AppState, DaemonLocks, message_receiver, retention, standing, temporary,
        };
        use crate::files::StreamSlots;
        use crate::fleet::FleetState;
        use crate::fleet::directory::LocalMachine;
        use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
        use crate::home::Home;
        use crate::machine::{LocalIdentity, MachineName};
        use crate::power::Presence;
        use crate::retention::RetentionConfig;
        use ractor::Actor;
        use tokio::sync::watch;

        let home = Home::resolve(Some(dir.join("state"))).unwrap();
        home.ensure().unwrap();
        let limits = MemoryLimits::new(&MemoryConfig::default());
        let (supervisor, sup_handle) = Actor::spawn(
            None,
            SupervisorActor,
            SupervisorArgs::new(home.clone(), None).with_memory(limits.clone()),
        )
        .await
        .unwrap();
        let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
            .await
            .unwrap();
        let waiters = call(&supervisor, |reply| SupervisorMsg::GetWaiters { reply })
            .await
            .unwrap();
        let memory = call(&supervisor, |reply| SupervisorMsg::GetMemory { reply })
            .await
            .unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (retention_handle, _rx) = retention::Retention::new(RetentionConfig::default());

        let state = AppState {
            home: home.clone(),
            store,
            supervisor: supervisor.clone(),
            web: None,
            content: None,
            content_https_port: None,
            stream_slots: StreamSlots::new(),
            machine: LocalMachine {
                identity: LocalIdentity::start(&home).unwrap(),
                name: MachineName::parse("direct-peer").unwrap(),
                protocol: SUPPORTED_PROTOCOLS,
            },
            fleet: FleetState::Disabled,
            presence: Presence::start(Default::default()),
            message_receiver: message_receiver::MessageReceiver::default(),
            locks: DaemonLocks::default(),
            clock: crate::clock::Clock::System,
            thread_titles: None,
            waiters,
            shutdown,
            ci: Default::default(),
            memory,
            memory_limits: limits,
            retention: retention_handle,
            pools: None,
            fleet_link: None,
            temporary: temporary::Member::new(false),
            standing: standing::StandingServices::default(),
            _t3_state: crate::t3::T3State::install(&dir.join("t3")),
        };

        (state, shutdown_tx, sup_handle)
    }

    #[tokio::test]
    async fn grant_peer_serves_own_api_directly_without_web_listener() {
        use std::collections::BTreeSet;
        use std::net::SocketAddr;
        use std::time::Duration;

        use super::{FleetLink, Grant, serve};
        use crate::config::IrohConfig;
        use crate::fleet::iroh::{FLEET_ALPN, LinkRelays};
        use serde_json::Value;
        use tempfile::tempdir;

        let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempdir().unwrap();
        let (mut state, shutdown_tx, sup_handle) = test_state(dir.path()).await;
        let supervisor = state.supervisor.clone();
        let home = state.home.clone();
        let config = IrohConfig {
            port: 0,
            relays: LinkRelays::Disabled,
            peers: BTreeSet::new(),
        };
        let link = FleetLink::start(&home, &config, false).await.unwrap();
        let client_key = iroh::SecretKey::generate();
        let stranger_key = iroh::SecretKey::generate();
        link.grant(client_key.public(), Grant::Peer);

        // `web: None` proves Grant::Peer is served directly via serve_stream
        // without opening a loopback TCP connection to a web listener
        state.fleet_link = Some(link.clone());
        let server = tokio::spawn(serve(state, link.clone()));
        let bound_port = link.0.endpoint.bound_sockets()[0].port();
        let server_addr = iroh::EndpointAddr::from_parts(
            link.id(),
            [iroh::TransportAddr::Ip(SocketAddr::from((
                [127, 0, 0, 1],
                bound_port,
            )))],
        );

        let client = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .secret_key(client_key)
            .bind()
            .await
            .unwrap();
        let connection = client
            .connect(server_addr.clone(), FLEET_ALPN)
            .await
            .unwrap();

        // first stream: /v1/status reports web: null while answering 200 OK
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        send.write_all(b"GET /v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let raw = recv.read_to_end(64 * 1024).await.unwrap();
        let answer = String::from_utf8_lossy(&raw);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        let body: Value = serde_json::from_str(answer.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body["api_version"], 1);
        assert!(body["web"].is_null(), "{body}");

        // second stream on the same connection: /v1/tasks with loopback Host header
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        send.write_all(
            b"GET /v1/tasks HTTP/1.1\r\nHost: 127.0.0.1:43210\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        let raw = recv.read_to_end(64 * 1024).await.unwrap();
        let answer = String::from_utf8_lossy(&raw);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        let body: Value = serde_json::from_str(answer.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert!(body["tasks"].is_array(), "{body}");

        // stranger endpoint off the allowlist is still refused
        let stranger = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .secret_key(stranger_key)
            .bind()
            .await
            .unwrap();
        if let Ok(conn) = stranger.connect(server_addr, FLEET_ALPN).await
            && let Ok((mut send, mut recv)) = conn.open_bi().await
        {
            let _ = send
                .write_all(
                    b"GET /v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                .await;
            let reply = recv.read_to_end(64 * 1024).await.unwrap_or_default();
            assert!(
                reply.is_empty(),
                "stranger got reply: {:?}",
                String::from_utf8_lossy(&reply)
            );
        }

        // once daemon shutdown starts, existing connections stop admitting new streams
        let _ = shutdown_tx.send(true);
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok((mut send, mut recv)) = connection.open_bi().await {
            let _ = send
                .write_all(
                    b"GET /v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                .await;
            let reply =
                tokio::time::timeout(Duration::from_millis(250), recv.read_to_end(64 * 1024)).await;
            assert!(
                matches!(reply, Err(_) | Ok(Err(_)))
                    || matches!(reply, Ok(Ok(ref bytes)) if bytes.is_empty()),
                "stream opened after shutdown should not receive a reply: {reply:?}"
            );
        }

        client.close().await;
        stranger.close().await;
        server.abort();
        link.close().await;
        supervisor.stop(None);
        sup_handle.await.unwrap();
    }

    #[tokio::test]
    async fn close_drains_in_flight_stream_response_on_shutdown() {
        use std::net::SocketAddr;
        use std::sync::Arc;
        use std::time::Duration;

        use axum::Router;
        use axum::routing::get;
        use tempfile::tempdir;
        use tokio::sync::{Notify, watch};

        use super::{FleetLink, InFlightGuard, serve_stream};
        use crate::config::IrohConfig;
        use crate::fleet::iroh::{FLEET_ALPN, LinkRelays};
        use crate::home::Home;

        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();
        let config = IrohConfig {
            port: 0,
            relays: LinkRelays::Disabled,
            peers: std::collections::BTreeSet::new(),
        };
        let link = FleetLink::start(&home, &config, false).await.unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let router = Router::new().route(
            "/slow",
            get({
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                move || {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    async move {
                        entered.notify_one();
                        release.notified().await;
                        "drained-ok"
                    }
                }
            }),
        );

        let bound_port = link.0.endpoint.bound_sockets()[0].port();
        let server_addr = iroh::EndpointAddr::from_parts(
            link.id(),
            [iroh::TransportAddr::Ip(SocketAddr::from((
                [127, 0, 0, 1],
                bound_port,
            )))],
        );

        let server_link = link.clone();
        let accept = tokio::spawn(async move {
            let incoming = server_link.0.endpoint.accept().await.unwrap();
            let conn = incoming.await.unwrap();
            let (send, recv) = conn.accept_bi().await.unwrap();
            let guard = InFlightGuard::enter(&server_link.0.in_flight);
            tokio::spawn(serve_stream(router, send, recv, shutdown_rx, guard));
            conn
        });

        let client = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .bind()
            .await
            .unwrap();
        let conn = client.connect(server_addr, FLEET_ALPN).await.unwrap();
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        send.write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();

        // wait until the request is actively running inside the handler
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .unwrap();

        // signal shutdown and begin closing the link while the request is in flight
        let _ = shutdown_tx.send(true);
        let close_link = link.clone();
        let closing = tokio::spawn(async move { close_link.close().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !closing.is_finished(),
            "link.close() returned before in-flight handler finished"
        );

        // release the handler and verify the client receives the full response
        release.notify_one();
        let raw = tokio::time::timeout(Duration::from_secs(2), recv.read_to_end(64 * 1024))
            .await
            .unwrap()
            .unwrap();
        let answer = String::from_utf8_lossy(&raw);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        assert!(answer.ends_with("drained-ok"), "{answer}");

        tokio::time::timeout(Duration::from_secs(2), closing)
            .await
            .unwrap()
            .unwrap();
        client.close().await;
        let _ = accept.await;
    }

    #[tokio::test]
    async fn enrollment_concurrency_cap_refuses_excess_ungranted_connections() {
        use std::collections::BTreeSet;
        use std::net::SocketAddr;
        use std::time::Duration;

        use ractor::Actor;
        use tempfile::tempdir;
        use tokio::sync::watch;

        use super::{FleetLink, Grant, serve};
        use crate::config::{IrohConfig, MemoryConfig};
        use crate::daemon::actors::memory::MemoryLimits;
        use crate::daemon::actors::{SupervisorActor, SupervisorArgs, SupervisorMsg, call};
        use crate::daemon::{
            AppState, DaemonLocks, message_receiver, retention, standing, temporary,
        };
        use crate::files::StreamSlots;
        use crate::fleet::FleetState;
        use crate::fleet::directory::LocalMachine;
        use crate::fleet::iroh::{FLEET_ALPN, LinkRelays};
        use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
        use crate::home::Home;
        use crate::machine::{LocalIdentity, MachineName};
        use crate::power::Presence;
        use crate::retention::RetentionConfig;

        let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();
        let limits = MemoryLimits::new(&MemoryConfig::default());
        let (supervisor, sup_handle) = Actor::spawn(
            None,
            SupervisorActor,
            SupervisorArgs::new(home.clone(), None).with_memory(limits.clone()),
        )
        .await
        .unwrap();
        let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
            .await
            .unwrap();
        let waiters = call(&supervisor, |reply| SupervisorMsg::GetWaiters { reply })
            .await
            .unwrap();
        let memory = call(&supervisor, |reply| SupervisorMsg::GetMemory { reply })
            .await
            .unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (retention_handle, _rx) = retention::Retention::new(RetentionConfig::default());

        let config = IrohConfig {
            port: 0,
            relays: LinkRelays::Disabled,
            peers: BTreeSet::new(),
        };
        let link = FleetLink::start_with_enrollment_cap(&home, &config, true, 2)
            .await
            .unwrap();
        let peer_key = iroh::SecretKey::generate();
        link.grant(peer_key.public(), Grant::Peer);

        let state = AppState {
            home: home.clone(),
            store,
            supervisor: supervisor.clone(),
            web: None,
            content: None,
            content_https_port: None,
            stream_slots: StreamSlots::new(),
            machine: LocalMachine {
                identity: LocalIdentity::start(&home).unwrap(),
                name: MachineName::parse("enroll-cap").unwrap(),
                protocol: SUPPORTED_PROTOCOLS,
            },
            fleet: FleetState::Disabled,
            presence: Presence::start(Default::default()),
            message_receiver: message_receiver::MessageReceiver::default(),
            locks: DaemonLocks::default(),
            clock: crate::clock::Clock::System,
            thread_titles: None,
            waiters,
            shutdown,
            ci: Default::default(),
            memory,
            memory_limits: limits,
            retention: retention_handle,
            pools: None,
            fleet_link: Some(link.clone()),
            temporary: temporary::Member::new(false),
            standing: standing::StandingServices::default(),
            _t3_state: crate::t3::T3State::install(&dir.path().join("t3")),
        };

        let server = tokio::spawn(serve(state, link.clone()));
        let bound_port = link.0.endpoint.bound_sockets()[0].port();
        let server_addr = iroh::EndpointAddr::from_parts(
            link.id(),
            [iroh::TransportAddr::Ip(SocketAddr::from((
                [127, 0, 0, 1],
                bound_port,
            )))],
        );

        let new_client = |key: iroh::SecretKey| async move {
            iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .secret_key(key)
                .bind()
                .await
                .unwrap()
        };

        // two ungranted connections occupy both enrollment permits
        let c1 = new_client(iroh::SecretKey::generate()).await;
        let conn1 = c1.connect(server_addr.clone(), FLEET_ALPN).await.unwrap();
        let c2 = new_client(iroh::SecretKey::generate()).await;
        let conn2 = c2.connect(server_addr.clone(), FLEET_ALPN).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while link.0.enrollment_slots.available_permits() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("two ungranted connections should consume both enrollment slots");

        // third ungranted connection is immediately closed by the server
        let c3 = new_client(iroh::SecretKey::generate()).await;
        let conn3 = c3.connect(server_addr.clone(), FLEET_ALPN).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), conn3.closed())
            .await
            .expect("excess ungranted connection must be closed promptly");

        // granted peers are never blocked by the enrollment cap
        let peer = new_client(peer_key).await;
        let peer_conn = peer.connect(server_addr.clone(), FLEET_ALPN).await.unwrap();
        let (mut send, mut recv) = peer_conn.open_bi().await.unwrap();
        send.write_all(b"GET /v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let raw = recv.read_to_end(64 * 1024).await.unwrap();
        let answer = String::from_utf8_lossy(&raw);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");

        // closing one ungranted connection releases its slot
        conn1.close(0u32.into(), b"done");
        tokio::time::timeout(Duration::from_secs(2), async {
            while link.0.enrollment_slots.available_permits() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("closing an ungranted connection should free its enrollment slot");

        let _ = shutdown_tx.send(true);
        conn2.close(0u32.into(), b"done");
        peer.close().await;
        c1.close().await;
        c2.close().await;
        c3.close().await;
        server.abort();
        link.close().await;
        supervisor.stop(None);
        sup_handle.await.unwrap();
    }
}
