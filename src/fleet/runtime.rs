//! Fleet runtime: discovery providers, probe rounds, and destination routing
//!
//! [`FleetRuntime::start`] returns at once. Providers and the probe loop run
//! as background tasks, so discovery never delays the local socket. Follow-on
//! cluster code routes work through [`FleetHandle::connect`], which resolves a
//! machine UUID through the directory and confirms identity before use

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use iroh::EndpointId;
use serde::Serialize;
use tokio::sync::{Mutex, Notify, RwLock, broadcast, mpsc};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, error, info, warn};

use crate::config::{Discovery, FleetSettings, MachineTransport};
use crate::error::AppError;
use crate::fleet::address::{DashboardUrl, MachineAddress};
use crate::fleet::advertisement::{Capabilities, MachineAdvertisement, ProbedMachine};
use crate::fleet::directory::{
    ConfiguredAddress, LocalMachine, NameTarget, PeerDirectory, PeerView, Removal, RemoveTarget,
    UnresolvedAddress,
};
use crate::fleet::discovery::mdns::{MdnsAnnouncement, MdnsProvider, MdnsTimings};
use crate::fleet::discovery::tailscale::{TailscaleProvider, TailscaleTimings};
use crate::fleet::discovery::{DiscoveryEvent, is_routable_peer_ip};
use crate::fleet::http::{ClusterClient, TransportError};
use crate::fleet::identity::{self, IdentityVerdict, ProbeObservation, ProbeSweep};
use crate::fleet::probe::{DestinationError, ProbeError, VerifiedDestination, check_probed, probe};
use crate::fleet::protocol::ROSTER_SYNC_PROTOCOL;
use crate::fleet::roster::Roster;
use crate::machine::{BootId, MachineId, MachineName};

/// Probe loop timing
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeTimings {
    /// Time between full probe rounds
    pub round_interval: Duration,
    /// Delay before the confirming round for suspect identities. Long enough
    /// for a restarting daemon to come back on every address
    pub recheck_delay: Duration,
    /// Concurrent probes in one round
    pub probe_concurrency: usize,
    /// mDNS timing
    pub mdns: MdnsTimings,
    /// Tailscale timing
    pub tailscale: TailscaleTimings,
}

impl Default for RuntimeTimings {
    fn default() -> Self {
        Self {
            round_interval: Duration::from_secs(30),
            recheck_delay: Duration::from_secs(2),
            probe_concurrency: 8,
            mdns: MdnsTimings::default(),
            tailscale: TailscaleTimings::default(),
        }
    }
}

/// State of the local machine UUID in the fleet
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum LocalIdentityStatus {
    /// No other live daemon claims the local UUID
    Consistent,
    /// Another live daemon claims the local UUID, such as a copied state
    /// directory. Peers stop routing to this UUID
    DuplicateMachineIdentity {
        /// Other boot UUIDs
        boots: BTreeSet<BootId>,
        /// When the confirming round saw them
        detected_at: DateTime<Utc>,
    },
}

/// Inputs to start the runtime
#[derive(Debug, Clone)]
pub struct FleetStart {
    /// Local identity, name, and protocol range
    pub local: LocalMachine,
    /// Enabled fleet settings
    pub settings: FleetSettings,
    /// Loopback forwarder onto the Fleet link for each endpoint id an entry
    /// of `settings.machines` names; an entry's iroh transport without one
    /// is left out
    pub link_forwarders: BTreeMap<EndpointId, MachineAddress>,
    /// Address the TCP listener bound, or `None` when it is off. Without it
    /// the machine can discover peers but peers cannot reach it
    pub listener: Option<SocketAddr>,
    /// `fleet-peers.json` path
    pub peers_path: PathBuf,
    /// `dashboard.https_url`, advertised to peers
    pub dashboard_url: Option<DashboardUrl>,
    /// Timing
    pub timings: RuntimeTimings,
}

struct Shared {
    local: LocalMachine,
    advertisement: MachineAdvertisement,
    directory: RwLock<PeerDirectory>,
    local_status: RwLock<LocalIdentityStatus>,
    local_recovery: Mutex<identity::LocalDuplicateRecovery>,
    client: ClusterClient,
    peers_path: PathBuf,
    timings: RuntimeTimings,
    wake: Notify,
    roster_probes: broadcast::Sender<(EndpointId, [u8; 16])>,
    // serializes probe rounds so a CLI-triggered round and the timer never
    // interleave their two-round identity checks
    round: Mutex<()>,
}

/// Cheap, cloneable access to the running fleet
#[derive(Clone)]
pub struct FleetHandle {
    shared: Arc<Shared>,
}

/// Owner of the background tasks. Dropping it without [`Self::shutdown`]
/// leaves the tasks running until the process exits
pub struct FleetRuntime {
    handle: FleetHandle,
    tasks: Vec<JoinHandle<()>>,
    mdns: Option<MdnsProvider>,
    tailscale: Option<TailscaleProvider>,
}

impl FleetRuntime {
    /// Load the directory, apply the configured addresses, and start
    /// providers and the probe loop in the background
    pub fn start(start: FleetStart) -> Result<Self, AppError> {
        Self::start_with_roster(start, &Roster::default())
    }

    pub(crate) fn start_with_roster(start: FleetStart, roster: &Roster) -> Result<Self, AppError> {
        let FleetStart {
            local,
            settings,
            link_forwarders,
            listener,
            peers_path,
            dashboard_url,
            timings,
        } = start;
        let mut directory = PeerDirectory::load(local.clone(), &peers_path)?;
        directory.forget_removed(roster);
        let (configured, link_only) = configured_addresses(&settings, &link_forwarders, roster);
        directory.set_configured(&configured, link_only);
        let advertisement = MachineAdvertisement {
            api_version: crate::domain::API_VERSION,
            machine: local.identity.machine,
            boot: local.identity.boot,
            name: local.name.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: local.protocol,
            capabilities: Capabilities::detect_for_daemon(),
            addresses: listener.map(advertised_addresses).unwrap_or_default(),
            dashboard_url,
            roster_digest: None,
            t3_environment: crate::t3::environment_id(&crate::t3::T3Env::from_env()),
        };
        let shared = Arc::new(Shared {
            local,
            advertisement,
            directory: RwLock::new(directory),
            local_status: RwLock::new(LocalIdentityStatus::Consistent),
            local_recovery: Mutex::new(identity::LocalDuplicateRecovery::default()),
            client: ClusterClient::default(),
            peers_path,
            timings,
            wake: Notify::new(),
            roster_probes: broadcast::Sender::new(256),
            round: Mutex::new(()),
        });
        let handle = FleetHandle { shared };
        let (events_tx, events_rx) = mpsc::channel(256);
        let (mdns, tailscale) = start_providers(&handle, &settings.discovery, listener, events_tx);
        let tasks = vec![
            tokio::spawn(consume_events(handle.clone(), events_rx)),
            tokio::spawn(probe_loop(handle.clone())),
        ];
        Ok(Self {
            handle,
            tasks,
            mdns,
            tailscale,
        })
    }

    /// Handle for routes and cluster code
    #[must_use]
    pub fn handle(&self) -> FleetHandle {
        self.handle.clone()
    }

    /// Withdraw the mDNS announcement, stop tasks, and save the directory
    pub async fn shutdown(self) {
        if let Some(mdns) = self.mdns {
            mdns.shutdown();
        }
        if let Some(tailscale) = self.tailscale {
            tailscale.shutdown();
        }
        for task in self.tasks {
            task.abort();
        }
        self.handle.persist().await;
    }
}

/// The addresses `config.toml` declares, each at its position in its
/// entry's transports, and the endpoint ids whose entry leaves out HTTP
fn configured_addresses(
    settings: &FleetSettings,
    link_forwarders: &BTreeMap<EndpointId, MachineAddress>,
    roster: &Roster,
) -> (Vec<ConfiguredAddress>, BTreeSet<EndpointId>) {
    let mut configured = Vec::new();
    let mut link_only = BTreeSet::new();
    let mut declared = BTreeSet::new();
    for machine in &settings.machines {
        if let Some(link) = machine.iroh() {
            declared.insert(link.id);
            if machine.http_address().is_none() && !roster.removed(link.id) {
                link_only.insert(link.id);
            }
        }
        for (position, transport) in machine.transports().iter().enumerate() {
            let address = match transport {
                MachineTransport::Http(address) => ConfiguredAddress {
                    address: address.clone(),
                    position,
                    link: None,
                },
                MachineTransport::Iroh(link) => {
                    if roster.removed(link.id) {
                        continue;
                    }
                    let Some(forwarder) = link_forwarders.get(&link.id) else {
                        continue;
                    };
                    ConfiguredAddress {
                        address: forwarder.clone(),
                        position,
                        link: Some(link.id),
                    }
                }
            };
            configured.push(address);
        }
    }
    for (&id, address) in link_forwarders {
        if !roster.removed(id) && !declared.contains(&id) {
            link_only.insert(id);
            configured.push(ConfiguredAddress {
                address: address.clone(),
                position: 0,
                link: Some(id),
            });
        }
    }
    (configured, link_only)
}

fn start_providers(
    handle: &FleetHandle,
    discovery: &Discovery,
    listener: Option<SocketAddr>,
    events: mpsc::Sender<DiscoveryEvent>,
) -> (Option<MdnsProvider>, Option<TailscaleProvider>) {
    let timings = handle.shared.timings;
    let mdns = discovery
        .mdns
        .then(|| {
            let announcement = listener.and_then(|addr| mdns_announcement(handle, addr));
            MdnsProvider::start(announcement.as_ref(), events.clone(), timings.mdns)
                .map_err(|err| warn!("mDNS discovery unavailable: {err}"))
                .ok()
        })
        .flatten();
    let tailscale = discovery
        .tailscale
        .map(|ts| TailscaleProvider::start(ts.port, events, timings.tailscale));
    (mdns, tailscale)
}

fn mdns_announcement(handle: &FleetHandle, listener: SocketAddr) -> Option<MdnsAnnouncement> {
    let ip = listener.ip();
    if ip.is_loopback() {
        warn!(%listener, "fleet listener is loopback-only; mDNS announcement skipped");
        return None;
    }
    Some(MdnsAnnouncement {
        header: handle.shared.advertisement.header(),
        port: listener.port(),
        ip: (!ip.is_unspecified()).then_some(ip),
    })
}

/// Base URLs that peers can try for this listener
fn advertised_addresses(listener: SocketAddr) -> Vec<MachineAddress> {
    let port = listener.port();
    if !listener.ip().is_unspecified() {
        return vec![MachineAddress::from_socket(listener)];
    }
    let interfaces = match if_addrs::get_if_addrs() {
        Ok(interfaces) => interfaces,
        Err(err) => {
            warn!("list interfaces for fleet advertisement: {err}");
            return Vec::new();
        }
    };
    let want_v6 = listener.is_ipv6();
    let mut addresses: Vec<MachineAddress> = interfaces
        .iter()
        .map(if_addrs::Interface::ip)
        .filter(|ip| is_routable_peer_ip(*ip))
        .filter(|ip| want_v6 || matches!(ip, IpAddr::V4(_)))
        .map(|ip| MachineAddress::from_socket(SocketAddr::new(ip, port)))
        .collect();
    addresses.sort();
    addresses.dedup();
    addresses
}

async fn consume_events(handle: FleetHandle, mut events: mpsc::Receiver<DiscoveryEvent>) {
    while let Some(event) = events.recv().await {
        handle.apply_event(event).await;
    }
}

async fn probe_loop(handle: FleetHandle) {
    let interval = handle.shared.timings.round_interval;
    loop {
        handle.run_round().await;
        tokio::select! {
            () = tokio::time::sleep(interval) => {}
            () = handle.shared.wake.notified() => {}
        }
    }
}

/// Outcome of one probe round
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct RoundReport {
    /// Addresses probed
    pub probed: usize,
    /// Addresses that answered
    pub answered: usize,
    /// Machines that needed a confirming round
    pub suspects: Vec<MachineId>,
    /// Machines confirmed as duplicates in this round
    pub duplicates: Vec<MachineId>,
}

impl FleetHandle {
    /// Local identity, name, and protocol range
    #[must_use]
    pub fn local(&self) -> &LocalMachine {
        &self.shared.local
    }

    /// Body for `GET /v1/cluster/machine`
    #[must_use]
    pub fn advertisement(&self) -> &MachineAdvertisement {
        &self.shared.advertisement
    }

    /// Whether another live daemon claims the local machine UUID
    pub async fn local_identity_status(&self) -> LocalIdentityStatus {
        self.shared.local_status.read().await.clone()
    }

    /// Snapshot of known peers
    pub async fn peers(&self) -> Vec<PeerView> {
        self.shared.directory.read().await.peers(Utc::now())
    }

    /// Addresses that have not bound to a machine
    pub async fn unresolved(&self) -> Vec<UnresolvedAddress> {
        self.shared.directory.read().await.unresolved(Utc::now())
    }

    /// Resolve a machine name to the local machine or one peer UUID
    pub async fn resolve_name(&self, name: &MachineName) -> Result<NameTarget, AppError> {
        Ok(self
            .shared
            .directory
            .read()
            .await
            .resolve_name(name, Utc::now())?)
    }

    pub(crate) async fn removal(
        &self,
        target: RemoveTarget,
        local_only: bool,
    ) -> Result<Removal, AppError> {
        self.shared
            .directory
            .read()
            .await
            .removal(target, local_only)
    }

    pub(crate) async fn reconcile_links(
        &self,
        settings: &FleetSettings,
        forwarders: &BTreeMap<EndpointId, MachineAddress>,
        roster: &Roster,
    ) {
        let (addresses, link_only) = configured_addresses(settings, forwarders, roster);
        let mut directory = self.shared.directory.write().await;
        directory.forget_removed(roster);
        directory.set_configured(&addresses, link_only);
        directory.prune(Utc::now());
        drop(directory);
        self.persist().await;
        self.shared.wake.notify_one();
    }

    pub(crate) fn roster_probes(&self) -> broadcast::Receiver<(EndpointId, [u8; 16])> {
        self.shared.roster_probes.subscribe()
    }

    fn observe_roster(&self, endpoint: EndpointId, probed: &ProbedMachine) {
        if let ProbedMachine::Compatible {
            advertisement,
            version,
        } = probed
            && *version >= ROSTER_SYNC_PROTOCOL
            && let Some(digest) = advertisement.roster_digest
        {
            let _ = self.shared.roster_probes.send((endpoint, digest));
        }
    }

    /// Add an explicit address, persist it, and probe it soon
    pub async fn add_explicit(&self, address: MachineAddress) -> bool {
        let added = self.shared.directory.write().await.add_explicit(address);
        self.persist().await;
        self.shared.wake.notify_one();
        added
    }

    /// Remove an explicit address and persist the change
    pub async fn remove_explicit(&self, address: &MachineAddress) -> bool {
        let removed = self.shared.directory.write().await.remove_explicit(address);
        self.persist().await;
        removed
    }

    /// Forget a machine and persist the change
    pub async fn forget_machine(&self, machine: MachineId) -> bool {
        let forgotten = self.shared.directory.write().await.forget_machine(machine);
        self.persist().await;
        forgotten
    }

    /// Run a probe round now and wait for it
    pub async fn discover_now(&self) -> RoundReport {
        self.run_round().await
    }

    /// Probe one address. The result is recorded like any other probe
    pub async fn probe_address(
        &self,
        address: &MachineAddress,
    ) -> Result<ProbedMachine, ProbeError> {
        let link = self.shared.directory.read().await.link_at(address);
        self.probe_bound(address, link).await
    }

    pub(crate) async fn probe_link(&self, endpoint: EndpointId, address: &MachineAddress) {
        let _ = self.probe_bound(address, Some(endpoint)).await;
    }

    async fn probe_bound(
        &self,
        address: &MachineAddress,
        link: Option<EndpointId>,
    ) -> Result<ProbedMachine, ProbeError> {
        let result = probe(&self.shared.client, address, self.shared.local.protocol).await;
        if let (Some(endpoint), Ok(probed)) = (link, &result) {
            self.observe_roster(endpoint, probed);
        }
        let now = Utc::now();
        let mut directory = self.shared.directory.write().await;
        // inbound-only grants and retired forwarders have no directory route
        if directory.link_at(address) != link {
            return result;
        }
        let bound = match &result {
            Ok(probed) => directory.record_probe(address, probed, now),
            Err(err) => {
                directory.record_probe_failure(address, err.to_string(), now);
                false
            }
        };
        drop(directory);
        // a restart before the round's save must not lose the binding, or a
        // link-only peer's cached HTTP addresses would route again
        if bound {
            self.persist().await;
        }
        result
    }

    /// [`Self::connect`], retried once after a fresh probe round
    ///
    /// For background senders whose destination may have moved since the
    /// last scheduled round
    pub async fn connect_rediscovering(
        &self,
        machine: MachineId,
    ) -> Result<VerifiedDestination, AppError> {
        if let Ok(destination) = self.connect(machine).await {
            return Ok(destination);
        }
        self.discover_now().await;
        self.connect(machine).await
    }

    /// Resolve a destination UUID to an address that answers for it now
    ///
    /// Tries addresses in preference order and probes each one. An address
    /// that answers for another installation is rebound to that installation
    /// and skipped; the destination UUID never changes. Call this before each
    /// retry cycle instead of reusing a saved address
    pub async fn connect(&self, machine: MachineId) -> Result<VerifiedDestination, AppError> {
        let plan = self
            .shared
            .directory
            .read()
            .await
            .route(machine, Utc::now())?;
        let mut last_failure = String::from("no address answered");
        let mut saw_mismatch = false;
        for ranked in plan.addresses {
            let address = ranked.address;
            let probed = match self.probe_address(&address).await {
                Ok(probed) => probed,
                Err(err) => {
                    last_failure = err.to_string();
                    continue;
                }
            };

            match check_probed(&address, machine, probed) {
                Ok(verified) => return Ok(verified),
                Err(DestinationError::IdentityMismatch { found, .. }) => {
                    saw_mismatch = true;
                    last_failure = format!("{address} now answers for machine {found}");
                }
                Err(DestinationError::Incompatible { local, remote, .. }) => {
                    return Err(AppError::ClusterProtocolIncompatible {
                        machine,
                        local,
                        remote,
                    });
                }
                Err(DestinationError::Unreachable(err)) => last_failure = err.to_string(),
            }
        }
        if saw_mismatch {
            // stale addresses moved; ask providers' fresh reports to be probed
            self.shared.wake.notify_one();
        }
        Err(AppError::MachineUnavailable {
            machine,
            message: last_failure,
        })
    }

    async fn apply_event(&self, event: DiscoveryEvent) {
        match event {
            DiscoveryEvent::Seen { sighting, claim } => {
                // only an exact match of both UUIDs is this daemon; the same
                // machine UUID with another boot is probed like any peer
                if claim.is_some_and(|c| self.shared.local.identity.is_self(c.machine, c.boot)) {
                    return;
                }
                let mut directory = self.shared.directory.write().await;
                let new = directory.binding(&sighting.address).is_none();
                directory.record_sighting(sighting);
                drop(directory);
                if new {
                    self.shared.wake.notify_one();
                }
            }
            DiscoveryEvent::Withdrawn { address, provider } => {
                self.shared
                    .directory
                    .write()
                    .await
                    .withdraw_sighting(&address, provider);
            }
            DiscoveryEvent::ProviderFailed { provider, message } => {
                debug!(?provider, "discovery provider failed: {message}");
            }
        }
    }

    async fn run_round(&self) -> RoundReport {
        let _round = self.shared.round.lock().await;
        let local_duplicate = matches!(
            *self.shared.local_status.read().await,
            LocalIdentityStatus::DuplicateMachineIdentity { .. }
        );
        let candidates = self
            .shared
            .directory
            .read()
            .await
            .probe_candidates(Utc::now());
        let first = self.probe_all(candidates.clone()).await;
        let mut report = RoundReport {
            probed: candidates.len(),
            answered: first.answers.len(),
            ..RoundReport::default()
        };
        let duplicates = self.shared.directory.read().await.duplicates();
        let mut known_duplicates = duplicates;
        if local_duplicate {
            known_duplicates.insert(self.shared.local.identity.machine);
        }
        let suspects = identity::suspects(
            &first.answers,
            &self.shared.local.identity,
            &known_duplicates,
        );
        if !suspects.is_empty() {
            report.suspects = suspects.iter().copied().collect();
            tokio::time::sleep(self.shared.timings.recheck_delay).await;
            let recheck = if local_duplicate {
                candidates.clone()
            } else {
                identity::recheck_addresses(&first.answers, &suspects)
                    .into_iter()
                    .collect()
            };
            let second = self.probe_all(recheck).await;
            report.duplicates = self
                .decide(&suspects, &first, &second, local_duplicate)
                .await;
        }
        self.shared.directory.write().await.prune(Utc::now());
        self.persist().await;
        report
    }

    async fn decide(
        &self,
        suspects: &BTreeSet<MachineId>,
        first: &ProbeSweep,
        second: &ProbeSweep,
        local_duplicate: bool,
    ) -> Vec<MachineId> {
        let local = self.shared.local.identity;
        let now = Utc::now();
        let mut duplicates = Vec::new();
        for machine in suspects {
            let verdict = identity::confirm(*machine, &first.answers, &second.answers, &local);
            if let IdentityVerdict::Duplicate { boots } = &verdict {
                duplicates.push(*machine);
                warn!(%machine, ?boots, "duplicate live machine identity");
            }
            if *machine == local.machine {
                if local_duplicate {
                    self.apply_local_recovery(first, second, now).await;
                } else {
                    self.apply_local_verdict(verdict, now).await;
                }
                continue;
            }
            self.shared
                .directory
                .write()
                .await
                .apply_verdict(*machine, &verdict, now);
        }
        duplicates
    }

    async fn apply_local_verdict(&self, verdict: IdentityVerdict, now: DateTime<Utc>) {
        let IdentityVerdict::Duplicate { boots } = verdict else {
            return;
        };
        self.shared.local_recovery.lock().await.reset();
        error!(
            machine = %self.shared.local.identity.machine,
            "another live daemon claims this machine UUID; give the copied installation a fresh state directory"
        );
        *self.shared.local_status.write().await = LocalIdentityStatus::DuplicateMachineIdentity {
            boots,
            detected_at: now,
        };
    }

    async fn apply_local_recovery(
        &self,
        first: &ProbeSweep,
        second: &ProbeSweep,
        now: DateTime<Utc>,
    ) {
        let verdict = self.shared.local_recovery.lock().await.observe(
            first,
            second,
            &self.shared.local.identity,
        );
        match verdict {
            identity::LocalRecoveryVerdict::Duplicate { boots } => {
                self.apply_local_verdict(IdentityVerdict::Duplicate { boots }, now)
                    .await;
            }
            identity::LocalRecoveryVerdict::Inconclusive => {}
            identity::LocalRecoveryVerdict::Recovered => {
                *self.shared.local_status.write().await = LocalIdentityStatus::Consistent;
                info!(
                    machine = %self.shared.local.identity.machine,
                    "duplicate local machine identity cleared after repeated probe absence"
                );
            }
        }
    }

    /// Probe addresses concurrently, record every result, and return the
    /// answers and refusals
    async fn probe_all(&self, addresses: Vec<MachineAddress>) -> ProbeSweep {
        let limit = Arc::new(tokio::sync::Semaphore::new(
            self.shared.timings.probe_concurrency.max(1),
        ));
        let mut set = JoinSet::new();
        let directory = self.shared.directory.read().await;
        for address in addresses {
            let link = directory.link_at(&address);
            let client = self.shared.client;
            let protocol = self.shared.local.protocol;
            let limit = limit.clone();
            set.spawn(async move {
                // a closed semaphore only happens if this function panicked
                let _permit = limit.acquire_owned().await.ok();
                let result = probe(&client, &address, protocol).await;
                (address, link, result, Utc::now())
            });
        }
        drop(directory);
        let mut results = Vec::new();
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok(result) => results.push(result),
                Err(err) => warn!("probe task failed: {err}"),
            }
        }
        let mut directory = self.shared.directory.write().await;
        let mut sweep = ProbeSweep::default();
        for (address, link, result, at) in results {
            if directory.link_at(&address) != link || directory.binding(&address).is_none() {
                continue;
            }
            let err = match result {
                // the round saves once it settles
                Ok(probed) => {
                    if let Some(endpoint) = link {
                        self.observe_roster(endpoint, &probed);
                    }
                    directory.record_probe(&address, &probed, at);
                    sweep.answers.push(ProbeObservation {
                        address,
                        header: probed.header(),
                        observed_at: at,
                    });
                    continue;
                }
                Err(err) => err,
            };
            directory.record_probe_failure(&address, err.to_string(), at);
            if matches!(err, ProbeError::Transport(TransportError::Refused { .. })) {
                sweep.refused.push(address);
            }
        }
        sweep
    }

    async fn persist(&self) {
        let directory = self.shared.directory.read().await;
        if let Err(err) = directory.save(&self.shared.peers_path) {
            warn!(path = %self.shared.peers_path.display(), "save fleet peer directory: {err}");
        }
    }
}

/// Log the effective fleet setup once at start
pub fn log_start(local: &LocalMachine, listener: Option<SocketAddr>) {
    info!(
        machine = %local.identity.machine,
        boot = %local.identity.boot,
        name = %local.name,
        listener = listener.map(|addr| addr.to_string()).as_deref().unwrap_or("off"),
        "fleet enabled"
    );
}

#[cfg(test)]
mod tests {
    use super::{FleetHandle, LocalIdentityStatus, RuntimeTimings, Shared};
    use crate::fleet::advertisement::{Capabilities, MachineAdvertisement, MachineHeader};
    use crate::fleet::directory::{LocalMachine, PeerDirectory};
    use crate::fleet::http::ClusterClient;
    use crate::fleet::identity::{
        self, IdentityVerdict, LocalRecoveryVerdict, ProbeObservation, ProbeSweep,
    };
    use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
    use crate::machine::{BootId, MachineId, MachineName};
    use chrono::Utc;
    use std::collections::BTreeSet;
    use std::path::PathBuf;
    use std::sync::Arc;
    use tokio::sync::{Mutex, Notify, RwLock, broadcast};

    fn local() -> LocalMachine {
        LocalMachine {
            identity: crate::machine::LocalIdentity {
                machine: MachineId::new(),
                boot: BootId::new(),
            },
            name: MachineName::parse("main").unwrap(),
            protocol: SUPPORTED_PROTOCOLS,
        }
    }

    fn handle(local: LocalMachine) -> FleetHandle {
        let directory = PeerDirectory::new(local.clone());
        let advertisement = MachineAdvertisement {
            api_version: crate::domain::API_VERSION,
            machine: local.identity.machine,
            boot: local.identity.boot,
            name: local.name.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: local.protocol,
            capabilities: Capabilities {
                os: std::env::consts::OS.to_string(),
                arch: std::env::consts::ARCH.to_string(),
                agents: Vec::new(),
            },
            addresses: Vec::new(),
            dashboard_url: None,
            roster_digest: None,
            t3_environment: None,
        };
        FleetHandle {
            shared: Arc::new(Shared {
                local,
                advertisement,
                directory: RwLock::new(directory),
                local_status: RwLock::new(LocalIdentityStatus::Consistent),
                local_recovery: Mutex::new(identity::LocalDuplicateRecovery::default()),
                client: ClusterClient::default(),
                peers_path: PathBuf::new(),
                timings: RuntimeTimings::default(),
                wake: Notify::new(),
                roster_probes: broadcast::Sender::new(256),
                round: Mutex::new(()),
            }),
        }
    }

    fn observation(local: &LocalMachine, boot: BootId, address: &str) -> ProbeObservation {
        ProbeObservation {
            address: address.parse().unwrap(),
            header: MachineHeader {
                machine: local.identity.machine,
                boot,
                name: local.name.clone(),
                version: env!("CARGO_PKG_VERSION").to_string(),
                protocol: local.protocol,
            },
            observed_at: Utc::now(),
        }
    }

    #[tokio::test]
    async fn local_duplicate_recovers_and_blocks_again_on_reappearance() {
        let local = local();
        let handle = handle(local.clone());
        let foreign = BootId::new();
        let duplicate = identity::confirm(
            local.identity.machine,
            &[
                observation(&local, local.identity.boot, "http://10.0.0.1:7677"),
                observation(&local, foreign, "http://10.0.0.9:7677"),
            ],
            &[
                observation(&local, local.identity.boot, "http://10.0.0.1:7677"),
                observation(&local, foreign, "http://10.0.0.9:7677"),
            ],
            &local.identity,
        );
        assert_eq!(
            duplicate,
            IdentityVerdict::Duplicate {
                boots: BTreeSet::from([foreign])
            }
        );
        handle.apply_local_verdict(duplicate, Utc::now()).await;
        assert!(matches!(
            handle.local_identity_status().await,
            LocalIdentityStatus::DuplicateMachineIdentity { .. }
        ));

        // timed out probes are not evidence that the clone is gone
        let unanswered = &ProbeSweep::default();
        let now = Utc::now();
        for _ in 0..3 {
            handle
                .apply_local_recovery(unanswered, unanswered, now)
                .await;
        }
        assert!(matches!(
            handle.local_identity_status().await,
            LocalIdentityStatus::DuplicateMachineIdentity { .. }
        ));

        let clean = &ProbeSweep {
            answers: vec![observation(
                &local,
                local.identity.boot,
                "http://10.0.0.1:7677",
            )],
            refused: Vec::new(),
        };
        handle.apply_local_recovery(clean, clean, now).await;
        assert!(matches!(
            handle.local_identity_status().await,
            LocalIdentityStatus::DuplicateMachineIdentity { .. }
        ));

        handle.apply_local_recovery(clean, clean, now).await;
        assert_eq!(
            handle.local_identity_status().await,
            LocalIdentityStatus::Consistent
        );

        let clone = observation(&local, foreign, "http://10.0.0.9:7677");
        let reappeared = identity::confirm(
            local.identity.machine,
            std::slice::from_ref(&clone),
            std::slice::from_ref(&clone),
            &local.identity,
        );
        let IdentityVerdict::Duplicate { boots } = reappeared else {
            panic!("a reappearing live clone must remain blocked");
        };
        assert_eq!(boots, BTreeSet::from([foreign]));
        handle
            .apply_local_verdict(IdentityVerdict::Duplicate { boots }, now)
            .await;
        assert!(matches!(
            handle.local_identity_status().await,
            LocalIdentityStatus::DuplicateMachineIdentity { .. }
        ));
        assert_eq!(
            handle
                .shared
                .local_recovery
                .lock()
                .await
                .observe(clean, clean, &local.identity),
            LocalRecoveryVerdict::Inconclusive
        );
    }

    #[test]
    fn tombstoned_iroh_keeps_configured_http_and_excludes_forwarder() {
        use super::configured_addresses;
        use crate::config::Config;
        use crate::fleet::roster::{Roster, RosterState};
        use iroh::SecretKey;
        use std::collections::BTreeMap;

        let local = SecretKey::generate().public();
        let dual_peer = SecretKey::generate().public();
        let stray_peer = SecretKey::generate().public();
        let config = Config::parse(&format!(
            r#"
            [fleet]
            enabled = true

            [fleet.iroh]
            relays = "n0"

            [[fleet.machines]]
            address = "http://10.0.0.20:7677"
            iroh = "{dual_peer}"
            transports = ["iroh", "http"]
            "#
        ))
        .unwrap();
        let settings = config.fleet_settings().unwrap();
        let mut roster = Roster::default();
        let actor = MachineId::new();
        roster
            .edit(local, actor, dual_peer, RosterState::Removed)
            .unwrap();
        roster
            .edit(local, actor, stray_peer, RosterState::Removed)
            .unwrap();
        let forwarders = BTreeMap::from([
            (dual_peer, "http://127.0.0.1:41001".parse().unwrap()),
            (stray_peer, "http://127.0.0.1:41002".parse().unwrap()),
        ]);

        let (configured, link_only) = configured_addresses(settings, &forwarders, &roster);
        assert!(link_only.is_empty());
        assert_eq!(configured.len(), 1);
        assert_eq!(
            configured[0].address,
            "http://10.0.0.20:7677".parse().unwrap()
        );
        assert_eq!(configured[0].link, None);
        assert_eq!(configured[0].position, 1);

        roster
            .edit(
                local,
                actor,
                dual_peer,
                RosterState::Active { relay_url: None },
            )
            .unwrap();
        let (restored, link_only) = configured_addresses(settings, &forwarders, &roster);
        assert!(link_only.is_empty());
        assert_eq!(restored.len(), 2);
        assert_eq!(restored[0].address, forwarders[&dual_peer]);
        assert_eq!(restored[0].link, Some(dual_peer));
        assert_eq!(restored[1].address, configured[0].address);
    }
}
