//! Apply durable membership locally and exchange it only over peer forwarders

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iroh::{EndpointAddr, EndpointId};
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::{debug, warn};

use super::{AbortOnDrop, Allowed, FLEET_REDIAL, FleetLink, Grant};
use crate::config::{FleetMachine, FleetSettings};
use crate::daemon::AppState;
use crate::daemon::keyed_locks::KeyedGuard;
use crate::daemon::pools;
use crate::error::AppError;
use crate::fleet::address::MachineAddress;
use crate::fleet::http::ClusterClient;
use crate::fleet::iroh::LinkAddr;
use crate::fleet::roster::{Roster, RosterState, SaveOutcome};
use crate::fleet::runtime::FleetHandle;
use crate::home::Home;
use crate::machine::MachineId;
use crate::pool::JoinedMachine;

pub(crate) const SYNC_PATH: &str = "/v1/fleet/roster/sync";

pub(super) struct Membership {
    settings: FleetSettings,
    // one task owns roster and pool membership so the daemon holds no lock
    commands: mpsc::UnboundedSender<MembershipCmd>,
}

type SyncDir = Arc<dyn Fn(&Path) -> std::io::Result<()> + Send + Sync>;

struct MembershipState {
    roster: Roster,
    pool: BTreeSet<EndpointId>,
    dir_sync_pending: Option<PathBuf>,
    sync_dir: SyncDir,
}

impl MembershipState {
    fn sync_pending(&mut self) -> Result<(), AppError> {
        if let Some(path) = &self.dir_sync_pending {
            (self.sync_dir)(path)?;
            self.dir_sync_pending = None;
        }
        Ok(())
    }
}

enum MembershipCmd {
    Snapshot {
        reply: oneshot::Sender<Roster>,
    },
    SyncPending {
        reply: oneshot::Sender<Result<(), AppError>>,
    },
    ReservePool {
        link: FleetLink,
        endpoint: EndpointId,
        fleet: Option<FleetHandle>,
        reply: oneshot::Sender<Result<oneshot::Sender<PoolRoute>, AppError>>,
    },
    Edit {
        link: FleetLink,
        state: AppState,
        endpoint: EndpointId,
        entry: RosterState,
        reply: oneshot::Sender<Result<Roster, AppError>>,
    },
    Merge {
        link: FleetLink,
        state: AppState,
        from: EndpointId,
        remote: Roster,
        reply: oneshot::Sender<Result<Roster, AppError>>,
    },
}

async fn run_membership(
    settings: FleetSettings,
    mut current: MembershipState,
    mut rx: mpsc::UnboundedReceiver<MembershipCmd>,
) {
    while let Some(cmd) = rx.recv().await {
        match cmd {
            MembershipCmd::Snapshot { reply } => {
                let _ = reply.send(current.roster.clone());
            }
            MembershipCmd::SyncPending { reply } => {
                let _ = reply.send(current.sync_pending());
            }
            MembershipCmd::ReservePool {
                link,
                endpoint,
                fleet,
                reply,
            } => {
                if reply.is_closed() {
                    continue;
                }
                if link.grant_of(endpoint).is_some() || current.pool.contains(&endpoint) {
                    let _ = reply.send(Err(AppError::Permission {
                        message: "endpoint already belongs to a peer or pool".into(),
                    }));
                    continue;
                }
                // keep roster edits behind the actual store outcome. A dropped
                // request or rejected write closes the channel without a grant
                let (commit, saved) = oneshot::channel();
                if reply.send(Ok(commit)).is_ok()
                    && let Ok(route) = saved.await
                {
                    current.pool.insert(endpoint);
                    route.register(fleet).await;
                }
            }
            MembershipCmd::Edit {
                link,
                state,
                endpoint,
                entry,
                reply,
            } => {
                let result =
                    apply_roster_change(&link, &state, &settings, &mut current, |next, pool| {
                        if pool.contains(&endpoint) {
                            return Err(AppError::Usage {
                                message: "pool membership is managed by the pool".into(),
                            });
                        }
                        next.edit(link.id(), state.machine.identity.machine, endpoint, entry)
                    })
                    .await;
                let _ = reply.send(result);
            }
            MembershipCmd::Merge {
                link,
                state,
                from,
                remote,
                reply,
            } => {
                let result =
                    apply_roster_change(&link, &state, &settings, &mut current, |next, pool| {
                        if link.grant_of(from) != Some(Grant::Peer) {
                            return Err(AppError::Permission {
                                message: "roster sync requires a permanent peer".into(),
                            });
                        }
                        next.merge(link.id(), remote);
                        next.exclude_pool_members(link.id(), state.machine.identity.machine, pool)
                    })
                    .await;
                let _ = reply.send(result);
            }
        }
    }
}

async fn apply_roster_change(
    link: &FleetLink,
    state: &AppState,
    settings: &FleetSettings,
    current: &mut MembershipState,
    change: impl FnOnce(&mut Roster, &BTreeSet<EndpointId>) -> Result<(), AppError>,
) -> Result<Roster, AppError> {
    let sync_dir = Arc::clone(&current.sync_dir);
    apply_roster_change_with(link, state, settings, current, change, |roster, path| {
        roster.save_with_dir_sync(path, &*sync_dir)
    })
    .await
}

async fn apply_roster_change_with(
    link: &FleetLink,
    state: &AppState,
    settings: &FleetSettings,
    current: &mut MembershipState,
    change: impl FnOnce(&mut Roster, &BTreeSet<EndpointId>) -> Result<(), AppError>,
    save: impl FnOnce(&Roster, &Path) -> Result<SaveOutcome, AppError>,
) -> Result<Roster, AppError> {
    let mut next = current.roster.clone();
    change(&mut next, &current.pool)?;
    if next != current.roster {
        let (forwarders, sync_err) = link
            .reconcile_roster_with(&state.home, settings, &next, &current.pool, save)
            .await?;
        if let Some(fleet) = state.fleet.handle() {
            fleet.reconcile_links(settings, &forwarders, &next).await;
        }
        link.dial_fleet(state, &next);
        current.roster = next.clone();
        if let Some(err) = sync_err {
            current.dir_sync_pending = Some(state.home.fleet_roster_path());
            return Err(err);
        }
        current.dir_sync_pending = None;
    } else {
        current.sync_pending()?;
    }
    Ok(next)
}

// release takes this same key before removing the route, even if the caller
// timed out and the store finished the join on its own
struct PoolRoute {
    address: MachineAddress,
    _guard: KeyedGuard<EndpointId>,
}

impl PoolRoute {
    async fn register(self, fleet: Option<FleetHandle>) {
        if let Some(fleet) = fleet {
            fleet.add_explicit(self.address).await;
        }
    }
}

/// A reserved endpoint and listener with no access until the join is stored
#[must_use]
pub(crate) struct PoolAdmission {
    link: FleetLink,
    endpoint: EndpointId,
    guard: KeyedGuard<EndpointId>,
    commit: oneshot::Sender<PoolRoute>,
    machine: MachineId,
    forwarder: (MachineAddress, AbortOnDrop),
}

impl PoolAdmission {
    pub(crate) fn address(&self) -> &MachineAddress {
        &self.forwarder.0
    }

    pub(crate) fn commit(self) {
        let address = self.address().clone();
        let mut member = Allowed::new(Grant::PoolMember {
            machine: self.machine,
        });
        member.forwarder = Some(self.forwarder);
        self.link.0.allowed.send_modify(|allowed| {
            allowed.insert(self.endpoint, member);
        });
        let _ = self.commit.send(PoolRoute {
            address,
            _guard: self.guard,
        });
    }
}

impl FleetLink {
    pub(crate) async fn allow_fleet(
        &self,
        home: &Home,
        actor: MachineId,
        settings: &FleetSettings,
        pool: BTreeSet<EndpointId>,
    ) -> Result<(Roster, BTreeMap<EndpointId, MachineAddress>), AppError> {
        self.allow_fleet_with_sync(home, actor, settings, pool, Roster::sync_parent_dir)
            .await
    }

    pub(super) async fn allow_fleet_with_sync(
        &self,
        home: &Home,
        actor: MachineId,
        settings: &FleetSettings,
        pool: BTreeSet<EndpointId>,
        sync_dir: impl Fn(&Path) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Result<(Roster, BTreeMap<EndpointId, MachineAddress>), AppError> {
        let path = home.fleet_roster_path();
        let mut roster = Roster::load(&path)?;
        for link in settings.machines.iter().filter_map(FleetMachine::iroh) {
            if link.id != self.id() {
                roster.seed(actor, link);
            }
        }
        roster.exclude_pool_members(self.id(), actor, &pool)?;
        let (forwarders, sync_err) = self
            .reconcile_roster_with(home, settings, &roster, &pool, Roster::save)
            .await?;
        if let Some(err) = sync_err {
            return Err(err);
        }
        let (commands, rx) = mpsc::unbounded_channel();
        let membership = Membership {
            settings: settings.clone(),
            commands,
        };
        self.0
            .roster
            .set(membership)
            .map_err(|_| AppError::Internal {
                message: "fleet roster already started".into(),
            })?;
        tokio::spawn(run_membership(
            settings.clone(),
            MembershipState {
                roster: roster.clone(),
                pool,
                dir_sync_pending: None,
                sync_dir: Arc::new(sync_dir),
            },
            rx,
        ));
        Ok((roster, forwarders))
    }

    async fn reconcile_roster_with(
        &self,
        home: &Home,
        settings: &FleetSettings,
        roster: &Roster,
        pool: &BTreeSet<EndpointId>,
        save: impl FnOnce(&Roster, &Path) -> Result<SaveOutcome, AppError>,
    ) -> Result<(BTreeMap<EndpointId, MachineAddress>, Option<AppError>), AppError> {
        let active: BTreeSet<_> = roster.peers(self.id()).map(|(id, _)| id).collect();
        // extra inbound grants stay local and never start a dialer
        let inbound = settings
            .iroh
            .iter()
            .flat_map(|config| config.peers.iter().copied())
            .filter(|&id| id != self.id() && !pool.contains(&id) && !roster.removed(id));
        let wanted: BTreeSet<_> = active.iter().copied().chain(inbound).collect();
        // prepare listeners before committing, so a bind or pre-rename save error
        // leaves the previous grants and durable roster intact
        let mut prepared = BTreeMap::new();
        for &id in &wanted {
            if self.grant_of(id).is_none() {
                let mut peer = Allowed::new(Grant::Peer);
                peer.forwarder = Some(
                    self.bind_forwarder(id, SocketAddr::from(([127, 0, 0, 1], 0)))
                        .await?,
                );
                prepared.insert(id, peer);
            }
        }
        let sync_err = match save(roster, &home.fleet_roster_path())? {
            SaveOutcome::Synced => None,
            // rename already replaced the file on disk, so grants and memory must follow
            SaveOutcome::ReplacedWithoutDirSync(err) => Some(err),
        };
        let mut forwarders = BTreeMap::new();
        self.0.allowed.send_modify(|allowed| {
            allowed.retain(|id, peer| peer.grant != Grant::Peer || wanted.contains(id));
            for (id, peer) in prepared {
                allowed.entry(id).or_insert(peer);
            }
            for id in active {
                if let Some(peer) = allowed.get(&id)
                    && peer.grant == Grant::Peer
                    && let Some((address, _)) = &peer.forwarder
                {
                    forwarders.insert(id, address.clone());
                }
            }
        });
        Ok((forwarders, sync_err))
    }

    pub(crate) fn dial_fleet(&self, state: &AppState, roster: &Roster) {
        let Some(membership) = self.0.roster.get() else {
            return;
        };
        for (id, relay) in roster.peers(self.id()) {
            if self.grant_of(id) != Some(Grant::Peer) {
                continue;
            }
            // a winning remote seed may lack the relay this installation needs
            let mut target = membership
                .settings
                .machines
                .iter()
                .filter_map(FleetMachine::iroh)
                .find(|peer| peer.id == id)
                .map_or_else(|| EndpointAddr::new(id), LinkAddr::endpoint_addr);
            if let Some(relay) = relay {
                target = target.with_relay_url(relay.clone());
            }
            self.dial(state, target, FLEET_REDIAL);
        }
    }

    fn membership(&self) -> Result<&Membership, AppError> {
        self.0.roster.get().ok_or_else(|| AppError::Usage {
            message: "permanent iroh fleet is disabled".into(),
        })
    }

    fn stopped() -> AppError {
        AppError::Internal {
            message: "fleet roster worker stopped".into(),
        }
    }

    pub(crate) async fn admit_member(
        &self,
        state: &AppState,
        endpoint: EndpointId,
        machine: MachineId,
    ) -> Result<PoolAdmission, AppError> {
        let guard = state.locks.pool_endpoints.lock(endpoint).await;
        let commit = if let Some(membership) = self.0.roster.get() {
            let (reply, rx) = oneshot::channel();
            membership
                .commands
                .send(MembershipCmd::ReservePool {
                    link: self.clone(),
                    endpoint,
                    fleet: state.fleet.handle().cloned(),
                    reply,
                })
                .map_err(|_| Self::stopped())?;
            rx.await.map_err(|_| Self::stopped())??
        } else {
            // without a roster worker, the store owns the reservations across restarts
            if self.grant_of(endpoint).is_some()
                || pools::member_endpoints(&state.store)
                    .await?
                    .contains(&endpoint)
            {
                return Err(AppError::Permission {
                    message: "endpoint already belongs to a peer or pool".into(),
                });
            }
            let fleet = state.fleet.handle().cloned();
            let (commit, saved) = oneshot::channel::<PoolRoute>();
            tokio::spawn(async move {
                if let Ok(route) = saved.await {
                    route.register(fleet).await;
                }
            });
            commit
        };
        let forwarder = self
            .bind_forwarder(endpoint, SocketAddr::from(([127, 0, 0, 1], 0)))
            .await?;
        Ok(PoolAdmission {
            link: self.clone(),
            endpoint,
            guard,
            commit,
            machine,
            forwarder,
        })
    }

    pub(crate) fn allows_member(&self, joined: &JoinedMachine) -> bool {
        self.grant_of(joined.endpoint)
            == Some(Grant::PoolMember {
                machine: joined.machine,
            })
    }

    /// Restore access for an already stored member reserved at startup
    pub(crate) async fn restore_pool_member(
        &self,
        joined: &JoinedMachine,
    ) -> Result<MachineAddress, AppError> {
        let grant = Grant::PoolMember {
            machine: joined.machine,
        };
        if self
            .grant_of(joined.endpoint)
            .is_some_and(|current| current != grant)
        {
            return Err(AppError::Permission {
                message: "endpoint already belongs to a peer or pool".into(),
            });
        }
        self.grant(joined.endpoint, grant);
        self.forward_to(joined.endpoint, SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
    }

    pub(crate) async fn sync_pending_removal(&self) -> Result<(), AppError> {
        let Some(membership) = self.0.roster.get() else {
            return Ok(());
        };
        let (reply, rx) = oneshot::channel();
        membership
            .commands
            .send(MembershipCmd::SyncPending { reply })
            .map_err(|_| Self::stopped())?;
        rx.await.map_err(|_| Self::stopped())?
    }

    pub(crate) async fn roster(&self) -> Result<Roster, AppError> {
        let (reply, rx) = oneshot::channel();
        self.membership()?
            .commands
            .send(MembershipCmd::Snapshot { reply })
            .map_err(|_| Self::stopped())?;
        rx.await.map_err(|_| Self::stopped())
    }

    pub(crate) async fn edit_roster(
        &self,
        state: &AppState,
        endpoint: EndpointId,
        entry: RosterState,
    ) -> Result<(), AppError> {
        let (reply, rx) = oneshot::channel();
        self.membership()?
            .commands
            .send(MembershipCmd::Edit {
                link: self.clone(),
                state: state.clone(),
                endpoint,
                entry,
                reply,
            })
            .map_err(|_| Self::stopped())?;
        rx.await.map_err(|_| Self::stopped())??;
        let connected: Vec<_> = self
            .0
            .allowed
            .borrow()
            .iter()
            .filter_map(|(&id, peer)| {
                (peer.grant == Grant::Peer && peer.connection.is_some()).then_some(id)
            })
            .collect();
        for id in connected {
            self.probe_peer(state, id);
        }
        Ok(())
    }

    pub(crate) async fn merge_roster(
        &self,
        state: &AppState,
        from: EndpointId,
        remote: Roster,
    ) -> Result<Roster, AppError> {
        let (reply, rx) = oneshot::channel();
        self.membership()?
            .commands
            .send(MembershipCmd::Merge {
                link: self.clone(),
                state: state.clone(),
                from,
                remote,
                reply,
            })
            .map_err(|_| Self::stopped())?;
        rx.await.map_err(|_| Self::stopped())?
    }

    pub(super) fn probe_peer(&self, state: &AppState, endpoint: EndpointId) {
        let Some(fleet) = state.fleet.handle().cloned() else {
            return;
        };
        let Some(address) = self.forwarder_address(endpoint) else {
            return;
        };
        if self.0.roster.get().is_some() {
            tokio::spawn(async move {
                fleet.probe_link(endpoint, &address).await;
            });
        }
    }

    // only use a connected peer forwarder, never an address supplied
    // by a peer, discovery provider or CLI
    pub(crate) async fn sync_probes(
        &self,
        state: AppState,
        mut probes: broadcast::Receiver<(EndpointId, [u8; 16])>,
    ) {
        let mut shutdown = state.shutdown.clone();
        loop {
            let (endpoint, digest) = tokio::select! {
                _ = shutdown.wait_for(|requested| *requested) => return,
                result = probes.recv() => match result {
                    Ok(probe) => probe,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            };
            let Ok(roster) = self.roster().await else {
                continue;
            };
            if roster.digest() == digest {
                continue;
            }
            let Some(address) = self
                .0
                .allowed
                .borrow()
                .get(&endpoint)
                .filter(|peer| peer.grant == Grant::Peer && peer.connection.is_some())
                .and_then(|peer| peer.forwarder.as_ref().map(|(addr, _)| addr.clone()))
            else {
                continue;
            };
            let (link, state) = (self.clone(), state.clone());
            tokio::spawn(async move {
                let response = match ClusterClient::default()
                    .post_json(&address, SYNC_PATH, &roster)
                    .await
                {
                    Ok(response) if response.status.is_success() => response,
                    result => {
                        debug!(%endpoint, "fleet roster sync failed: {:?}", result.map(|response| response.status));
                        return;
                    }
                };
                match serde_json::from_slice(&response.body) {
                    Ok(remote) => {
                        if let Err(err) = link.merge_roster(&state, endpoint, remote).await {
                            warn!(%endpoint, "merge fleet roster: {err}");
                        }
                    }
                    Err(err) => warn!(%endpoint, "invalid fleet roster: {err}"),
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use iroh::SecretKey;
    use tempfile::tempdir;

    use super::*;
    use crate::config::{Config, IrohConfig};
    use crate::fleet::iroh::LinkRelays;

    #[tokio::test]
    async fn post_rename_dir_sync_error_still_revokes_grants_and_updates_memory() {
        let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempdir().unwrap();
        let (base, _shutdown, supervisor) = super::super::tests::test_state(dir.path()).await;
        let config = IrohConfig {
            port: 0,
            peers: Default::default(),
            relays: LinkRelays::Disabled,
        };
        let link = FleetLink::start(&base.home, &config, false).await.unwrap();
        let settings = Config::parse("[fleet]\nenabled=true\n[fleet.iroh]\nrelays='disabled'\n")
            .unwrap()
            .fleet_settings()
            .unwrap()
            .clone();
        let peer_a = SecretKey::generate().public();
        let peer_b = SecretKey::generate().public();
        let actor = base.machine.identity.machine;
        let mut current = MembershipState {
            roster: Roster::default(),
            pool: BTreeSet::new(),
            dir_sync_pending: None,
            sync_dir: Arc::new(Roster::sync_parent_dir),
        };

        // seed peer_a cleanly so it holds a live Grant::Peer
        apply_roster_change(&link, &base, &settings, &mut current, |next, _| {
            next.edit(
                link.id(),
                actor,
                peer_a,
                RosterState::Active { relay_url: None },
            )
        })
        .await
        .unwrap();
        assert_eq!(link.grant_of(peer_a), Some(Grant::Peer));

        // a pre-rename save failure leaves grants, memory, and disk unchanged
        let pre_err = apply_roster_change_with(
            &link,
            &base,
            &settings,
            &mut current,
            |next, _| next.edit(link.id(), actor, peer_a, RosterState::Removed),
            |_, _| Err(io::Error::other("rename failed").into()),
        )
        .await;
        assert!(pre_err.is_err());
        assert_eq!(link.grant_of(peer_a), Some(Grant::Peer));
        assert!(!current.roster.removed(peer_a));
        assert!(current.dir_sync_pending.is_none());
        assert!(
            !Roster::load(&base.home.fleet_roster_path())
                .unwrap()
                .removed(peer_a)
        );

        // a post-rename directory sync failure returns Err yet revokes live access
        // and updates memory to match disk
        let post_err = apply_roster_change_with(
            &link,
            &base,
            &settings,
            &mut current,
            |next, _| next.edit(link.id(), actor, peer_a, RosterState::Removed),
            |roster, path| {
                roster.save_with_dir_sync(path, |_| Err(io::Error::other("dir sync failed")))
            },
        )
        .await;
        assert!(post_err.is_err());
        assert_eq!(link.grant_of(peer_a), None);
        assert!(current.roster.removed(peer_a));
        assert!(current.dir_sync_pending.is_some());
        assert!(
            Roster::load(&base.home.fleet_roster_path())
                .unwrap()
                .removed(peer_a)
        );

        // retrying the same roster must not report success until the pending dir sync succeeds
        let same_roster = current.roster.clone();
        current.sync_dir = Arc::new(|_| Err(io::Error::other("dir sync still failing")));
        let retry_err = apply_roster_change(&link, &base, &settings, &mut current, |next, _| {
            next.merge(link.id(), same_roster.clone());
            Ok(())
        })
        .await;
        assert!(retry_err.is_err());
        assert!(current.dir_sync_pending.is_some());

        current.sync_dir = Arc::new(Roster::sync_parent_dir);
        let retry_ok = apply_roster_change(&link, &base, &settings, &mut current, |next, _| {
            next.merge(link.id(), same_roster.clone());
            Ok(())
        })
        .await;
        assert!(retry_ok.is_ok());
        assert!(current.dir_sync_pending.is_none());

        // a later edit must not resurrect peer_a from stale memory
        apply_roster_change(&link, &base, &settings, &mut current, |next, _| {
            next.edit(
                link.id(),
                actor,
                peer_b,
                RosterState::Active { relay_url: None },
            )
        })
        .await
        .unwrap();
        assert_eq!(link.grant_of(peer_a), None);
        assert_eq!(link.grant_of(peer_b), Some(Grant::Peer));
        assert!(current.roster.removed(peer_a));
        assert!(
            Roster::load(&base.home.fleet_roster_path())
                .unwrap()
                .removed(peer_a)
        );

        link.close().await;
        base.supervisor.stop(None);
        supervisor.await.unwrap();
    }
}
