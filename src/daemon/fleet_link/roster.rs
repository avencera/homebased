//! Apply durable membership locally and exchange it only over peer forwarders

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;

use iroh::{EndpointAddr, EndpointId};
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::{debug, warn};

use super::{Allowed, FLEET_REDIAL, FleetLink, Grant};
use crate::config::{FleetMachine, FleetSettings};
use crate::daemon::AppState;
use crate::error::AppError;
use crate::fleet::address::MachineAddress;
use crate::fleet::http::ClusterClient;
use crate::fleet::iroh::LinkAddr;
use crate::fleet::roster::{Roster, RosterState, SaveOutcome};
use crate::home::Home;
use crate::machine::MachineId;

pub(crate) const SYNC_PATH: &str = "/v1/fleet/roster/sync";

pub(super) struct Membership {
    settings: FleetSettings,
    // one task owns roster and pool membership so the daemon holds no lock
    commands: mpsc::UnboundedSender<MembershipCmd>,
}

struct MembershipState {
    roster: Roster,
    pool: BTreeSet<EndpointId>,
    dir_sync_pending: bool,
}

enum MembershipCmd {
    Snapshot {
        reply: oneshot::Sender<Roster>,
    },
    GrantPool {
        link: FleetLink,
        endpoint: EndpointId,
        machine: MachineId,
        reply: oneshot::Sender<Result<(), AppError>>,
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
            MembershipCmd::GrantPool {
                link,
                endpoint,
                machine,
                reply,
            } => {
                let result = if link.grant_of(endpoint) == Some(Grant::Peer) {
                    Err(AppError::Permission {
                        message: "a permanent peer cannot join a pool".into(),
                    })
                } else {
                    current.pool.insert(endpoint);
                    link.grant(endpoint, Grant::PoolMember { machine });
                    Ok(())
                };
                let _ = reply.send(result);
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
                        next.merge(link.id(), remote)?;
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
    apply_roster_change_with(
        link,
        state,
        settings,
        current,
        change,
        Roster::save,
        |path| Roster::sync_parent_dir(path).map_err(Into::into),
    )
    .await
}

async fn apply_roster_change_with(
    link: &FleetLink,
    state: &AppState,
    settings: &FleetSettings,
    current: &mut MembershipState,
    change: impl FnOnce(&mut Roster, &BTreeSet<EndpointId>) -> Result<(), AppError>,
    save: impl FnOnce(&Roster, &Path) -> Result<SaveOutcome, AppError>,
    sync_dir: impl FnOnce(&Path) -> Result<(), AppError>,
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
            current.dir_sync_pending = true;
            return Err(err);
        }
        current.dir_sync_pending = false;
    } else if current.dir_sync_pending {
        sync_dir(&state.home.fleet_roster_path())?;
        current.dir_sync_pending = false;
    }
    Ok(next)
}

impl FleetLink {
    pub(crate) async fn allow_fleet(
        &self,
        home: &Home,
        actor: MachineId,
        settings: &FleetSettings,
        pool: BTreeSet<EndpointId>,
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
                dir_sync_pending: false,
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

    pub(crate) async fn grant_pool_member(
        &self,
        endpoint: EndpointId,
        machine: MachineId,
    ) -> Result<(), AppError> {
        if let Some(membership) = self.0.roster.get() {
            let (reply, rx) = oneshot::channel();
            membership
                .commands
                .send(MembershipCmd::GrantPool {
                    link: self.clone(),
                    endpoint,
                    machine,
                    reply,
                })
                .map_err(|_| Self::stopped())?;
            return rx.await.map_err(|_| Self::stopped())?;
        }
        self.grant(endpoint, Grant::PoolMember { machine });
        Ok(())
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
            dir_sync_pending: false,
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
            |_| Ok(()),
        )
        .await;
        assert!(pre_err.is_err());
        assert_eq!(link.grant_of(peer_a), Some(Grant::Peer));
        assert!(!current.roster.removed(peer_a));
        assert!(!current.dir_sync_pending);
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
            |_| Ok(()),
        )
        .await;
        assert!(post_err.is_err());
        assert_eq!(link.grant_of(peer_a), None);
        assert!(current.roster.removed(peer_a));
        assert!(current.dir_sync_pending);
        assert!(
            Roster::load(&base.home.fleet_roster_path())
                .unwrap()
                .removed(peer_a)
        );

        // retrying the same roster must not report success until the pending dir sync succeeds
        let same_roster = current.roster.clone();
        let retry_err = apply_roster_change_with(
            &link,
            &base,
            &settings,
            &mut current,
            |next, _| next.merge(link.id(), same_roster.clone()),
            Roster::save,
            |_| Err(io::Error::other("dir sync still failing").into()),
        )
        .await;
        assert!(retry_err.is_err());
        assert!(current.dir_sync_pending);

        let retry_ok = apply_roster_change_with(
            &link,
            &base,
            &settings,
            &mut current,
            |next, _| next.merge(link.id(), same_roster.clone()),
            Roster::save,
            |path| Roster::sync_parent_dir(path).map_err(Into::into),
        )
        .await;
        assert!(retry_ok.is_ok());
        assert!(!current.dir_sync_pending);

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
