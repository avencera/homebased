//! Apply durable membership locally and exchange it only over peer forwarders

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use iroh::{EndpointAddr, EndpointId};
use tokio::sync::{Mutex, broadcast};
use tracing::{debug, warn};

use super::{Allowed, FLEET_REDIAL, FleetLink, Grant};
use crate::config::{FleetMachine, FleetSettings};
use crate::daemon::AppState;
use crate::error::AppError;
use crate::fleet::address::MachineAddress;
use crate::fleet::http::ClusterClient;
use crate::fleet::iroh::LinkAddr;
use crate::fleet::roster::{Roster, RosterState};
use crate::home::Home;
use crate::machine::MachineId;

pub(crate) const SYNC_PATH: &str = "/v1/fleet/roster/sync";

pub(super) struct Membership {
    settings: FleetSettings,
    // pool admission and roster changes must agree on who owns an endpoint
    current: Mutex<MembershipState>,
}

struct MembershipState {
    roster: Roster,
    pool: BTreeSet<EndpointId>,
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
        let forwarders = self
            .reconcile_roster(home, settings, &roster, &pool)
            .await?;
        let membership = Membership {
            settings: settings.clone(),
            current: Mutex::new(MembershipState {
                roster: roster.clone(),
                pool,
            }),
        };
        self.0
            .roster
            .set(membership)
            .map_err(|_| AppError::Internal {
                message: "fleet roster already started".into(),
            })?;
        Ok((roster, forwarders))
    }

    async fn reconcile_roster(
        &self,
        home: &Home,
        settings: &FleetSettings,
        roster: &Roster,
        pool: &BTreeSet<EndpointId>,
    ) -> Result<BTreeMap<EndpointId, MachineAddress>, AppError> {
        let active: BTreeSet<_> = roster.peers(self.id()).map(|(id, _)| id).collect();
        // extra inbound grants stay local and never start a dialer
        let inbound = settings
            .iroh
            .iter()
            .flat_map(|config| config.peers.iter().copied())
            .filter(|&id| id != self.id() && !pool.contains(&id) && !roster.removed(id));
        let wanted: BTreeSet<_> = active.iter().copied().chain(inbound).collect();
        // prepare listeners before committing, so a bind or save error leaves
        // the previous grants and durable roster intact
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
        roster.save(&home.fleet_roster_path())?;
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
        Ok(forwarders)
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

    pub(crate) async fn grant_pool_member(
        &self,
        endpoint: EndpointId,
        machine: MachineId,
    ) -> Result<(), AppError> {
        if let Some(membership) = self.0.roster.get() {
            let mut current = membership.current.lock().await;
            if self.grant_of(endpoint) == Some(Grant::Peer) {
                return Err(AppError::Permission {
                    message: "a permanent peer cannot join a pool".into(),
                });
            }
            current.pool.insert(endpoint);
        }
        self.grant(endpoint, Grant::PoolMember { machine });
        Ok(())
    }

    pub(crate) async fn roster(&self) -> Result<Roster, AppError> {
        Ok(self.membership()?.current.lock().await.roster.clone())
    }

    async fn update_roster(
        &self,
        state: &AppState,
        change: impl FnOnce(&mut Roster, &BTreeSet<EndpointId>) -> Result<(), AppError>,
    ) -> Result<Roster, AppError> {
        let membership = self.membership()?;
        let mut current = membership.current.lock().await;
        let mut next = current.roster.clone();
        change(&mut next, &current.pool)?;
        if next != current.roster {
            let forwarders = self
                .reconcile_roster(&state.home, &membership.settings, &next, &current.pool)
                .await?;
            if let Some(fleet) = state.fleet.handle() {
                fleet
                    .reconcile_links(&membership.settings, &forwarders, &next)
                    .await;
            }
            self.dial_fleet(state, &next);
            current.roster = next.clone();
        }
        Ok(next)
    }

    pub(crate) async fn edit_roster(
        &self,
        state: &AppState,
        endpoint: EndpointId,
        entry: RosterState,
    ) -> Result<(), AppError> {
        self.update_roster(state, |next, pool| {
            if pool.contains(&endpoint) {
                return Err(AppError::Usage {
                    message: "pool membership is managed by the pool".into(),
                });
            }
            next.edit(self.id(), state.machine.identity.machine, endpoint, entry)
        })
        .await?;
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
        self.update_roster(state, |next, pool| {
            if self.grant_of(from) != Some(Grant::Peer) {
                return Err(AppError::Permission {
                    message: "roster sync requires a permanent peer".into(),
                });
            }
            next.merge(self.id(), remote);
            next.exclude_pool_members(self.id(), state.machine.identity.machine, pool)
        })
        .await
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
