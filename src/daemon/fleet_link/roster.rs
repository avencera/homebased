//! Apply durable membership locally and exchange it only over peer forwarders

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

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
use crate::fleet::roster::{Roster, RosterState};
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
    let mut next = current.roster.clone();
    change(&mut next, &current.pool)?;
    if next != current.roster {
        let forwarders = link
            .reconcile_roster(&state.home, settings, &next, &current.pool)
            .await?;
        if let Some(fleet) = state.fleet.handle() {
            fleet.reconcile_links(settings, &forwarders, &next).await;
        }
        link.dial_fleet(state, &next);
        current.roster = next.clone();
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
        let forwarders = self
            .reconcile_roster(home, settings, &roster, &pool)
            .await?;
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
            },
            rx,
        ));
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
