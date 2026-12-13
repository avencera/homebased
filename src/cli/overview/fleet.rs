//! Compare each reachable daemon's recent probes without starting discovery

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use serde::Serialize;

use crate::client::Client;
use crate::daemon::fleet_api::MachinesBody;
use crate::domain::API_VERSION;
use crate::fleet::address::{AddressSource, MachineAddress};
use crate::fleet::directory::{PeerView, Reachability};
use crate::fleet::http::ClusterClient;
use crate::fleet::identity::IdentityStatus;
use crate::fleet::protocol::Compatibility;
use crate::fleet::runtime::LocalIdentityStatus;
use crate::machine::{MachineId, MachineName};

use super::{Part, fetch};

const INVENTORY: &str = "/v1/fleet/machines";

#[derive(Serialize)]
pub(super) struct Health {
    checked_machines: usize,
    warnings: Vec<Warning>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Warning {
    Route {
        from: MachineName,
        to: MachineName,
        reason: Problem,
    },
    Unchecked {
        machine: MachineName,
    },
    Unresolved {
        machine: MachineName,
        address: MachineAddress,
    },
    DuplicateIdentity {
        machine: MachineName,
    },
}

#[derive(Serialize, thiserror::Error, Debug)]
#[serde(rename_all = "snake_case")]
enum Problem {
    #[error("no entry for this machine")]
    Unknown,
    #[error("offline")]
    Offline,
    #[error("no usable address")]
    NoAddress,
    #[error("incompatible Fleet versions")]
    Incompatible,
    #[error("duplicate machine identity")]
    DuplicateIdentity,
}

fn problem(peer: &PeerView) -> Option<Problem> {
    if !matches!(peer.identity, IdentityStatus::Consistent) {
        Some(Problem::DuplicateIdentity)
    } else if matches!(peer.compatibility, Compatibility::Incompatible { .. }) {
        Some(Problem::Incompatible)
    } else if matches!(peer.reachability, Reachability::Offline { .. }) {
        Some(Problem::Offline)
    } else if peer.addresses.is_empty() {
        Some(Problem::NoAddress)
    } else {
        None
    }
}

async fn inventory(peer: &PeerView) -> Option<MachinesBody> {
    let client = ClusterClient::default();
    for route in &peer.addresses {
        let Ok(response) = client.get(&route.address, INVENTORY).await else {
            continue;
        };
        if !response.status.is_success() {
            continue;
        }
        if let Ok(body) = serde_json::from_slice::<MachinesBody>(&response.body)
            && body.api_version == API_VERSION
            && body.local.machine == peer.machine
        {
            return Some(body);
        }
    }
    None
}

pub(super) async fn read(client: &Client) -> Part<Health> {
    let local = fetch::<MachinesBody>(client, INVENTORY).await?;
    let mut health = Health {
        checked_machines: 0,
        warnings: Vec::new(),
    };
    let mut remotes = Vec::new();

    // one shared deadline keeps a slow peer from holding up local status
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let reachable = local.machines.iter().filter(|peer| problem(peer).is_none());
    let mut reads = stream::iter(reachable)
        .map(|peer| async move {
            (
                peer,
                tokio::time::timeout_at(deadline, inventory(peer))
                    .await
                    .ok()
                    .flatten(),
            )
        })
        .buffered(8);
    while let Some((peer, result)) = reads.next().await {
        let Some(remote) = result else {
            health.warnings.push(Warning::Unchecked {
                machine: peer.name.clone(),
            });
            continue;
        };
        remotes.push(remote);
    }
    let reports = std::iter::once(&local).chain(&remotes);
    // a peer may know a live machine missing from our own directory
    let mut live = BTreeMap::from([(local.local.machine, &local.local.name)]);
    for report in reports.clone() {
        for peer in &report.machines {
            if matches!(peer.reachability, Reachability::Reachable { .. }) {
                live.entry(peer.machine).or_insert(&peer.name);
            }
        }
    }
    for peer in &local.machines {
        if !live.contains_key(&peer.machine) {
            health.check(&local, peer.machine, &peer.name);
        }
    }
    for report in reports {
        health.inspect(report);
        for (&id, name) in &live {
            if id != report.local.machine {
                health.check(report, id, name);
            }
        }
    }
    Ok(health)
}

impl Health {
    fn inspect(&mut self, body: &MachinesBody) {
        self.checked_machines += 1;
        let machine = &body.local.name;
        if !matches!(body.local.identity, LocalIdentityStatus::Consistent) {
            self.warnings.push(Warning::DuplicateIdentity {
                machine: machine.clone(),
            });
        }
        for entry in &body.unresolved {
            if matches!(
                entry.source,
                AddressSource::Configured | AddressSource::Explicit
            ) {
                self.warnings.push(Warning::Unresolved {
                    machine: machine.clone(),
                    address: entry.address.clone(),
                });
            }
        }
    }

    fn check(&mut self, body: &MachinesBody, id: MachineId, name: &MachineName) {
        let issue = match body.machines.iter().find(|peer| peer.machine == id) {
            Some(peer) => problem(peer),
            None => Some(Problem::Unknown),
        };
        if let Some(reason) = issue {
            self.route(body, name, reason);
        }
    }

    fn route(&mut self, body: &MachinesBody, to: &MachineName, reason: Problem) {
        self.warnings.push(Warning::Route {
            from: body.local.name.clone(),
            to: to.clone(),
            reason,
        });
    }

    pub(super) fn print(&self) {
        if self.warnings.is_empty() {
            if self.checked_machines > 1 {
                println!(
                    "fleet     {} machines report routes in both directions",
                    self.checked_machines
                );
            }
            return;
        }
        for warning in &self.warnings {
            match warning {
                Warning::Route { from, to, reason } => {
                    println!("WARNING   Fleet {from} -> {to}: {reason}")
                }
                Warning::Unchecked { machine } => {
                    println!("WARNING   could not verify routes from {machine}")
                }
                Warning::Unresolved { machine, address } => {
                    println!("WARNING   {machine} could not identify the peer at {address}")
                }
                Warning::DuplicateIdentity { machine } => {
                    println!("WARNING   duplicate Fleet identity on {machine}")
                }
            }
        }
        println!(
            "fleet     Delivery may fail. Run `homebased fleet discover` on the affected machines and check both peer lists."
        );
    }
}
