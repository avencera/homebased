//! `homebased fleet` commands over the local Unix socket.

use std::process::ExitCode;

use clap::Subcommand;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::client::Client;
use crate::daemon::fleet_api::{
    ChangeBody, DiscoverBody, MachinesBody, ProbeBody, RemoveBody, RosterBody,
};
use crate::domain::API_VERSION;
use crate::error::AppError;
use crate::fleet::address::MachineAddress;
use crate::fleet::directory::{PeerView, RemoveTarget, resolve_removal_name};
use crate::machine::MachineName;

use super::{Ctx, OutputMode};

/// Fleet subcommands.
#[derive(Debug, Subcommand)]
pub enum FleetCommand {
    /// List local and known machines.
    Machines,
    /// Probe all known addresses now.
    Discover,
    /// Probe one machine or HTTP address.
    Probe { machine_or_address: String },
    /// Add a local HTTP address or a permanent iroh peer across the Fleet
    Add {
        #[arg(required_unless_present = "iroh", conflicts_with = "iroh")]
        address: Option<MachineAddress>,
        /// Endpoint id of a trusted permanent peer
        #[arg(long)]
        iroh: Option<iroh::EndpointId>,
        /// Home relay of the iroh peer
        #[arg(long, requires = "iroh")]
        relay: Option<iroh::RelayUrl>,
    },
    /// Remove a peer by name, machine UUID, endpoint id or HTTP URL
    Remove {
        machine_or_address: String,
        /// Forget cached information here and leave permanent membership unchanged
        #[arg(long)]
        local_only: bool,
    },
    /// Show permanent iroh peers and retained removal records
    Roster,
    /// Print this installation's endpoint id on the iroh Fleet link.
    ///
    /// Makes the key on first use, so peers can list the id before
    /// `[fleet.iroh]` is turned on here. Reads the state directory, not the
    /// daemon.
    EndpointId,
}

/// Run one fleet command.
pub async fn run(ctx: &Ctx, command: FleetCommand) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let value = match command {
        FleetCommand::Machines => {
            let body: MachinesBody = decode(client.get("/v1/fleet/machines?link=full").await?)?;
            serde_json::to_value(body)?
        }
        FleetCommand::Discover => {
            let body: DiscoverBody = decode(
                client
                    .post("/v1/fleet/discover", &json!({ "api_version": API_VERSION }))
                    .await?,
            )?;
            serde_json::to_value(body)?
        }
        FleetCommand::Probe { machine_or_address } => {
            let address = if machine_or_address.starts_with("http://") {
                machine_or_address
                    .parse::<MachineAddress>()
                    .map_err(|err| AppError::Usage {
                        message: err.to_string(),
                    })?
            } else {
                let inventory: MachinesBody = decode(client.get("/v1/fleet/machines").await?)?;
                let peer = resolve_peer(&inventory, &machine_or_address)?;
                peer.addresses
                    .first()
                    .ok_or_else(|| AppError::MachineUnavailable {
                        machine: peer.machine,
                        message: "no known address".into(),
                    })?
                    .address
                    .clone()
            };
            let body: ProbeBody = decode(
                client
                    .post(
                        "/v1/fleet/probe",
                        &json!({ "api_version": API_VERSION, "address": address }),
                    )
                    .await?,
            )?;
            serde_json::to_value(body)?
        }
        FleetCommand::Roster => {
            let body: RosterBody = decode(client.get("/v1/fleet/roster/entries").await?)?;
            serde_json::to_value(body)?
        }
        FleetCommand::Add {
            address,
            iroh,
            relay,
        } => {
            let request = match address {
                Some(address) => json!({ "api_version": API_VERSION, "address": address }),
                None => json!({ "api_version": API_VERSION, "iroh": iroh, "relay": relay }),
            };
            let body: ChangeBody = decode(client.post("/v1/fleet/add", &request).await?)?;
            serde_json::to_value(body)?
        }
        // the key file, not the daemon, holds the id
        FleetCommand::EndpointId => return endpoint_id(ctx),
        FleetCommand::Remove {
            machine_or_address,
            local_only,
        } => {
            let target =
                serde_json::from_value(Value::String(machine_or_address)).map_err(|_| {
                    AppError::Usage {
                        message: "expected a machine name, UUID, endpoint id or HTTP address"
                            .into(),
                    }
                })?;
            // older daemons only understand machine UUIDs and HTTP addresses
            let machine_or_address = match target {
                RemoveTarget::Name(name) => {
                    let inventory: MachinesBody = decode(client.get("/v1/fleet/machines").await?)?;
                    let machine = resolve_removal_name(
                        name,
                        (inventory.local.machine, &inventory.local.name),
                        inventory
                            .machines
                            .iter()
                            .map(|peer| (peer.machine, &peer.name)),
                    )?;
                    RemoveTarget::Machine(machine)
                }
                other => other,
            };
            let request = RemoveBody {
                api_version: API_VERSION,
                machine_or_address,
                local_only,
            };
            let body: ChangeBody = decode(
                client
                    .post("/v1/fleet/remove", &serde_json::to_value(request)?)
                    .await?,
            )?;
            serde_json::to_value(body)?
        }
    };
    match ctx.output {
        OutputMode::Json => ctx.print_json(value)?,
        OutputMode::Human | OutputMode::Quiet => {
            println!("{}", serde_json::to_string_pretty(&value)?)
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn endpoint_id(ctx: &Ctx) -> Result<ExitCode, AppError> {
    ctx.home.ensure()?;
    let endpoint = crate::daemon::fleet_link::endpoint_id(&ctx.home)?;
    match ctx.output {
        OutputMode::Json => ctx.print_json(json!({
            "api_version": API_VERSION,
            "endpoint_id": endpoint,
        }))?,
        OutputMode::Human | OutputMode::Quiet => println!("{endpoint}"),
    }
    Ok(ExitCode::SUCCESS)
}

pub(super) fn decode<T: DeserializeOwned>(value: Value) -> Result<T, AppError> {
    if value.get("api_version").and_then(Value::as_u64) != Some(u64::from(API_VERSION)) {
        return Err(AppError::Internal {
            message: "unexpected fleet API version".into(),
        });
    }
    serde_json::from_value(value).map_err(|err| AppError::Internal {
        message: format!("invalid fleet response: {err}"),
    })
}

pub(super) fn resolve_peer<'a>(
    inventory: &'a MachinesBody,
    target: &str,
) -> Result<&'a PeerView, AppError> {
    let matches: Vec<_> = inventory
        .machines
        .iter()
        .filter(|peer| peer.machine.to_string() == target || peer.name.as_str() == target)
        .collect();
    if matches.len() > 1 {
        return Err(AppError::DuplicateMachineName {
            name: MachineName::parse(target).map_err(|err| AppError::Usage {
                message: err.to_string(),
            })?,
            machines: matches.iter().map(|peer| peer.machine).collect(),
        });
    }
    matches
        .first()
        .copied()
        .ok_or_else(|| AppError::MachineNotFound {
            machine: target.into(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::MachineId;

    #[test]
    fn remove_omits_the_new_field_unless_local_only_is_requested() {
        let machine = MachineId::new();
        let request = |local_only| {
            serde_json::to_value(RemoveBody {
                api_version: API_VERSION,
                machine_or_address: RemoveTarget::Machine(machine),
                local_only,
            })
            .unwrap()
        };
        assert_eq!(
            request(false),
            json!({"api_version": 1, "machine_or_address": machine})
        );
        assert_eq!(
            request(true),
            json!({"api_version": 1, "machine_or_address": machine, "local_only": true})
        );
    }
}
