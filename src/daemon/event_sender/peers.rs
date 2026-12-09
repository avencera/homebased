//! How an executor reaches the origin of a task it runs
//!
//! The executor outbox sender talks to a remote origin only through
//! [`Peers`]: the daemon's [`FleetPeers`] resolves the origin through Fleet
//! and sends over HTTP, and a simulation sends through a seeded network that
//! loses, delays, duplicates, and refuses requests

use std::future::Future;

use serde::Serialize;

use crate::error::AppError;
use crate::fleet::address::MachineAddress;
use crate::fleet::http::{ClusterClient, ClusterResponse, TransportError};
use crate::fleet::probe::{VerifiedDestination, verify_destination};
use crate::fleet::protocol::ClusterProtocolVersion;
use crate::fleet::runtime::{FleetHandle, LocalIdentityStatus};
use crate::machine::{BootId, MachineId};

/// A verified origin daemon: where it answered, which boot of it answered,
/// and the protocol both speak
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Destination {
    /// Address that answered
    pub(crate) address: MachineAddress,
    /// Boot of the daemon that answered there
    pub(crate) boot: BootId,
    /// Protocol version to speak
    pub(crate) protocol: ClusterProtocolVersion,
}

impl From<VerifiedDestination> for Destination {
    fn from(verified: VerifiedDestination) -> Self {
        Self {
            address: verified.address,
            boot: verified.boot,
            protocol: verified.protocol,
        }
    }
}

/// The executor's side of the network to task origins
pub(crate) trait Peers: Clone + Send + Sync + 'static {
    /// Whether no other Fleet machine claims this machine's identity; a
    /// duplicate must not send events as this machine
    fn identity_consistent(&self) -> impl Future<Output = bool> + Send;

    /// Find and verify `origin`, rediscovering it once when its known
    /// address no longer answers as it
    fn connect(
        &self,
        origin: MachineId,
    ) -> impl Future<Output = Result<Destination, AppError>> + Send;

    /// POST a JSON body to `path` on `to`
    fn post<T: Serialize + Sync>(
        &self,
        to: &Destination,
        path: &str,
        body: &T,
    ) -> impl Future<Output = Result<ClusterResponse, TransportError>> + Send;

    /// The boot of `origin` answering at `to`'s address now, or `None` when
    /// nothing verifiable as `origin` answers there
    fn boot_at(
        &self,
        to: &Destination,
        origin: MachineId,
    ) -> impl Future<Output = Option<BootId>> + Send;

    /// Probe `to`'s address again, so Fleet learns who answers there now
    fn reprobe(&self, to: &Destination) -> impl Future<Output = ()> + Send;
}

/// Origins reached through this daemon's Fleet runtime over HTTP
#[derive(Clone)]
pub(crate) struct FleetPeers {
    fleet: FleetHandle,
    client: ClusterClient,
}

impl FleetPeers {
    pub(crate) fn new(fleet: FleetHandle) -> Self {
        Self {
            fleet,
            client: ClusterClient::default(),
        }
    }
}

impl Peers for FleetPeers {
    async fn identity_consistent(&self) -> bool {
        matches!(
            self.fleet.local_identity_status().await,
            LocalIdentityStatus::Consistent
        )
    }

    async fn connect(&self, origin: MachineId) -> Result<Destination, AppError> {
        self.fleet
            .connect_rediscovering(origin)
            .await
            .map(Destination::from)
    }

    async fn post<T: Serialize + Sync>(
        &self,
        to: &Destination,
        path: &str,
        body: &T,
    ) -> Result<ClusterResponse, TransportError> {
        self.client.post_json(&to.address, path, body).await
    }

    async fn boot_at(&self, to: &Destination, origin: MachineId) -> Option<BootId> {
        verify_destination(
            &self.client,
            &to.address,
            origin,
            self.fleet.local().protocol,
        )
        .await
        .ok()
        .map(|current| current.boot)
    }

    async fn reprobe(&self, to: &Destination) {
        let _ = self.fleet.probe_address(&to.address).await;
    }
}

#[cfg(test)]
mod sim;
