//! Permanent iroh peer membership, independent of the discovery cache

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use chrono::{DateTime, Utc};
use iroh::{EndpointId, RelayUrl};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::error::AppError;
use crate::fleet::iroh::LinkAddr;
use crate::machine::{MachineId, write_synced};

/// A removal retains its stamp indefinitely, including across restarts
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum RosterState {
    Active { relay_url: Option<RelayUrl> },
    Removed,
}

/// Lamport time first, stable installation identity for concurrent writes
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RosterStamp {
    lamport: u64,
    actor: MachineId,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RosterEntry {
    state: RosterState,
    version: RosterStamp,
    updated_at: DateTime<Utc>,
}

/// One entry per endpoint on disk and on the wire
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct Roster(BTreeMap<EndpointId, RosterEntry>);

impl Roster {
    pub(crate) fn load(path: &Path) -> Result<Self, AppError> {
        match fs::read(path) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(Self::default()),
            // never reset unreadable trust state to the config seeds
            Err(err) => Err(err.into()),
        }
    }

    pub(crate) fn save(&self, path: &Path) -> Result<(), AppError> {
        let bytes = serde_json::to_vec(self)?;
        let tmp = path.with_extension(format!("json.{}.tmp", uuid::Uuid::now_v7()));
        if let Err(err) = write_synced(&tmp, &bytes) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        if let Err(err) = fs::rename(&tmp, path) {
            let _ = fs::remove_file(&tmp);
            return Err(err.into());
        }
        // flush the parent directory so an acknowledged removal survives power loss
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        fs::File::open(parent)?.sync_all()?;
        Ok(())
    }

    pub(crate) fn seed(&mut self, actor: MachineId, link: &LinkAddr) {
        if self.removed(link.id) {
            warn!(endpoint = %link.id, "fleet peer was removed; delete its stale [[fleet.machines]] entry from config.toml");
        }
        self.0.entry(link.id).or_insert_with(|| RosterEntry {
            state: RosterState::Active {
                relay_url: link.relay.clone(),
            },
            version: RosterStamp { lamport: 0, actor },
            updated_at: Utc::now(),
        });
    }

    // correct only conflicting entries so the permanent roster converges without
    // advertising the identities of unrelated temporary machines
    pub(crate) fn exclude_pool_members(
        &mut self,
        local: EndpointId,
        actor: MachineId,
        pool: &BTreeSet<EndpointId>,
    ) -> Result<(), AppError> {
        let conflicts: Vec<_> = self
            .peers(local)
            .filter_map(|(id, _)| pool.contains(&id).then_some(id))
            .collect();
        for id in conflicts {
            self.edit(local, actor, id, RosterState::Removed)?;
        }
        Ok(())
    }

    pub(crate) fn removed(&self, id: EndpointId) -> bool {
        self.0
            .get(&id)
            .is_some_and(|entry| entry.state == RosterState::Removed)
    }

    pub(crate) fn peers(
        &self,
        local: EndpointId,
    ) -> impl Iterator<Item = (EndpointId, &Option<RelayUrl>)> {
        self.0
            .iter()
            .filter_map(move |(&id, entry)| match &entry.state {
                RosterState::Active { relay_url } if id != local => Some((id, relay_url)),
                _ => None,
            })
    }

    pub(crate) fn edit(
        &mut self,
        local: EndpointId,
        actor: MachineId,
        id: EndpointId,
        state: RosterState,
    ) -> Result<(), AppError> {
        if local == id {
            return Err(AppError::Usage {
                message: "cannot change this machine's own roster entry".into(),
            });
        }
        let latest = self
            .0
            .values()
            .map(|entry| entry.version.lamport)
            .max()
            .unwrap_or(0);
        let lamport = latest.checked_add(1).ok_or_else(|| AppError::Internal {
            message: "fleet roster clock exhausted".into(),
        })?;
        self.0.insert(
            id,
            RosterEntry {
                state,
                version: RosterStamp { lamport, actor },
                updated_at: Utc::now(),
            },
        );
        Ok(())
    }

    pub(crate) fn merge(&mut self, local: EndpointId, remote: Self) -> Result<(), AppError> {
        if remote
            .0
            .values()
            .any(|entry| entry.version.lamport == u64::MAX)
        {
            return Err(AppError::Usage {
                message: "remote fleet roster clock exhausted".into(),
            });
        }
        for (id, incoming) in remote.0 {
            if id == local && incoming.state == RosterState::Removed {
                continue;
            }
            if self
                .0
                .get(&id)
                .is_none_or(|current| incoming.version > current.version)
            {
                self.0.insert(id, incoming);
            }
        }
        Ok(())
    }

    // equal stamps identify the same write; wall clocks play no part
    pub(crate) fn digest(&self) -> [u8; 16] {
        let mut hash = Sha256::new();
        for (id, entry) in &self.0 {
            hash.update(id.as_bytes());
            hash.update(entry.version.lamport.to_be_bytes());
            hash.update(entry.version.actor.as_uuid().as_bytes());
        }
        let mut digest = [0; 16];
        digest.copy_from_slice(&hash.finalize()[..16]);
        digest
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::SecretKey;

    #[test]
    fn concurrent_writes_converge_by_actor_even_with_clock_skew() {
        let local = SecretKey::generate().public();
        let peer = SecretKey::generate().public();
        let mut a = Roster::default();
        let mut b = Roster::default();
        let low = MachineId::from_uuid(uuid::Uuid::from_u128(1));
        let high = MachineId::from_uuid(uuid::Uuid::from_u128(2));
        a.edit(local, low, peer, RosterState::Active { relay_url: None })
            .unwrap();
        b.edit(local, high, peer, RosterState::Removed).unwrap();
        b.0.get_mut(&peer).unwrap().updated_at = DateTime::UNIX_EPOCH;
        let before = a.clone();
        a.merge(local, b.clone()).unwrap();
        b.merge(local, before).unwrap();
        assert_eq!(a, b);
        assert!(a.removed(peer));
        assert_eq!(a.digest(), b.digest());
    }

    #[test]
    fn persisted_removal_beats_stale_seeds_and_readd_advances_the_observed_clock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fleet-roster.json");
        let local = SecretKey::generate().public();
        let actor = MachineId::new();
        let peer = LinkAddr {
            id: SecretKey::generate().public(),
            relay: None,
            addrs: vec![],
        };
        let mut old = Roster::default();
        old.seed(actor, &peer);
        assert_eq!(old.0[&peer.id].version.lamport, 0);
        let mut removed = old.clone();
        removed
            .edit(local, actor, peer.id, RosterState::Removed)
            .unwrap();
        removed.save(&path).unwrap();
        let mut woke = Roster::load(&path).unwrap();
        woke.seed(actor, &peer);
        woke.merge(local, old).unwrap();
        assert_eq!(woke, removed);
        assert!(woke.removed(peer.id));
        let other = SecretKey::generate().public();
        removed
            .edit(local, actor, other, RosterState::Removed)
            .unwrap();
        woke.merge(local, removed.clone()).unwrap();
        woke.edit(
            local,
            MachineId::new(),
            peer.id,
            RosterState::Active { relay_url: None },
        )
        .unwrap();
        assert_eq!(woke.0[&peer.id].version.lamport, 3);
        removed.merge(local, woke).unwrap();
        assert_eq!(removed.peers(local).next(), Some((peer.id, &None)));
    }

    #[test]
    fn self_is_never_dialed_or_removed() {
        let local = SecretKey::generate().public();
        let actor = MachineId::new();
        let mut roster = Roster::default();
        assert!(
            roster
                .edit(local, actor, local, RosterState::Removed)
                .is_err()
        );
        let mut remote = Roster::default();
        let other = SecretKey::generate().public();
        remote
            .edit(other, actor, local, RosterState::Active { relay_url: None })
            .unwrap();
        roster.merge(local, remote.clone()).unwrap();
        assert_eq!(roster.peers(local).count(), 0);
        remote
            .edit(other, actor, local, RosterState::Removed)
            .unwrap();
        roster.merge(local, remote).unwrap();
        assert!(!roster.removed(local));
    }

    #[test]
    fn merge_rejects_exhausted_remote_clock_without_mutating_local_roster() {
        let local = SecretKey::generate().public();
        let existing = SecretKey::generate().public();
        let poisoned = SecretKey::generate().public();
        let actor = MachineId::new();
        let mut roster = Roster::default();
        roster
            .edit(
                local,
                actor,
                existing,
                RosterState::Active { relay_url: None },
            )
            .unwrap();
        let before = roster.clone();
        let mut remote = Roster::default();
        remote.0.insert(
            poisoned,
            RosterEntry {
                state: RosterState::Active { relay_url: None },
                version: RosterStamp {
                    lamport: u64::MAX,
                    actor,
                },
                updated_at: Utc::now(),
            },
        );
        assert!(roster.merge(local, remote).is_err());
        assert_eq!(roster, before);
        roster
            .edit(local, actor, existing, RosterState::Removed)
            .unwrap();
        assert!(roster.removed(existing));
    }
}
