//! Permanent iroh peer membership, independent of the discovery cache

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, ErrorKind};
use std::path::Path;

use chrono::{DateTime, Utc};
use iroh::{EndpointId, RelayUrl};
use num_bigint::BigUint;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::error::AppError;
use crate::fleet::iroh::LinkAddr;
use crate::machine::{MachineId, write_synced};

// a new peer must accept a removal at any clock, even after a long partition.
// unbounded counters always leave room for another local edit. The HTTP body
// limit bounds incoming data, independent of a peer's clock
mod lamport {
    use num_bigint::BigUint;
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(
        clock: &BigUint,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match u64::try_from(clock) {
            Ok(n) => serializer.serialize_u64(n),
            Err(_) => clock.to_u32_digits().serialize(serializer),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BigUint, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Clock {
            Number(u64),
            Words(Vec<u32>),
        }
        match Clock::deserialize(deserializer)? {
            Clock::Number(n) => Ok(n.into()),
            Clock::Words(words) if words.len() > 2 && words.last() != Some(&0) => {
                Ok(BigUint::new(words))
            }
            Clock::Words(_) => Err(D::Error::custom("noncanonical roster clock")),
        }
    }
}

/// Outcome of replacing the roster file on disk
pub(crate) enum SaveOutcome {
    /// File replaced and parent directory synced
    Synced,
    /// File replaced on disk, but syncing the parent directory failed
    ReplacedWithoutDirSync(AppError),
}

/// A removal retains its stamp indefinitely, including across restarts
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum RosterState {
    Active { relay_url: Option<RelayUrl> },
    Removed,
}

/// Lamport time first, stable installation identity for concurrent writes
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RosterStamp {
    #[serde(with = "lamport")]
    lamport: BigUint,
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

    pub(crate) fn save(&self, path: &Path) -> Result<SaveOutcome, AppError> {
        self.save_with_dir_sync(path, Self::sync_parent_dir)
    }

    pub(crate) fn sync_parent_dir(path: &Path) -> io::Result<()> {
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        fs::File::open(parent)?.sync_all()
    }

    pub(crate) fn save_with_dir_sync(
        &self,
        path: &Path,
        sync_dir: impl FnOnce(&Path) -> io::Result<()>,
    ) -> Result<SaveOutcome, AppError> {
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
        match sync_dir(path) {
            Ok(()) => Ok(SaveOutcome::Synced),
            Err(err) => Ok(SaveOutcome::ReplacedWithoutDirSync(err.into())),
        }
    }

    pub(crate) fn seed(&mut self, actor: MachineId, link: &LinkAddr) {
        if self.removed(link.id) {
            warn!(endpoint = %link.id, "fleet peer was removed; delete its stale [[fleet.machines]] entry from config.toml");
        }
        self.0.entry(link.id).or_insert_with(|| RosterEntry {
            state: RosterState::Active {
                relay_url: link.relay.clone(),
            },
            version: RosterStamp {
                lamport: BigUint::default(),
                actor,
            },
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

    fn latest(&self) -> BigUint {
        self.0
            .values()
            .map(|entry| &entry.version.lamport)
            .max()
            .cloned()
            .unwrap_or_default()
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
        let lamport = self.latest() + 1u32;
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

    pub(crate) fn merge(&mut self, local: EndpointId, remote: Self) {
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
    }

    // equal stamps identify the same write; wall clocks play no part
    pub(crate) fn digest(&self) -> [u8; 16] {
        let mut hash = Sha256::new();
        for (id, entry) in &self.0 {
            hash.update(id.as_bytes());
            // the old format never emitted u64::MAX, so it can mark a
            // length-prefixed clock without changing existing digests
            match u64::try_from(&entry.version.lamport) {
                Ok(n) if n != u64::MAX => hash.update(n.to_be_bytes()),
                _ => {
                    let bytes = entry.version.lamport.to_bytes_be();
                    hash.update(u64::MAX.to_be_bytes());
                    hash.update((bytes.len() as u64).to_be_bytes());
                    hash.update(bytes);
                }
            }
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
        a.merge(local, b.clone());
        b.merge(local, before);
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
        assert_eq!(old.0[&peer.id].version.lamport, BigUint::default());
        let mut removed = old.clone();
        removed
            .edit(local, actor, peer.id, RosterState::Removed)
            .unwrap();
        removed.save(&path).unwrap();
        let mut woke = Roster::load(&path).unwrap();
        woke.seed(actor, &peer);
        woke.merge(local, old);
        assert_eq!(woke, removed);
        assert!(woke.removed(peer.id));
        let other = SecretKey::generate().public();
        removed
            .edit(local, actor, other, RosterState::Removed)
            .unwrap();
        woke.merge(local, removed.clone());
        woke.edit(
            local,
            MachineId::new(),
            peer.id,
            RosterState::Active { relay_url: None },
        )
        .unwrap();
        assert_eq!(woke.0[&peer.id].version.lamport, BigUint::from(3u32));
        removed.merge(local, woke);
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
        roster.merge(local, remote.clone());
        assert_eq!(roster.peers(local).count(), 0);
        remote
            .edit(other, actor, local, RosterState::Removed)
            .unwrap();
        roster.merge(local, remote);
        assert!(!roster.removed(local));
    }

    #[test]
    fn legacy_clock_numbers_and_digests_match_through_the_last_supported_tick() {
        let local = SecretKey::generate().public();
        let target = SecretKey::generate().public();
        let actor = MachineId::new();
        let mut roster = Roster::default();
        roster
            .edit(local, actor, target, RosterState::Removed)
            .unwrap();
        for tick in [0, 1, u64::MAX - 1] {
            roster.0.get_mut(&target).unwrap().version.lamport = tick.into();
            let json = serde_json::to_value(&roster).unwrap();
            assert_eq!(json[target.to_string()]["version"]["lamport"], tick);
            let legacy = Sha256::new()
                .chain_update(target.as_bytes())
                .chain_update(tick.to_be_bytes())
                .chain_update(actor.as_uuid().as_bytes())
                .finalize();
            assert_eq!(roster.digest(), legacy[..16]);
            assert_eq!(serde_json::from_value::<Roster>(json).unwrap(), roster);
        }
    }

    #[test]
    fn only_large_clocks_use_canonical_word_arrays() {
        let actor = MachineId::new();
        let parse = |value| {
            serde_json::from_value::<RosterStamp>(serde_json::json!({
                "actor": actor, "lamport": value
            }))
        };
        for invalid in ["[]", "[0,1]", "[0,0,1,0]", "[0,0,4294967296]", "-1"] {
            assert!(parse(serde_json::from_str::<serde_json::Value>(invalid).unwrap()).is_err());
        }
        assert_eq!(
            parse(serde_json::json!([0, 0, 1])).unwrap().lamport,
            BigUint::from(u64::MAX) + 1u32
        );
    }

    #[test]
    fn removal_after_a_large_clock_advance_reaches_a_fresh_peer() {
        let local = SecretKey::generate().public();
        let peer = SecretKey::generate().public();
        let target = SecretKey::generate().public();
        let mut old = Roster::default();
        for tick in [5000, u64::from(u32::MAX), u64::MAX - 1, u64::MAX] {
            old.edit(
                peer,
                MachineId::new(),
                target,
                RosterState::Active { relay_url: None },
            )
            .unwrap();
            old.0.get_mut(&target).unwrap().version.lamport = tick.into();
            let mut new = Roster::default();
            new.merge(local, old.clone());
            new.edit(local, MachineId::new(), target, RosterState::Removed)
                .unwrap();
            assert_eq!(new.latest(), BigUint::from(tick) + 1u32);
            let mut fresh = Roster::default();
            let bytes = serde_json::to_vec(&new).unwrap();
            fresh.merge(
                SecretKey::generate().public(),
                serde_json::from_slice(&bytes).unwrap(),
            );
            assert_eq!(fresh, new);
            assert!(fresh.removed(target));
            old.merge(peer, new.clone());
            assert_eq!(old, new);
            assert!(old.removed(target));
        }
    }

    #[test]
    fn old_clock_ceiling_still_allows_pool_exclusion_and_syncable_edits() {
        let local = SecretKey::generate().public();
        let peer = SecretKey::generate().public();
        let actor = MachineId::new();
        let pool = BTreeSet::from([
            SecretKey::generate().public(),
            SecretKey::generate().public(),
        ]);
        let mut old = Roster::default();
        for &id in &pool {
            old.edit(peer, actor, id, RosterState::Active { relay_url: None })
                .unwrap();
            old.0.get_mut(&id).unwrap().version.lamport = (u64::MAX - 1).into();
        }
        let mut new = old.clone();
        new.exclude_pool_members(local, MachineId::new(), &pool)
            .unwrap();
        assert!(pool.iter().all(|&id| new.removed(id)));
        assert_eq!(new.latest(), BigUint::from(u64::MAX) + 1u32);
        let bytes = serde_json::to_vec(&new).unwrap();
        old.merge(peer, serde_json::from_slice(&bytes).unwrap());
        assert_eq!(old, new);
        old.edit(
            peer,
            actor,
            SecretKey::generate().public(),
            RosterState::Removed,
        )
        .unwrap();
        new.merge(local, old.clone());
        assert_eq!(old, new);
        assert_eq!(new.latest(), BigUint::from(u64::MAX) + 2u32);
    }

    #[test]
    fn save_distinguishes_pre_rename_and_post_rename_sync_failures() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fleet-roster.json");
        let local = SecretKey::generate().public();
        let peer = SecretKey::generate().public();
        let actor = MachineId::new();

        let mut initial = Roster::default();
        initial
            .edit(local, actor, peer, RosterState::Active { relay_url: None })
            .unwrap();
        assert!(matches!(initial.save(&path).unwrap(), SaveOutcome::Synced));

        let mut removed = initial.clone();
        removed
            .edit(local, actor, peer, RosterState::Removed)
            .unwrap();

        // pre-rename failure returns Err and leaves the existing file untouched
        let missing = dir.path().join("missing-dir").join("fleet-roster.json");
        assert!(removed.save(&missing).is_err());
        assert_eq!(Roster::load(&path).unwrap(), initial);

        // post-rename directory sync failure reports ReplacedWithoutDirSync with new file on disk
        let outcome = removed
            .save_with_dir_sync(&path, |_| Err(io::Error::other("dir sync failed")))
            .unwrap();
        assert!(matches!(outcome, SaveOutcome::ReplacedWithoutDirSync(_)));
        assert_eq!(Roster::load(&path).unwrap(), removed);
    }
}
