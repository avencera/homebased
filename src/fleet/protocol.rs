//! Cluster protocol versions and compatibility
//!
//! The cluster protocol version is separate from the public JSON
//! `api_version` and from the event payload version. Each machine advertises
//! the inclusive range it accepts; two machines interoperate when the ranges
//! overlap, and they speak the highest shared version

use std::fmt;

use serde::{Deserialize, Serialize};

/// One cluster protocol version
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClusterProtocolVersion(pub u32);

impl fmt::Display for ClusterProtocolVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Version this build speaks by default
pub const CLUSTER_PROTOCOL_VERSION: ClusterProtocolVersion = ClusterProtocolVersion(13);

/// First version whose origins parse `JOB_GPU_IDLE`; a queue sends the event
/// only to origins that submitted at this version or later
pub const GPU_IDLE_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(4);

/// First version whose origins keep `lease_idle` on job events; a queue adds
/// the field only for origins that submitted at this version or later
pub const LEASE_IDLE_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(5);

/// First version whose authorities run CI jobs: specs with `ci`, the `ci_*`
/// queue commands, and `submitted_at` on a submit
pub const CI_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(6);

/// First version whose authorities take the `preempt` queue command and
/// specs with `preempt.hold`, and preempt every run that is not held
pub const PREEMPT_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(7);

/// First version whose authorities admit jobs by host memory: specs with
/// `mem_peak`, and `placement` on a submit
pub const ADMISSION_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(8);

/// First version whose message receivers take `active_turn` and queue a
/// message that omits it; earlier receivers steer every message into a
/// running turn and reject the field
pub const ACTIVE_TURN_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(9);

/// First version whose authorities take specs with `hold_room`, which holds
/// a waiting job's room back from tasks while its resource is busy
pub const HOLD_ROOM_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(10);

/// First version whose origins keep `host_memory` on the GPU summaries of job
/// events; a queue strips the field for origins that submitted before it
pub const HOST_MEMORY_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(11);

/// First version that exchanges the permanent iroh peer roster
pub const ROSTER_SYNC_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(12);

/// First version that accepts container `network`, `read_only`, and `shm_size`
pub const CONTAINER_ISOLATION_PROTOCOL: ClusterProtocolVersion = ClusterProtocolVersion(13);

/// Range this build accepts
///
/// Version 3 differs only in lacking `JOB_GPU_IDLE` and the `gpu_idle` queue
/// command, version 4 only in lacking `lease_idle` on job events, version 5
/// only in lacking CI jobs, version 6 only in lacking the `preempt` queue
/// command and `preempt.hold`, version 7 only in lacking `mem_peak` and
/// submit `placement`, version 8 only in lacking message `active_turn`,
/// version 9 only in lacking `hold_room`, version 10 only in lacking
/// `host_memory` on GPU summaries, version 11 only in lacking roster sync,
/// and version 12 only in lacking container isolation options
pub const SUPPORTED_PROTOCOLS: ProtocolRange = ProtocolRange {
    min: ClusterProtocolVersion(3),
    max: CLUSTER_PROTOCOL_VERSION,
};

/// Inclusive range of accepted cluster protocol versions. `min <= max` holds
/// for every value built by [`ProtocolRange::new`] or decoded from JSON
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub struct ProtocolRange {
    min: ClusterProtocolVersion,
    max: ClusterProtocolVersion,
}

impl ProtocolRange {
    /// Build a range. `None` when `min > max`
    #[must_use]
    pub fn new(min: ClusterProtocolVersion, max: ClusterProtocolVersion) -> Option<Self> {
        (min <= max).then_some(Self { min, max })
    }

    /// Lowest accepted version
    #[must_use]
    pub fn min(&self) -> ClusterProtocolVersion {
        self.min
    }

    /// Highest accepted version
    #[must_use]
    pub fn max(&self) -> ClusterProtocolVersion {
        self.max
    }

    /// Highest version both ranges accept
    #[must_use]
    pub fn negotiate(&self, remote: &ProtocolRange) -> Compatibility {
        let high = self.max.min(remote.max);
        let low = self.min.max(remote.min);
        if low <= high {
            Compatibility::Compatible { version: high }
        } else {
            Compatibility::Incompatible {
                local: *self,
                remote: *remote,
            }
        }
    }
}

impl fmt::Display for ProtocolRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.min == self.max {
            return write!(f, "{}", self.min);
        }
        write!(f, "{}-{}", self.min, self.max)
    }
}

impl<'de> Deserialize<'de> for ProtocolRange {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw {
            min: ClusterProtocolVersion,
            max: ClusterProtocolVersion,
        }
        let raw = Raw::deserialize(deserializer)?;
        Self::new(raw.min, raw.max)
            .ok_or_else(|| serde::de::Error::custom("protocol range min must not exceed max"))
    }
}

/// Result of comparing two protocol ranges
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Compatibility {
    /// The machines share at least one version
    Compatible {
        /// Highest shared version; use it for requests
        version: ClusterProtocolVersion,
    },
    /// No shared version. The machine stays visible, but remote operations
    /// return a typed compatibility error
    Incompatible {
        /// Local accepted range
        local: ProtocolRange,
        /// Remote accepted range
        remote: ProtocolRange,
    },
}

#[cfg(test)]
mod tests {
    use super::{ClusterProtocolVersion, Compatibility, ProtocolRange};

    fn range(min: u32, max: u32) -> ProtocolRange {
        ProtocolRange::new(ClusterProtocolVersion(min), ClusterProtocolVersion(max)).unwrap()
    }

    #[test]
    fn negotiates_highest_shared_version() {
        assert_eq!(
            range(1, 2).negotiate(&range(2, 3)),
            Compatibility::Compatible {
                version: ClusterProtocolVersion(2)
            }
        );
        assert_eq!(
            range(1, 1).negotiate(&range(1, 1)),
            Compatibility::Compatible {
                version: ClusterProtocolVersion(1)
            }
        );
    }

    #[test]
    fn disjoint_ranges_are_incompatible() {
        assert!(matches!(
            range(1, 1).negotiate(&range(2, 3)),
            Compatibility::Incompatible { .. }
        ));
    }

    #[test]
    fn inverted_range_is_rejected() {
        assert!(ProtocolRange::new(ClusterProtocolVersion(2), ClusterProtocolVersion(1)).is_none());
        let err = serde_json::from_str::<ProtocolRange>(r#"{"min":2,"max":1}"#).unwrap_err();
        assert!(err.to_string().contains("min must not exceed max"), "{err}");
    }
}
