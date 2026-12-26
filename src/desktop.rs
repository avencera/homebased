//! Local desktop policy and Linux session owner

mod policy;
pub(crate) use policy::{Policy, RawPolicy};

#[cfg(target_os = "linux")]
pub(crate) mod linux;
#[cfg(target_os = "linux")]
pub(crate) use linux::{Owner, Peer, helper, routes};
pub(crate) mod view;
