//! At which version of the grant roots a Permit stands.
//!
//! `verification/verus/w23_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A capability stands at the version of the root set, any other grant where its policy was recorded, if it was.
pub open spec fn stands_at(capability: bool, roots: u64, policy: Option<u64>) -> Option<u64> {
    if capability { Some(roots) } else { policy }
}
}

/// The version that a Permit stands at under the observed roots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands_at(capability, roots, policy)))]
pub(crate) fn standing_version(capability: bool, roots: u64, policy: Option<u64>) -> Option<u64> {
    if capability { Some(roots) } else { policy }
}
