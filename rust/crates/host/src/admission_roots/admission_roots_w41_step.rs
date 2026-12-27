//! When the position of an admission covers the roots that are observed at its decision.
//!
//! `verification/verus/w41_c01_steps` mounts this file and `rust/crates/host` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A position covers a floor of the same authority that is not newer.
pub open spec fn covering(epoch: bool, source: bool, incarnation: bool, version: u64, floor: u64) -> bool {
    epoch && source && incarnation && floor <= version
}

}

/// Whether a position at `version` covers a floor at `floor`. The others say which coordinates of the authority agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covering(epoch, source, incarnation, version, floor)))]
pub(super) fn covers(epoch: bool, source: bool, incarnation: bool, version: u64, floor: u64) -> bool {
    epoch && source && incarnation && version >= floor
}
