//! When a registered writer has upkeep to do.
//!
//! `verification/verus/w41_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn maintains(stopped: bool, outstanding: bool, since: u64, limit: u64) -> bool {
    !stopped && (outstanding || limit <= since)
}

pub(super) open spec fn collects(stopped: bool, capacity: bool, outstanding: bool) -> bool {
    (capacity || outstanding) && !stopped
}

}

/// Whether a turn of maintenance is due: for an erase that is `outstanding`, or for `since` decisions after the checkpoint
/// where `limit` are allowed. A stopped writer has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> maintains(stopped, outstanding, since, limit)))]
pub(super) fn needs_maintenance(stopped: bool, outstanding: bool, since: u64, limit: u64) -> bool {
    !stopped && (outstanding || since >= limit)
}

/// Whether history has to be released: for an image that found no room, or for an erase that is `outstanding`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> collects(stopped, capacity, outstanding)))]
pub(super) fn needs_collection(stopped: bool, capacity: bool, outstanding: bool) -> bool {
    !stopped && (capacity || outstanding)
}
