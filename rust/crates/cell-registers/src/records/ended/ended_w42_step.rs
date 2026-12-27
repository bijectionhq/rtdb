//! Evidence that a dropped child never had an audience.
//!
//! `verification/verus/w42_a04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn child(dropped: bool, same_parent: bool) -> bool {
    dropped && same_parent
}

pub(super) open spec fn hidden(same_birth: bool, access: Option<(bool, bool)>) -> bool {
    same_birth && access == Some((true, true))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == child(dropped, same_parent)))]
pub(super) fn dropped_child(dropped: bool, same_parent: bool) -> bool {
    dropped && same_parent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == hidden(same_birth, access)))]
pub(super) fn hidden_birth(same_birth: bool, access: Option<(bool, bool)>) -> bool {
    match access {
        Some((same_pool, closed)) => same_birth && same_pool && closed,
        None => false,
    }
}
