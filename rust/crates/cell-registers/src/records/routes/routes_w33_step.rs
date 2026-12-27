//! When the route of a database settles that an order left no receipt.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The route rests, and it names the pool that was asked.
pub(super) open spec fn rests_at(pending: bool, here: bool) -> bool { !pending && here }

}

/// Whether the pools of a route are all that could have admitted an order. A journal write that is still `pending` can move the
/// database, and a route that is not `here` says nothing for the pool that was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rests_at(pending, here)))]
pub(super) fn settles_absence(pending: bool, here: bool) -> bool {
    !pending && here
}
