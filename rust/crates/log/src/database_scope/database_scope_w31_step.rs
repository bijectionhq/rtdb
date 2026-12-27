//! Which segment a regional drop acknowledges, where a pool handle may be routed, and which segment a fence may ask for.
//!
//! `verification/verus/w31_c09_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a change of route does to a handle.
pub(super) enum Reroute {
    /// The pool lies in another storage domain.
    Refused,
    /// The handle already serves that pool.
    Kept,
    /// The handle leaves its pool, and with it the authority of its node there.
    Moved,
}

/// What a request to fence a segment comes to.
pub(super) enum FenceRequest {
    /// The segment belongs to another database.
    Elsewhere,
    /// The segment contradicts its own genesis.
    Corrupt,
    Ask,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn acknowledged(same_database: bool, dropped: u128, asked: u128) -> bool {
    same_database && dropped == asked
}

pub(super) open spec fn route(same_domain: bool, same_pool: bool) -> Reroute {
    if !same_domain { Reroute::Refused } else if same_pool { Reroute::Kept } else { Reroute::Moved }
}

}

/// Whether the acknowledgement of one drop speaks for the segment that is asked about.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == acknowledged(same_database, dropped, asked),
))]
pub(super) fn acknowledges(same_database: bool, dropped: u128, asked: u128) -> bool {
    same_database && dropped == asked
}

/// A handle never leaves its storage domain, and keeps the authority of its node only while it stays in its pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(same_domain, same_pool),
))]
pub(super) fn rerouted(same_domain: bool, same_pool: bool) -> Reroute {
    if !same_domain {
        Reroute::Refused
    } else if same_pool {
        Reroute::Kept
    } else {
        Reroute::Moved
    }
}

/// The route-free logs of a node are told only by a handle that serves the node's own pool, and only while both lie there.
/// `elsewhere` says that one of them has another address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (serves && !elsewhere),
))]
pub(super) fn tells_node_logs(serves: bool, elsewhere: bool) -> bool {
    serves && !elsewhere
}

/// A segment of another database is refused as such, whatever it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Elsewhere <==> !same_database,
    out is Corrupt <==> same_database && !consistent,
    out is Ask <==> same_database && consistent,
))]
pub(super) fn fence_request(same_database: bool, consistent: bool) -> FenceRequest {
    if !same_database {
        FenceRequest::Elsewhere
    } else if consistent {
        FenceRequest::Ask
    } else {
        FenceRequest::Corrupt
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_domain && same_group),
))]
pub(super) fn holds_group(same_domain: bool, same_group: bool) -> bool {
    same_domain && same_group
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_log && opened == segment && same_writer),
))]
pub(super) fn hot_identity(same_log: bool, opened: u128, segment: u128, same_writer: bool) -> bool {
    same_log && opened == segment && same_writer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if pending { Some(version) } else { None },
))]
pub(super) fn reservation_version(pending: bool, version: u64) -> Option<u64> {
    if pending { Some(version) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (scoped && opening),
))]
pub(super) fn settles_on_open(scoped: bool, opening: bool) -> bool {
    scoped && opening
}
