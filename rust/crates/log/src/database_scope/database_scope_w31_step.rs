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

/// What a park does to the control section of the head.
pub(super) enum Selection<S, M> {
    Kept,
    /// An empty one is the default standing.
    Standing(S),
    Move(M),
}

impl<S, M> Selection<S, M> {
    /// Whether the control that the park selects is a standing. `None` where it selects none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> *self is Kept,
        out == Some(true) <==> *self is Standing,
        out == Some(false) <==> *self is Move,
    ))]
    pub(super) fn standing(&self) -> Option<bool> {
        match self {
            Self::Kept => None,
            Self::Standing(_) => Some(true),
            Self::Move(_) => Some(false),
        }
    }
}

/// A reservation probe reads the annex only on the requested open segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (open == Some(asked))))]
pub(super) fn names_segment(open: Option<u128>, asked: u128) -> bool {
    matches!(open, Some(id) if id == asked)
}

#[cfg(test)]
mod tests {
    use super::{Selection, names_segment};

    #[test]
    fn only_a_standing_supplies_a_positive_park_selection() {
        assert_eq!(Selection::<(), ()>::Kept.standing(), None);
        assert_eq!(Selection::<(), ()>::Standing(()).standing(), Some(true));
        assert_eq!(Selection::<(), ()>::Move(()).standing(), Some(false));
    }

    #[test]
    fn reservation_probe_requires_the_named_open_segment() {
        assert!(!names_segment(None, 7));
        assert!(!names_segment(Some(8), 7));
        assert!(names_segment(Some(7), 7));
    }
}
