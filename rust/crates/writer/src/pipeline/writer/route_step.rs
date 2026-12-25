//! Where a write of an ordered round goes, and how often its reads are refreshed. `verification/verus/burst_route` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a write's reads were prepared. A second pass covers an acknowledgement racing the first.
/// Further misses pin the ordered turn.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Preparation {
    Initial,
    Refreshed,
    /// The writer reads what is missing itself, so the write misses no more.
    Pinned,
}

/// What the writer knows of a write when its turn in the round comes.
#[derive(Clone, Copy)]
pub(super) struct Standing {
    /// A write of the same key is staged or in flight.
    pub(super) deciding: bool,
    /// A write of this round is held, and everything behind it waits.
    pub(super) held: bool,
    /// A write of this round missed its reads.
    pub(super) missed: bool,
    /// This write may pass one that missed.
    pub(super) passes: bool,
    /// A write of the same key refreshes its reads beside the writer.
    pub(super) refreshing: bool,
    /// A write of the same key missed in this round.
    pub(super) blocked: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Route {
    /// It gets the answer of the write of its key that is being decided.
    Join,
    /// It waits in its order behind the held write.
    Hold,
    /// It waits for the refresh of its key.
    Wait,
    /// It misses with the write of its key.
    Miss,
    Decide,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the order of the round makes the write wait.
pub(super) open spec fn waits_in_order(at: Standing) -> bool {
    at.held || (at.missed && !at.passes)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Join <==> at.deciding,
    out is Hold <==> !at.deciding && waits_in_order(at),
    out is Wait <==> !at.deciding && !waits_in_order(at) && at.refreshing,
    out is Miss <==> !at.deciding && !waits_in_order(at) && !at.refreshing && at.blocked,
))]
pub(super) fn route(at: Standing) -> Route {
    if at.deciding {
        Route::Join
    } else if at.held || (at.missed && !at.passes) {
        Route::Hold
    } else if at.refreshing {
        Route::Wait
    } else if at.blocked {
        Route::Miss
    } else {
        Route::Decide
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Preparation {
    /// The preparation after a refresh that `found` every read, or not.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Refreshed <==> self is Initial && found,
        out is Pinned <==> !(self is Initial && found),
    ))]
    pub(super) fn after_refresh(self, found: bool) -> Self {
        match (self, found) {
            (Self::Initial, true) => Self::Refreshed,
            _ => Self::Pinned,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FREE: Standing =
        Standing { deciding: false, held: false, missed: false, passes: false, refreshing: false, blocked: false };

    #[test]
    fn a_key_in_decision_is_joined_and_order_comes_before_a_refresh() {
        assert_eq!(route(FREE), Route::Decide);
        assert_eq!(route(Standing { deciding: true, held: true, ..FREE }), Route::Join);
        assert_eq!(route(Standing { held: true, refreshing: true, ..FREE }), Route::Hold);
        assert_eq!(route(Standing { missed: true, ..FREE }), Route::Hold);
        assert_eq!(route(Standing { missed: true, passes: true, ..FREE }), Route::Decide);
        assert_eq!(route(Standing { refreshing: true, blocked: true, ..FREE }), Route::Wait);
        assert_eq!(route(Standing { missed: true, passes: true, blocked: true, ..FREE }), Route::Miss);
    }

    #[test]
    fn a_write_is_refreshed_twice_at_most() {
        assert_eq!(Preparation::Initial.after_refresh(true), Preparation::Refreshed);
        assert_eq!(Preparation::Initial.after_refresh(false), Preparation::Pinned);
        assert_eq!(Preparation::Refreshed.after_refresh(true), Preparation::Pinned);
    }
}
