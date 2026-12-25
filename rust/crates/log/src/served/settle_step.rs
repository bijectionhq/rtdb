//! How far one pass walks back for the end of a served segment, and what the open claims of an ended node still wait for.
//!
//! `verification/verus/served_break` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The steps that the pass has done after one more, or none if it stops here. The next pass goes on at the same place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> steps + 1 < limit,
        out matches Some(done) ==> done == steps + 1,
))]
pub(super) fn walks_on(steps: usize, limit: usize) -> Option<usize> {
    if limit > 0 && steps < limit - 1 { Some(steps + 1) } else { None }
}

/// The claims of a node after its settlements.
pub(crate) enum Open {
    Settled,
    /// Every open claim is on a segment that its database's head still names, so nothing decides it yet.
    Waiting,
    Undecided,
}

/// `unended` counts the open claims whose checked head still names their segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires unended <= open_count,
    ensures
        out is Settled <==> open_count == 0,
        out is Waiting <==> open_count > 0 && unended == open_count,
))]
pub(crate) fn open(open_count: usize, unended: usize) -> Open {
    if open_count == 0 {
        Open::Settled
    } else if unended >= open_count {
        Open::Waiting
    } else {
        Open::Undecided
    }
}
