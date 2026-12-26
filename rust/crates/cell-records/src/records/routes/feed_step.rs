//! Which archived pages of a route journal a reader takes.
//!
//! `verification/verus/w24_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A page is keyed by its last position. The page of the tip stands in the bounds, and a later one is not accepted yet.
// lean-link: route_feed = RTDB.Cell.RouteFeed.isArchived
pub open spec fn archived(last: u64, tip: u64) -> bool { last < tip }

}

/// The first position of a journal is one, so a cursor at zero lists from the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after > 0)))]
pub(super) fn resumes_listing(after: u64) -> bool {
    after != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == archived(last, tip)))]
pub(super) fn is_archived(last: u64, tip: u64) -> bool {
    last < tip
}
