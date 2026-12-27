//! Which shard of the queue takes a due, and in which pool, while routes change.
//!
//! A merge gives the dues of two shards back to their parent. A writer that read the map before it can still know the old
//! route, so the merge first closes that route in the summary that each writer changes. `verification/verus/due_route` mounts
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a shard still takes a due that came by its route of `generation`. `closed` is the last generation of that route that
/// a merge closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(closed.is_some() && generation <= closed.unwrap())))]
pub(crate) fn takes_by_route(closed: Option<u64>, generation: u64) -> bool {
    match closed {
        Some(closed) => generation > closed,
        None => true,
    }
}

/// What a merge of the route `generation` closes, and `None` where it is closed already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() ==> out == Some(generation) && (closed.is_some() ==> closed.unwrap() < generation),
        out.is_none() ==> closed.is_some() && generation <= closed.unwrap(),
))]
pub(crate) fn closes_route(closed: Option<u64>, generation: u64) -> Option<u64> {
    match closed {
        Some(closed) => if closed < generation { Some(generation) } else { None },
        None => Some(generation),
    }
}

/// Whether a due goes to the pool that holds the head of its database. `routed` says whether the route names that pool, and
/// `None` that there is no route. The head can be ahead of the route, and then the due waits for the route to follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (routed != Some(false))))]
pub(crate) fn goes_to_the_head(routed: Option<bool>) -> bool {
    match routed {
        Some(named) => named,
        None => true,
    }
}

#[test]
fn a_closed_route_takes_nothing_and_a_later_one_does() {
    assert_eq!([None, Some(3), Some(4), Some(5)].map(|closed| takes_by_route(closed, 4)), [true, true, false, false]);
    assert_eq!([None, Some(3), Some(4)].map(|closed| closes_route(closed, 4)), [Some(4), Some(4), None]);
    assert_eq!([None, Some(true), Some(false)].map(goes_to_the_head), [true, true, false]);
}
