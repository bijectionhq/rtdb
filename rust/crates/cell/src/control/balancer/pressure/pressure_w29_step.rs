//! What a view of a pool can say of its pressure, and the count of the nodes that say it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The axes that a view supports.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Sight { Nothing, JournalOnly, Every }

#[cfg(verus_keep_ghost)]
verus! {
/// A stale view says nothing. One that misses members says only what the journal shows, for that needs no member.
pub(super) open spec fn sight_of(fresh: bool, complete: bool) -> Sight {
    if !fresh { Sight::Nothing } else if complete { Sight::Every } else { Sight::JournalOnly }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sight_of(fresh, complete),
))]
pub(super) fn sight(fresh: bool, complete: bool) -> Sight {
    match (fresh, complete) {
        (false, _) => Sight::Nothing,
        (true, false) => Sight::JournalOnly,
        (true, true) => Sight::Every,
    }
}

/// Counts a node that has a sample. The count stops at its largest value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !sampled ==> out == count,
        sampled && count < u64::MAX ==> out == count + 1,
        out >= count,
))]
pub(super) fn tally(count: u64, sampled: bool) -> u64 {
    if sampled && count < u64::MAX { count + 1 } else { count }
}
