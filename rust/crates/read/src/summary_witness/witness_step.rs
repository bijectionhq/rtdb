//! Which entries of a commit a summary witness counts, and when what it counted leaves the answer as it is.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn summed(count: int, delta: int) -> Option<i128> {
    if i128::MIN <= count + delta <= i128::MAX { Some((count + delta) as i128) } else { None }
}
}

/// Whether the first tuple behind the bound of a group is one of its live tuples, so that it keeps the group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_group && rows > 0)))]
pub(super) fn anchors(same_group: bool, rows: i64) -> bool {
    same_group && rows > 0
}

/// Whether a column of a changed tuple leaves the answer as it is. `outdone` says so of a value beside an anchor under an
/// extremum. It is none where the anchor has no value or the measure is no extremum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!valued || outdone == Some(true)),
))]
pub(super) fn column_is_quiet(valued: bool, outdone: Option<bool>) -> bool {
    match outdone {
        Some(quiet) => !valued || quiet,
        None => !valued,
    }
}

/// A net count with one more change, or none where no number holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == summed(count as int, delta as int)))]
pub(super) fn net_count(count: i128, delta: i128) -> Option<i128> {
    if delta >= 0 {
        if count <= i128::MAX - delta { Some(count + delta) } else { None }
    } else if count >= i128::MIN - delta {
        Some(count + delta)
    } else {
        None
    }
}

/// Whether the rows of a group still make the count that its answer has, where the answer has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (net == 0 || !counted)))]
pub(super) fn count_stands(net: i128, counted: bool) -> bool {
    net == 0 || !counted
}

/// Whether a net number of rows came or went.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (net < 0 || net > 0)))]
pub(super) fn moves(net: i128) -> bool {
    net != 0
}

/// A replacement can preserve cardinality while changing who contributed to the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (delta == Some(0i128) && same_contributors),
))]
pub(super) fn count_moved(delta: Option<i128>, same_contributors: bool) -> bool {
    match delta {
        Some(net) => moves(net) || !same_contributors,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if quiet { summed(count as int, delta as int) } else { None },
))]
pub(super) fn quiet_delta(count: i128, delta: i128, quiet: bool) -> Option<i128> {
    if quiet { net_count(count, delta) } else { None }
}
