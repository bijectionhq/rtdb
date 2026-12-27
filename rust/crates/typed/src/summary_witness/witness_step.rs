//! Which entries of a commit a summary witness counts, and when what it counted leaves the answer as it is.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an entry of a commit is to the least value of a witness.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EntryRole {
    /// It has no value, or one that can't move the least.
    Skip,
    /// It has the least value itself.
    Tie,
    /// It has a value that would be the new least if a row of it stays.
    Lower,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn summed(count: int, delta: int) -> Option<i128> {
    if i128::MIN <= count + delta <= i128::MAX { Some((count + delta) as i128) } else { None }
}

pub open spec fn stands(ties: int, same_contributors: bool, lower: bool) -> bool {
    ties == 0 && same_contributors && !lower
}

}

/// The ordered fields of a prefix that stand before its last one, which is the measured column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        width > 0 ==> out + 1 == width,
        width == 0 ==> out == 0,
))]
pub(super) fn fields_before(width: usize) -> usize {
    if width > 0 { width - 1 } else { 0 }
}

/// Whether the end of the whole range comes before the end of the least value's rows. An empty end bounds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!range_open && (value_open || range_first)),
))]
pub(super) fn ends_first(range_open: bool, value_open: bool, range_first: bool) -> bool {
    !range_open && (value_open || range_first)
}

/// `watched`: a change of the rows of the value can move the least one. `least`: it is that one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skip <==> null || !watched,
        out is Tie <==> !null && watched && least,
        out is Lower <==> !null && watched && !least,
))]
pub(super) fn entry_role(null: bool, watched: bool, least: bool) -> EntryRole {
    if null || !watched {
        EntryRole::Skip
    } else if least {
        EntryRole::Tie
    } else {
        EntryRole::Lower
    }
}

/// Whether a commit can have moved the least value, its rows or who contributes them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !stands(ties as int, same_contributors, lower),
))]
pub(super) fn minimum_moved(ties: i128, same_contributors: bool, lower: bool) -> bool {
    ties != 0 || !same_contributors || lower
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
