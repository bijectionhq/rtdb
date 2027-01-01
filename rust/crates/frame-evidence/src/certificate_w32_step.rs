//! Where a page of a scan begins and ends, and which cut a frame or an embedded reply is evidence of.
//!
//! `verification/verus/w32_c08_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_domain::cell::CellRange;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What follows a page of a scan.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Turn {
    Last,
    /// The next page begins at this cell.
    Next(u64),
    Refused,
}

/// What the cut of an embedded reply shows.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EmbeddedCut {
    Stands,
    /// The kind of read needs a signed frame.
    Unsigned,
    OtherDatabase,
    OtherVersion,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn fresh(after: Option<&[u8]>, token: &[u8]) -> bool {
    token@.len() > 0 && match after { Some(previous) => token@ != previous@, None => true }
}

pub(super) open spec fn turned(end: Option<u64>, asked: Option<u64>, token: Option<bool>) -> Turn {
    match (end, token) {
        (_, None) => if end == asked { Turn::Last } else { Turn::Refused },
        (Some(cell), Some(fresh)) => if end != asked && fresh { Turn::Next(cell) } else { Turn::Refused },
        (None, Some(_)) => Turn::Refused,
    }
}

pub open spec fn started(first: u64, previous: Option<u64>, after: bool, bound: bool) -> Option<u64> {
    if after { if bound { previous } else { None } } else if previous is None { Some(first) } else { None }
}

pub(super) open spec fn embedded(allowed: bool, same_database: bool, held: u64, asked: u64) -> EmbeddedCut {
    if !allowed {
        EmbeddedCut::Unsigned
    } else if !same_database {
        EmbeddedCut::OtherDatabase
    } else if held != asked {
        EmbeddedCut::OtherVersion
    } else {
        EmbeddedCut::Stands
    }
}

}

/// A held boundary can never silently restart an unresumed scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == started(first, previous, after, bound)))]
pub(super) fn scan_start(first: u64, previous: Option<u64>, after: bool, bound: bool) -> Option<u64> {
    match previous {
        None => if after { None } else { Some(first) },
        Some(start) => if after && bound { Some(start) } else { None },
    }
}

/// Whether the hold of a scan is of this request, on the same incarnation, under the token that came with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_request && held == current && same_token))]
pub(super) fn hold_stands(same_request: bool, held: u64, current: u64, same_token: bool) -> bool {
    same_request && held == current && same_token
}

/// Whether two windows end at the same cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one == other))]
pub(super) fn same_end(one: Option<u64>, other: Option<u64>) -> bool {
    match (one, other) {
        (Some(one), Some(other)) => one == other,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fresh(after, token)))]
fn fresh_token(after: Option<&[u8]>, token: &[u8]) -> bool {
    if token.is_empty() { return false; }
    let Some(previous) = after else { return true };
    let repeated = previous == token;
    #[cfg(verus_keep_ghost)]
    proof! { if repeated { assert(previous@ =~= token@); } }
    !repeated
}

/// An unfinished scan advances only on a nonempty token distinct from the one just consumed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turned(end, asked, match next {
    Some(token) => Some(fresh(after, token)),
    None => None,
})))]
pub(super) fn page_turn(end: Option<u64>, asked: Option<u64>, after: Option<&[u8]>, next: Option<&[u8]>) -> Turn {
    let complete = same_end(end, asked);
    match (end, next) {
        (_, None) => if complete { Turn::Last } else { Turn::Refused },
        (Some(cell), Some(token)) => if !complete && fresh_token(after, token) { Turn::Next(cell) } else { Turn::Refused },
        (None, Some(_)) => Turn::Refused,
    }
}

/// Whether a feed cursor lies within the prefix that the reply shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> after > through))]
pub(super) fn is_within(after: u64, through: u64) -> bool {
    after <= through
}

/// Whether a window holds a cell. Its end is exclusive, and one past the largest cell where it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> start < end))]
pub(super) fn holds_a_cell(start: u64, end: u128) -> bool {
    (start as u128) < end
}

/// Whether a page is of one table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tables == 1))]
pub(super) fn is_of_one_table(tables: usize) -> bool {
    tables == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owner == home && tables == 1 && window.stands()))]
pub(super) fn home_page(owner: u32, home: u32, tables: usize, window: CellRange) -> bool {
    owner == home && is_of_one_table(tables) && holds_a_cell(window.start, window.end_wide())
}

/// A scan covers one requested window of one table, beginning each nonempty page at the held boundary.
#[allow(clippy::indexing_slicing, reason = "The singleton check guards the only index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == {
    &&& tables == 1
    &&& requested@.len() == 1
    &&& window.start == covered_from
    &&& window.stands()
    &&& forall|cell: int| #[trigger] window.holds(cell) ==> requested@[0].holds(cell)
}))]
pub(super) fn page_continues(tables: usize, requested: &[CellRange], window: CellRange, covered_from: u64) -> bool {
    is_of_one_table(tables) && requested.len() == 1 && window.start == covered_from
        && holds_a_cell(window.start, window.end_wide()) && requested[0].covers(&window)
}

/// Whether a frame shows that its database committed the version `asked`. A stationary decision does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && held == asked && witnesses))]
pub(super) fn shows_version(same_database: bool, held: u64, asked: u64, witnesses: bool) -> bool {
    same_database && held == asked && witnesses
}

/// Which cut an embedded reply is evidence of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == embedded(allowed, same_database, held, asked)))]
pub(super) fn embedded_cut(allowed: bool, same_database: bool, held: u64, asked: u64) -> EmbeddedCut {
    if !allowed {
        EmbeddedCut::Unsigned
    } else if !same_database {
        EmbeddedCut::OtherDatabase
    } else if held != asked {
        EmbeddedCut::OtherVersion
    } else {
        EmbeddedCut::Stands
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == started(first, previous, after, bound == Some(true)),
))]
pub(crate) fn held_start(first: u64, previous: Option<u64>, after: bool, bound: Option<bool>) -> Option<u64> {
    scan_start(first, previous, after, matches!(bound, Some(true)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if after > through { None } else { Some(owner == home && tables == 1 && window.stands()) }),
))]
pub(crate) fn owner_request(after: u64, through: u64, owner: u32, home: u32, tables: usize, window: CellRange) -> Option<bool> {
    if !is_within(after, through) { None } else { Some(home_page(owner, home, tables, window)) }
}
