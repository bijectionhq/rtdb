//! Page budgets, routing, cursors and costs of typed answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn least(left: int, right: int) -> int { if left <= right { left } else { right } }

/// The rows that one batch of an ordered page asks for: the rest of the page and one more, 32, or the rest of the allowance.
pub open spec fn batch(limit: int, held: int, left: int) -> int {
    least(least(limit + 1 - held, 32), left)
}

/// Which of two windows an index seek keeps. A window that cannot be counted never displaces one.
pub open spec fn loses(counted: bool, incumbent: bool, dearer: bool) -> bool {
    (!counted || dearer) && incumbent
}
}

/// How many candidates an ordered page reads at once. It looks one row past its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held <= limit, limit < usize::MAX,
    ensures out == batch(limit as int, held as int, left as int), out <= 32, out <= left,
))]
pub(super) fn batch_rows(limit: usize, held: usize, left: usize) -> usize {
    let rest = limit - held + 1;
    let few = if rest <= 32 { rest } else { 32 };
    if few <= left { few } else { left }
}

/// Whether a selector of a membership has values, and no more than its index has columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < values && values <= columns),
))]
pub(super) fn selector_fits(values: usize, columns: usize) -> bool {
    values != 0 && values <= columns
}

/// Whether a column can hold a value of a selector. `typed` says whether its type admits the value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if null { nullable } else { typed },
))]
pub(super) fn column_admits(null: bool, nullable: bool, typed: bool) -> bool {
    if null { nullable } else { typed }
}

/// Whether a right page of a join was read under less than the full budget, so that its cursor has to be bound to the full one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining < limit),
))]
pub(super) fn is_narrowed(remaining: usize, limit: usize) -> bool {
    remaining < limit
}

/// Whether a cursor of a join points at a fact of the left page, whose identity it then binds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (skip > 0 || inside),
))]
pub(super) fn points_at_fact(skip: u32, inside: bool) -> bool {
    skip != 0 || inside
}

/// Whether a learned router was built for the vectors that a page ranks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (table && generation && projection && admitted),
))]
pub(super) fn router_fits(table: bool, generation: bool, projection: bool, admitted: bool) -> bool {
    table && generation && projection && admitted
}

/// Whether no router can change an answer, so that it does not watch them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exact || !unscoped),
))]
pub(super) fn ignores_routers(exact: bool, unscoped: bool) -> bool {
    exact || !unscoped
}

/// How many cells of a router its calibration requires of a page. It cannot require more than there are.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == least(calibrated as int, cells as int), out <= cells,
))]
pub(super) fn required_cells(calibrated: usize, cells: usize) -> usize {
    if calibrated <= cells { calibrated } else { cells }
}

/// The required cells that are left after one was scored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires required ==> remaining > 0,
    ensures out == remaining - (if required { 1int } else { 0int }),
))]
pub(super) fn cells_left(remaining: usize, required: bool) -> usize {
    if required { remaining - 1 } else { remaining }
}

/// The bytes that a page holds for the text statistics of its places, or `None` where no page can hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(bytes) ==> bytes == 128 * (match places { Some(places) => places as int, None => 0 }),
        out is None ==> (places matches Some(places) && 128 * places > u64::MAX),
))]
pub(super) fn statistics_bytes(places: Option<usize>) -> Option<u64> {
    match places {
        None => Some(0),
        Some(places) => if places as u64 <= 144_115_188_075_855_871 { Some(places as u64 * 128) } else { None },
    }
}

/// Whether an index window loses against the one that the seek holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == loses(counted, incumbent, dearer),
))]
pub(super) fn window_loses(counted: bool, incumbent: bool, dearer: bool) -> bool {
    incumbent && (!counted || dearer)
}

/// A count of candidates as the report of a seek holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == least(candidates as int, 65535),
))]
pub(super) fn reported(candidates: usize) -> u16 {
    if candidates <= 65535 { candidates as u16 } else { 65535 }
}

/// Whether a declared ordered index may answer. It has no unit, no staged row and no expired one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!unit && unstaged && !expiry),
))]
pub(super) fn may_order(unit: bool, unstaged: bool, expiry: bool) -> bool {
    !unit && unstaged && !expiry
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (arity == columns && same_section),
))]
pub(super) fn registry_matches(arity: usize, columns: usize, same_section: bool) -> bool {
    same_section && columns == arity
}
