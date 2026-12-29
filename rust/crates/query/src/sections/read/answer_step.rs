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

/// Committed and staged spatial candidates must both pass database access and valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (allowed && valid)))]
// lean-link: served_page = RTDB.Read.PageLaws.spatialCandidate
pub(super) fn admits_spatial_row(allowed: bool, valid: bool) -> bool {
    allowed && valid
}

/// Row evidence also covers a count over a fixed set of places without staged edits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows || (count && unstaged && closed)),
))]
pub(super) fn capture_step(rows: bool, count: bool, unstaged: bool, closed: bool) -> bool {
    rows || (count && unstaged && closed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visible && valid && admitted && (membership ==> selected)),
))]
pub(super) fn addition_step(visible: bool, valid: bool, admitted: bool, membership: bool, selected: bool) -> bool {
    admits_spatial_row(visible, valid) && admitted && (!membership || selected)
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

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn progress(examined: usize, inside: bool) -> bool {
    examined > 0 && inside
}

pub(super) open spec fn debited(left: usize, examined: usize) -> Option<usize> {
    if examined <= left { Some((left - examined) as usize) } else { None }
}

pub(super) open spec fn scans(is_open: bool, held: usize, start: usize, limit: usize) -> bool {
    is_open && start <= held <= start + limit
}
}

/// A nonterminal expiry window must have spent work and left its cursor inside the current range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == progress(examined, inside)))]
pub(super) fn can_resume(examined: usize, inside: bool) -> bool {
    examined != 0 && inside
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == debited(left, examined)))]
pub(super) fn charge(left: usize, examined: usize) -> Option<usize> {
    left.checked_sub(examined)
}

/// An expiry at the cut is already dead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> cut < i64::MAX,
    out matches Some(first) ==> first == cut + 1,
))]
pub(super) fn first_live(cut: i64) -> Option<i64> {
    cut.checked_add(1)
}

/// Read one lookahead beyond the requested rows of this run.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == scans(is_open, held, start, limit)))]
pub(super) fn needs_batch(is_open: bool, held: usize, start: usize, limit: usize) -> bool {
    is_open && start <= held && held - start <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_place && inside)))]
// lean-link: served_page = RTDB.Read.PageLaws.expiryPosting
pub(super) fn posting_belongs(same_place: bool, inside: bool) -> bool {
    same_place && inside
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (current && selected && beyond)))]
// lean-link: served_page = RTDB.Read.PageLaws.expiryVisible
pub(super) fn visible(current: bool, selected: bool, beyond: bool) -> bool {
    current && selected && beyond
}

/// Only predicates inspecting the value of _id need its storage prefix removed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (compare_id || in_id || prefix_id),
))]
pub(super) fn needs_logical_id(compare_id: bool, in_id: bool, prefix_id: bool) -> bool {
    compare_id || in_id || prefix_id
}

/// A missing suffix on a present key is a decoding error, never a null cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    null ==> out == Ok(None),
    !null && suffix is None ==> out == Err(()),
    !null && suffix is Some ==> out == Ok(suffix),
))]
pub(super) fn logical_id_cell(null: bool, suffix: Option<&[u8]>) -> Result<Option<&[u8]>, ()> {
    match (null, suffix) {
        (true, _) => Ok(None),
        (false, Some(id)) => Ok(Some(id)),
        (false, None) => Err(()),
    }
}

#[cfg(test)]
mod expiry_tests {
    use super::{can_resume, charge, first_live, needs_batch, posting_belongs, visible};

    #[test]
    fn only_a_charged_window_inside_the_range_can_resume() {
        assert_eq!(charge(3, 3), Some(0));
        assert_eq!(charge(2, 3), None);
        assert!(can_resume(1, true));
        assert!(!can_resume(0, true));
        assert!(!can_resume(1, false));
    }

    #[test]
    fn the_live_cut_and_the_page_lookahead_are_strict() {
        assert_eq!(first_live(-1), Some(0));
        assert_eq!(first_live(i64::MAX), None);
        assert!(needs_batch(true, 7, 4, 3));
        assert!(!needs_batch(true, 8, 4, 3));
        assert!(!needs_batch(false, 7, 4, 3));
    }

    #[test]
    fn stale_postings_and_cursor_ties_do_not_emit_rows() {
        assert!(!posting_belongs(false, true));
        assert!(!posting_belongs(true, false));
        assert!(!visible(false, true, true));
        assert!(!visible(true, true, false));
        assert!(!visible(true, false, true));
        assert!(visible(true, true, true));
    }
}

#[cfg(test)]
mod spatial_tests {
    use super::{addition_step, admits_spatial_row};

    #[test]
    fn committed_and_staged_spatial_candidates_share_access_and_valid_time() {
        for (allowed, valid, expected) in [(false, false, false), (false, true, false), (true, false, false), (true, true, true)] {
            assert_eq!(admits_spatial_row(allowed, valid), expected);
            assert_eq!(addition_step(allowed, valid, true, false, false), expected);
            assert_eq!(addition_step(allowed, valid, true, true, true), expected);
        }
        assert!(!addition_step(true, true, false, false, true));
        assert!(!addition_step(true, true, true, true, false));
    }
}
