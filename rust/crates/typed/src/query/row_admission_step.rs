//! Physical cursor, progress and page-size decisions.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.rowBoundary
pub open spec fn row_boundary_spec(valid: bool, advanced: Option<bool>, covered: Option<bool>) -> bool {
    valid && advanced != Some(false) && covered != Some(false)
}

// lean-link: served_page = RTDB.Read.PageLaws.samePrecision
pub open spec fn same_precision(lower: Option<bool>, upper: Option<bool>) -> bool {
    lower == None || upper == None || lower == upper
}

// lean-link: served_page = RTDB.Read.PageLaws.unitEnd
pub open spec fn unit_end_spec(identities: usize, limit: usize, resume: Option<Option<bool>>) -> bool {
    identities <= limit && (resume == None || resume == Some(Some(true)))
}

// lean-link: served_page = RTDB.Read.PageLaws.orderedEnd
pub open spec fn ordered_end_spec(selected: bool, precise: bool, advanced: Option<bool>, covered: Option<bool>) -> bool {
    selected && precise && advanced != Some(false) && covered != Some(false)
}
}

/// An authored order bound may omit its place. An encoded empty place is never an omission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (1 <= id <= most && (place is None || (place matches Some(n) && 1 <= n <= most))),
))]
pub(crate) fn row_address(id: usize, place: Option<usize>, most: usize) -> bool {
    if id == 0 || id > most { return false; }
    match place { Some(n) => n != 0 && n <= most, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (ties && 1 <= id <= most && (place is None || (place matches Some(n) && 1 <= n <= most && allowed))),
))]
pub(crate) fn ordered_cursor(ties: bool, id: usize, place: Option<usize>, most: usize, allowed: bool) -> bool {
    ties && row_address(id, place, most) && (place.is_none() || allowed)
}

/// A returned cursor must pass the exclusive lower bound even on an empty
/// page. On a nonempty page it must also cover the last row. Either comparison
/// is absent only when its operand is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == row_boundary_spec(valid, advanced, covered),
    out && advanced.is_some() ==> advanced == Some(true),
    out && covered.is_some() ==> covered == Some(true),
))]
pub fn admits_row_boundary(valid: bool, advanced: Option<bool>, covered: Option<bool>) -> bool {
    valid && advanced.unwrap_or(true) && covered.unwrap_or(true)
}

/// A selected lower bound may be coarser than the continuation returned by the serving engine.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ordered_end_spec(selected, precise, advanced, covered),
))]
pub(crate) fn ordered_end(selected: bool, precise: bool, advanced: Option<bool>, covered: Option<bool>) -> bool {
    admits_row_boundary(selected && precise, advanced, covered)
}

/// Whether both optional primary row cursors parsed cleanly when present.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_after == has_lower && has_resume == has_boundary),
))]
pub const fn primary_cursor_presence_valid(
    has_after: bool,
    has_lower: bool,
    has_resume: bool,
    has_boundary: bool,
) -> bool {
    has_after == has_lower && has_resume == has_boundary
}

/// Each parsed cursor records whether it includes a valid start.
/// A present but malformed cursor cannot be mistaken for an unbounded page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (after == lower.is_some() && resume == upper.is_some()
        && (lower is None || selected) && same_precision(lower, upper)),
))]
pub(crate) fn primary_bounds(
    after: bool, lower: Option<bool>, resume: bool, upper: Option<bool>, selected: bool,
) -> bool {
    if !primary_cursor_presence_valid(after, lower.is_some(), resume, upper.is_some()) { return false; }
    if lower.is_some() && !selected { return false; }
    match (lower, upper) {
        (Some(start), Some(end)) => start == end,
        _ => true,
    }
}

/// Whether distinct unit-row identities stay within the page limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (identities <= limit),
))]
pub const fn unit_rows_limit_valid(identities: usize, limit: usize) -> bool {
    identities <= limit
}

/// The outer option denotes the continuation, the inner one a last identity to compare with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == unit_end_spec(identities, limit, resume),
))]
pub(crate) fn unit_end(identities: usize, limit: usize, resume: Option<Option<bool>>) -> bool {
    unit_rows_limit_valid(identities, limit) && matches!(resume, None | Some(Some(true)))
}

/// Whether an `InstantSeries` query names exactly one of `ids` or `prefix` and fits `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((ids_empty == has_prefix) && rows_len <= limit),
))]
pub const fn instant_series_selector_valid(
    ids_empty: bool,
    has_prefix: bool,
    rows_len: usize,
    limit: usize,
) -> bool {
    (ids_empty == has_prefix) && rows_len <= limit
}

/// Whether an `InstantSeries` lower/upper cursor pair parsed and agreed on context digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_after == has_lower && has_resume == has_upper && (!(has_lower && has_upper) || contexts_match)),
))]
pub const fn instant_series_cursors_aligned(
    has_after: bool,
    has_lower: bool,
    has_resume: bool,
    has_upper: bool,
    contexts_match: bool,
) -> bool {
    has_after == has_lower
        && has_resume == has_upper
        && (!(has_lower && has_upper) || contexts_match)
}

/// A `Total` answer with count 0 must have every coefficient sum equal to 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (count != 0u64 || all_sums_zero),
))]
pub const fn total_answer_valid(count: u64, all_sums_zero: bool) -> bool {
    count != 0 || all_sums_zero
}
