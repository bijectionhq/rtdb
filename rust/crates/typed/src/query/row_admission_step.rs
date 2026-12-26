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

/// Whether distinct unit-row identities stay within the page limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (identities <= limit),
))]
pub const fn unit_rows_limit_valid(identities: usize, limit: usize) -> bool {
    identities <= limit
}
