//! The bounds that a page tells of its rows, and which pages a lookup reads. Verus area `w20_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn all_time(from: i64, to: i64) -> bool { from == i64::MIN && to == i64::MAX }

/// The valid time that a row bears on. An erase bears on all of it, whatever its header says.
pub open spec fn bears_on(erase: bool, from: i64, to: i64) -> (i64, i64) {
    if erase { (i64::MIN, i64::MAX) } else { (from, to) }
}

pub open spec fn holds_within(range: Option<(u128, u128)>, iid: u128) -> bool {
    range matches Some(range) ==> range.0 <= iid && iid <= range.1
}

}

/// The valid time that the bounds of a page take from one row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bears_on(erase, from, to),
))]
pub(crate) fn row_span(erase: bool, from: i64, to: i64) -> (i64, i64) {
    if erase { (i64::MIN, i64::MAX) } else { (from, to) }
}

/// Whether bounds allow an erase, which covers all of valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> all_time(from, to),
))]
pub(crate) fn spans_all_time(from: i64, to: i64) -> bool {
    from == i64::MIN && to == i64::MAX
}

/// The time from which no row of a page is current, or unknown where one row's is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> range is Some,
        range matches Some(range) ==> out == Some(range.1),
))]
pub(crate) fn last_recency(range: Option<(i64, i64)>) -> Option<i64> {
    match range {
        Some((_, last)) => Some(last),
        None => None,
    }
}

/// Whether an id lies within the ids of a page. A page without a range may hold any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> holds_within(range, iid),
))]
pub(crate) fn within_ids(range: Option<(u128, u128)>, iid: u128) -> bool {
    match range {
        Some((first, last)) => first <= iid && iid <= last,
        None => true,
    }
}

/// Whether a page is kept after the answer of a test that it may lack.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> answer != Some(false),
))]
pub(crate) fn not_ruled_out(answer: Option<bool>) -> bool {
    match answer {
        Some(passed) => passed,
        None => true,
    }
}

/// Whether a page tells both bounds that a scan skips by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (temporal && recency),
))]
pub(crate) fn tells_bounds(temporal: bool, recency: bool) -> bool {
    temporal && recency
}

/// The least time that a scan asks for, valid or system.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= valid && out <= system,
        out == valid || out == system,
))]
pub(crate) fn least_time(valid: i64, system: i64) -> i64 {
    if valid <= system { valid } else { system }
}

/// Whether a scan projects the times of its rows as they are stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (projects && !clamps),
))]
pub(crate) fn projects_stored_times(projects: bool, clamps: bool) -> bool {
    projects && !clamps
}
