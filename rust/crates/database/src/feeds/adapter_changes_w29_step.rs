//! Which rows, ranges and erases a page of the adapter's change feed reads.
//!
//! `verification/verus/w29_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Where the comparison of a registry starts for a cursor at `after`.
pub open spec fn compared_from(after: u64, inherited: Option<u64>, root: Option<u64>) -> u64 {
    match root {
        Some(root) => if inherited == Some(after) && root > after { root } else { after },
        None => after,
    }
}

/// The versions that a restore undid: above its cut, and at or below its record.
pub open spec fn undone(at: u64, cap: u64, record: u64) -> bool {
    cap < at <= record
}

}

/// The version that a registry is compared from. The version that a fork inherited its rows at has none of them in its own
/// history, so the comparison starts at the root of the birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == compared_from(after, inherited, root),
    out >= after,
))]
pub(crate) fn comparison_start(after: u64, inherited: Option<u64>, root: Option<u64>) -> u64 {
    match (inherited, root) {
        (Some(inherited), Some(root)) => if inherited == after && root > after { root } else { after },
        _ => after,
    }
}

/// Whether a posting of a place names a row that the page may show. `listed` is `None` where the caller lists no rows of the place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> written && listed != Some(false)))]
pub(crate) fn counts_row(written: bool, listed: Option<bool>) -> bool {
    match listed {
        Some(listed) => written && listed,
        None => written,
    }
}

/// Whether a requested range holds no key. `bounded` says of its end whether it is empty, which bounds nothing, and whether the
/// start is at or past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (bounded matches Some(end) && !end.0 && end.1),
))]
pub(crate) fn holds_no_key(bounded: Option<(bool, bool)>) -> bool {
    match bounded {
        Some((no_end, passed)) => !no_end && passed,
        None => false,
    }
}

/// Whether an erase at `at` is of the interval that a restore undid: above its cut, and at or below its record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> undone(at, cap, record)))]
pub(crate) fn undone_at(at: u64, cap: u64, record: u64) -> bool {
    cap < at && at <= record
}

/// What an erase took from a reader, as (reads, may have read). One who opened past the erase never read what it took.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    opened_past ==> !out.0 && !out.1,
    !opened_past ==> out.0 == reads && out.1 == may_read,
))]
pub(crate) fn taken_from_reader(opened_past: bool, reads: bool, may_read: bool) -> (bool, bool) {
    (!opened_past && reads, !opened_past && may_read)
}
