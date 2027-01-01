//! Which rows, pages and bounds a point read still has to look at.
//!
//! `verification/verus/w20_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Only an erase after the upper bound of the system time still counts for the read.
pub open spec fn counted(times: Option<(i64, bool)>, upper: i64) -> bool {
    match times {
        None => true,
        Some((from, erase)) => from < upper || erase,
    }
}
}

/// Takes the mark of a row that got a version since the last settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == *old(pending), !*final(pending),
))]
pub(crate) fn take_pending(pending: &mut bool) -> bool {
    let was = *pending;
    *pending = false;
    was
}

/// Whether the bounds of a page, read as big-endian numbers, exclude each other, so that they say nothing of its rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> upper < lower,
))]
pub(crate) fn is_inverted(lower: u128, upper: u128) -> bool {
    lower > upper
}

/// Whether a version of `from` lies below the exclusive end of the system time that is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> from < upper,
))]
pub(crate) fn before_end(from: i64, upper: i64) -> bool {
    from < upper
}

/// Whether a page may hold a version that counts, by its earliest system time and whether it may hold an erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(times, upper),
))]
pub(crate) fn page_counts(times: Option<(i64, bool)>, upper: i64) -> bool {
    match times {
        None => true,
        Some((from, erase)) => erase || before_end(from, upper),
    }
}

/// Whether a row stands on an earlier page as well, by what the set of the rows seen says of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !first,
))]
pub(crate) fn is_repeated(first: bool) -> bool {
    !first
}

/// A refused resolution stops the search just like a resolved version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (answer != Ok::<bool, E>(true)),
))]
pub(super) fn stops_search<E>(answer: Result<bool, E>) -> bool {
    match answer {
        Ok(more) => !more,
        Err(_refusal) => true,
    }
}

#[cfg(test)]
#[test]
fn refusal_is_not_a_request_for_an_older_version() {
    assert!(stops_search(Err(1)));
    assert!(stops_search(Ok::<_, u8>(false)));
    assert!(!stops_search(Ok::<_, u8>(true)));
}
