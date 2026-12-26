//! The bounds of a first-expiry read: which places it takes, where a search of one goes on, and which entries still count.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The earlier of two instants, either of which may be missing.
pub open spec fn earliest_of(one: Option<i64>, other: Option<i64>) -> Option<i64> {
    match (one, other) {
        (Some(one), Some(other)) => if one <= other { Some(one) } else { Some(other) },
        (Some(_), None) => one,
        (None, _) => other,
    }
}

pub open spec fn sought(limit: usize) -> usize {
    if limit < usize::MAX { (limit + 1) as usize } else { usize::MAX }
}

/// The least key above `last`.
pub open spec fn above(last: Seq<u8>) -> Seq<u8> {
    last.push(0u8)
}

pub open spec fn standing(expires: Option<i64>, valid: bool, nominated: bool) -> Option<i64> {
    if valid && nominated { expires } else { None }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count <= limit,
))]
pub(crate) fn within_places(count: usize, limit: usize) -> bool {
    count <= limit
}

/// How many places to ask the index for: one above the limit, so that a full answer shows that there are too many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sought(limit),
))]
pub(crate) fn places_sought(limit: usize) -> usize {
    if limit == usize::MAX { limit } else { limit + 1 }
}

/// Where the search of the next place ends: only an expiry before the first one already found can change the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if found is Some { found } else { end },
))]
pub(crate) fn search_end(found: Option<i64>, end: Option<i64>) -> Option<i64> {
    match found {
        Some(at) => Some(at),
        None => end,
    }
}

/// Whether the search has passed its range. An empty upper key bounds nothing, and `reached` says that the next key is not
/// below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> upper_bytes > 0 && reached,
))]
pub(crate) fn range_passed(upper_bytes: usize, reached: bool) -> bool {
    upper_bytes != 0 && reached
}

/// Where the search goes on after the last key that a window resolved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == above(last@),
))]
pub(crate) fn key_after(last: Vec<u8>) -> Vec<u8> {
    let mut next = last;
    next.push(0);
    next
}

/// The expiry of a stored row, if the selection takes the row and an entry names it at that instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == standing(expires, valid, nominated),
))]
pub(crate) fn confirmed(expires: Option<i64>, valid: bool, nominated: bool) -> Option<i64> {
    if nominated && valid { expires } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == earliest_of(one, other),
))]
pub(crate) fn sooner(one: Option<i64>, other: Option<i64>) -> Option<i64> {
    match (one, other) {
        (Some(one), Some(other)) => if other < one { Some(other) } else { Some(one) },
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}

/// What the rows of a finished read still hold of the budget, given what was held before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        charged >= before ==> out == charged - before,
        charged < before ==> out == 0,
))]
pub(crate) fn read_charge(charged: u64, before: u64) -> u64 {
    if charged > before { charged - before } else { 0 }
}
