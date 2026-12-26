//! What an apply reserves for a page, when it reuses an answer, and what the rows of its dependent input say.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Three-valued `or`: a true answer wins, and else one that is not known.
pub open spec fn any_of(one: Option<bool>, other: Option<bool>) -> Option<bool> {
    if one == Some(true) || other == Some(true) {
        Some(true)
    } else if one is None || other is None {
        None
    } else {
        Some(false)
    }
}
}

/// The bytes of `rows` rows of `width` bytes each, and `base` more. `None` past the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> (bytes as int == rows as int * width as int + base as int),
        out is None ==> (rows as int * width as int + base as int > usize::MAX as int),
))]
pub(super) fn page_bytes(rows: usize, width: usize, base: usize) -> Option<usize> {
    match rows.checked_mul(width) { Some(bytes) => bytes.checked_add(base), None => None }
}

/// The bytes of an array of `total` bytes beside its `buffers`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        buffers <= total ==> out as int + buffers as int == total as int,
        buffers > total ==> out == 0,
))]
pub(super) fn descriptor_bytes(total: usize, buffers: usize) -> usize {
    if buffers <= total { total - buffers } else { 0 }
}

/// What a document column reserves: four times its descriptors and its field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> (bytes as int == (descriptors as int + field as int) * 4),
        out is None ==> ((descriptors as int + field as int) * 4 > usize::MAX as int),
))]
pub(super) fn column_bytes(descriptors: usize, field: usize) -> Option<usize> {
    match descriptors.checked_add(field) { Some(bytes) => bytes.checked_mul(4), None => None }
}

/// Whether the rows that a page takes are all rows of the array.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> taken == length,
))]
pub(super) fn is_whole(taken: usize, length: usize) -> bool {
    taken == length
}

/// Whether a page may use an answer twice. One row has no other row to share its answer with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (rows == 0 || rows == 1),
))]
pub(super) fn may_reuse(rows: usize) -> bool {
    rows > 1
}

/// Whether the oldest answer goes before another one is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held >= most,
))]
pub(super) fn is_full(held: usize, most: usize) -> bool {
    held >= most
}

/// Whether a scan reads what the argument names and nothing else. Without an argument it has no predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !bound ==> (out <==> predicates == 0),
        bound ==> (out <==> (predicates == 1 && keyed)),
))]
pub(super) fn reads_key(bound: bool, predicates: usize, keyed: bool) -> bool {
    if bound { predicates == 1 && keyed } else { predicates == 0 }
}

/// Whether a row without a match still gives one row, with nulls for the dependent columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before == after && (left || single)),
))]
pub(super) fn gives_nulls(before: usize, after: usize, left: bool, single: bool) -> bool {
    before == after && (left || single)
}

/// Whether a semi apply keeps the row, or an anti apply where `semi` is false.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures semi ==> out == found, !semi ==> out != found,
))]
pub(super) fn keeps_row(found: bool, semi: bool) -> bool {
    if semi { found } else { !found }
}

/// The mark of the rows seen so far and one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == any_of(mark, row),
))]
pub(super) fn either(mark: Option<bool>, row: Option<bool>) -> Option<bool> {
    match (mark, row) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        (None, _) | (_, None) => None,
    }
}

/// Whether no later row changes the mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> mark == Some(true),
))]
pub(super) fn is_settled(mark: Option<bool>) -> bool {
    match mark { Some(found) => found, None => false }
}

/// A count and `more`. It stops at the greatest number that it can say.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        count as int + more as int <= u64::MAX as int ==> out as int == count as int + more as int,
        count as int + more as int > u64::MAX as int ==> out == u64::MAX,
))]
pub(super) fn counted(count: u64, more: u64) -> u64 {
    if more <= u64::MAX - count { count + more } else { u64::MAX }
}
