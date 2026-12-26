//! How many rows a leaf holds, and which rows an insertion adds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an insertion goes, by the number of its rows.
#[derive(Clone, Copy)]
pub(super) enum Insertion {
    /// The trie stays as it is.
    Nothing,
    /// One row, whose IID is read before the walk.
    One,
    Many,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first row after the `count` rows from `start` on.
pub(super) open spec fn end_of(start: int, count: int) -> int { start + count }

/// Whether `row` is one of the `count` rows from `start` on.
pub(super) open spec fn in_range(row: int, start: int, count: int) -> bool { start <= row < end_of(start, count) }

}

/// Whether a trie can hold rows under these limits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (log == 0 || page == 0)))]
pub(super) fn limits_stand(log: usize, page: usize) -> bool {
    log > 0 && page > 0
}

/// The rows of a leaf, sorted and pending ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sorted + pending <= usize::MAX,
    ensures out == sorted + pending,
))]
pub(super) fn rows_held(sorted: usize, pending: usize) -> usize {
    sorted + pending
}

/// Whether a leaf holds no row at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sorted + pending == 0))]
pub(super) fn holds_none(sorted: usize, pending: usize) -> bool {
    sorted == 0 && pending == 0
}

/// Whether the sorted rows of a leaf are all of its rows, so that no merge is needed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> pending > 0))]
pub(super) fn is_settled(pending: usize) -> bool {
    pending == 0
}

/// The exclusive end of a range of rows, if a row can name it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> start + count > u32::MAX,
        out matches Some(end) ==> end == end_of(start as int, count as int),
))]
pub(super) fn range_end(start: u32, count: u32) -> Option<u32> {
    if count > u32::MAX - start { None } else { Some(start + count) }
}

/// How an insertion of `rows` rows goes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> rows == 0,
        out is Many <==> rows > 1,
))]
pub(super) fn insertion(rows: usize) -> Insertion {
    if rows == 0 {
        Insertion::Nothing
    } else if rows == 1 {
        Insertion::One
    } else {
        Insertion::Many
    }
}
