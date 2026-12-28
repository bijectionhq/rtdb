//! The sizes of counts in a record, and which rows a record has still to count.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The least that one term of one row takes in a record: its digest.
pub(crate) const TERM_BYTES: usize = 32;

/// The least that the identity of one row takes in a record.
pub(crate) const ROW_BYTES: usize = 16;

#[cfg(verus_keep_ghost)]
verus! {
/// A sum of bytes stays at the end of the range, where no room admits it.
pub(crate) open spec fn capped(bytes: int) -> int {
    if bytes <= usize::MAX { bytes } else { usize::MAX as int }
}

pub(crate) open spec fn waits(time: i64, at: i64) -> bool { time < at && at < i64::MAX }
}

/// The least that `terms` terms take in a record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(32 * terms),
))]
pub(crate) fn term_bytes(terms: usize) -> usize {
    if terms <= usize::MAX / TERM_BYTES { terms * TERM_BYTES } else { usize::MAX }
}

/// The least that the counts of one row version with `terms` terms take in a record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(16 + 32 * terms),
))]
pub(crate) fn row_bytes(terms: usize) -> usize {
    if terms <= (usize::MAX - ROW_BYTES) / TERM_BYTES { ROW_BYTES + terms * TERM_BYTES } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(total + more),
))]
pub(crate) fn add_bytes(total: usize, more: usize) -> usize {
    if more <= usize::MAX - total { total + more } else { usize::MAX }
}

/// How many waiting rows the round after one of `rows` reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(2 * rows), rows > 0 ==> out > 0,
))]
pub(crate) fn next_round(rows: usize) -> usize {
    if rows <= usize::MAX / 2 { rows * 2 } else { usize::MAX }
}

/// A valid-time boundary that a later time still passes. The end of time is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(boundary) => boundary == at && waits(time, at),
        None => !waits(time, at),
    },
))]
pub(crate) fn boundary_ahead(time: i64, at: i64) -> Option<i64> {
    if time < at && at < i64::MAX { Some(at) } else { None }
}

/// Whether a row counts only from a later time on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> time < begins,
))]
pub(crate) fn begins_later(begins: i64, time: i64) -> bool {
    begins > time
}

/// Whether counts of `bytes` are the largest so far. Of two equal ones the first stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match most { Some(held) => held < bytes, None => true },
))]
pub(crate) fn is_larger(most: Option<usize>, bytes: usize) -> bool {
    match most {
        Some(held) => bytes > held,
        None => true,
    }
}

/// A typed table is read from its first version. Only a table whose rows are bounded is read from the write's own time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> typed && !bound))]
pub(crate) fn reads_every_version(typed: bool, bound: bool) -> bool {
    typed && !bound
}

/// Whether the held counts of a version stay, because they have as many terms as the new ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match held { Some(count) => terms <= count, None => false },
))]
pub(crate) fn keeps_held(held: Option<usize>, terms: usize) -> bool {
    match held {
        Some(count) => count >= terms,
        None => false,
    }
}

/// Whether no later write counts all rows of a place: it has counts, and its index does not begin with this record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held && !begun),
))]
pub(crate) fn is_counted(begun: bool, held: bool) -> bool {
    !begun && held
}

/// Whether a record tells the counts of a place under the name that it has for the index. Under the name of another build it
/// always does, since nothing is counted for this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (own_name ==> covered),
))]
pub(crate) fn is_told(own_name: bool, covered: bool) -> bool {
    !own_name || covered
}

/// Whether a table has rows to count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored && !dropped),
))]
pub(crate) fn has_rows(dropped: bool, stored: bool) -> bool {
    !dropped && stored
}
