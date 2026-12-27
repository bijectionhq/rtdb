//! Byte counts and half-open spans for weighing Arrow cells.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Return the cell count and the smallest whole number of bytes that holds one validity bit per cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (start <= end && end <= length),
        out matches Some(pair) ==> (
            pair.0 as int == end as int - start as int
            && pair.0 as int <= 8 * (pair.1 as int)
            && 8 * (pair.1 as int) < (pair.0 as int) + 8
        ),
))]
pub(super) fn span(start: usize, end: usize, length: usize) -> Option<(usize, usize)> {
    if start > end || end > length { return None; }
    let count = end - start;
    let marks = if count == 0 { 0 } else { 1 + (count - 1) / 8 };
    Some((count, marks))
}

/// The first and last logical rows whose physical runs contribute to a nonempty span.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start < end,
        out matches Some(pair) ==> (pair.0 == start && pair.1 as int + 1 == end as int),
))]
pub(super) fn run_rows(start: usize, end: usize) -> Option<(usize, usize)> {
    if start < end { Some((start, end - 1)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start <= end,
        out matches Some(pair) ==> pair == (start, end),
))]
pub(super) fn offsets(start: usize, end: usize) -> Option<(usize, usize)> {
    if start <= end { Some((start, end)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> left as int + right as int > usize::MAX as int,
        out matches Some(bytes) ==> bytes as int == left as int + right as int,
))]
pub(super) fn combined(left: usize, right: usize) -> Option<usize> {
    left.checked_add(right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count as int * width as int > usize::MAX as int,
        out matches Some(bytes) ==> bytes as int == count as int * width as int,
))]
pub(super) fn fixed(count: usize, width: usize) -> Option<usize> {
    count.checked_mul(width)
}
