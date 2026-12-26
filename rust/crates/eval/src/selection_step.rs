//! Where a walk over the active rows of a mask stands, and which row it gives next.
//!
//! `verification/verus/w26_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The rows that a walk from `span.0` up to `span.1` still gives.
pub open spec fn left(span: (usize, usize)) -> int {
    if span.0 < span.1 { span.1 - span.0 } else { 0 }
}

}

/// The span of a mask that takes every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == 0, left(out) == len,
))]
pub(super) fn whole_span(len: usize) -> (usize, usize) {
    (0, len)
}

/// The span of a mask that takes one row. The last `usize` names no row, since no batch has one more than it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == row,
        left(out) == if row < usize::MAX { 1int } else { 0 },
))]
pub(super) fn single_span(row: usize) -> (usize, usize) {
    if row < usize::MAX { (row, row + 1) } else { (row, row) }
}

/// The row that a walk at `at` gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(row) ==> row == at,
        out is None <==> left((at, end)) == 0,
))]
pub(super) fn span_row(at: usize, end: usize) -> Option<usize> {
    if at < end { Some(at) } else { None }
}

/// Where the walk stands after that row. At its end it stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        at < end ==> out == at + 1 && left((out, end)) == left((at, end)) - 1,
        at >= end ==> out == at,
))]
pub(super) fn span_after(at: usize, end: usize) -> usize {
    if at < end { at + 1 } else { at }
}

/// The row that a walk over listed rows gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(row) ==> at < rows@.len() && row == rows@[at as int],
        out is None <==> at >= rows@.len(),
))]
#[allow(clippy::indexing_slicing, reason = "The comparison bounds the place.")]
pub(super) fn listed_row(rows: &[usize], at: usize) -> Option<usize> {
    if at < rows.len() { Some(rows[at]) } else { None }
}
