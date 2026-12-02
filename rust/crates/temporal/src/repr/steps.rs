#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn contains(interval: (i64, i64), point: i64) -> bool {
    interval.0 <= point < interval.1
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cell.0 <= point < cell.1, span.0 < span.1,
        !(span.0 <= point < span.1),
    ensures
        out.0 <= point < out.1,
        out == if span.1 <= point {
            (if cell.0 > span.1 { cell.0 } else { span.1 }, cell.1)
        } else {
            (cell.0, if cell.1 < span.0 { cell.1 } else { span.0 })
        },
        forall|candidate: i64| #[trigger] contains(out, candidate) ==>
            contains(cell, candidate) && !contains(span, candidate),
))]
pub(crate) fn retain_uncovered(cell: (i64, i64), span: (i64, i64), point: i64) -> (i64, i64) {
    if span.1 <= point {
        (cell.0.max(span.1), cell.1)
    } else {
        (cell.0, cell.1.min(span.0))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left_end < right_start),
))]
pub(crate) fn separated(left_end: i64, right_start: i64) -> bool {
    left_end < right_start
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left.0 <= left.1, right.0 <= right.1,
        left.0 <= right.1, right.0 <= left.1,
    ensures
        out.0 == if left.0 < right.0 { left.0 } else { right.0 },
        out.1 == if left.1 > right.1 { left.1 } else { right.1 },
        forall|point: i64| #[trigger] contains(out, point) ==
            (contains(left, point) || contains(right, point)),
))]
pub(crate) fn join_connected(left: (i64, i64), right: (i64, i64)) -> (i64, i64) {
    (left.0.min(right.0), left.1.max(right.1))
}
