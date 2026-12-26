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
    ensures out == (applies && !erase && !empty),
))]
pub(super) fn adds_coverage(applies: bool, erase: bool, empty: bool) -> bool {
    applies && !(erase || empty)
}

/// One new run replaces all the runs that meet it in the half-open join range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires place.0 <= place.1 <= count, count < usize::MAX,
    ensures
        out as int == place.0 as int + 1 + (count as int - place.1 as int),
        1 <= out <= count + 1,
        out > count <==> place.0 == place.1,
))]
pub(super) fn runs_after_join(count: usize, place: (usize, usize)) -> usize {
    count - (place.1 - place.0) + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (required > 1 && required > capacity),
))]
pub(super) fn reserve_runs(required: usize, capacity: usize) -> bool {
    required > capacity.max(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (valid_point && system_point),
))]
pub(super) fn single_cell(valid_point: bool, system_point: bool) -> bool {
    valid_point && system_point
}
