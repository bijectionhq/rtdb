//! Selection movement, row estimates and stable greedy join planning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn preferred(left: Option<u64>, right: Option<u64>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => a <= b,
        (None, Some(_)) => false,
        (_, None) => true,
    }
}

pub open spec fn rank_of(rows: Option<u64>) -> (bool, u64) {
    match rows {
        Some(n) => (false, n),
        None => (true, 0),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rank_of(rows),
))]
pub(crate) fn input_rank(rows: Option<u64>) -> (bool, u64) {
    match rows {
        None => (true, 0),
        Some(n) => (false, n),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!direct || preferred(left, right)),
))]
pub(crate) fn build_left(direct: bool, left: Option<u64>, right: Option<u64>) -> bool {
    if !direct {
        return true;
    }
    match (left, right) {
        (Some(a), Some(b)) => a <= b,
        (Some(_), None) | (None, None) => true,
        (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left_first { (left, right) } else { (right, left) },
))]
pub(crate) fn build_estimates(left_first: bool, left: Option<u64>, right: Option<u64>) -> (Option<u64>, Option<u64>) {
    if left_first { (left, right) } else { (right, left) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (estimated && inner),
))]
pub(crate) fn record_evidence(estimated: bool, inner: bool) -> bool {
    estimated && inner
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!(parent && child)),
))]
pub(crate) fn outer_join_run(parent: bool, child: bool) -> bool {
    !(parent && child)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (outermost && reorderable),
))]
pub(crate) fn order_run(outermost: bool, reorderable: bool) -> bool {
    outermost && reorderable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (upper_decides && !lower_decides),
))]
pub(crate) fn selection_passes(upper_decides: bool, lower_decides: bool) -> bool {
    upper_decides && !lower_decides
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if total + rows <= u64::MAX { (total + rows) as u64 } else { u64::MAX },
))]
pub(crate) fn literal_total(total: u64, rows: u64) -> u64 {
    total.saturating_add(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if empty { Some(0u64) } else { rows },
))]
pub(crate) fn scan_estimate(empty: bool, rows: Option<u64>) -> Option<u64> {
    if empty { Some(0) } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1,
        match distinct {
            None => out == 4,
            Some(n) => out == if n == 0 { 1u64 } else { n },
        },
))]
pub(crate) fn equality_divisor(distinct: Option<u64>) -> u64 {
    match distinct {
        None => 4,
        Some(0) => 1,
        Some(n) => n,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((a_left && b_right) || (b_left && a_right)),
))]
pub(crate) fn opposing_keys(a_left: bool, b_right: bool, b_left: bool, a_right: bool) -> bool {
    (a_left && b_right) || (b_left && a_right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows <= 16),
))]
pub(crate) fn small_literal(rows: usize) -> bool {
    rows <= 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (leaves >= 3),
))]
pub(crate) fn reorder_without_stats(leaves: usize) -> bool {
    leaves >= 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unknown || (!consider_builds && sorted)),
))]
pub(crate) fn keep_order(unknown: bool, consider_builds: bool, sorted: bool) -> bool {
    unknown || (!consider_builds && sorted)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (planned && candidate && covered),
))]
pub(crate) fn joins_sides(planned: bool, candidate: bool, covered: bool) -> bool {
    planned && candidate && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty && covered),
))]
pub(crate) fn consume_condition(empty: bool, covered: bool) -> bool {
    !empty && covered
}
