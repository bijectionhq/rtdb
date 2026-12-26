//! Expression budgets, truth and comparison failures, timestamp and decimal domains.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn case_width_rule(count: usize, bound: usize) -> bool {
    count > 0 && count <= bound
}

pub open spec fn truth_failure_rule(failed: bool, truth: bool) -> bool {
    failed || !truth
}

pub open spec fn branch_failure_rule(left: bool, right: bool) -> bool {
    left || right
}

pub open spec fn comparison_failure_rule(left: bool, right: bool, comparable: bool) -> bool {
    left || right || !comparable
}

pub open spec fn operands_present_rule(left_null: bool, right_null: bool) -> bool {
    !left_null && !right_null
}

pub open spec fn instant_valid_rule(instant: i64, min: i64, max: i64) -> bool {
    min <= instant && instant <= max
}

pub open spec fn cast_target_rule(precision: u8, scale: u8, bound: u8) -> bool {
    precision > 0 && precision <= bound && scale <= precision
}

pub open spec fn precision_valid_rule(precision: u8, bound: u8) -> bool {
    precision > 0 && precision <= bound
}

pub open spec fn decimal_fits_rule(scale: u8, bound: u8, fits: bool) -> bool {
    scale <= bound && fits
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if used as int + added as int <= usize::MAX { used as int + added as int } else { usize::MAX as int },
))]
pub(crate) fn node_count(used: usize, added: usize) -> usize {
    used.saturating_add(added)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if depth < usize::MAX { depth as int + 1 } else { depth as int },
))]
pub(crate) fn child_depth(depth: usize) -> usize {
    depth.saturating_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact == Some(count) || (exact is None && count > 0)),
))]
pub(crate) fn arity(count: usize, exact: Option<usize>) -> bool {
    match exact {
        Some(n) => count == n,
        None => count > 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> case_width_rule(count, bound),
))]
pub(crate) fn case_width(count: usize, bound: usize) -> bool {
    count > 0 && count <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> truth_failure_rule(failed, truth),
))]
pub(crate) fn truth_failure(failed: bool, truth: bool) -> bool {
    failed || !truth
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> branch_failure_rule(left, right),
))]
pub(crate) fn branch_failure(left: bool, right: bool) -> bool {
    left || right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> comparison_failure_rule(left, right, comparable),
))]
pub(crate) fn comparison_failure(left: bool, right: bool, comparable: bool) -> bool {
    left || right || !comparable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> value == Some(true),
))]
pub(crate) fn holds_truth(value: Option<bool>) -> bool {
    matches!(value, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> operands_present_rule(left_null, right_null),
))]
pub(crate) fn operands_present(left_null: bool, right_null: bool) -> bool {
    !left_null && !right_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> instant_valid_rule(instant, min, max),
))]
pub(crate) fn instant_valid(instant: i64, min: i64, max: i64) -> bool {
    min <= instant && instant <= max
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cast_target_rule(precision, scale, bound),
))]
pub(crate) fn cast_target(precision: u8, scale: u8, bound: u8) -> bool {
    precision > 0 && precision <= bound && scale <= precision
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> precision_valid_rule(precision, bound),
))]
pub(crate) fn precision_valid(precision: u8, bound: u8) -> bool {
    precision > 0 && precision <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> decimal_fits_rule(scale, bound, fits),
))]
pub(crate) fn decimal_fits(scale: u8, bound: u8, fits: bool) -> bool {
    scale <= bound && fits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= left, out >= right, out == left || out == right,
))]
pub(crate) fn common_scale(left: u8, right: u8) -> u8 {
    if left > right { left } else { right }
}
