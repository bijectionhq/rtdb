//! Ordered operand plans for the syntax reader. Missing slots contribute no visit.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn stack_bytes(red_zone: usize) -> int {
    red_zone as int * 8
}

pub open spec fn pair<T>(first: T, second: T) -> Seq<T> {
    seq![first, second]
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == pair(left, right),
))]
pub(crate) fn binary<T>(left: T, right: T) -> [T; 2] {
    [left, right]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == value,
        out@[1] == low,
        out@[2] == high,
))]
pub(crate) fn between<T>(value: T, low: T, high: T) -> [T; 3] {
    [value, low, high]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == Some(value),
        out@[1] == Some(matcher),
        out@[2] == suffix,
))]
pub(crate) fn pattern<T>(value: T, matcher: T, suffix: Option<T>) -> [Option<T>; 3] {
    [Some(value), Some(matcher), suffix]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == Some(value),
        out@[1] == from,
        out@[2] == length,
))]
pub(crate) fn substring<T>(value: T, from: Option<T>, length: Option<T>) -> [Option<T>; 3] {
    [Some(value), from, length]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == Some(value),
        out@[1] == Some(placing),
        out@[2] == Some(from),
        out@[3] == length,
))]
pub(crate) fn overlay<T>(value: T, placing: T, from: T, length: Option<T>) -> [Option<T>; 4] {
    [Some(value), Some(placing), Some(from), length]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == chars,
        out@[1] == Some(value),
))]
pub(crate) fn trim<T>(chars: Option<T>, value: T) -> [Option<T>; 2] {
    [chars, Some(value)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == limit,
        out@[1] == offset,
        out@[2] == fetch,
))]
pub(crate) fn pagination<T>(limit: Option<T>, offset: Option<T>, fetch: Option<T>) -> [Option<T>; 3] {
    [limit, offset, fetch]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == selection,
        out@[1] == having,
))]
pub(crate) fn filters<T>(selection: Option<T>, having: Option<T>) -> [Option<T>; 2] {
    [selection, having]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == Some(start),
        out@[1] == end,
))]
pub(crate) fn bounds<T>(start: T, end: Option<T>) -> [Option<T>; 2] {
    [Some(start), end]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == pair(valid, system),
))]
pub(crate) fn temporal_axes<T>(valid: T, system: T) -> [T; 2] {
    [valid, system]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == pair(condition, result),
))]
pub(crate) fn case_branch<T>(condition: T, result: T) -> [T; 2] {
    [condition, result]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires red_zone <= usize::MAX / 8,
    ensures out == stack_bytes(red_zone),
))]
pub(crate) fn walk_stack(red_zone: usize) -> usize {
    red_zone * 8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == pair(arguments, within_group)))]
pub(crate) fn call_orders<T>(arguments: T, within_group: T) -> [T; 2] {
    [arguments, within_group]
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn set_operands_and_aggregate_orders_preserve_source_order() {
    assert_eq!(binary(1, 2), [1, 2]);
    assert_eq!(call_orders(3, 4), [3, 4]);
}
