//! Arrow union cardinality, nullability and physical field constraints.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn dense(non_null: usize) -> bool { non_null >= 2 }
pub open spec fn has_null(total: usize, non_null: usize) -> bool { total != non_null }
pub open spec fn count(total: usize, nullable: bool) -> int {
    if nullable && total > 0 { total - 1 } else { total as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (legs <= 127),
))]
pub(crate) fn union_fits(legs: usize) -> bool {
    legs <= 127
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == dense(non_null),
))]
pub(crate) fn needs_union(non_null: usize) -> bool {
    non_null > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_null(total, non_null),
))]
pub(crate) fn null_leg(total: usize, non_null: usize) -> bool {
    total != non_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size >= 0),
))]
pub(crate) fn valid_list_size(size: i32) -> bool {
    size >= 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable && dense),
))]
pub(crate) fn clear_key_nullability(nullable: bool, dense: bool) -> bool {
    nullable && dense
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty && !encoded),
))]
pub(crate) fn run_value(empty: bool, encoded: bool) -> bool {
    !empty && !encoded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if size <= i32::MAX { Some(size as i32) } else { None },
))]
pub(crate) fn binary_width(size: u32) -> Option<i32> {
    if size <= i32::MAX as u32 { Some(size as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nullable && !key_null && key@ == "key"@ && value@ == "value"@),
))]
pub(crate) fn map_layout(nullable: bool, key_null: bool, key: &str, value: &str) -> bool {
    !nullable && !key_null && key == "key" && value == "value"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable && !null_type),
))]
pub(crate) fn wrap_nullable(nullable: bool, null_type: bool) -> bool {
    nullable && !null_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count(total, nullable),
))]
pub(crate) fn non_null_count(total: usize, nullable: bool) -> usize {
    if nullable && total != 0 { total - 1 } else { total }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable || empty),
))]
pub(crate) fn initial_null(nullable: bool, empty: bool) -> bool {
    nullable || empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable == seen_null && distinct == expected),
))]
pub(crate) fn same_legs(nullable: bool, seen_null: bool, distinct: usize, expected: usize) -> bool {
    nullable == seen_null && distinct == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nullable && !end_null && ends@ == "run_ends"@ && values@ == "values"@),
))]
pub(crate) fn run_layout(nullable: bool, end_null: bool, ends: &str, values: &str) -> bool {
    !nullable && !end_null && ends == "run_ends" && values == "values"
}
