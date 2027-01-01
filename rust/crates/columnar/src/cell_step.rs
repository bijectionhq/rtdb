//! Pure verified layout, nullability, span-selection, and byte-accounting steps for `cell.rs`.
//!
//! Covers observed-type metadata byte bounds, leaf-leg batched type accounting,
//! struct/sequence/timestamp payload byte bounds, unannotated and plain-integer readability guards,
//! cell layout validity, undefined/null predicates, numeric span selection bounds, and leaf-leg matching.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Computes the checked observed-type metadata overhead `field_size * 16 + 256`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == field_size as int * 16 + 256,
        out is None ==> (field_size as int * 16 > usize::MAX as int)
            || (field_size as int * 16 + 256 > usize::MAX as int),
))]
pub fn cell_type_overhead_bytes(field_size: usize) -> Option<usize> {
    let scaled = match field_size.checked_mul(16) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(256)
}

/// Computes `acc + (field_size * 16 + 256) * count` for one deduplicated leaf leg's observed-type budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == acc as int + (field_size as int * 16 + 256) * count as int,
        out is None ==> (field_size as int * 16 > usize::MAX as int)
            || (field_size as int * 16 + 256 > usize::MAX as int)
            || ((field_size as int * 16 + 256) * count as int > usize::MAX as int)
            || (acc as int + (field_size as int * 16 + 256) * count as int > usize::MAX as int),
))]
pub fn leaf_leg_type_bytes(field_size: usize, count: usize, acc: usize) -> Option<usize> {
    let per_item = match cell_type_overhead_bytes(field_size) {
        Some(v) => v,
        None => return None,
    };
    let leg_bytes = match per_item.checked_mul(count) {
        Some(v) => v,
        None => return None,
    };
    acc.checked_add(leg_bytes)
}

/// Computes the checked struct child payload charge `total + name_len + 64 + child_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == total as int + name_len as int + 64 + child_bytes as int,
        out is None ==> (name_len as int + 64 > usize::MAX as int)
            || (total as int + name_len as int + 64 > usize::MAX as int)
            || (total as int + name_len as int + 64 + child_bytes as int > usize::MAX as int),
))]
pub fn struct_field_payload_bytes(
    total: usize,
    name_len: usize,
    child_bytes: usize,
) -> Option<usize> {
    let header = match name_len.checked_add(64) {
        Some(v) => v,
        None => return None,
    };
    let with_header = match total.checked_add(header) {
        Some(v) => v,
        None => return None,
    };
    with_header.checked_add(child_bytes)
}

/// Computes the checked sequence element payload charge `total + child_bytes + 32`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == total as int + child_bytes as int + 32,
        out is None ==> (total as int + child_bytes as int > usize::MAX as int)
            || (total as int + child_bytes as int + 32 > usize::MAX as int),
))]
pub fn sequence_item_payload_bytes(total: usize, child_bytes: usize) -> Option<usize> {
    let sum = match total.checked_add(child_bytes) {
        Some(v) => v,
        None => return None,
    };
    sum.checked_add(32)
}

/// Computes the checked timestamp payload charge `32 + tz_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == 32 + tz_len as int,
        out is None ==> 32 + tz_len as int > usize::MAX as int,
))]
pub fn timestamp_payload_bytes(tz_len: usize) -> Option<usize> {
    32usize.checked_add(tz_len)
}

/// Whether a cell is present and carries no extension annotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_ext && !is_null),
))]
pub fn cell_is_unannotated_present(has_ext: bool, is_null: bool) -> bool {
    !has_ext && !is_null
}

/// Whether a cell is non-null and has empty field metadata for plain integer extraction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_null && metadata_empty),
))]
pub fn cell_is_plain_integer_readable(is_null: bool, metadata_empty: bool) -> bool {
    !is_null && metadata_empty
}

/// Whether a cell's field and array types match and `row` lies in bounds of `array_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (types_eq && row < array_len),
))]
// lean-link: column_cell = RTDB.Read.ValueColumns.cellInLayout
pub fn cell_layout_valid(types_eq: bool, row: usize, array_len: usize) -> bool {
    types_eq && row < array_len
}

/// Whether a cell represents the bottom/undefined type (`DataType::Null` and non-nullable).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_null_type && !is_nullable),
))]
pub fn cell_is_undefined(is_null_type: bool, is_nullable: bool) -> bool {
    is_null_type && !is_nullable
}

/// A null type or an absent physical slot hides the cell payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_null_type || array_is_null),
))]
// lean-link: column_cell = RTDB.Read.ValueColumns.absentCell
pub fn cell_is_null_value(is_null_type: bool, array_is_null: bool) -> bool {
    is_null_type || array_is_null
}

/// Extension metadata assigns a different meaning to the same binary storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (binary && !extended)))]
// lean-link: column_cell = RTDB.Read.ValueColumns.ordinaryBinary
pub fn ordinary_binary(binary: bool, extended: bool) -> bool {
    binary && !extended
}

/// Computes the checked child-array slice `(abs_start, abs_end)` for selecting `sel_start..sel_end`
/// inside a parent sequence range starting at `range_start` of length `range_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((abs_start, abs_end)) ==> {
            &&& sel_start <= sel_end
            &&& sel_end <= range_len
            &&& abs_start as int == range_start as int + sel_start as int
            &&& abs_end as int == range_start as int + sel_end as int
        },
        out is None ==> (sel_start > sel_end)
            || (sel_end > range_len)
            || (range_start as int + sel_start as int > usize::MAX as int)
            || (range_start as int + sel_end as int > usize::MAX as int),
))]
pub fn span_selection_bounds(
    range_start: usize,
    range_len: usize,
    sel_start: usize,
    sel_end: usize,
) -> Option<(usize, usize)> {
    if sel_start > sel_end || sel_end > range_len {
        return None;
    }
    let abs_start = match range_start.checked_add(sel_start) {
        Some(v) => v,
        None => return None,
    };
    let abs_end = match range_start.checked_add(sel_end) {
        Some(v) => v,
        None => return None,
    };
    Some((abs_start, abs_end))
}

/// Whether an observed `LeafLeg` matches a candidate `(field_ptr, null)` pair for deduplication.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_field_ptr && leg_null == candidate_null),
))]
pub fn leaf_leg_matches(same_field_ptr: bool, leg_null: bool, candidate_null: bool) -> bool {
    same_field_ptr && leg_null == candidate_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (variable || fixed),
))]
pub(crate) fn vector_kind(variable: bool, fixed: bool) -> bool {
    variable || fixed
}

#[test]
fn vector_span_admits_only_plain_and_fixed_lists() {
    assert!(vector_kind(true, false));
    assert!(vector_kind(false, true));
    assert!(!vector_kind(false, false));
}
