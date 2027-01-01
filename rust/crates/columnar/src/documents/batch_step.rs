//! Pure verified state-decision and capacity-bound steps for `documents/batch.rs`.
//!
//! Covers builder row-capacity doubling, field filtering, schema uniqueness and
//! presence-length validation, null/bottom-field inclusion rules, diagnostic float
//! recursion depth bounds, whole-bitmap and canonical scalar layout predicates,
//! document offset accumulation, single-page passthrough gating, and memory bounds.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Next row-vector capacity `max(old * 2, 4)` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(cap) ==> (
            old as int * 2 <= usize::MAX as int
            && (old as int * 2 >= 4 ==> cap as int == old as int * 2)
            && (old as int * 2 < 4 ==> cap == 4usize)
        ),
        out is None ==> old as int * 2 > usize::MAX as int,
))]
pub fn next_row_capacity(old: usize) -> Option<usize> {
    let doubled = match old.checked_mul(2) {
        Some(v) => v,
        None => return None,
    };
    if doubled >= 4 {
        Some(doubled)
    } else {
        Some(4)
    }
}

/// Whether a document builder's row buffer is at capacity and must grow before pushing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == capacity),
))]
pub fn rows_need_grow(len: usize, capacity: usize) -> bool {
    len == capacity
}

/// Whether a document cell is retained by `DocumentBuilder::push_cell` (not undefined and named).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_undefined && is_named),
))]
pub fn builder_cell_kept(is_undefined: bool, is_named: bool) -> bool {
    !is_undefined && is_named
}

/// Whether deduplicated column names cover every column without duplicates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unique_count == total_count),
))]
pub fn unique_columns_match(unique_count: usize, total_count: usize) -> bool {
    unique_count == total_count
}

/// Whether an explicit presence slice matches the document array's row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (presence_len == array_len),
))]
pub fn presence_len_matches(presence_len: usize, array_len: usize) -> bool {
    presence_len == array_len
}

/// Whether a field represents the non-nullable `Null` bottom type (`Value::Undefined`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_null_type && !is_nullable),
))]
pub fn is_bottom_field(is_null_type: bool, is_nullable: bool) -> bool {
    is_null_type && !is_nullable
}

/// Whether reading an Arrow document row preserves a `Null` cell for this field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_explicit || !omit_nulls || is_id_col),
))]
pub fn preserve_null_cell(has_explicit: bool, omit_nulls: bool, is_id_col: bool) -> bool {
    has_explicit || !omit_nulls || is_id_col
}

/// Whether an Arrow struct child column is read when no explicit per-row presence set is given.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (preserve_null || is_bottom || (!is_null_type && is_valid)),
))]
pub fn include_arrow_child(
    preserve_null: bool,
    is_bottom: bool,
    is_null_type: bool,
    is_valid: bool,
) -> bool {
    preserve_null || is_bottom || (!is_null_type && is_valid)
}

/// Whether diagnostic float-JSON conversion remains within `max_depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (depth <= max_depth),
))]
pub fn float_convert_depth_ok(depth: usize, max_depth: usize) -> bool {
    depth <= max_depth
}

/// Whether a float-list element scan at `depth` is permitted (below `max_depth` or empty).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (depth < max_depth || range_empty),
))]
pub fn float_list_depth_ok(depth: usize, max_depth: usize, range_empty: bool) -> bool {
    depth < max_depth || range_empty
}

/// Whether every row of a column is logically null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (logical_null_count == len),
))]
pub fn all_null_column(logical_null_count: usize, len: usize) -> bool {
    logical_null_count == len
}

/// Whether a validity or Boolean bitmap starts at bit offset 0 and spans exactly `ceil(bit_len / 8)` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (offset == 0usize && buf_len as int == (bit_len as int + 7) / 8),
))]
pub fn whole_bitmap_valid(offset: usize, buf_len: usize, bit_len: usize) -> bool {
    let whole_bytes = bit_len / 8;
    let extra = if bit_len % 8 == 0 { 0 } else { 1 };
    offset == 0 && buf_len == whole_bytes + extra
}

/// Whether a Utf8/Binary offset buffer has `len + 1` entries starting at `0` and ending at `values.len()`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (offsets_len >= 1usize && offsets_len - 1usize == len && first_is_zero && last_eq_values),
))]
pub fn offsets_exact(
    offsets_len: usize,
    len: usize,
    first_is_zero: bool,
    last_eq_values: bool,
) -> bool {
    offsets_len >= 1 && offsets_len - 1 == len && first_is_zero && last_eq_values
}

/// Whether a fixed-width scalar buffer's byte length equals `len * width` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len as int * width as int == values_len as int),
))]
pub fn fixed_width_exact(len: usize, width: usize, values_len: usize) -> bool {
    match len.checked_mul(width) {
        Some(expected) => expected == values_len,
        None => false,
    }
}

/// Checked `i32` document offset addition `offset + length` when coalescing document pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> (length <= i32::MAX as usize && next as int == offset as int + length as int),
        out is None ==> (length > i32::MAX as usize || offset as int + length as int > i32::MAX as int),
))]
pub fn next_doc_offset(offset: i32, length: usize) -> Option<i32> {
    if length > i32::MAX as usize {
        return None;
    }
    offset.checked_add(length as i32)
}

/// Whether a single-page argument column can be borrowed directly without copying.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (canonical_signed || all_null || (zero_nulls && !needs_copy_type)),
))]
pub fn single_page_passthrough(
    canonical_signed: bool,
    all_null: bool,
    zero_nulls: bool,
    needs_copy_type: bool,
) -> bool {
    canonical_signed || all_null || (zero_nulls && !needs_copy_type)
}

/// Memory reservation bound `array_mem + iid_count * 32 + 8192` for `patch_parameter`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == array_mem as int + iid_count as int * 32 + 8192,
        out is None ==> array_mem as int + iid_count as int * 32 + 8192 > usize::MAX as int,
))]
pub fn patch_param_bound(array_mem: usize, iid_count: usize) -> Option<usize> {
    let iids = match iid_count.checked_mul(32) {
        Some(v) => v,
        None => return None,
    };
    let with_array = match array_mem.checked_add(iids) {
        Some(v) => v,
        None => return None,
    };
    with_array.checked_add(8192)
}

/// Base memory bound `rows * 64 + page_count * 64 + 4096` for `copy_argument_column`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == rows as int * 64 + page_count as int * 64 + 4096,
        out is None ==> rows as int * 64 + page_count as int * 64 + 4096 > usize::MAX as int,
))]
pub fn copy_column_base_bound(rows: usize, page_count: usize) -> Option<usize> {
    let row_bytes = match rows.checked_mul(64) {
        Some(v) => v,
        None => return None,
    };
    let page_bytes = match page_count.checked_mul(64) {
        Some(v) => v,
        None => return None,
    };
    let combined = match row_bytes.checked_add(page_bytes) {
        Some(v) => v,
        None => return None,
    };
    combined.checked_add(4096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unique && covered),
))]
pub(crate) fn submitted_layout(unique: bool, covered: bool) -> bool {
    unique && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable || bottom),
))]
pub(crate) fn diagnostic_null(nullable: bool, bottom: bool) -> bool {
    nullable || bottom
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (list && bare),
))]
pub(crate) fn diagnostic_sequence(list: bool, bare: bool) -> bool {
    list && bare
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (span && compatible),
))]
pub(crate) fn diagnostic_float(span: bool, compatible: bool) -> bool {
    span && compatible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null && (plain || temporal)),
))]
pub(crate) fn ingest_scalar(null: bool, plain: bool, temporal: bool) -> bool {
    !null && (plain || temporal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bare && !empty),
))]
pub(crate) fn ingest_candidate(bare: bool, empty: bool) -> bool {
    bare && !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fixed && count == 2 && named && empty),
))]
pub(crate) fn uuid_metadata(fixed: bool, count: usize, named: bool, empty: bool) -> bool {
    fixed && count == 2 && named && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count != 0 && whole),
))]
pub(crate) fn canonical_nulls(count: usize, whole: bool) -> bool {
    count != 0 && whole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (offset == 0 && only_rows),
))]
pub(crate) fn canonical_storage(offset: usize, only_rows: bool) -> bool {
    offset == 0 && only_rows
}

#[test]
fn canonical_storage_excludes_slices_and_redundant_masks() {
    assert!(!canonical_nulls(0, true));
    assert!(!canonical_nulls(1, false));
    assert!(canonical_nulls(1, true));
    assert!(canonical_storage(0, true));
    assert!(!canonical_storage(1, true));
    assert!(!canonical_storage(0, false));
}
