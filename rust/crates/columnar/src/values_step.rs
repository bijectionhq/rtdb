//! Pure verified state-decision, bounds, and layout validation steps for `values.rs`.
//!
//! Covers column admission matching, join-normal union leg/struct counts, fixed-size list
//! length clamping, offset-based list lengths, row bounds checks, decimal width validation
//! and unscaled coefficient slicing, scalar/mixed list repack guards, and nullability checks.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a non-join-normal column admits a value by exact match, maybe inner/null match, or join closure.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact_eq || maybe_match || join_eq),
))]
pub fn admission_fast_match(exact_eq: bool, maybe_match: bool, join_eq: bool) -> bool {
    exact_eq || maybe_match || join_eq
}

/// Whether a join-normal union carries at least two non-null legs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (non_null_legs >= 2usize),
))]
pub fn union_non_null_leg_count_valid(non_null_legs: usize) -> bool {
    non_null_legs >= 2
}

/// Whether a join-normal union has seen at most one struct leg (`structs_seen == 1` on increment).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (structs_seen == 1usize),
))]
pub fn union_struct_count_valid(structs_seen: usize) -> bool {
    structs_seen == 1
}

/// Clamps a fixed-size list element count to `i32::MAX` for logical list-kind matching.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        len <= i32::MAX as usize ==> out as int == len as int,
        len > i32::MAX as usize ==> out == i32::MAX,
))]
pub fn fixed_size_list_len_i32(len: usize) -> i32 {
    if len <= i32::MAX as usize {
        len as i32
    } else {
        i32::MAX
    }
}

/// Computes list array length `offsets_len - 1`, returning `None` when the offset buffer is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(len) ==> offsets_len >= 1usize && len as int == offsets_len as int - 1,
        out is None ==> offsets_len == 0usize,
))]
pub fn list_length_from_offsets(offsets_len: usize) -> Option<usize> {
    offsets_len.checked_sub(1)
}

/// Whether a requested cell row index is out of bounds for an array of `array_len` elements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row >= array_len),
))]
pub fn row_out_of_bounds(row: usize, array_len: usize) -> bool {
    row >= array_len
}

/// Whether a decimal scalar's declared bit width is one of the canonical Arrow signed widths.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bit_width == 32u16 || bit_width == 64u16 || bit_width == 128u16 || bit_width == 256u16),
))]
pub fn decimal_bit_width_valid(bit_width: u16) -> bool {
    bit_width == 32 || bit_width == 64 || bit_width == 128 || bit_width == 256
}

/// Computes the starting offset `bytes_len - width` of a decimal coefficient's signed suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(start) ==> width <= bytes_len && start as int == bytes_len as int - width as int,
        out is None ==> width > bytes_len,
))]
pub fn decimal_unscaled_start(bytes_len: usize, width: usize) -> Option<usize> {
    bytes_len.checked_sub(width)
}

/// Whether a scalar-list repack request has matching field/array types, an in-bounds range, and a supported root type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (types_eq && start <= end && end <= array_len && has_supported_root),
))]
pub fn repack_range_valid(
    types_eq: bool,
    start: usize,
    end: usize,
    array_len: usize,
    has_supported_root: bool,
) -> bool {
    types_eq && start <= end && end <= array_len && has_supported_root
}

/// Converts a mixed scalar-list leg index into an Arrow union `i8` type id if `tag <= i8::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(id) ==> id as int == tag as int && tag <= i8::MAX as usize,
        out is None ==> tag > i8::MAX as usize,
))]
pub fn mixed_leg_tag_i8(tag: usize) -> Option<i8> {
    if tag <= i8::MAX as usize {
        Some(tag as i8)
    } else {
        None
    }
}

/// Whether a repacked scalar Arrow array carries any nulls and must mark its field nullable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_count != 0usize),
))]
pub fn scalar_arrow_is_nullable(null_count: usize) -> bool {
    null_count != 0
}

/// Whether a numeric list component array length fits inside an Arrow `i32` offset index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length <= i32::MAX as usize),
))]
pub fn numeric_components_len_fits_i32(length: usize) -> bool {
    length <= i32::MAX as usize
}

/// Whether copied float components contain at least one null slot requiring a `NullBuffer`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls != 0usize),
))]
pub fn float_nulls_present(nulls: usize) -> bool {
    nulls != 0
}

/// Whether a map-entry struct field is permitted (`"key"`, `"value"`, or nullable extra field).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_key || is_value || is_nullable),
))]
pub fn map_field_allowed(is_key: bool, is_value: bool, is_nullable: bool) -> bool {
    is_key || is_value || is_nullable
}

/// Only ordinary, unannotated lists can use the packed binary representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordinary && bare && binary && nulls == 0),
))]
pub(crate) fn binary_list(ordinary: bool, bare: bool, binary: bool, nulls: usize) -> bool {
    ordinary && bare && binary && nulls == 0
}

/// Select the physical float width only for unannotated elements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (bare && single),
        out.1 <==> (bare && double),
))]
pub(crate) fn float_widths(bare: bool, single: bool, double: bool) -> (bool, bool) {
    (bare && single, bare && double)
}

/// A nested physical leaf is harmless only when the slot is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nested || null),
))]
pub(crate) fn scalar_slot(nested: bool, null: bool) -> bool {
    !nested || null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (inner_matches || null),
))]
pub(crate) fn maybe_accepts(inner_matches: bool, null: bool) -> bool {
    inner_matches || null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (present || nullable),
))]
pub(crate) fn struct_field_present(present: bool, nullable: bool) -> bool {
    present || nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (array_null || logical_null),
))]
pub(crate) fn slot_is_null(array_null: bool, logical_null: bool) -> bool {
    array_null || logical_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_layout && (same_metadata || same_scalar)),
))]
pub(crate) fn representative_matches(same_layout: bool, same_metadata: bool, same_scalar: bool) -> bool {
    same_layout && (same_metadata || same_scalar)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (different_name_binding || nested),
))]
pub(crate) fn inspect_union_rows(different_name_binding: bool, nested: bool) -> bool {
    different_name_binding || nested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scalar || dense || run),
))]
pub(crate) fn repackable_root(scalar: bool, dense: bool, run: bool) -> bool {
    scalar || dense || run
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadFault { Row, Layout, Bottom }

/// Bounds take precedence over a layout mismatch, which takes precedence over bottom.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        row >= len ==> out == Some(ReadFault::Row),
        row < len && !layout ==> out == Some(ReadFault::Layout),
        row < len && layout && bottom ==> out == Some(ReadFault::Bottom),
        out is None <==> (row < len && layout && !bottom),
))]
pub(crate) fn read_fault(row: usize, len: usize, layout: bool, bottom: bool) -> Option<ReadFault> {
    if row_out_of_bounds(row, len) { return Some(ReadFault::Row); }
    if !layout { return Some(ReadFault::Layout); }
    if bottom { return Some(ReadFault::Bottom); }
    None
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RepresentativeStep { Skip, Install, Mixed, Unsupported }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unsupported <==> undefined,
        out is Skip <==> (!undefined && (null || (seen && accepted))),
        out is Install <==> (!undefined && !null && !seen && accepted),
        out is Mixed <==> (!undefined && !null && !accepted),
))]
pub(crate) fn representative_step(undefined: bool, null: bool, seen: bool, accepted: bool) -> RepresentativeStep {
    if undefined { return RepresentativeStep::Unsupported; }
    if null { return RepresentativeStep::Skip; }
    if !accepted { return RepresentativeStep::Mixed; }
    if seen { RepresentativeStep::Skip } else { RepresentativeStep::Install }
}

#[test]
fn read_fault_checks_bounds_before_layout_and_bottom() {
    assert_eq!(read_fault(1, 1, false, true), Some(ReadFault::Row));
    assert_eq!(read_fault(0, 1, false, true), Some(ReadFault::Layout));
    assert_eq!(read_fault(0, 1, true, true), Some(ReadFault::Bottom));
    assert_eq!(read_fault(0, 1, true, false), None);
}

#[test]
fn scalar_representative_skips_nulls_and_stops_on_incompatibility() {
    assert_eq!(representative_step(false, true, false, false), RepresentativeStep::Skip);
    assert_eq!(representative_step(false, false, false, true), RepresentativeStep::Install);
    assert_eq!(representative_step(false, false, true, false), RepresentativeStep::Mixed);
    assert_eq!(representative_step(true, false, true, true), RepresentativeStep::Unsupported);
}

/// Shared children establish equality only when their enclosing layouts agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_layout && shared_children),
))]
pub(crate) fn shared_data_type(same_layout: bool, shared_children: bool) -> bool {
    same_layout && shared_children
}
