//! Pure verified state-decision and arithmetic steps for `list_value.rs`.
//!
//! Covers index/range bounds, time-bin width/emptiness/unit selection, entity-id
//! and observed-numeric Arrow admission gates, scalar-slice null folding, packed
//! element type classification, retained payload byte accounting, equality gates,
//! and list packing dispatch.
//!
//! `verification/verus/w9_ffcb_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `index` lies strictly within a list of length `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index < len),
))]
pub fn index_in_bounds(index: usize, len: usize) -> bool {
    index < len
}

/// Only packed float carriers have a component to read, and their nulls stay absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires is_float ==> call_requires(read, ()),
    ensures
        !is_float ==> out is None,
        is_float ==> call_ensures(read, (), out),
))]
pub fn read_float<T, F: FnOnce() -> Option<T>>(is_float: bool, read: F) -> Option<T> {
    if is_float { read() } else { None }
}

pub(crate) enum FloatLeg { Null, Float, Other }

/// A plain null leg preserves the evidence for a float. An unsupported leg ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (!plain || leg is Other),
        out matches Some(found) ==> found == (seen || leg is Float),
))]
pub(crate) fn float_union_leg(seen: bool, plain: bool, leg: FloatLeg) -> Option<bool> {
    if !plain { return None; }
    match leg {
        FloatLeg::Float => Some(true),
        FloatLeg::Null => Some(seen),
        FloatLeg::Other => None,
    }
}

/// A dense union needs at least one float and no rejected leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires dense ==> call_requires(scan, ()),
    ensures
        out ==> dense && call_ensures(scan, (), Some(true)),
        dense && !out ==> call_ensures(scan, (), None) || call_ensures(scan, (), Some(false)),
))]
pub(crate) fn admits_float_union<F: FnOnce() -> Option<bool>>(dense: bool, scan: F) -> bool {
    dense && matches!(scan(), Some(true))
}

/// Whether a float slice `[start, end)` is valid over a float list of length `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_float && start <= end && end <= len),
))]
pub fn float_slice_valid(is_float: bool, start: usize, end: usize, len: usize) -> bool {
    is_float && start <= end && end <= len
}

/// Whether a time-bin width is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (width > 0i64),
))]
pub fn time_bins_width_valid(width: i64) -> bool {
    width > 0
}

/// Whether a half-open nanosecond interval `[lower, upper)` produces at least one time bin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lower < upper),
))]
pub fn time_bins_range_nonempty(lower: i128, upper: i128) -> bool {
    lower < upper
}

/// Unit divisor for time-bin overlap weights: 1000 when both bounds are whole microseconds, else 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (past_lower == 0u16 && past_upper == 0u16) ==> out == 1_000i128,
        !(past_lower == 0u16 && past_upper == 0u16) ==> out == 1i128,
))]
pub fn time_bins_unit(past_lower: u16, past_upper: u16) -> i128 {
    if past_lower == 0 && past_upper == 0 {
        1_000
    } else {
        1
    }
}

/// Whether an Arrow field and array satisfy canonical non-null entity-id list admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid && type_matches && null_count == 0usize),
))]
pub fn entity_id_arrow_admissible(valid: bool, type_matches: bool, null_count: usize) -> bool {
    valid && type_matches && null_count == 0
}

/// Whether `[start, end)` is a valid numeric observation range for an Arrow array.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= end && end <= len && type_matches && supported),
))]
pub fn observed_numeric_range_valid(
    start: usize,
    end: usize,
    len: usize,
    type_matches: bool,
    supported: bool,
) -> bool {
    start <= end && end <= len && type_matches && supported
}

/// Whether a non-union scalar slice consists entirely of nulls and can collapse to a `NullArray`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_union && null_count == length),
))]
pub fn scalar_slice_all_null(is_union: bool, null_count: usize, length: usize) -> bool {
    !is_union && null_count == length
}

/// Observed logical element kind for a packed scalar float column (`F32` / `F64`).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackedElementKind {
    Empty,
    AllNull,
    MaybeScalar,
    Scalar,
}

/// Classifies the observed logical type of a packed float column from its length and null count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> (length == 0usize),
        out is AllNull <==> (length != 0usize && nulls == length),
        out is MaybeScalar <==> (length != 0usize && nulls != length && nulls != 0usize),
        out is Scalar <==> (length != 0usize && nulls == 0usize),
))]
pub fn packed_element_kind(length: usize, nulls: usize) -> PackedElementKind {
    if length == 0 {
        PackedElementKind::Empty
    } else if nulls == length {
        PackedElementKind::AllNull
    } else if nulls != 0 {
        PackedElementKind::MaybeScalar
    } else {
        PackedElementKind::Scalar
    }
}

/// Checked inline byte reservation `capacity * elem_size` for a generic `Vec<Value>` list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == capacity as int * elem_size as int,
        out is None ==> capacity as int * elem_size as int > usize::MAX as int,
))]
pub fn retained_inline_bytes(capacity: usize, elem_size: usize) -> Option<usize> {
    capacity.checked_mul(elem_size)
}

/// Checked addition `base + extra` for retained list payload accounting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == base as int + extra as int,
        out is None ==> base as int + extra as int > usize::MAX as int,
))]
pub fn retained_bytes_add(base: usize, extra: usize) -> Option<usize> {
    base.checked_add(extra)
}

/// Whether two lists have equal length (necessary precondition for equality).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_len == right_len),
))]
pub fn list_lengths_equal(left_len: usize, right_len: usize) -> bool {
    left_len == right_len
}

/// Whether two list views can be compared elementwise on their packed numeric representations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_packed && right_packed),
))]
pub fn both_packed_numeric(left_packed: bool, right_packed: bool) -> bool {
    left_packed && right_packed
}

/// A list can stay packed only when the numeric builder actually consumed this value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires number matches Some(cell) ==> call_requires(append, (cell,)),
    ensures
        out ==> number is Some,
        number matches Some(cell) ==> call_ensures(append, (cell,), out),
))]
pub fn numeric_push_step<N, F: FnOnce(N) -> bool>(number: Option<N>, append: F) -> bool {
    match number {
        Some(cell) => append(cell),
        None => false,
    }
}

/// Storage packing mode selected by `From<Vec<Value>> for ListValue`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListPackKind {
    AllF32,
    AllF64,
    PackedNumeric,
    GenericValues,
}

/// Chooses the compact backing representation for a `Vec<Value>` list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AllF32 <==> (first_is_f32 && all_f32_or_null),
        out is AllF64 <==> (!(first_is_f32 && all_f32_or_null) && first_is_f64 && all_f64_or_null),
        out is PackedNumeric <==> (!(first_is_f32 && all_f32_or_null) && !(first_is_f64 && all_f64_or_null) && all_numeric),
        out is GenericValues <==> (!(first_is_f32 && all_f32_or_null) && !(first_is_f64 && all_f64_or_null) && !all_numeric),
))]
pub fn list_pack_kind(
    first_is_f32: bool,
    all_f32_or_null: bool,
    first_is_f64: bool,
    all_f64_or_null: bool,
    all_numeric: bool,
) -> ListPackKind {
    if first_is_f32 && all_f32_or_null {
        ListPackKind::AllF32
    } else if first_is_f64 && all_f64_or_null {
        ListPackKind::AllF64
    } else if all_numeric {
        ListPackKind::PackedNumeric
    } else {
        ListPackKind::GenericValues
    }
}

/// Whether a list of `count` byte strings is packed into one Arrow column. Two or fewer stay separate values.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 2usize),
))]
pub fn packs_binary_slices(count: usize) -> bool {
    count > 2
}
