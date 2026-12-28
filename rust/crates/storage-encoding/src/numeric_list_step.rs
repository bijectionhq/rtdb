//! Pure verified layout, decimal-width, span-bounds, and union-builder steps for `numeric_list.rs`.
//!
//! Covers decimal bit-width and coefficient suffix validation, two's-complement sign-extension
//! fill bytes, numeric span creation/slicing/indexing bounds, dense union leg-count and offset
//! narrowing, nullable pair data-leg selection, and observed-type scan termination.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A decimal's own precision and scale are part of its storage.
pub(crate) enum NumericField {
    Null { nullable: bool },
    Number { canonical_metadata: bool },
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> inert && match field {
        NumericField::Null { nullable } => nullable,
        NumericField::Number { canonical_metadata } => canonical_metadata || allow_annotations,
        NumericField::Other => false,
    },
))]
pub(crate) fn admits_scalar(field: NumericField, inert: bool, allow_annotations: bool) -> bool {
    if !inert { return false; }
    match field {
        NumericField::Null { nullable } => nullable,
        NumericField::Number { canonical_metadata } => allow_annotations || canonical_metadata,
        NumericField::Other => false,
    }
}

/// Arrow's Null carrier has no scalar descriptor or validity bitmap to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !null_carrier ==> call_requires(read, ()),
    ensures
        null_carrier ==> out == all_null,
        !null_carrier ==> call_ensures(read, (), out),
))]
pub(crate) fn numeric_or_null<T, F: FnOnce() -> T>(null_carrier: bool, all_null: T, read: F) -> T {
    if null_carrier { all_null } else { read() }
}

/// Whether a decimal value has a canonical bit width (`32`, `64`, `128`, `256`) and exact byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((bit_width == 32u16 || bit_width == 64u16 || bit_width == 128u16 || bit_width == 256u16)
            && unscaled_len == (bit_width / 8u16) as usize),
))]
pub fn decimal_unscaled_len_valid(bit_width: u16, unscaled_len: usize) -> bool {
    (bit_width == 32 || bit_width == 64 || bit_width == 128 || bit_width == 256)
        && unscaled_len == (bit_width / 8) as usize
}

/// Starting byte index `32 - bit_width / 8` of a decimal coefficient inside its 32-byte sign-extended buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(start) ==> (bit_width == 32u16 || bit_width == 64u16 || bit_width == 128u16 || bit_width == 256u16)
            && start as int == 32 - (bit_width as int / 8),
        out is None ==> !(bit_width == 32u16 || bit_width == 64u16 || bit_width == 128u16 || bit_width == 256u16),
))]
pub fn decimal_suffix_start(bit_width: u16) -> Option<usize> {
    match bit_width {
        32 => Some(28),
        64 => Some(24),
        128 => Some(16),
        256 => Some(0),
        _ => None,
    }
}

/// Sign-extension fill byte (`0x00` for non-negative leading byte `< 128`, `0xff` for negative `>= 128`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leading_byte < 128u8 ==> out == 0u8,
        leading_byte >= 128u8 ==> out == 255u8,
))]
pub fn extend_sign_fill_byte(leading_byte: u8) -> u8 {
    if leading_byte < 128 {
        0
    } else {
        255
    }
}

/// Whether a `NumericSpan` range is well-formed for a matching numeric array of length `array_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (types_eq && is_numeric_input && start <= end && end <= array_len),
))]
pub fn span_bounds_valid(
    types_eq: bool,
    is_numeric_input: bool,
    start: usize,
    end: usize,
    array_len: usize,
) -> bool {
    types_eq && is_numeric_input && start <= end && end <= array_len
}

/// Computes the checked sub-span `(new_start, new_end)` for slicing a span starting at `range_start`
/// of length `range_len` at `(offset, count)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((new_start, new_end)) ==> {
            &&& offset as int + count as int <= range_len as int
            &&& new_start as int == range_start as int + offset as int
            &&& new_end as int == new_start as int + count as int
        },
        out is None ==> (offset as int + count as int > usize::MAX as int)
            || (offset as int + count as int > range_len as int)
            || (range_start as int + offset as int > usize::MAX as int)
            || (range_start as int + offset as int + count as int > usize::MAX as int),
))]
pub fn span_slice_range(
    range_start: usize,
    range_len: usize,
    offset: usize,
    count: usize,
) -> Option<(usize, usize)> {
    let rel_end = match offset.checked_add(count) {
        Some(v) => v,
        None => return None,
    };
    if rel_end > range_len {
        return None;
    }
    let new_start = match range_start.checked_add(offset) {
        Some(v) => v,
        None => return None,
    };
    let new_end = match new_start.checked_add(count) {
        Some(v) => v,
        None => return None,
    };
    Some((new_start, new_end))
}

/// Whether a relative element index lies within a numeric span of length `range_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index < range_len),
))]
pub fn span_index_in_bounds(index: usize, range_len: usize) -> bool {
    index < range_len
}

/// Whether a `NumericListBuilder` can allocate another dense union leg below `i8::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current_legs < i8::MAX as usize),
))]
pub fn leg_can_be_added(current_legs: usize) -> bool {
    current_legs < i8::MAX as usize
}

/// Converts a dense union leg index or count into an Arrow `i8` tag when `leg <= i8::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(id) ==> id as int == leg as int && leg <= i8::MAX as usize,
        out is None ==> leg > i8::MAX as usize,
))]
pub fn leg_tag_i8(leg: usize) -> Option<i8> {
    if leg <= i8::MAX as usize {
        Some(leg as i8)
    } else {
        None
    }
}

/// Converts a child builder length into an Arrow dense union `i32` offset when `len <= i32::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(off) ==> off as int == len as int && len <= i32::MAX as usize,
        out is None ==> len > i32::MAX as usize,
))]
pub fn builder_offset_i32(len: usize) -> Option<i32> {
    if len <= i32::MAX as usize {
        Some(len as i32)
    } else {
        None
    }
}

/// Returns the data-leg index opposite `null_leg` in a 2-leg `(Null, Primitive)` union.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires null_leg < 2usize,
    ensures
        out < 2usize,
        out != null_leg,
        out as int == 1 - null_leg as int,
))]
pub fn nullable_pair_data_leg(null_leg: usize) -> usize {
    1 - null_leg
}

/// Whether scanning a dense union for observed types can stop early (all non-null legs and a null seen).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0usize && absent),
))]
pub fn union_scan_done(remaining: usize, absent: bool) -> bool {
    remaining == 0 && absent
}

/// Determines `(has_non_null, has_null)` for a non-empty primitive array with `null_count` nulls.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (null_count < array_len),
        out.1 <==> (null_count > 0usize),
))]
pub fn scalar_observed_flags(array_len: usize, null_count: usize) -> (bool, bool) {
    (null_count < array_len, null_count > 0)
}
