//! Pure verified state-decision and bounds steps for `order.rs`.
//!
//! Covers Arrow row bounds, dense/sparse union child indexing, `TimestampTzRange`
//! arity validation, IEEE-754 negative-zero bit recognition (`f16`/`f32`/`f64`),
//! predicate null and cross-family byte dispatch, extremum tie-breaking,
//! decimal coefficient emptiness, and `OrderBound::precedes` classification.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/value` verifies it in place.

#![allow(unexpected_cfgs)]
#![cfg_attr(not(feature = "arrow"), allow(dead_code))]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an Arrow row index lies strictly below the array length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row < array_len),
))]
pub fn row_in_array_bounds(row: usize, array_len: usize) -> bool {
    row < array_len
}

/// Selects the child row index for a union array (`value_offset` for dense, `row` for sparse).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_dense ==> out == value_offset,
        !is_dense ==> out == row,
))]
pub fn union_child_row(is_dense: bool, value_offset: usize, row: usize) -> usize {
    if is_dense {
        value_offset
    } else {
        row
    }
}

/// Whether a `TimestampTzRange` fixed-size list element carries exactly two endpoints.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == 2usize),
))]
pub fn ts_range_len_valid(len: usize) -> bool {
    len == 2
}

/// Whether a raw `f16` bit pattern is `-0.0` (`0x8000`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bits == 0x8000u16),
))]
pub fn is_negative_zero_f16(bits: u16) -> bool {
    bits == 0x8000
}

/// Whether a raw `f32` bit pattern is `-0.0` (`0x8000_0000`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bits == 0x8000_0000u32),
))]
pub fn is_negative_zero_f32(bits: u32) -> bool {
    bits == 0x8000_0000
}

/// Whether a raw `f64` bit pattern is `-0.0` (`0x8000_0000_0000_0000`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bits == 0x8000_0000_0000_0000u64),
))]
pub fn is_negative_zero_f64(bits: u64) -> bool {
    bits == 0x8000_0000_0000_0000
}

/// Whether an Arrow cell resolves immediately to `OrderKey::Null`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_null || is_null_type),
))]
pub fn arrow_cell_is_null(is_null: bool, is_null_type: bool) -> bool {
    is_null || is_null_type
}

/// Whether an ordered predicate pair contains at least one null operand and must fall back to sort placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_null || right_null),
))]
pub fn predicate_pair_has_null(left_null: bool, right_null: bool) -> bool {
    left_null || right_null
}

/// Whether two byte-buffer operands belong to distinct type families and therefore compare signed bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_rank != right_rank),
))]
pub fn cross_family_bytes(left_rank: u8, right_rank: u8) -> bool {
    left_rank != right_rank
}

/// Whether an extremum comparison tied on value order and must break ties by negative zeros.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_equal,
))]
pub fn extremum_needs_zeros(is_equal: bool) -> bool {
    is_equal
}

/// Whether a candidate `(key, iid)` strictly precedes an `OrderBound` (`Ordering::Less`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_less,
))]
pub fn bound_precedes(is_less: bool) -> bool {
    is_less
}

/// Whether a big-endian decimal coefficient byte slice is empty and represents zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == 0usize),
))]
pub fn decimal_bytes_empty(len: usize) -> bool {
    len == 0
}

/// Whether a UTC day conversion can skip local-zone calendar lookup and emit `OrderKey::Day`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_utc,
))]
pub fn day_uses_utc_fast_path(is_utc: bool) -> bool {
    is_utc
}

/// Whether a timestamp conversion must validate the reading against the civil calendar (`!zoned`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !zoned,
))]
pub fn timestamp_needs_calendar_check(zoned: bool) -> bool {
    !zoned
}
