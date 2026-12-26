//! Pure verified decision steps and state machines for `lang::value_ops`.
//!
//! Covers timestamp direct-cast eligibility, float-list target widths, visible byte
//! footprints, backing-lease reuse bounds, copy reservation sizing, nullability and
//! all-null scalar checks, decimal term width/scale validation, SQL list length
//! checks, and Arrow text/float-list reservation sizing.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/lang` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a bound timestamp cell can convert ticks directly without timezone re-casting.
#[cfg_attr(verus_keep_ghost, verus_spec(direct =>
    ensures
        direct <==> (source_zoned == target_zoned),
))]
pub(crate) fn timestamp_direct_cast_eligible(source_zoned: bool, target_zoned: bool) -> bool {
    source_zoned == target_zoned
}

/// Element byte width for a bound float list target (`4` for `F32`, `8` for `F64`).
#[cfg_attr(verus_keep_ghost, verus_spec(width =>
    ensures
        is_f32 ==> (width == 4usize),
        !is_f32 ==> (width == 8usize),
))]
pub(crate) fn float_target_byte_width(is_f32: bool) -> usize {
    if is_f32 { 4 } else { 8 }
}

/// Computes the visible byte footprint of a float list (`len * width + ceil(len/8)` when nullable).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int == len as int * width as int
                + (if null_count == 0 { 0int } else { (len as int + 7) / 8 })
        ),
        out is None ==> (
            len as int * width as int
                + (if null_count == 0 { 0int } else { (len as int + 7) / 8 })
                > usize::MAX as int
        ),
))]
pub(crate) fn float_list_visible_bytes(
    len: usize,
    width: usize,
    null_count: usize,
) -> Option<usize> {
    let payload = match len.checked_mul(width) {
        Some(v) => v,
        None => return None,
    };
    if null_count == 0 {
        return Some(payload);
    }
    let validity = len / 8 + if len % 8 == 0 { 0 } else { 1 };
    payload.checked_add(validity)
}

/// Whether a bound float list can share its existing backing reservation instead of copying.
#[cfg_attr(verus_keep_ghost, verus_spec(share =>
    ensures
        share <==> (
            same_data_type
            && has_lease
            && backing_bytes as int <= if visible_bytes as int * 2 + 4096 > usize::MAX as int {
                usize::MAX as int
            } else {
                visible_bytes as int * 2 + 4096
            }
        ),
))]
pub(crate) fn float_list_can_share_backing(
    same_data_type: bool,
    has_lease: bool,
    backing_bytes: usize,
    visible_bytes: usize,
) -> bool {
    if !same_data_type || !has_lease {
        return false;
    }
    let doubled = match visible_bytes.checked_mul(2) {
        Some(v) => v,
        None => usize::MAX,
    };
    let threshold = match doubled.checked_add(4096) {
        Some(v) => v,
        None => usize::MAX,
    };
    backing_bytes <= threshold
}

/// Computes `len * width + ceil(len/8) + 256` bytes to reserve when copying a float list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int == len as int * width as int + (len as int + 7) / 8 + 256
        ),
        out is None ==> (
            len as int * width as int + (len as int + 7) / 8 + 256 > usize::MAX as int
        ),
))]
pub(crate) fn float_list_copy_reservation_bytes(len: usize, width: usize) -> Option<usize> {
    let payload = match len.checked_mul(width) {
        Some(v) => v,
        None => return None,
    };
    let validity = len / 8 + if len % 8 == 0 { 0 } else { 1 };
    let overhead = match validity.checked_add(256) {
        Some(v) => v,
        None => return None,
    };
    payload.checked_add(overhead)
}

/// Whether the converted float list element type must be wrapped in `Maybe`.
#[cfg_attr(verus_keep_ghost, verus_spec(nullable =>
    ensures
        nullable <==> (null_count > 0),
))]
pub(crate) fn float_list_element_nullable(null_count: usize) -> bool {
    null_count > 0
}

/// Whether every entry of a primitive source array is null.
#[cfg_attr(verus_keep_ghost, verus_spec(all_null =>
    ensures
        all_null <==> (null_count == len),
))]
pub(crate) fn source_scalar_all_null(null_count: usize, len: usize) -> bool {
    null_count == len
}

/// Whether two list views have equal lengths for SQL elementwise equality.
#[cfg_attr(verus_keep_ghost, verus_spec(eq =>
    ensures
        eq <==> (left_len == right_len),
))]
pub(crate) fn sql_list_lengths_equal(left_len: usize, right_len: usize) -> bool {
    left_len == right_len
}

/// Whether a decimal input matches its declared byte width and has scale `<= target_scale`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (unscaled_len == (bit_width / 8) as usize && input_scale <= target_scale),
))]
pub(crate) fn decimal_term_valid(
    unscaled_len: usize,
    bit_width: u16,
    input_scale: i32,
    target_scale: i32,
) -> bool {
    unscaled_len == (bit_width / 8) as usize && input_scale <= target_scale
}

/// Exact non-negative scale increase `target_scale - input_scale` as `i64`.
#[cfg_attr(verus_keep_ghost, verus_spec(delta =>
    requires
        input_scale <= target_scale,
    ensures
        delta >= 0i64,
        delta as int == target_scale as int - input_scale as int,
))]
pub(crate) fn decimal_term_scale_delta(input_scale: i32, target_scale: i32) -> i64 {
    (target_scale as i64) - (input_scale as i64)
}

/// Computes `text_len * 4 + 4096` bytes to reserve for formatting an Arrow UTF-8 cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == text_len as int * 4 + 4096),
        out is None ==> (text_len as int * 4 + 4096 > usize::MAX as int),
))]
pub(crate) fn arrow_utf8_reservation_bytes(text_len: usize) -> Option<usize> {
    let scaled = match text_len.checked_mul(4) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(4096)
}

/// Computes `range_len * (4096 + 64 * (value_size + width)) + 8192` bytes for formatting an Arrow float list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int == range_len as int * (4096 + 64 * (value_size as int + width as int)) + 8192
        ),
        out is None ==> (
            range_len as int * (4096 + 64 * (value_size as int + width as int)) + 8192 > usize::MAX as int
        ),
))]
pub(crate) fn arrow_float_list_reservation_bytes(
    range_len: usize,
    value_size: usize,
    width: usize,
) -> Option<usize> {
    let elem = match value_size.checked_add(width) {
        Some(v) => v,
        None => {
            if range_len == 0 {
                return Some(8192);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(range_len as int * (4096 + 64 * (value_size as int + width as int)) + 8192 > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        range_len >= 1usize,
                        value_size as int + width as int > usize::MAX as int;
            }
            return None;
        }
    };
    let scaled = match elem.checked_mul(64) {
        Some(v) => v,
        None => {
            if range_len == 0 {
                return Some(8192);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(range_len as int * (4096 + 64 * (value_size as int + width as int)) + 8192 > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        range_len >= 1usize,
                        64 * (value_size as int + width as int) > usize::MAX as int;
            }
            return None;
        }
    };
    let per_item = match scaled.checked_add(4096) {
        Some(v) => v,
        None => {
            if range_len == 0 {
                return Some(8192);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(range_len as int * (4096 + 64 * (value_size as int + width as int)) + 8192 > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        range_len >= 1usize,
                        4096 + 64 * (value_size as int + width as int) > usize::MAX as int;
            }
            return None;
        }
    };
    let span = match range_len.checked_mul(per_item) {
        Some(v) => v,
        None => return None,
    };
    span.checked_add(8192)
}
