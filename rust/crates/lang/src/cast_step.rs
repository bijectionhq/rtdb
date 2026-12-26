//! Pure cast-volatility, Arrow-cast eligibility, hex-decoding, decimal-shape, and temporal-tick
//! scaling state machines carved from `lang::cast`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/lang` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Direct Arrow signed-integer cast width selected by `CastPlan::try_apply_arrow`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ArrowIntCastKind {
    I8,
    I16,
    I32,
    I64,
    Unsupported,
}

/// Timezone conversion direction selected when casting one timestamp to another.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TimestampZoneStep {
    Rescale,
    LocalToZoned,
    ZonedToLocal,
}

/// Whether a cast target forces at least `Volatility::Stable` (`RegClass`/`RegProc` or session zone).
#[cfg_attr(verus_keep_ghost, verus_spec(stable =>
    ensures
        stable == (is_reg_target || reads_session_zone),
))]
pub(crate) fn cast_plan_forces_stable(is_reg_target: bool, reads_session_zone: bool) -> bool {
    is_reg_target || reads_session_zone
}

/// Whether a column operand qualifies for the direct Arrow cast fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (has_supported_target && is_column_operand && metadata_empty),
))]
pub(crate) fn arrow_cast_eligible(
    has_supported_target: bool,
    is_column_operand: bool,
    metadata_empty: bool,
) -> bool {
    has_supported_target && is_column_operand && metadata_empty
}

/// Classifies a target scalar width/signedness for the direct signed-integer Arrow cast path.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        (signed && bits == 8) ==> (kind is I8),
        (signed && bits == 16) ==> (kind is I16),
        (signed && bits == 32) ==> (kind is I32),
        (signed && bits == 64) ==> (kind is I64),
        (!signed || (bits != 8 && bits != 16 && bits != 32 && bits != 64)) ==> (kind is Unsupported),
))]
pub(crate) fn classify_arrow_int_cast(bits: u8, signed: bool) -> ArrowIntCastKind {
    if !signed {
        ArrowIntCastKind::Unsupported
    } else if bits == 8 {
        ArrowIntCastKind::I8
    } else if bits == 16 {
        ArrowIntCastKind::I16
    } else if bits == 32 {
        ArrowIntCastKind::I32
    } else if bits == 64 {
        ArrowIntCastKind::I64
    } else {
        ArrowIntCastKind::Unsupported
    }
}

/// Whether a hexadecimal string has an even number of UTF-16 code units.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (utf16_len % 2 == 0),
))]
pub(crate) fn hex_length_valid(utf16_len: usize) -> bool {
    utf16_len % 2 == 0
}

/// Combines high and low 4-bit hexadecimal nibbles into one byte.
#[cfg_attr(verus_keep_ghost, verus_spec(byte =>
    requires
        high < 16u8,
        low < 16u8,
    ensures
        byte as int == high as int * 16 + low as int,
))]
pub(crate) fn hex_byte_from_nibbles(high: u8, low: u8) -> u8 {
    high * 16 + low
}

/// Whether a target decimal cast precision is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (precision > 0),
))]
pub(crate) fn decimal_precision_valid(precision: i32) -> bool {
    precision > 0
}

/// Whether a source decimal's `(precision, scale, bit_width)` already equals the target decimal shape.
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same == (src_p == dst_p && src_s == dst_s && src_w == dst_w),
))]
pub(crate) fn decimal_shape_matches(
    src_p: i32,
    src_s: i32,
    src_w: u16,
    dst_p: i32,
    dst_s: i32,
    dst_w: u16,
) -> bool {
    src_p == dst_p && src_s == dst_s && src_w == dst_w
}

/// Whether `in_common_type` can return the original value unchanged without casting.
#[cfg_attr(verus_keep_ghost, verus_spec(unchanged =>
    ensures
        unchanged == (is_nothing || same_type || join_equals_common),
))]
pub(crate) fn in_common_type_identity(
    is_nothing: bool,
    same_type: bool,
    join_equals_common: bool,
) -> bool {
    is_nothing || same_type || join_equals_common
}

/// Clamps an execution-time temporal fractional precision into `0..=9`.
#[cfg_attr(verus_keep_ghost, verus_spec(clamped =>
    ensures
        0 <= clamped && clamped <= 9,
        (raw < 0) ==> clamped == 0,
        (raw > 9) ==> clamped == 9,
        (0 <= raw && raw <= 9) ==> clamped == raw,
))]
pub(crate) fn temporal_precision_clamped(raw: i64) -> i64 {
    if raw < 0 {
        0
    } else if raw > 9 {
        9
    } else {
        raw
    }
}

/// Arrow bit width (`32` for Second/Millisecond, `64` for Microsecond/Nanosecond) of a `TIME` value.
#[cfg_attr(verus_keep_ghost, verus_spec(bits =>
    ensures
        is_second_or_milli ==> bits == 32u8,
        !is_second_or_milli ==> bits == 64u8,
))]
pub(crate) fn time_unit_bit_width(is_second_or_milli: bool) -> u8 {
    if is_second_or_milli { 32 } else { 64 }
}

/// Classifies whether casting between two timestamp values rescales directly or crosses a zone boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (src_zoned == dst_zoned) ==> (step is Rescale),
        (!src_zoned && dst_zoned) ==> (step is LocalToZoned),
        (src_zoned && !dst_zoned) ==> (step is ZonedToLocal),
))]
pub(crate) fn classify_timestamp_zone_cast(
    src_zoned: bool,
    dst_zoned: bool,
) -> TimestampZoneStep {
    if src_zoned == dst_zoned {
        TimestampZoneStep::Rescale
    } else if !src_zoned {
        TimestampZoneStep::LocalToZoned
    } else {
        TimestampZoneStep::ZonedToLocal
    }
}

/// Whether rescaling ticks from `from_rank` to `to_rank` coarsens the time unit (requiring Euclidean floor).
#[cfg_attr(verus_keep_ghost, verus_spec(coarsens =>
    ensures
        coarsens == (to_rank < from_rank),
))]
pub(crate) fn timestamp_rescale_coarsens(to_rank: u8, from_rank: u8) -> bool {
    to_rank < from_rank
}

/// Computes the tick step `max(units_per_second / divisor, 1)` for temporal truncation.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    requires
        units_per_second >= 0,
        divisor > 0,
    ensures
        step >= 1,
        (units_per_second / divisor >= 1) ==> (step == units_per_second / divisor),
        (units_per_second / divisor < 1) ==> (step == 1),
))]
pub(crate) fn tick_step_size(units_per_second: i64, divisor: i64) -> i64 {
    let q = units_per_second / divisor;
    if q >= 1 { q } else { 1 }
}

/// Computes `seconds * per_sec + sub` for an instant timestamp without signed 64-bit overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(ticks) ==> (ticks as int == seconds as int * per_sec as int + sub as int),
        out is None ==> (
            (seconds as int * per_sec as int) < (i64::MIN as int)
            || (seconds as int * per_sec as int) > (i64::MAX as int)
            || (seconds as int * per_sec as int + sub as int) < (i64::MIN as int)
            || (seconds as int * per_sec as int + sub as int) > (i64::MAX as int)
        ),
))]
pub(crate) fn instant_ticks_checked(seconds: i64, per_sec: i64, sub: i64) -> Option<i64> {
    let scaled = match seconds.checked_mul(per_sec) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(sub)
}

/// Computes `days * millis_per_day` for `DateMilli` without signed 64-bit overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(ms) ==> (ms as int == days as int * millis_per_day as int),
        out is None ==> (
            (days as int * millis_per_day as int) < (i64::MIN as int)
            || (days as int * millis_per_day as int) > (i64::MAX as int)
        ),
))]
pub(crate) fn date_millis_checked(days: i64, millis_per_day: i64) -> Option<i64> {
    days.checked_mul(millis_per_day)
}

/// Whether casting a non-null scalar leg requires `Volatility::Stable` because it depends on
/// session catalog names or session timezone interpretation.
#[cfg_attr(verus_keep_ghost, verus_spec(stable =>
    ensures
        stable == (!same_type && (is_reg_to_utf8 || is_local_to_ts || is_zoned_to_local_or_text)),
))]
pub(crate) fn leg_volatility_is_stable(
    same_type: bool,
    is_reg_to_utf8: bool,
    is_local_to_ts: bool,
    is_zoned_to_local_or_text: bool,
) -> bool {
    !same_type && (is_reg_to_utf8 || is_local_to_ts || is_zoned_to_local_or_text)
}
