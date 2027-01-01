//! Pure domain-range, rounding-scale, half-float sign, calendar-shift and column-dispatch
//! decision steps for arithmetic and mathematical functions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const HALF_SIGN_MASK: u16 = 0x8000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ROUND_MIN_SCALE: i128 = -308;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ROUND_MAX_EXP: i128 = 308;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ROUND_NEAR_MAX_SCALE: i128 = 22;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// SQL range-check verdict for floating-point math functions.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RangeVerdict {
    Ok,
    OutOfDomain,
    Overflow,
}

/// Pure arity classification for 1-or-2-argument math functions (`ROUND`, `LOG`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArityOneOrTwo {
    One,
    Two,
    Invalid,
}

/// Pure timestamp tick scale matching `TimeUnit`'s ticks per second.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TickScale {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

/// Pure decimal-scaling plan for `round_scaled(value, scale)`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RoundScalePlan {
    /// `scale < -308`: every finite double rounds to signed zero.
    UnderflowZero,
    /// `scale >= -308`: split into two clamped decimal exponents (`exp1 in [-308, 308]`, `exp2 in [0, 308]`).
    Scaled {
        exp1: i32,
        exp2: i32,
        non_positive: bool,
        within_near_scale: bool,
    },
}

/// Classifies whether a floating-point math result is in range, out of domain, or overflowed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is OutOfDomain <==> (result_is_nan && !any_arg_nan),
    out is Overflow <==> (!(result_is_nan && !any_arg_nan) && result_is_inf && !any_arg_inf),
    out is Ok <==> (!(result_is_nan && !any_arg_nan) && !(result_is_inf && !any_arg_inf)),
))]
pub(crate) fn float_range_verdict(
    result_is_nan: bool,
    any_arg_nan: bool,
    result_is_inf: bool,
    any_arg_inf: bool,
) -> RangeVerdict {
    if result_is_nan && !any_arg_nan {
        RangeVerdict::OutOfDomain
    } else if result_is_inf && !any_arg_inf {
        RangeVerdict::Overflow
    } else {
        RangeVerdict::Ok
    }
}

/// Whether a zero floating result represents an underflow for functions like `SQL EXP` and `SQL POWER`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (result_is_zero && all_args_finite && !zero_base),
))]
pub(crate) fn nonzero_underflow_refused(
    result_is_zero: bool,
    all_args_finite: bool,
    zero_base: bool,
) -> bool {
    result_is_zero && all_args_finite && !zero_base
}

/// Whether `SQL POWER(0, exponent)` with a negative exponent must fail as out-of-domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (base_is_zero && exponent_is_negative),
))]
pub(crate) fn sql_power_zero_neg_domain_error(
    base_is_zero: bool,
    exponent_is_negative: bool,
) -> bool {
    base_is_zero && exponent_is_negative
}

/// Computes the IEEE-754 half-precision (`f16`) bits for `ABS` (`abs == true`) or unary negation (`abs == false`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    abs ==> ((out & HALF_SIGN_MASK) == 0u16 && (out & 0x7fffu16) == (bits & 0x7fffu16)),
    !abs ==> ((out & HALF_SIGN_MASK) == ((bits ^ HALF_SIGN_MASK) & HALF_SIGN_MASK)
        && (out & 0x7fffu16) == (bits & 0x7fffu16)),
))]
pub(crate) fn half_float_sign_bits(bits: u16, abs: bool) -> u16 {
    let out = if abs {
        bits & 0x7fffu16
    } else {
        bits ^ HALF_SIGN_MASK
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(
            (abs ==> ((out & 0x8000u16) == 0u16 && (out & 0x7fffu16) == (bits & 0x7fffu16)))
            && (!abs ==> ((out & 0x8000u16) == ((bits ^ 0x8000u16) & 0x8000u16)
                && (out & 0x7fffu16) == (bits & 0x7fffu16)))
        ) by (bit_vector)
            requires out == if abs { bits & 0x7fffu16 } else { bits ^ 0x8000u16 };
    }
    out
}

/// Plans decimal exponent clamping and fast-path eligibility for `round_scaled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is UnderflowZero <==> scale < ROUND_MIN_SCALE,
    out matches RoundScalePlan::Scaled { exp1, exp2, non_positive, within_near_scale } ==> (
        scale >= ROUND_MIN_SCALE
        && -308i32 <= exp1 && exp1 <= 308i32
        && 0i32 <= exp2 && exp2 <= 308i32
        && non_positive == (scale <= 0)
        && within_near_scale == (scale <= ROUND_NEAR_MAX_SCALE)
        && (scale <= 308 ==> (exp1 as i128 == scale && exp2 == 0))
        && (scale > 308 ==> exp1 == 308)
        && (exp1 as int + exp2 as int == if scale <= 616 { scale as int } else { 616 })
    ),
))]
pub(crate) fn round_scale_plan(scale: i128) -> RoundScalePlan {
    if scale < ROUND_MIN_SCALE {
        return RoundScalePlan::UnderflowZero;
    }
    let exp1: i32 = if scale > ROUND_MAX_EXP {
        308
    } else {
        scale as i32
    };
    let exp2: i32 = if scale <= ROUND_MAX_EXP {
        0
    } else {
        let rem = scale - ROUND_MAX_EXP;
        if rem > ROUND_MAX_EXP {
            308
        } else {
            rem as i32
        }
    };
    RoundScalePlan::Scaled {
        exp1,
        exp2,
        non_positive: scale <= 0,
        within_near_scale: scale <= ROUND_NEAR_MAX_SCALE,
    }
}

/// Computes `places - scale` when a decimal's fractional digits exceed a positive rounding scale.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(diff) ==> (scale >= 0 && (places as i128) > scale && diff as int == places as int - scale as int && diff > 0),
    out is None <==> (scale < 0 || (places as i128) <= scale),
))]
pub(crate) fn round_decimal_places_diff(places: i32, scale: i128) -> Option<i32> {
    if scale < 0 || (places as i128) <= scale {
        return None;
    }
    Some(places - (scale as i32))
}

/// Whether a timestamp shift can use fixed 24-hour days instead of timezone calendar arithmetic.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (months == 0 && (days == 0 || !has_timezone)),
))]
pub(crate) fn timestamp_shift_uses_fixed_day(months: i32, days: i32, has_timezone: bool) -> bool {
    months == 0 && (days == 0 || !has_timezone)
}

/// Returns `-1` for subtraction and `+1` for addition in calendar shifts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_subtract ==> out == -1i64,
    !is_subtract ==> out == 1i64,
))]
pub(crate) fn shift_direction_sign(is_subtract: bool) -> i64 {
    if is_subtract { -1 } else { 1 }
}

/// Splits a timestamp tick count into Euclidean `(seconds, subsecond_nanos)` with `0 <= subsecond_nanos < 1_000_000_000`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    0 <= out.1 && out.1 < NANOS_PER_SECOND,
    match scale {
        TickScale::Second => out.0 == value && out.1 == 0,
        TickScale::Millisecond => (out.0 as int) * 1_000_000_000 + (out.1 as int) == (value as int) * 1_000_000,
        TickScale::Microsecond => (out.0 as int) * 1_000_000_000 + (out.1 as int) == (value as int) * 1_000,
        TickScale::Nanosecond => (out.0 as int) * 1_000_000_000 + (out.1 as int) == (value as int),
    },
))]
pub(crate) fn calendar_shift_subsecond_nanos(value: i64, scale: TickScale) -> (i64, i64) {
    match scale {
        TickScale::Second => (value, 0),
        TickScale::Millisecond => {
            let q = value / 1_000;
            let r = value % 1_000;
            if r < 0 { (q - 1, (r + 1_000) * 1_000_000) } else { (q, r * 1_000_000) }
        }
        TickScale::Microsecond => {
            let q = value / 1_000_000;
            let r = value % 1_000_000;
            if r < 0 { (q - 1, (r + 1_000_000) * 1_000) } else { (q, r * 1_000) }
        }
        TickScale::Nanosecond => {
            let q = value / 1_000_000_000;
            let r = value % 1_000_000_000;
            if r < 0 { (q - 1, r + 1_000_000_000) } else { (q, r) }
        }
    }
}

/// Whether integer division of `min_val / -1` widens past the column's signed width (not for remainder).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!modulo && dividend == min_val && divisor == -1i64),
))]
pub(crate) fn min_div_neg_one_widens(
    modulo: bool,
    dividend: i64,
    divisor: i64,
    min_val: i64,
) -> bool {
    !modulo && dividend == min_val && divisor == -1
}

/// Classifies 1-or-2 argument counts for `ROUND` and `LOG`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is One <==> arg_count == 1,
    out is Two <==> arg_count == 2,
    out is Invalid <==> (arg_count != 1 && arg_count != 2),
))]
pub(crate) fn arity_one_or_two(arg_count: usize) -> ArityOneOrTwo {
    match arg_count {
        1 => ArityOneOrTwo::One,
        2 => ArityOneOrTwo::Two,
        _ => ArityOneOrTwo::Invalid,
    }
}

/// Whether `round_scaled` can take the direct `scaled.round() / factor` fast path.
/// Below 2^48 the product is less than a sixteenth away from the scaled decimal.
/// The encoding of a binary64 magnitude orders finite values before infinity and NaNs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (non_positive || (within_near_scale && magnitude < 0x42f0_0000_0000_0000u64)),
))]
pub(crate) fn round_takes_direct_path(
    non_positive: bool,
    within_near_scale: bool,
    magnitude: u64,
) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((1071u64 << 52u64) == 0x42f0_0000_0000_0000u64) by (bit_vector);
    }
    let scaled_abs_lt_near = magnitude < ((1023u64 + 48) << 52u64);
    non_positive || (within_near_scale && scaled_abs_lt_near)
}

/// Whether `round_scaled` returns `value` unchanged (zero, non-finite scaled, or finer than double spacing).
/// At 2^55 the requested place is already finer than the spacing of doubles at the value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (value_is_zero || magnitude >= 0x4360_0000_0000_0000u64),
))]
pub(crate) fn round_returns_unchanged(value_is_zero: bool, magnitude: u64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((1078u64 << 52u64) == 0x4360_0000_0000_0000u64) by (bit_vector);
    }
    let scaled_is_finite = magnitude < 0x7ff0_0000_0000_0000u64;
    let scaled_abs_ge_finer = scaled_is_finite && magnitude >= ((1023u64 + 55) << 52u64);
    value_is_zero || !scaled_is_finite || scaled_abs_ge_finer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    abs ==> out == (bits & 0x7fffffffu32),
    !abs ==> out == (bits ^ 0x80000000u32),
))]
pub(crate) fn sign_bits_32(bits: u32, abs: bool) -> u32 {
    if abs { bits & 0x7fffffffu32 } else { bits ^ 0x80000000u32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    abs ==> out == (bits & 0x7fffffffffffffffu64),
    !abs ==> out == (bits ^ 0x8000000000000000u64),
))]
pub(crate) fn sign_bits_64(bits: u64, abs: bool) -> u64 {
    if abs { bits & 0x7fffffffffffffffu64 } else { bits ^ 0x8000000000000000u64 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn float_signs_preserve_nan_payloads_and_flip_zero() {
    assert_eq!(sign_bits_32(0xffc01234, true), 0x7fc01234);
    assert_eq!(sign_bits_64(0xfff8000000001234, true), 0x7ff8000000001234);
    assert_eq!(sign_bits_32(0, false), (-0.0f32).to_bits());
    assert_eq!(sign_bits_64((-0.0f64).to_bits(), false), 0);
}
