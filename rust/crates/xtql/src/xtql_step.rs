//! Pure decision, bounds and classification steps for XTQL EDN reading, literal admission,
//! interval qualification and cast target resolution.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_EDN_NESTING: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_RATIO_BITS: u64 = 16_384;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_DECIMAL_DIGITS: usize = 64;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_ISO_FRACTION_DIGITS: usize = 9;

/// Physical storage variant selected for an XTQL interval literal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IntervalVariant {
    YearMonth,
    MonthDayMicro,
    MonthDayNano,
}

/// Whether EDN reader nesting stays strictly below the 256-form recursion limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> depth < MAX_EDN_NESTING))]
pub(crate) fn nesting_depth_allowed(depth: usize) -> bool {
    depth < MAX_EDN_NESTING
}

/// Whether a 16-bit UTF-16 escape code unit is a high surrogate (`0xD800..=0xDBFF`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (0xd800u32 <= code && code <= 0xdbffu32)))]
pub(crate) fn is_high_surrogate(code: u32) -> bool {
    0xd800u32 <= code && code <= 0xdbffu32
}

/// Combines a UTF-16 surrogate pair into its Unicode scalar code point, refusing invalid halves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(cp) ==> (0xd800u32 <= high && high <= 0xdbffu32
        && 0xdc00u32 <= low && low <= 0xdfffu32
        && 0x10000u32 <= cp && cp <= 0x10ffffu32
        && cp as int == 0x10000 + ((high - 0xd800) as int) * 1024 + (low - 0xdc00) as int),
    out is None <==> !(0xd800u32 <= high && high <= 0xdbffu32 && 0xdc00u32 <= low && low <= 0xdfffu32),
))]
pub(crate) fn surrogate_codepoint(high: u32, low: u32) -> Option<u32> {
    if high < 0xd800u32 || high > 0xdbffu32 || low < 0xdc00u32 || low > 0xdfffu32 {
        return None;
    }
    Some(0x10000u32 + (high - 0xd800u32) * 1024u32 + (low - 0xdc00u32))
}

/// Whether a numeric EDN character literal code falls within its unicode (`0xFFFF`) or octal (`0o377`) bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> if is_unicode { value <= 0xffffu32 } else { value <= 0o377u32 },
))]
pub(crate) fn char_literal_in_range(is_unicode: bool, value: u32) -> bool {
    if is_unicode { value <= 0xffffu32 } else { value <= 0o377u32 }
}

/// Admits a parsed digit value only when it lies strictly below `radix`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(d) ==> (digit < radix && d == digit),
    out is None <==> digit >= radix,
))]
pub(crate) fn edn_radix_digit(digit: u32, radix: u32) -> Option<u32> {
    if digit < radix { Some(digit) } else { None }
}

/// Whether both numerator and denominator bit lengths of a constant rational stay within `MAX_RATIO_BITS`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (numer_bits <= MAX_RATIO_BITS && denom_bits <= MAX_RATIO_BITS),
))]
pub(crate) fn ratio_bits_within_limit(numer_bits: u64, denom_bits: u64) -> bool {
    numer_bits <= MAX_RATIO_BITS && denom_bits <= MAX_RATIO_BITS
}

/// Selects the Arrow decimal `(precision, bit_width)` storage layout for a decimal literal with `digits` significant digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some((32i32, 128u16)) <==> digits <= 32,
    out == Some((64i32, 256u16)) <==> (32 < digits && digits <= MAX_DECIMAL_DIGITS),
    out is None <==> digits > MAX_DECIMAL_DIGITS,
))]
pub(crate) fn decimal_storage_layout(digits: usize) -> Option<(i32, u16)> {
    if digits <= 32 {
        Some((32, 128))
    } else if digits <= MAX_DECIMAL_DIGITS {
        Some((64, 256))
    } else {
        None
    }
}

/// Whether a `#bytes` literal has an even length and ASCII-only hexadecimal characters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (len % 2 == 0 && is_ascii)))]
pub(crate) fn hex_bytes_valid(len: usize, is_ascii: bool) -> bool {
    len % 2 == 0 && is_ascii
}

/// Whether a parsed ISO duration has at least one component and zero calendar months.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (components > 0 && months == 0)))]
pub(crate) fn duration_components_valid(components: usize, months: i128) -> bool {
    components > 0 && months == 0
}

/// Chooses the physical interval variant for `#xt/interval` or `#xt/period-duration`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is YearMonth <==> (days == 0 && nanoseconds == 0),
    out is MonthDayMicro <==> (!(days == 0 && nanoseconds == 0)
        && if period_duration { months == 0 && nanoseconds % 1_000_000 == 0 } else { nanoseconds % 1000 == 0 }),
    out is MonthDayNano <==> (!(days == 0 && nanoseconds == 0)
        && !if period_duration { months == 0 && nanoseconds % 1_000_000 == 0 } else { nanoseconds % 1000 == 0 }),
))]
pub(crate) fn interval_variant_kind(
    months: i32,
    days: i32,
    nanoseconds: i64,
    period_duration: bool,
) -> IntervalVariant {
    if days == 0 && nanoseconds == 0 {
        IntervalVariant::YearMonth
    } else if period_duration {
        if months == 0 && nanoseconds % 1_000_000 == 0 {
            IntervalVariant::MonthDayMicro
        } else {
            IntervalVariant::MonthDayNano
        }
    } else if nanoseconds % 1000 == 0 {
        IntervalVariant::MonthDayMicro
    } else {
        IntervalVariant::MonthDayNano
    }
}

/// Maps an ISO-8601 interval designator byte in date (`is_time == false`) or time (`is_time == true`) position to its monotonic rank.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(0u8) <==> (!is_time && unit == b'Y'),
    out == Some(1u8) <==> (!is_time && unit == b'M'),
    out == Some(2u8) <==> (!is_time && unit == b'W'),
    out == Some(3u8) <==> (!is_time && unit == b'D'),
    out == Some(4u8) <==> (is_time && unit == b'H'),
    out == Some(5u8) <==> (is_time && unit == b'M'),
    out == Some(6u8) <==> (is_time && unit == b'S'),
    out is None <==> !(
        (!is_time && (unit == b'Y' || unit == b'M' || unit == b'W' || unit == b'D'))
        || (is_time && (unit == b'H' || unit == b'M' || unit == b'S'))
    ),
))]
pub(crate) fn iso_unit_rank(is_time: bool, unit: u8) -> Option<u8> {
    if !is_time {
        match unit {
            b'Y' => Some(0),
            b'M' => Some(1),
            b'W' => Some(2),
            b'D' => Some(3),
            _ => None,
        }
    } else {
        match unit {
            b'H' => Some(4),
            b'M' => Some(5),
            b'S' => Some(6),
            _ => None,
        }
    }
}

/// Whether the next ISO-8601 unit rank strictly follows the previous one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match previous {
        None => true,
        Some(prev) => prev < rank,
    },
))]
pub(crate) fn iso_rank_strictly_increasing(previous: Option<u8>, rank: u8) -> bool {
    match previous {
        None => true,
        Some(prev) => prev < rank,
    }
}

/// Whether the fractional-second digit count in an ISO-8601 interval stays within 9 digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> frac_len <= MAX_ISO_FRACTION_DIGITS))]
pub(crate) fn iso_seconds_fraction_valid(frac_len: usize) -> bool {
    frac_len <= MAX_ISO_FRACTION_DIGITS
}

/// Whether an XTQL interval constructor's leading precision lies in `1..=8`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (1i64 <= leading && leading <= 8i64)))]
pub(crate) fn interval_leading_precision_valid(leading: i64) -> bool {
    1i64 <= leading && leading <= 8i64
}

/// Whether an interval constructor call has the required argument count (4 for single-field, 5 for multi-field).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> if multiple { arg_count == 5 } else { arg_count == 4 },
))]
pub(crate) fn interval_arity_valid(multiple: bool, arg_count: usize) -> bool {
    if multiple { arg_count == 5 } else { arg_count == 4 }
}

/// Selects the Arrow bit width for a `:time-local` type (`64` for micro/nanosecond, `32` for second/millisecond).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if is_micro_or_nano { 64i32 } else { 32i32 },
))]
pub(crate) fn time_local_bit_width(is_micro_or_nano: bool) -> i32 {
    if is_micro_or_nano { 64 } else { 32 }
}

/// Whether a decimal struct field name formats in scientific notation (`scale < 0 || exponent < -6`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (scale < 0 || exponent < -6)))]
pub(crate) fn decimal_scientific_notation(scale: i64, exponent: i64) -> bool {
    scale < 0 || exponent < -6
}
