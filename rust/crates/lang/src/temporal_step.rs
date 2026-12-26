//! Pure verified decision steps and state machines for `lang::functions::temporal`.
//!
//! Covers clock precision-to-unit mapping, time bit-width selection, clock tick assembly,
//! fractional decimal precision/scale rules, interval and subsecond truncation quanta,
//! date-bin localization and positive stride checks, range-bin microsecond divisibility,
//! civil previous-month stepping, and epoch-nanosecond overflow bounds.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/lang` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `TimeUnit`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ClockUnitTag {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

/// Month-granularity interval truncation field.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IntervalMonthField {
    Millennium,
    Century,
    Decade,
    Year,
    Quarter,
    Month,
}

/// Sign classification for `DATE_BIN` stride validation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum StrideVerdict {
    Zero,
    Negative,
    Positive,
}

/// Maps declared fractional precision to the smallest Arrow `TimeUnit` that can carry it.
#[cfg_attr(verus_keep_ghost, verus_spec(unit =>
    ensures
        (precision == 0) ==> (unit is Second),
        (1 <= precision && precision <= 3) ==> (unit is Millisecond),
        (4 <= precision && precision <= 6) ==> (unit is Microsecond),
        (precision > 6) ==> (unit is Nanosecond),
))]
pub(crate) fn clock_unit_tag(precision: u32) -> ClockUnitTag {
    if precision == 0 {
        ClockUnitTag::Second
    } else if precision <= 3 {
        ClockUnitTag::Millisecond
    } else if precision <= 6 {
        ClockUnitTag::Microsecond
    } else {
        ClockUnitTag::Nanosecond
    }
}

/// Selects Arrow `Time` bit width (`32` for second/millisecond, `64` for microsecond/nanosecond).
#[cfg_attr(verus_keep_ghost, verus_spec(bits =>
    ensures
        is_sec_or_milli ==> (bits == 32u8),
        !is_sec_or_milli ==> (bits == 64u8),
))]
pub(crate) fn clock_time_bit_width(is_sec_or_milli: bool) -> u8 {
    if is_sec_or_milli {
        32
    } else {
        64
    }
}

/// Computes `seconds * per_second + subsecond`, checking signed 64-bit overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        per_second > 0i64,
        per_second <= 1_000_000_000i64,
        quantum > 0i64,
        nanos < 1_000_000_000u32,
    ensures
        out matches Some(v) ==> (v as int == (seconds as int) * (per_second as int)
            + (((nanos as int) / (1_000_000_000i64 as int / per_second as int)) / quantum as int) * quantum as int),
        out is None ==> (
            ((seconds as int) * (per_second as int)) < (i64::MIN as int)
            || ((seconds as int) * (per_second as int)) > (i64::MAX as int)
            || ((seconds as int) * (per_second as int)
                + (((nanos as int) / (1_000_000_000i64 as int / (per_second as int))) / (quantum as int)) * (quantum as int)) > (i64::MAX as int)
            || ((seconds as int) * (per_second as int)
                + (((nanos as int) / (1_000_000_000i64 as int / (per_second as int))) / (quantum as int)) * (quantum as int)) < (i64::MIN as int)
        ),
))]
pub(crate) fn clock_tick_value(
    seconds: i64,
    nanos: u32,
    per_second: i64,
    quantum: i64,
) -> Option<i64> {
    let step = 1_000_000_000i64 / per_second;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1 <= step && step <= 1_000_000_000i64)
            by (nonlinear_arith)
            requires
                step == 1_000_000_000i64 / per_second,
                1 <= per_second && per_second <= 1_000_000_000i64;
    }
    let ticks = (nanos as i64) / step;
    let buckets = ticks / quantum;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= (buckets as int) * (quantum as int) && (buckets as int) * (quantum as int) <= (ticks as int) && ticks < 1_000_000_000i64)
            by (nonlinear_arith)
            requires
                0 <= nanos && nanos < 1_000_000_000u32,
                1 <= step,
                ticks == (nanos as i64) / step,
                1 <= quantum,
                buckets == ticks / quantum;
    }
    let subsecond = buckets * quantum;
    let base = match seconds.checked_mul(per_second) {
        Some(v) => v,
        None => return None,
    };
    base.checked_add(subsecond)
}

/// Returns the number of subsecond decimal digits carried by a timestamp unit.
#[cfg_attr(verus_keep_ghost, verus_spec(digits =>
    ensures
        (unit is Second) ==> (digits == 0i32),
        (unit is Millisecond) ==> (digits == 3i32),
        (unit is Microsecond) ==> (digits == 6i32),
        (unit is Nanosecond) ==> (digits == 9i32),
))]
pub(crate) fn timestamp_fraction_digits(unit: ClockUnitTag) -> i32 {
    match unit {
        ClockUnitTag::Second => 0,
        ClockUnitTag::Millisecond => 3,
        ClockUnitTag::Microsecond => 6,
        ClockUnitTag::Nanosecond => 9,
    }
}

/// Computes `(precision, scale)` for `EXTRACT(SECOND/EPOCH ...)` decimal results.
#[cfg_attr(verus_keep_ghost, verus_spec(shape =>
    requires
        0 <= digits && digits <= 9,
        1 <= whole_digits && whole_digits <= 19,
    ensures
        shape.1 == if digits >= 6 { digits } else { 6i32 },
        shape.0 == whole_digits + shape.1,
        shape.1 >= 6 && shape.1 <= 9,
))]
pub(crate) fn seconds_decimal_shape(digits: i32, whole_digits: i32) -> (i32, i32) {
    let scale = if digits >= 6 { digits } else { 6 };
    (whole_digits + scale, scale)
}

/// Computes the whole-second digit count `19 - digits` for `EXTRACT(EPOCH ...)`.
#[cfg_attr(verus_keep_ghost, verus_spec(whole =>
    requires
        0 <= digits && digits <= 9,
    ensures
        whole == 19i32 - digits,
        10 <= whole && whole <= 19,
))]
pub(crate) fn epoch_whole_digits(digits: i32) -> i32 {
    19 - digits
}

/// Returns the month truncation quantum for a calendar month-scale interval field.
#[cfg_attr(verus_keep_ghost, verus_spec(q =>
    ensures
        (field is Millennium) ==> (q == 12_000i64),
        (field is Century) ==> (q == 1_200i64),
        (field is Decade) ==> (q == 120i64),
        (field is Year) ==> (q == 12i64),
        (field is Quarter) ==> (q == 3i64),
        (field is Month) ==> (q == 1i64),
))]
pub(crate) fn interval_month_quantum(field: IntervalMonthField) -> i64 {
    match field {
        IntervalMonthField::Millennium => 12_000,
        IntervalMonthField::Century => 1_200,
        IntervalMonthField::Decade => 120,
        IntervalMonthField::Year => 12,
        IntervalMonthField::Quarter => 3,
        IntervalMonthField::Month => 1,
    }
}

/// Computes the positive clock truncation quantum for interval `DATE_TRUNC`.
#[cfg_attr(verus_keep_ghost, verus_spec(q =>
    requires
        0 <= millis && millis <= 3_600_000,
        1 <= ticks_per_ms && ticks_per_ms <= 1_000_000,
    ensures
        q >= 1i64,
        (millis == 0) ==> (q as int == if ticks_per_ms / 1_000 >= 1 { ticks_per_ms / 1_000 } else { 1int }),
        (millis > 0) ==> (q as int == (millis as int) * (ticks_per_ms as int)),
))]
pub(crate) fn interval_clock_quantum(millis: i64, ticks_per_ms: i64) -> i64 {
    if millis == 0 {
        let micro = ticks_per_ms / 1_000;
        if micro >= 1 { micro } else { 1 }
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(1 <= (millis as int) * (ticks_per_ms as int) && (millis as int) * (ticks_per_ms as int) <= 3_600_000_000_000int)
                by (nonlinear_arith)
                requires
                    1 <= millis && millis <= 3_600_000i64,
                    1 <= ticks_per_ms && ticks_per_ms <= 1_000_000i64;
        }
        millis * ticks_per_ms
    }
}

/// Computes the positive subsecond truncation quantum `max(units_per_second / fraction, 1)`.
#[cfg_attr(verus_keep_ghost, verus_spec(q =>
    requires
        units_per_second >= 1i64,
        fraction >= 1i64,
    ensures
        q >= 1i64,
        (units_per_second / fraction >= 1) ==> (q == units_per_second / fraction),
        (units_per_second / fraction < 1) ==> (q == 1i64),
))]
pub(crate) fn trunc_fraction_quantum(units_per_second: i64, fraction: i64) -> i64 {
    let raw = units_per_second / fraction;
    if raw >= 1 { raw } else { 1 }
}

/// Whether `DATE_BIN` must localize coordinates using the session timezone (one side zoned, one not).
#[cfg_attr(verus_keep_ghost, verus_spec(localize =>
    ensures
        localize <==> (source_zoned != origin_zoned),
))]
pub(crate) fn date_bin_localize_needed(source_zoned: bool, origin_zoned: bool) -> bool {
    source_zoned != origin_zoned
}

/// Classifies a `DATE_BIN` stride as zero, negative, or positive.
#[cfg_attr(verus_keep_ghost, verus_spec(v =>
    ensures
        (stride == 0) ==> (v is Zero),
        (stride < 0) ==> (v is Negative),
        (stride > 0) ==> (v is Positive),
))]
pub(crate) fn positive_stride_verdict(stride: i128) -> StrideVerdict {
    if stride == 0 {
        StrideVerdict::Zero
    } else if stride < 0 {
        StrideVerdict::Negative
    } else {
        StrideVerdict::Positive
    }
}

/// Validates and converts a positive whole-microsecond `RANGE_BINS` stride from nanoseconds to `i64` micros.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(us) ==> (us > 0i64 && (us as i128) * 1_000 == nanos),
        out is None ==> (nanos <= 0 || nanos % 1_000 != 0 || nanos / 1_000 > i64::MAX as i128),
))]
pub(crate) fn range_bins_stride_micros(nanos: i128) -> Option<i64> {
    if nanos <= 0 || nanos % 1_000 != 0 {
        return None;
    }
    let micros = nanos / 1_000;
    if micros <= i64::MAX as i128 {
        Some(micros as i64)
    } else {
        None
    }
}

/// Validates and converts a whole-microsecond `RANGE_BINS` origin from nanoseconds to `i64` micros.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(us) ==> ((us as i128) * 1_000 == origin_nanos),
        out is None ==> (
            origin_nanos % 1_000 != 0
            || origin_nanos / 1_000 < (i64::MIN as i128)
            || origin_nanos / 1_000 > (i64::MAX as i128)
        ),
))]
pub(crate) fn range_bins_origin_micros(origin_nanos: i128) -> Option<i64> {
    if origin_nanos % 1_000 != 0 {
        return None;
    }
    let micros = origin_nanos / 1_000;
    if micros >= i64::MIN as i128 && micros <= i64::MAX as i128 {
        Some(micros as i64)
    } else {
        None
    }
}

/// Steps one calendar month backward from `(year, month)` for `AGE` month-length lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(prev =>
    requires
        1 <= month && month <= 12,
        year > i32::MIN,
    ensures
        (month == 1) ==> (prev.0 == year - 1 && prev.1 == 12u8),
        (month > 1) ==> (prev.0 == year && prev.1 == month - 1u8),
        1 <= prev.1 && prev.1 <= 12,
))]
pub(crate) fn age_prev_month(year: i32, month: u8) -> (i32, u8) {
    if month == 1 {
        (year - 1, 12)
    } else {
        (year, month - 1)
    }
}

/// Scales timestamp `value` into signed 64-bit epoch nanoseconds, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        units_per_second > 0i64,
        units_per_second <= 1_000_000_000i64,
    ensures
        out matches Some(ns) ==> (ns as int == (value as int) * (1_000_000_000i128 as int / units_per_second as int)),
        out is None ==> (
            (value as int) * (1_000_000_000i128 as int / units_per_second as int) < (i64::MIN as int)
            || (value as int) * (1_000_000_000i128 as int / units_per_second as int) > (i64::MAX as int)
        ),
))]
pub(crate) fn epoch_nanos_checked(value: i64, units_per_second: i64) -> Option<i64> {
    let scale = 1_000_000_000i128 / (units_per_second as i128);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(
            1 <= scale && scale <= 1_000_000_000i128
            && i128::MIN as int <= (value as int) * (scale as int)
            && (value as int) * (scale as int) <= i128::MAX as int
        ) by (nonlinear_arith)
            requires
                1 <= units_per_second && units_per_second <= 1_000_000_000i64,
                scale == 1_000_000_000i128 / (units_per_second as i128),
                i64::MIN <= value && value <= i64::MAX;
    }
    let nanos = (value as i128) * scale;
    if nanos >= i64::MIN as i128 && nanos <= i64::MAX as i128 {
        Some(nanos as i64)
    } else {
        None
    }
}
