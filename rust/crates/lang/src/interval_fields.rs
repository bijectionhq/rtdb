//! How long the fields of an interval are together.
//!
//! An interval is the sum of its fields, each times its unit, and a sign stands before all of them. A year is twelve months.
//! Months and days have no fixed length, so they are counted apart from the time of day. The Verus area is `interval_fields`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The fields as they are written. One that is not written is 0. `billionths` is the part of a second behind the point.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Fields {
    pub years: i64,
    pub months: i64,
    pub days: i64,
    pub hours: i64,
    pub minutes: i64,
    pub seconds: i64,
    pub billionths: i64,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IntervalParts { pub months: i32, pub days: i32, pub nanos: i64 }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn signed(negative: bool, size: int) -> int { if negative { -size } else { size } }

pub open spec fn all_months(fields: Fields) -> int { 12 * fields.years + fields.months }

pub open spec fn all_seconds(fields: Fields) -> int { 3600 * fields.hours + 60 * fields.minutes + fields.seconds }

pub open spec fn all_nanos(fields: Fields) -> int { 1_000_000_000 * all_seconds(fields) + fields.billionths }

pub open spec fn at_precision(nanos: int, micros: bool) -> int {
    if !micros { nanos }
    else if nanos < 0 { -((-nanos) / 1000 * 1000) }
    else { nanos / 1000 * 1000 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i64::MIN <= nanos <= i64::MAX,
    out matches Some(value) ==> value == nanos,
))]
fn fitting_nanos(nanos: i128) -> Option<i64> {
    if nanos < i64::MIN as i128 || nanos > i64::MAX as i128 { None } else { Some(nanos as i64) }
}

/// Discard sub-microsecond precision toward zero before testing the interval's storage width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i64::MIN <= at_precision(nanos as int, micros) <= i64::MAX,
    out matches Some(value) ==> value == at_precision(nanos as int, micros),
))]
pub(crate) fn duration_nanos(nanos: i128, micros: bool) -> Option<i64> {
    let cut = if !micros {
        nanos
    } else if nanos < 0 {
        let magnitude = (-(nanos + 1)) as u128 + 1;
        nanos + (magnitude % 1000) as i128
    } else {
        nanos - (nanos as u128 % 1000) as i128
    };
    fitting_nanos(cut)
}

/// Without a DAY field, the cut nanoseconds and all the whole days share one signed slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i64::MIN <= cut + days * 86_400 * 1_000_000_000 <= i64::MAX,
    out matches Some(value) ==> value == cut + days * 86_400 * 1_000_000_000,
))]
pub(crate) fn with_days(days: i32, cut: i64) -> Option<i64> {
    fitting_nanos(cut as i128 + days as i128 * 86_400_000_000_000)
}

/// The months, days and nanoseconds of an interval, or `None` where one of them does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i32::MIN <= signed(negative, all_months(fields)) <= i32::MAX
        && i32::MIN <= signed(negative, fields.days as int) <= i32::MAX
        && i64::MIN <= signed(negative, all_nanos(fields)) <= i64::MAX,
    out matches Some(parts) ==> parts.months == signed(negative, all_months(fields))
        && parts.days == signed(negative, fields.days as int) && parts.nanos == signed(negative, all_nanos(fields)),
))]
pub fn measured(negative: bool, fields: Fields) -> Option<IntervalParts> {
    let months = fields.years as i128 * 12 + fields.months as i128;
    let days = fields.days as i128;
    let seconds = fields.hours as i128 * 3600 + fields.minutes as i128 * 60 + fields.seconds as i128;
    let nanos = seconds * 1_000_000_000 + fields.billionths as i128;
    let (months, days, nanos) = if negative { (-months, -days, -nanos) } else { (months, days, nanos) };
    if months < i32::MIN as i128 || months > i32::MAX as i128 || days < i32::MIN as i128 || days > i32::MAX as i128
        || nanos < i64::MIN as i128 || nanos > i64::MAX as i128 {
        return None;
    }
    Some(IntervalParts { months: months as i32, days: days as i32, nanos: nanos as i64 })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn durations_drop_only_the_fraction_below_the_target_precision() {
        for sign in [-1i128, 1] {
            assert_eq!(duration_nanos(sign * 1999, false), Some(sign as i64 * 1999));
            assert_eq!(duration_nanos(sign * 1999, true), Some(sign as i64 * 1000));
            assert_eq!(duration_nanos(sign * 999, true), Some(0));
            let beyond = sign * (i64::MAX as i128 + 2);
            assert_eq!(duration_nanos(beyond, false), None);
            assert_eq!(duration_nanos(beyond, true), Some(sign as i64 * 9_223_372_036_854_775_000));
            assert_eq!(duration_nanos(beyond + sign * 1000, true), None);
        }
        assert_eq!(duration_nanos(i128::MIN, true), None);
        assert_eq!(duration_nanos(i128::MAX, true), None);
    }

    #[test]
    fn whole_days_can_cancel_or_overflow_the_cut_clock() {
        const DAY: i64 = 86_400_000_000_000;
        assert_eq!(with_days(-1, DAY), Some(0));
        assert_eq!(with_days(1, -DAY - 1), Some(-1));
        assert_eq!(with_days(1, i64::MAX - DAY), Some(i64::MAX));
        assert_eq!(with_days(-1, i64::MIN + DAY), Some(i64::MIN));
        assert_eq!(with_days(1, i64::MAX - DAY + 1), None);
        assert_eq!(with_days(-1, i64::MIN + DAY - 1), None);
    }

    /// (Unrun.)
    #[test]
    fn the_sign_stands_before_every_field() {
        let time = Fields { days: 1, hours: 2, minutes: 3, seconds: 4, billionths: 5, ..Fields::default() };
        assert_eq!(measured(true, time), Some(IntervalParts { months: 0, days: -1, nanos: -7_384_000_000_005 }));
        let months = Fields { years: 1, months: 14, ..Fields::default() };
        assert_eq!(measured(true, months), Some(IntervalParts { months: -26, days: 0, nanos: 0 }));
        let days = |days| Fields { days, ..Fields::default() };
        assert!(measured(true, days(1 << 31)).is_some() && measured(false, days(1 << 31)).is_none());
        assert!(measured(false, Fields { hours: i64::MAX, ..Fields::default() }).is_none());
    }
}
