//! How long the fields of an interval are together.
//!
//! An interval is the sum of its fields, each times its unit, and a sign stands before all of them. A year is twelve months.
//! Months and days have no fixed length, so they are counted apart from the time of day. The Verus area is `interval_fields`.

#![allow(unexpected_cfgs)]

use crate::interval_field::{IntervalField, IntervalField as F};
use self::Compound as C;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The fields as they are written. One that is not written is 0. `billionths` is the part of a second behind the point.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Fields {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.years == 0, out.months == 0, out.days == 0,
        out.hours == 0, out.minutes == 0, out.seconds == 0, out.billionths == 0,
    ))]
    fn default() -> Self {
        Self { years: 0, months: 0, days: 0, hours: 0, minutes: 0, seconds: 0, billionths: 0 }
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IntervalParts { pub months: i32, pub days: i32, pub nanos: i64 }

/// DAY as the leading field retains whole days. A SECOND tail needs the bound precision.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Normalization {
    Years,
    Months,
    Clock { tick: i64, carry: bool },
    Fractional { carry: bool },
    HasMonths,
    Invalid,
}

/// Resolve the family before the clock tail. A month component cannot be measured in days.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if start is Year || start is Month {
        match (start, end) {
            (IntervalField::Year, None) => Normalization::Years,
            (IntervalField::Year, Some(IntervalField::Month)) | (IntervalField::Month, None) => Normalization::Months,
            _ => Normalization::Invalid,
        }
    } else if months != 0 { Normalization::HasMonths }
    else {
        let carry = start is Day;
        let last = match end { Some(field) => field, None => start };
        match last {
            IntervalField::Day => Normalization::Clock { tick: 86_400_000_000_000, carry },
            IntervalField::Hour => Normalization::Clock { tick: 3_600_000_000_000, carry },
            IntervalField::Minute => Normalization::Clock { tick: 60_000_000_000, carry },
            IntervalField::Second => Normalization::Fractional { carry },
            _ => Normalization::Invalid,
        }
    },
    out matches Normalization::Clock { tick, .. } ==> tick >= 1,
))]
pub(crate) fn normalization(start: F, end: Option<F>, months: i32) -> Normalization {
    match start {
        F::Year => return match end {
            None => Normalization::Years,
            Some(F::Month) => Normalization::Months,
            _ => Normalization::Invalid,
        },
        F::Month => return if end.is_none() { Normalization::Months } else { Normalization::Invalid },
        _ if months != 0 => return Normalization::HasMonths,
        _ => {}
    }
    let carry = matches!(start, F::Day);
    let last = match end { None => start, Some(field) => field };
    let seconds = match last {
        F::Day => 86_400i64,
        F::Hour => 3600,
        F::Minute => 60,
        F::Second => return Normalization::Fractional { carry },
        F::Year | F::Month => return Normalization::Invalid,
    };
    Normalization::Clock { tick: seconds * 1_000_000_000, carry }
}

/// Exactly the seven SQL qualifiers which span more than one field.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Compound { YearMonth, DayHour, DayMinute, DaySecond, HourMinute, HourSecond, MinuteSecond }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (start, end) {
        (IntervalField::Year, Some(IntervalField::Month)) => Some(Compound::YearMonth),
        (IntervalField::Day, Some(IntervalField::Hour)) => Some(Compound::DayHour),
        (IntervalField::Day, Some(IntervalField::Minute)) => Some(Compound::DayMinute),
        (IntervalField::Day, Some(IntervalField::Second)) => Some(Compound::DaySecond),
        (IntervalField::Hour, Some(IntervalField::Minute)) => Some(Compound::HourMinute),
        (IntervalField::Hour, Some(IntervalField::Second)) => Some(Compound::HourSecond),
        (IntervalField::Minute, Some(IntervalField::Second)) => Some(Compound::MinuteSecond),
        _ => None,
    },
))]
pub(crate) fn compound(start: IntervalField, end: Option<IntervalField>) -> Option<Compound> {
    match (start, end) {
        (F::Year, Some(F::Month)) => Some(Compound::YearMonth),
        (F::Day, Some(F::Hour)) => Some(Compound::DayHour),
        (F::Day, Some(F::Minute)) => Some(Compound::DayMinute),
        (F::Day, Some(F::Second)) => Some(Compound::DaySecond),
        (F::Hour, Some(F::Minute)) => Some(Compound::HourMinute),
        (F::Hour, Some(F::Second)) => Some(Compound::HourSecond),
        (F::Minute, Some(F::Second)) => Some(Compound::MinuteSecond),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match shape {
        Compound::YearMonth => r"^([-+]?)([0-9]+)-([0-9]+)$"@,
        Compound::DayHour => r"^([-+]?)([0-9]+) ([0-9]+)$"@,
        Compound::DayMinute => r"^([-+]?)([0-9]+) ([0-9]+):([0-9]+)$"@,
        Compound::DaySecond => r"^([-+]?)([0-9]+) ([0-9]+):([0-9]+):([0-9]+)(?:\.([0-9]+))?$"@,
        Compound::HourMinute => r"^([-+]?)([0-9]+):([0-9]+)$"@,
        Compound::HourSecond => r"^([-+]?)([0-9]+):([0-9]+):([0-9]+)(?:\.([0-9]+))?$"@,
        Compound::MinuteSecond => r"^([-+]?)([0-9]+):([0-9]+)(?:\.([0-9]+))?$"@,
    },
))]
pub(crate) fn compound_pattern(shape: Compound) -> &'static str {
    match shape {
        Compound::YearMonth => r"^([-+]?)([0-9]+)-([0-9]+)$",
        Compound::DayHour => r"^([-+]?)([0-9]+) ([0-9]+)$",
        Compound::DayMinute => r"^([-+]?)([0-9]+) ([0-9]+):([0-9]+)$",
        Compound::DaySecond => r"^([-+]?)([0-9]+) ([0-9]+):([0-9]+):([0-9]+)(?:\.([0-9]+))?$",
        Compound::HourMinute => r"^([-+]?)([0-9]+):([0-9]+)$",
        Compound::HourSecond => r"^([-+]?)([0-9]+):([0-9]+):([0-9]+)(?:\.([0-9]+))?$",
        Compound::MinuteSecond => r"^([-+]?)([0-9]+):([0-9]+)(?:\.([0-9]+))?$",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (sign matches Some(text) && text@ == "-"@),
))]
pub(crate) fn negative_sign(sign: Option<&str>) -> bool {
    match sign {
        Some(text) => text == "-",
        None => false,
    }
}

/// Capture zero is the entire interval, one is its sign, and the first whole field is two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match field {
        IntervalField::Year => if shape is YearMonth { Some(2usize) } else { None },
        IntervalField::Month => if shape is YearMonth { Some(3usize) } else { None },
        IntervalField::Day => if shape is DayHour || shape is DayMinute || shape is DaySecond { Some(2usize) } else { None },
        IntervalField::Hour => match shape {
            Compound::DayHour | Compound::DayMinute | Compound::DaySecond => Some(3usize),
            Compound::HourMinute | Compound::HourSecond => Some(2usize),
            _ => None,
        },
        IntervalField::Minute => match shape {
            Compound::DayMinute | Compound::DaySecond => Some(4usize),
            Compound::HourMinute | Compound::HourSecond => Some(3usize),
            Compound::MinuteSecond => Some(2usize),
            _ => None,
        },
        IntervalField::Second => match shape {
            Compound::DaySecond => Some(5usize),
            Compound::HourSecond => Some(4usize),
            Compound::MinuteSecond => Some(3usize),
            _ => None,
        },
    },
))]
pub(crate) fn whole_slot(shape: Compound, field: IntervalField) -> Option<usize> {
    match (shape, field) {
        (C::YearMonth, F::Year) | (C::DayHour | C::DayMinute | C::DaySecond, F::Day)
        | (C::HourMinute | C::HourSecond, F::Hour) | (C::MinuteSecond, F::Minute) => Some(2),
        (C::YearMonth, F::Month) | (C::DayHour | C::DayMinute | C::DaySecond, F::Hour)
        | (C::HourMinute | C::HourSecond, F::Minute) | (C::MinuteSecond, F::Second) => Some(3),
        (C::DayMinute | C::DaySecond, F::Minute) | (C::HourSecond, F::Second) => Some(4),
        (C::DaySecond, F::Second) => Some(5),
        _ => None,
    }
}

/// A fractional field follows the whole second, only when the qualifier ends there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match shape {
        Compound::DaySecond => Some(6usize),
        Compound::HourSecond => Some(5usize),
        Compound::MinuteSecond => Some(4usize),
        _ => None,
    },
))]
pub(crate) fn fraction_slot(shape: Compound) -> Option<usize> {
    match whole_slot(shape, IntervalField::Second) {
        Some(index) => Some(index + 1),
        None => None,
    }
}

/// Only a standalone SECOND accepts a decimal in place of a single signed integer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IntervalText { Qualified, Whole(IntervalField), Seconds }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Qualified <==> end is Some,
    out is Seconds <==> (end is None && start is Second),
    out is Whole <==> (end is None && !(start is Second)),
    out matches IntervalText::Whole(field) ==> field == start,
))]
pub(crate) fn interval_text(start: IntervalField, end: Option<IntervalField>) -> IntervalText {
    match (start, end) {
        (_, Some(_)) => IntervalText::Qualified,
        (IntervalField::Second, None) => IntervalText::Seconds,
        (field, None) => IntervalText::Whole(field),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SecondScale { Zero, Overflow, Truncate }

/// Avoid constructing a power of ten for extreme exponents.
/// A nonzero b-bit magnitude is less than 10^b, so discarding b decimal places leaves zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Zero) <==> (bits == 0 || scale >= 9 + bits as int),
    (out is Overflow) <==> (bits > 0 && scale < -10),
    (out is Truncate) <==> (bits > 0 && -10 <= scale < 9 + bits as int),
))]
pub(crate) fn second_scale(bits: u64, scale: i64) -> SecondScale {
    if bits == 0 || scale > 9 && (scale - 9) as u64 >= bits {
        SecondScale::Zero
    } else if scale < -10 {
        SecondScale::Overflow
    } else {
        SecondScale::Truncate
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 8 * bytes <= usize::MAX,
    out matches Some(charge) ==> charge == 8 * bytes,
))]
pub(crate) fn interval_scratch(bytes: usize) -> Option<usize> {
    bytes.checked_mul(8)
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn signed(negative: bool, size: int) -> int { if negative { -size } else { size } }

pub open spec fn all_months(fields: Fields) -> int { 12 * fields.years + fields.months }

pub open spec fn all_seconds(fields: Fields) -> int { 3600 * fields.hours + 60 * fields.minutes + fields.seconds }

pub open spec fn all_nanos(fields: Fields) -> int { 1_000_000_000 * all_seconds(fields) + fields.billionths }

pub(crate) open spec fn whole_months(field: IntervalField, value: int) -> int {
    if field is Year { 12 * value } else if field is Month { value } else { 0 }
}

pub(crate) open spec fn whole_days(field: IntervalField, value: int) -> int {
    if field is Day { value } else { 0 }
}

pub(crate) open spec fn whole_nanos(field: IntervalField, value: int) -> int {
    if field is Hour { 3_600_000_000_000 * value }
    else if field is Minute { 60_000_000_000 * value }
    else if field is Second { 1_000_000_000 * value }
    else { 0 }
}

pub open spec fn at_precision(nanos: int, micros: bool) -> int {
    if !micros { nanos }
    else if nanos < 0 { -((-nanos) / 1000 * 1000) }
    else { nanos / 1000 * 1000 }
}

/// Read exactly `places` decimal positions, padding on the right with zero.
/// A negative value denotes a non-digit in a position that was read.
pub open spec fn padded(text: Seq<u8>, places: nat) -> int
    decreases places,
{
    if places == 0 { 0 }
    else {
        let prior = padded(text, (places - 1) as nat);
        if places > text.len() { prior * 10 }
        else if 48 <= text[places - 1] <= 57 { prior * 10 + (text[places - 1] - 48) }
        else { -1 }
    }
}

proof fn refused_prefix(text: Seq<u8>, seen: nat, places: nat)
    requires seen <= places, !(0 <= padded(text, seen) <= i32::MAX),
    ensures !(0 <= padded(text, places) <= i32::MAX),
    decreases places,
{
    if seen < places {
        refused_prefix(text, seen, (places - 1) as nat);
    }
}

}

#[allow(clippy::indexing_slicing, reason = "The byte read is guarded by the slice length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= padded(text@, places as nat) <= i32::MAX,
    out matches Some(value) ==> value == padded(text@, places as nat),
))]
fn field_digits(text: &[u8], places: usize) -> Option<i64> {
    let (mut value, mut seen) = (0i64, 0usize);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            seen <= places,
            0 <= value <= i32::MAX,
            value == padded(text@, seen as nat),
        decreases places - seen,
    ))]
    while seen < places {
        let byte = if seen < text.len() { text[seen] } else { b'0' };
        if byte < b'0' || byte > b'9' {
            #[cfg(verus_keep_ghost)]
            proof! { refused_prefix(text@, seen as nat + 1, places as nat); }
            return None;
        }
        value = value * 10 + (byte - b'0') as i64;
        if value > i32::MAX as i64 {
            #[cfg(verus_keep_ghost)]
            proof! { refused_prefix(text@, seen as nat + 1, places as nat); }
            return None;
        }
        seen += 1;
    }
    Some(value)
}

/// Each whole field in a compound interval is unsigned, with the sign applied later by `measured`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (text@.len() > 0 && 0 <= padded(text@, text@.len()) <= i32::MAX),
    out matches Some(value) ==> value == padded(text@, text@.len()),
))]
pub(crate) fn whole_field(text: &[u8]) -> Option<i64> {
    if text.is_empty() { None } else { field_digits(text, text.len()) }
}

/// Digits beyond the ninth are smaller than a nanosecond and never round the result up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> padded(text@, 9) >= 0,
    out matches Some(value) ==> (value == padded(text@, 9) && 0 <= value < 1_000_000_000),
))]
pub(crate) fn second_fraction(text: &[u8]) -> Option<i64> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(padded(text@, 9) < 1_000_000_000) by { reveal_with_fuel(padded, 10); }
    }
    field_digits(text, 9)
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

/// A single field contributes to exactly one storage component, in that component's units.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i32::MIN <= whole_months(field, value as int) <= i32::MAX
        && i32::MIN <= whole_days(field, value as int) <= i32::MAX
        && i64::MIN <= whole_nanos(field, value as int) <= i64::MAX,
    out matches Some(parts) ==> parts.months == whole_months(field, value as int)
        && parts.days == whole_days(field, value as int)
        && parts.nanos == whole_nanos(field, value as int),
))]
pub(crate) fn integer_interval(value: i128, field: IntervalField) -> Option<IntervalParts> {
    if value < i64::MIN as i128 || value > i64::MAX as i128 { return None; }
    let value = value as i64;
    let mut fields = Fields::default();
    match field {
        IntervalField::Year => fields.years = value,
        IntervalField::Month => fields.months = value,
        IntervalField::Day => fields.days = value,
        IntervalField::Hour => fields.hours = value,
        IntervalField::Minute => fields.minutes = value,
        IntervalField::Second => fields.seconds = value,
    }
    measured(false, fields)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn interval_cuts_distinguish_the_leading_field_from_the_last() {
        use Normalization::*;
        assert_eq!(normalization(F::Year, None, -14), Years);
        assert_eq!(normalization(F::Year, Some(F::Month), -14), Months);
        assert_eq!(normalization(F::Month, Some(F::Day), 1), Invalid);
        assert_eq!(normalization(F::Day, Some(F::Second), -1), HasMonths);
        assert_eq!(normalization(F::Day, Some(F::Hour), 0), Clock { tick: 3_600_000_000_000, carry: true });
        assert_eq!(normalization(F::Hour, None, 0), Clock { tick: 3_600_000_000_000, carry: false });
        assert_eq!(normalization(F::Hour, Some(F::Minute), 0), Clock { tick: 60_000_000_000, carry: false });
        assert_eq!(normalization(F::Day, Some(F::Second), 0), Fractional { carry: true });
        assert_eq!(normalization(F::Second, None, 0), Fractional { carry: false });
    }

    #[test]
    fn integer_intervals_preserve_sign_and_refuse_overflow_in_the_selected_unit() {
        use IntervalField::*;
        for (field, months, days, nanos) in [
            (Year, -24, 0, 0), (Month, -2, 0, 0), (Day, 0, -2, 0),
            (Hour, 0, 0, -7_200_000_000_000), (Minute, 0, 0, -120_000_000_000), (Second, 0, 0, -2_000_000_000),
        ] {
            assert_eq!(integer_interval(0, field), Some(IntervalParts { months: 0, days: 0, nanos: 0 }));
            assert_eq!(integer_interval(-2, field), Some(IntervalParts { months, days, nanos }));
            assert_eq!(integer_interval(i128::from(i64::MIN), field), None);
            assert_eq!(integer_interval(i128::from(i64::MAX), field), None);
            assert_eq!(integer_interval(i128::from(u64::MAX), field), None);
            assert_eq!(integer_interval(i128::MIN, field), None);
        }
        assert!(integer_interval(i128::from(i32::MIN), Day).is_some());
        assert_eq!(integer_interval(i128::from(i32::MAX), Day), Some(IntervalParts { months: 0, days: i32::MAX, nanos: 0 }));
        assert!(integer_interval(i128::from(i32::MAX) / 12 + 1, Year).is_none());
    }

    #[test]
    fn a_second_tail_keeps_the_compound_grammar() {
        assert_eq!(interval_text(F::Minute, Some(F::Second)), IntervalText::Qualified);
        assert_eq!(interval_text(F::Second, None), IntervalText::Seconds);
        for field in [F::Year, F::Month, F::Day, F::Hour, F::Minute] {
            assert_eq!(interval_text(field, None), IntervalText::Whole(field));
        }
    }

    #[test]
    fn seconds_short_circuit_extreme_scales_before_rounding() {
        assert_eq!(second_scale(0, i64::MIN), SecondScale::Zero);
        assert_eq!(second_scale(1, i64::MIN), SecondScale::Overflow);
        assert_eq!(second_scale(1, -10), SecondScale::Truncate);
        assert_eq!(second_scale(1, 9), SecondScale::Truncate);
        assert_eq!(second_scale(1, 10), SecondScale::Zero);
        assert_eq!(second_scale(u64::MAX, i64::MAX), SecondScale::Truncate);
        assert_eq!(interval_scratch(usize::MAX / 8), Some(usize::MAX - 7));
        assert_eq!(interval_scratch(usize::MAX / 8 + 1), None);
    }

    #[test]
    fn whole_fields_accept_leading_zeroes_and_refuse_overflow_before_signing() {
        assert_eq!(whole_field(b""), None);
        assert_eq!(whole_field(b"+1"), None);
        assert_eq!(whole_field(b"1a2"), None);
        assert_eq!(whole_field(b"0000000000000000000000000000042"), Some(42));
        assert_eq!(whole_field(b"2147483647"), Some(i32::MAX as i64));
        assert_eq!(whole_field(b"2147483648"), None);
        assert_eq!(whole_field(b"21474836480000000000000"), None);
    }

    #[test]
    fn fractions_pad_to_nine_places_and_never_round() {
        assert_eq!(second_fraction(b""), Some(0));
        assert_eq!(second_fraction(b"5"), Some(500_000_000));
        assert_eq!(second_fraction(b"000000001"), Some(1));
        assert_eq!(second_fraction(b"0000000009"), Some(0));
        assert_eq!(second_fraction(b"999999999999"), Some(999_999_999));
        assert_eq!(second_fraction(b"12a"), None);
    }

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
