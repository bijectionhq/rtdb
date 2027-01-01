//! The fields that EXTRACT gives of a date, a clock and a zone's offset, and the first year of a century and a decade.
//!
//! The rules are those of the documentation of PostgreSQL. The first century is the years 1 to 100, the century before it
//! has the number -1, and there is no century 0. The year 0 is 1 BC. The Verus area is `calendar_fields`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Clock { pub hour: u32, pub minute: u32, pub second: u32 }

/// A field that EXTRACT gives and a unit that DATE_TRUNC cuts to.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporalField {
    Millennium,
    Century,
    Decade,
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
    Dow,
    Isodow,
    Doy,
    Epoch,
    Timezone,
    TimezoneHour,
    TimezoneMinute,
}

/// What a calendar and a clock show at one moment.
#[derive(Clone, Copy)]
pub struct Moment {
    pub year: i32,
    pub month: u32,
    pub day: u32,
    /// Monday is 1 and Sunday is 7.
    pub weekday: u32,
    pub day_of_year: u32,
    pub week: u32,
    pub second_of_day: u32,
    pub nano: u32,
    /// The seconds since 1970 in UTC.
    pub epoch: i64,
    /// The seconds that the clock is ahead of UTC.
    pub offset: i32,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `year` lies in the age `number`, where each has `length` years. They are counted from the year 1 on, and from 1 BC back.
pub open spec fn in_age(year: int, length: int, number: int) -> bool {
    if year > 0 {
        number > 0 && (number - 1) * length < year <= number * length
    } else {
        number < 0 && (-number - 1) * length < 1 - year <= -number * length
    }
}

/// A count without the sign that stands before it.
pub open spec fn without_sign(negative: bool, value: int) -> int { if negative { -value } else { value } }

/// An offset has so many whole hours and so many whole minutes beside them, each under its sign.
pub open spec fn offset_hours(offset: int) -> int { without_sign(offset < 0, without_sign(offset < 0, offset) / 3_600) }

pub open spec fn offset_minutes(offset: int) -> int { without_sign(offset < 0, without_sign(offset < 0, offset) / 60 % 60) }

/// The nanoseconds since the minute began.
pub open spec fn in_minute(moment: Moment) -> int { moment.second_of_day % 60 * 1_000_000_000 + moment.nano }

/// `value` is the field `field` of a moment.
pub open spec fn shows(moment: Moment, field: TemporalField, value: int) -> bool {
    match field {
        TemporalField::Millennium => in_age(moment.year as int, 1_000, value),
        TemporalField::Century => in_age(moment.year as int, 100, value),
        TemporalField::Decade => 10 * value <= moment.year < 10 * value + 10,
        TemporalField::Year => value == moment.year,
        TemporalField::Quarter => 3 * (value - 1) < moment.month <= 3 * value,
        TemporalField::Month => value == moment.month,
        TemporalField::Week => value == moment.week,
        TemporalField::Day => value == moment.day,
        TemporalField::Hour => 3_600 * value <= moment.second_of_day < 3_600 * value + 3_600,
        TemporalField::Minute => value == moment.second_of_day / 60 % 60,
        TemporalField::Second => 1_000_000_000 * value <= in_minute(moment) < 1_000_000_000 * (value + 1),
        TemporalField::Millisecond => 1_000_000 * value <= in_minute(moment) < 1_000_000 * (value + 1),
        TemporalField::Microsecond => 1_000 * value <= in_minute(moment) < 1_000 * (value + 1),
        TemporalField::Nanosecond => value == in_minute(moment),
        // Sunday is 0 for DOW and 7 for ISODOW.
        TemporalField::Dow => value == if moment.weekday == 7 { 0 } else { moment.weekday as int },
        TemporalField::Isodow => value == moment.weekday,
        TemporalField::Doy => value == moment.day_of_year,
        TemporalField::Epoch => value == moment.epoch,
        TemporalField::Timezone => value == moment.offset,
        TemporalField::TimezoneHour => value == offset_hours(moment.offset as int),
        TemporalField::TimezoneMinute => value == offset_minutes(moment.offset as int),
    }
}

}

/// The century of a year for a `length` of 100, and its millennium for 1000.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length >= 1,
    ensures in_age(year as int, length as int, out as int),
))]
pub fn age_of(year: i32, length: u32) -> i64 {
    let before = (if year > 0 { year as i64 - 1 } else { -(year as i64) }) as u64;
    let whole = before / length as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (size, step, rest) = (before as int, length as int, before as int % length as int);
        lemma_fundamental_div_mod(size, step);
        lemma_mod_pos_bound(size, step);
        assert(whole <= size && whole * step <= size && size + 1 <= (whole + 1) * step) by (nonlinear_arith)
            requires size == step * whole + rest, 0 <= rest < step, whole >= 0;
    }
    let number = whole as i64 + 1;
    if year > 0 { number } else { -number }
}

/// The first year of the century of a year for a `length` of 100, and of its millennium for 1000. The century of 2026 begins in
/// 2001, and the first one before our era in the year -99, which is 100 BC.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length >= 1,
    ensures
        out <= year,
        exists|number: int| #[trigger] in_age(year as int, length as int, number) && in_age(out as int, length as int, number)
            && !in_age(out - 1, length as int, number),
))]
pub fn age_start(year: i32, length: u32) -> i64 {
    let number = age_of(year, length);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (n, step) = (number as int, length as int);
        assert((n - 1) * step == n * step - step) by (nonlinear_arith);
        assert((-n - 1) * step == -(n * step) - step) by (nonlinear_arith);
        assert(-n * step == -(n * step)) by (nonlinear_arith);
        if n > 0 {
            assert((n - 1) * step >= 0) by (nonlinear_arith) requires n >= 1, step >= 1;
        } else {
            assert(n * step <= -step) by (nonlinear_arith) requires n <= -1, step >= 1;
        }
        let first = if n > 0 { (n - 1) * step + 1 } else { n * step + 1 };
        assert(in_age(year as int, step, n) && in_age(first, step, n) && !in_age(first - 1, step, n));
    }
    if number > 0 { (number - 1) * length as i64 + 1 } else { number * length as i64 + 1 }
}

/// The year divided by ten, rounded down.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 10 * out <= year < 10 * out + 10))]
pub fn decade_of(year: i32) -> i64 {
    // Ten times 214748365 lies above the size of every year.
    ((year as i64 + 2_147_483_650) as u64 / 10) as i64 - 214_748_365
}

/// The quarter of a month.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= month <= 12,
    ensures 1 <= out <= 4, 3 * (out - 1) < month <= 3 * out,
))]
pub fn quarter_of(month: u32) -> u32 { (month - 1) / 3 + 1 }

/// The first month of the quarter of a month.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= month <= 12,
    ensures out <= month < out + 3, out == 1 || out == 4 || out == 7 || out == 10,
))]
pub fn quarter_start(month: u32) -> u32 { 3 * (quarter_of(month) - 1) + 1 }

/// What a clock shows so many seconds after midnight.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires second_of_day < 86_400,
    ensures
        out.hour < 24, out.minute < 60, out.second < 60,
        3_600 * out.hour + 60 * out.minute + out.second == second_of_day,
))]
pub fn clock_of(second_of_day: u32) -> Clock {
    Clock { hour: second_of_day / 3_600, minute: second_of_day / 60 % 60, second: second_of_day % 60 }
}

/// The hours and the minutes of a zone's offset from UTC, each under the sign of the offset. Its seconds are left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
    let negative = offset < 0;
    let (hours, minutes) = (without_sign(negative, out.0 as int), without_sign(negative, out.1 as int));
    &&& hours >= 0 && 0 <= minutes < 60
    &&& 3_600 * hours + 60 * minutes <= without_sign(negative, offset as int) < 3_600 * hours + 60 * minutes + 60
})))]
pub fn offset_parts(offset: i32) -> (i64, i64) {
    let negative = offset < 0;
    let size = (if negative { -(offset as i64) } else { offset as i64 }) as u64;
    let hours = (size / 3_600) as i64;
    let minutes = (size / 60 % 60) as i64;
    if negative { (-hours, -minutes) } else { (hours, minutes) }
}

/// The field of a moment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= moment.month <= 12, 1 <= moment.weekday <= 7, moment.second_of_day < 86_400, moment.nano < 1_000_000_000,
    ensures shows(moment, field, out as int),
))]
pub fn field_of(moment: Moment, field: TemporalField) -> i64 {
    let Clock { hour, minute, second } = clock_of(moment.second_of_day);
    let (offset_hour, offset_minute) = offset_parts(moment.offset);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(moment.second_of_day / 60 == 60 * hour + minute);
        assert(minute == moment.second_of_day / 60 % 60 && second == moment.second_of_day % 60);
        let size = without_sign(moment.offset < 0, moment.offset as int);
        let (hours, minutes) = (without_sign(moment.offset < 0, offset_hour as int), without_sign(moment.offset < 0, offset_minute as int));
        assert(size / 60 == 60 * hours + minutes);
        assert(size / 3_600 == hours && size / 60 % 60 == minutes);
    }
    match field {
        TemporalField::Millennium => age_of(moment.year, 1_000),
        TemporalField::Century => age_of(moment.year, 100),
        TemporalField::Decade => decade_of(moment.year),
        TemporalField::Year => moment.year as i64,
        TemporalField::Quarter => quarter_of(moment.month) as i64,
        TemporalField::Month => moment.month as i64,
        TemporalField::Week => moment.week as i64,
        TemporalField::Day => moment.day as i64,
        TemporalField::Hour => hour as i64,
        TemporalField::Minute => minute as i64,
        TemporalField::Second => second as i64,
        TemporalField::Millisecond => second as i64 * 1_000 + (moment.nano / 1_000_000) as i64,
        TemporalField::Microsecond => second as i64 * 1_000_000 + (moment.nano / 1_000) as i64,
        TemporalField::Nanosecond => second as i64 * 1_000_000_000 + moment.nano as i64,
        TemporalField::Dow => (moment.weekday % 7) as i64,
        TemporalField::Isodow => moment.weekday as i64,
        TemporalField::Doy => moment.day_of_year as i64,
        TemporalField::Epoch => moment.epoch,
        TemporalField::Timezone => moment.offset as i64,
        TemporalField::TimezoneHour => offset_hour,
        TemporalField::TimezoneMinute => offset_minute,
    }
}

/// The lower-case vocabulary shared by EXTRACT and DATE_TRUNC.
/// Only the three subsecond units accept both singular and plural.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "millennium"@ { Some(TemporalField::Millennium) }
        else if name@ == "century"@ { Some(TemporalField::Century) }
        else if name@ == "decade"@ { Some(TemporalField::Decade) }
        else if name@ == "year"@ { Some(TemporalField::Year) }
        else if name@ == "quarter"@ { Some(TemporalField::Quarter) }
        else if name@ == "month"@ { Some(TemporalField::Month) }
        else if name@ == "week"@ { Some(TemporalField::Week) }
        else if name@ == "day"@ { Some(TemporalField::Day) }
        else if name@ == "hour"@ { Some(TemporalField::Hour) }
        else if name@ == "minute"@ { Some(TemporalField::Minute) }
        else if name@ == "second"@ { Some(TemporalField::Second) }
        else if name@ == "millisecond"@ || name@ == "milliseconds"@ { Some(TemporalField::Millisecond) }
        else if name@ == "microsecond"@ || name@ == "microseconds"@ { Some(TemporalField::Microsecond) }
        else if name@ == "nanosecond"@ || name@ == "nanoseconds"@ { Some(TemporalField::Nanosecond) }
        else if name@ == "dow"@ { Some(TemporalField::Dow) }
        else if name@ == "isodow"@ { Some(TemporalField::Isodow) }
        else if name@ == "doy"@ { Some(TemporalField::Doy) }
        else if name@ == "epoch"@ { Some(TemporalField::Epoch) }
        else if name@ == "timezone"@ { Some(TemporalField::Timezone) }
        else if name@ == "timezone_hour"@ { Some(TemporalField::TimezoneHour) }
        else if name@ == "timezone_minute"@ { Some(TemporalField::TimezoneMinute) }
        else { None },
))]
pub fn field_named(name: &str) -> Option<TemporalField> {
    if name == "millennium" { return Some(TemporalField::Millennium); }
    if name == "century" { return Some(TemporalField::Century); }
    if name == "decade" { return Some(TemporalField::Decade); }
    if name == "year" { return Some(TemporalField::Year); }
    if name == "quarter" { return Some(TemporalField::Quarter); }
    if name == "month" { return Some(TemporalField::Month); }
    if name == "week" { return Some(TemporalField::Week); }
    if name == "day" { return Some(TemporalField::Day); }
    if name == "hour" { return Some(TemporalField::Hour); }
    if name == "minute" { return Some(TemporalField::Minute); }
    if name == "second" { return Some(TemporalField::Second); }
    if name == "millisecond" || name == "milliseconds" { return Some(TemporalField::Millisecond); }
    if name == "microsecond" || name == "microseconds" { return Some(TemporalField::Microsecond); }
    if name == "nanosecond" || name == "nanoseconds" { return Some(TemporalField::Nanosecond); }
    if name == "dow" { return Some(TemporalField::Dow); }
    if name == "isodow" { return Some(TemporalField::Isodow); }
    if name == "doy" { return Some(TemporalField::Doy); }
    if name == "epoch" { return Some(TemporalField::Epoch); }
    if name == "timezone" { return Some(TemporalField::Timezone); }
    if name == "timezone_hour" { return Some(TemporalField::TimezoneHour); }
    if name == "timezone_minute" { return Some(TemporalField::TimezoneMinute); }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn a_century_starts_in_the_year_after_a_hundred() {
        for (year, century, millennium) in [
            (1, 1, 1), (100, 1, 1), (101, 101, 1), (1900, 1801, 1001), (2000, 1901, 1001), (2001, 2001, 2001), (2026, 2001, 2001),
            (0, -99, -999), (-99, -99, -999), (-100, -199, -999), (-999, -999, -999), (-1000, -1099, -1999),
        ] {
            assert_eq!((age_start(year, 100), age_start(year, 1000)), (century, millennium), "{year}");
        }
    }

    /// Sunday, 1 November 2026, 13:14:15.123456789 at three and a half hours behind UTC. (Unrun.)
    #[test]
    fn each_name_gives_its_own_field() {
        let moment = Moment {
            year: 2026, month: 11, day: 1, weekday: 7, day_of_year: 305, week: 44, second_of_day: 47_655, nano: 123_456_789,
            epoch: 1_793_551_455, offset: -12_600,
        };
        for (name, value) in [
            ("millennium", 3), ("century", 21), ("decade", 202), ("year", 2026), ("quarter", 4), ("month", 11), ("week", 44), ("day", 1),
            ("hour", 13), ("minute", 14), ("second", 15), ("milliseconds", 15_123), ("microseconds", 15_123_456), ("nanoseconds", 15_123_456_789),
            ("dow", 0), ("isodow", 7), ("doy", 305), ("epoch", 1_793_551_455), ("timezone", -12_600), ("timezone_hour", -3), ("timezone_minute", -30),
        ] {
            assert_eq!(field_of(moment, field_named(name).unwrap()), value, "{name}");
        }
        for (name, field) in [
            ("millisecond", TemporalField::Millisecond),
            ("microsecond", TemporalField::Microsecond),
            ("nanosecond", TemporalField::Nanosecond),
        ] {
            assert_eq!(field_named(name), Some(field));
            assert_eq!(field_named(&format!("{name}s")), Some(field));
        }
        for unknown in ["", "fortnight", "days", "seconds", "DOW", "timezone_minute ", "μs"] {
            assert_eq!(field_named(unknown), None);
        }
    }

    /// (Unrun.)
    #[test]
    fn a_year_lies_in_one_century_and_none_has_the_number_zero() {
        for (year, century, millennium, decade) in [
            (1, 1, 1, 0), (100, 1, 1, 10), (101, 2, 1, 10), (1900, 19, 2, 190), (1901, 20, 2, 190), (2000, 20, 2, 200), (2001, 21, 3, 200),
            (0, -1, -1, 0), (-1, -1, -1, -1), (-99, -1, -1, -10), (-100, -2, -1, -10), (-999, -10, -1, -100), (-1000, -11, -2, -100),
        ] {
            assert_eq!((age_of(year, 100), age_of(year, 1000), decade_of(year)), (century, millennium, decade), "{year}");
        }
        assert_eq!((decade_of(i32::MIN), decade_of(i32::MAX)), (-214_748_365, 214_748_364));
    }

    /// (Unrun.)
    #[test]
    fn a_day_and_an_offset_are_told_in_hours_and_minutes() {
        assert_eq!([1, 3, 4, 12].map(|month| (quarter_of(month), quarter_start(month))), [(1, 1), (1, 1), (2, 4), (4, 10)]);
        assert_eq!(clock_of(86_399), Clock { hour: 23, minute: 59, second: 59 });
        assert_eq!([19_800, -12_600, -1_800, 0].map(offset_parts), [(5, 30), (-3, -30), (0, -30), (0, 0)]);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (field is Hour) <==> (out == Some(3_600_000_000_000i64)),
    (field is Minute) <==> (out == Some(60_000_000_000i64)),
    (field is Second) <==> (out == Some(1_000_000_000i64)),
    (field is Millisecond) <==> (out == Some(1_000_000i64)),
    (field is Microsecond) <==> (out == Some(1_000i64)),
    (out is Some) <==> (field is Hour || field is Minute || field is Second || field is Millisecond || field is Microsecond),
))]
pub(crate) fn clock_quantum_nanos(field: TemporalField) -> Option<i64> {
    match field {
        TemporalField::Hour => Some(3_600_000_000_000),
        TemporalField::Minute => Some(60_000_000_000),
        TemporalField::Second => Some(1_000_000_000),
        TemporalField::Millisecond => Some(1_000_000),
        TemporalField::Microsecond => Some(1_000),
        _ => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn clock_precision_stops_at_microseconds() {
    assert_eq!(clock_quantum_nanos(TemporalField::Microsecond), Some(1_000));
    assert_eq!(clock_quantum_nanos(TemporalField::Hour), Some(3_600_000_000_000));
    assert_eq!(clock_quantum_nanos(TemporalField::Day), None);
}
