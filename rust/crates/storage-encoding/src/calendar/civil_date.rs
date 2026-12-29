//! A date of the proleptic Gregorian calendar as its day number: the day of a year, month and day (`day_of`) and the
//! year, month and day of a day (`date_of`) undo each other.
//!
//! Years are counted from March, so that a leap day ends its year. `verification/verus/civil_date` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

// `verus_spec` lets a proof in another module read the value of a constant.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MIN_CALENDAR_YEAR: i32 = -999_999_999;
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MAX_CALENDAR_YEAR: i32 = 999_999_999;
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MIN_EPOCH_DAY: i64 = -365_243_219_162;
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MAX_EPOCH_DAY: i64 = 365_241_780_471;

/// 2,500,000 cycles of 400 years. Added to a year or a day of the calendar, it leaves no negative number.
const YEARS_BELOW_ZERO: i64 = 1_000_000_000;
/// The days from 1 March of the year -1,000,000,000 to 1 January 1970.
const DAYS_BEFORE_EPOCH: i64 = 365_243_219_468;

/// An ISO proleptic Gregorian date in Java's inclusive year range −999,999,999 through +999,999,999.
/// Arrow storage narrowing belongs to the caller and is not performed by this value.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CivilDate { epoch_day: i64 }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn leap(year: int) -> bool { year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) }

pub open spec fn month_days(year: int, month: int) -> int {
    if month == 2 { if leap(year) { 29 } else { 28 } }
    else if month == 4 || month == 6 || month == 9 || month == 11 { 30 }
    else { 31 }
}

/// The calendar has this day.
pub open spec fn real(year: int, month: int, day: int) -> bool {
    1 <= month <= 12 && 1 <= day <= month_days(year, month)
}

/// The days from 1 March of the year 0 to 1 March of `year`.
pub open spec fn year_start(year: int) -> int { 365 * year + year / 4 - year / 100 + year / 400 }

/// The days from 1 March to the first day of the month that is `months` after it.
pub open spec fn month_start(months: int) -> int { (153 * months + 2) / 5 }

/// The year that began in the March before this month.
pub open spec fn march_year(year: int, month: int) -> int { if month <= 2 { year - 1 } else { year } }

pub open spec fn march_month(month: int) -> int { if month <= 2 { month + 9 } else { month - 3 } }

/// The days from 1 January 1970 to a date.
pub open spec fn day_number(year: int, month: int, day: int) -> int {
    year_start(march_year(year, month)) + month_start(march_month(month)) + day - 1 - 719_468
}

pub open spec fn in_calendar(day: int) -> bool { MIN_EPOCH_DAY <= day <= MAX_EPOCH_DAY }

pub open spec fn year_days(year: int) -> int { if leap(year) { 366 } else { 365 } }

/// The Thursday between the Monday and the Sunday that a day lies between.
pub open spec fn thursday_of(day: int) -> int { day - (day + 3) % 7 + 3 }

/// The day lies in the ISO 8601 week `week` of the year `year`. A week belongs to the year that has its Thursday, and is
/// counted by it: week 1 has the first Thursday of the year.
pub open spec fn in_week(day: int, year: int, week: int) -> bool {
    let from = thursday_of(day) - day_number(year, 1, 1);
    0 <= from < year_days(year) && 7 * (week - 1) <= from < 7 * week
}

impl CivilDate {
    pub closed spec fn day_spec(self) -> int { self.epoch_day as int }
}

/// A year starts where the days of the one before it end.
pub proof fn next_year_start(a: int)
    ensures year_start(a + 1) == year_start(a) + year_days(a + 1), day_number(a + 2, 1, 1) == day_number(a + 1, 1, 1) + year_days(a + 1),
{
    let next = a + 1;
    assert(next / 4 == a / 4 + if next % 4 == 0 { 1int } else { 0 });
    assert(next / 100 == a / 100 + if next % 100 == 0 { 1int } else { 0 });
    assert(next / 400 == a / 400 + if next % 400 == 0 { 1int } else { 0 });
    assert(next % 100 == 0 ==> next % 4 == 0);
    assert(next % 400 == 0 ==> next % 100 == 0);
}

/// A real date is one of the days of its year.
pub proof fn a_date_is_a_day_of_its_year(year: int, month: int, day: int)
    requires real(year, month, day),
    ensures 0 <= day_number(year, month, day) - day_number(year, 1, 1) < year_days(year),
{
    month_starts();
    next_year_start(year - 1);
    assert(month == 1 || month == 2 || month == 3 || month == 4 || month == 5 || month == 6 || month == 7
        || month == 8 || month == 9 || month == 10 || month == 11 || month == 12);
}

pub proof fn year_starts_rise(a: int, b: int)
    requires a < b,
    ensures year_start(a) + 365 + (if leap(a + 1) { 1int } else { 0 }) <= year_start(b),
{
    let next = a + 1;
    next_year_start(a);
    let more = b - next;
    assert(b / 4 >= next / 4);
    assert(b / 400 >= next / 400);
    assert(b / 100 <= next / 100 + more);
}

proof fn month_starts()
    ensures
        month_start(0) == 0, month_start(1) == 31, month_start(2) == 61, month_start(3) == 92, month_start(4) == 122,
        month_start(5) == 153, month_start(6) == 184, month_start(7) == 214, month_start(8) == 245,
        month_start(9) == 275, month_start(10) == 306, month_start(11) == 337,
{
}

/// A real date lies in its month and in its year.
pub proof fn within_its_year(year: int, month: int, day: int)
    requires real(year, month, day),
    ensures
        0 <= march_month(month) <= 11,
        0 <= month_start(march_month(month)) <= month_start(march_month(month)) + day - 1,
        march_month(month) < 11 ==> month_start(march_month(month)) + day - 1 < month_start(march_month(month) + 1),
        month_start(march_month(month)) + day - 1 < 365 + if leap(march_year(year, month) + 1) { 1int } else { 0 },
{
    month_starts();
    assert(month == 1 || month == 2 || month == 3 || month == 4 || month == 5 || month == 6 || month == 7
        || month == 8 || month == 9 || month == 10 || month == 11 || month == 12);
}

/// Two real dates on one day are one date.
pub proof fn one_date_a_day(y1: int, m1: int, d1: int, y2: int, m2: int, d2: int)
    requires real(y1, m1, d1), real(y2, m2, d2), day_number(y1, m1, d1) == day_number(y2, m2, d2),
    ensures y1 == y2, m1 == m2, d1 == d2,
{
    within_its_year(y1, m1, d1);
    within_its_year(y2, m2, d2);
    let (a, b) = (march_year(y1, m1), march_year(y2, m2));
    if a < b { year_starts_rise(a, b); }
    if b < a { year_starts_rise(b, a); }
    assert(a == b);
    let (p, q) = (march_month(m1), march_month(m2));
    if p < q { assert(month_start(p + 1) <= month_start(q)); }
    if q < p { assert(month_start(q + 1) <= month_start(p)); }
    assert(p == q);
}

/// The years of the calendar hold the days of the calendar.
pub proof fn day_in_calendar(year: int, month: int, day: int)
    requires MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR, real(year, month, day),
    ensures in_calendar(day_number(year, month, day)),
{
    within_its_year(year, month, day);
    month_starts();
    let march = march_year(year, month);
    let (first, last) = (-1_000_000_000int, 999_999_999int);
    assert(year_start(first) == -365_242_500_000);
    assert(year_start(last) == 365_242_499_634);
    if march == first {
        assert(month == 1 || month == 2);
    } else {
        year_starts_rise(first, march);
    }
    if march == last {
        assert(3 <= month <= 12);
        assert(month_start(march_month(month)) + day - 1 <= 305);
    } else {
        year_starts_rise(march, last);
    }
}

/// No other year holds a day of the calendar.
pub proof fn outside_the_calendar(year: int, month: int, day: int)
    requires !(MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR), real(year, month, day),
    ensures !in_calendar(day_number(year, month, day)),
{
    within_its_year(year, month, day);
    month_starts();
    let march = march_year(year, month);
    let (first, last) = (-1_000_000_000int, 999_999_999int);
    assert(year_start(first) == -365_242_500_000);
    assert(year_start(last) == 365_242_499_634);
    if year < MIN_CALENDAR_YEAR {
        if march == first {
            assert(3 <= month <= 12);
            assert(month_start(march_month(month)) + day - 1 <= 305);
        } else {
            year_starts_rise(march, first);
        }
    } else if march == last {
        assert(month == 1 || month == 2);
    } else {
        year_starts_rise(last, march);
    }
}

/// The start of a year from its cycle of 400 years and its place in it.
proof fn start_in_cycle(era: int, of_era: int)
    requires 0 <= of_era < 400,
    ensures year_start(400 * era + of_era) == 146_097 * era + 365 * of_era + of_era / 4 - of_era / 100,
{
    let year = 400 * era + of_era;
    assert(year / 4 == 100 * era + of_era / 4);
    assert(year / 100 == 4 * era + of_era / 100);
    assert(year / 400 == era);
}

/// The start of a year from its century, its cycle of four years and its place in that, and when the next one is leap.
proof fn start_in_century(era: int, century: int, cycle: int, in_cycle: int)
    requires 0 <= century <= 3, 0 <= cycle <= 24, 0 <= in_cycle <= 3,
    ensures ({
        let year = 400 * era + 100 * century + 4 * cycle + in_cycle;
        year_start(year) == 146_097 * era + 36_524 * century + 1_461 * cycle + 365 * in_cycle
            && leap(year + 1) == (in_cycle == 3 && (cycle < 24 || century == 3))
    }),
{
    let of_era = 100 * century + 4 * cycle + in_cycle;
    start_in_cycle(era, of_era);
    assert(of_era / 4 == 25 * century + cycle);
    assert(of_era / 100 == century);
    let next = 400 * era + of_era + 1;
    if in_cycle == 3 {
        assert(next % 4 == 0);
        if cycle < 24 {
            assert(next == 100 * (4 * era + century) + 4 * (cycle + 1));
            assert(next % 100 == 4 * (cycle + 1));
        } else {
            assert(next == 100 * (4 * era + century + 1));
            assert(next % 100 == 0);
            assert(next == 400 * era + 100 * (century + 1));
            assert((next % 400 == 0) == (century == 3));
        }
    } else {
        assert(next % 4 == in_cycle + 1);
    }
}

/// The month of a day of a March year.
proof fn month_of(march: int, day_of_year: int, months: int)
    requires
        0 <= day_of_year < 365 + if leap(march + 1) { 1int } else { 0 },
        months == (5 * day_of_year + 2) / 153,
    ensures
        0 <= months <= 11, month_start(months) <= day_of_year,
        ({
            let (year, month) = if months < 10 { (march, months + 3) } else { (march + 1, months - 9) };
            real(year, month, day_of_year - month_start(months) + 1)
                && march_year(year, month) == march && march_month(month) == months
        }),
{
    month_starts();
    assert(153 * months <= 5 * day_of_year + 2 < 153 * months + 153);
    assert(day_of_year < month_start(months + 1));
    assert(months == 0 || months == 1 || months == 2 || months == 3 || months == 4 || months == 5 || months == 6
        || months == 7 || months == 8 || months == 9 || months == 10 || months == 11);
}

}

/// Whether February of this year has 29 days.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leap(year as int)))]
fn leap_year(year: i32) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        let y = year as int;
        assert((y + 4 * YEARS_BELOW_ZERO) % 4 == y % 4
            && (y + 4 * YEARS_BELOW_ZERO) % 100 == y % 100
            && (y + 4 * YEARS_BELOW_ZERO) % 400 == y % 400) by (nonlinear_arith);
    }
    let year = (year as i64 + 4 * YEARS_BELOW_ZERO) as u64;
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// The days of a year.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == year_days(year as int)))]
fn year_length(year: i32) -> u32 { if leap_year(year) { 366 } else { 365 } }

/// The days from 1 January 1970 to a date.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR, real(year as int, month as int, day as int),
    ensures out == day_number(year as int, month as int, day as int), in_calendar(out as int),
))]
fn day_of(year: i32, month: u32, day: u32) -> i64 {
    let (behind, months) = if month <= 2 { (1i64, month + 9) } else { (0i64, month - 3) };
    let march = (year as i64 + YEARS_BELOW_ZERO - behind) as u64;
    let era = march / 400;
    let of_era = march % 400;
    let day_of_year = (153 * months + 2) / 5 + day - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        within_its_year(year as int, month as int, day as int);
        day_in_calendar(year as int, month as int, day as int);
        let cycles = era as int - 2_500_000;
        assert(march == 400 * era + of_era);
        assert(march_year(year as int, month as int) == 400 * cycles + of_era);
        start_in_cycle(cycles, of_era as int);
    }
    let days = era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + day_of_year as u64;
    days as i64 - DAYS_BEFORE_EPOCH
}

/// The year, month and day of the day that is `day` days after 1 January 1970.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires in_calendar(day as int),
    ensures
        real(out.0 as int, out.1 as int, out.2 as int), day_number(out.0 as int, out.1 as int, out.2 as int) == day,
))]
fn date_of(day: i64) -> (i32, u32, u32) {
    let days = (day + DAYS_BEFORE_EPOCH) as u64;
    let era = days / 146_097;
    let of_era = days % 146_097;
    // The last century of 400 years and the last year of four have one day more than the others.
    let century = if of_era >= 109_572 { 3 } else { of_era / 36_524 };
    let of_century = of_era - century * 36_524;
    let cycle = of_century / 1_461;
    let of_cycle = of_century % 1_461;
    let in_cycle = if of_cycle >= 1_095 { 3 } else { of_cycle / 365 };
    let day_of_year = of_cycle - in_cycle * 365;
    let months = (5 * day_of_year + 2) / 153;
    let march = era * 400 + century * 100 + cycle * 4 + in_cycle;
    #[cfg(verus_keep_ghost)]
    proof! {
        let cycles = era as int - 2_500_000;
        assert(days == 146_097 * era + of_era);
        assert(of_century == 1_461 * cycle + of_cycle);
        assert(century < 3 ==> of_century < 36_524);
        assert(cycle <= 24);
        assert(cycle == 24 && century < 3 ==> of_cycle < 1_460);
        assert(march as int - 1_000_000_000 == 400 * cycles + 100 * century + 4 * cycle + in_cycle);
        start_in_century(cycles, century as int, cycle as int, in_cycle as int);
        month_of(march as int - 1_000_000_000, day_of_year as int, months as int);
        assert(era <= 5_000_000);
    }
    let of_month = day_of_year - (153 * months + 2) / 5 + 1;
    let (month, ahead) = if months < 10 { (months + 3, 0) } else { (months - 9, 1) };
    let year = (march + ahead) as i64 - YEARS_BELOW_ZERO;
    (year as i32, month as u32, of_month as u32)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CivilDate {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures CivilDate::MIN.day_spec() == MIN_EPOCH_DAY))]
    pub const MIN: Self = Self { epoch_day: MIN_EPOCH_DAY };
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures CivilDate::MAX.day_spec() == MAX_EPOCH_DAY))]
    pub const MAX: Self = Self { epoch_day: MAX_EPOCH_DAY };

    /// The date of a day number, or what `refuse` says of one outside the calendar.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(refuse, ()),
        ensures
            in_calendar(epoch_day as int) ==> (out matches Ok(date) && date.day_spec() == epoch_day),
            !in_calendar(epoch_day as int) ==> (out matches Err(refusal) && call_ensures(refuse, (), refusal)),
    ))]
    pub(super) fn on_day<E, F: FnOnce() -> E>(epoch_day: i64, refuse: F) -> Result<Self, E> {
        if epoch_day < MIN_EPOCH_DAY || epoch_day > MAX_EPOCH_DAY { return Err(refuse()); }
        Ok(Self { epoch_day })
    }

    /// The date of a year, a one-based month and a one-based day, or what `refuse` says where the calendar has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(refuse, ()),
        ensures ({
            let held = MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR && real(year as int, month as int, day as int);
            &&& held ==> (out matches Ok(date) && in_calendar(date.day_spec())
                && date.day_spec() == day_number(year as int, month as int, day as int))
            &&& !held ==> (out matches Err(refusal) && call_ensures(refuse, (), refusal))
        }),
    ))]
    pub(super) fn on_date<E, F: FnOnce() -> E>(year: i32, month: u32, day: u32, refuse: F) -> Result<Self, E> {
        // A month outside the calendar has no day.
        if year < MIN_CALENDAR_YEAR || year > MAX_CALENDAR_YEAR || day == 0 || day > Self::month_length(year, month) {
            return Err(refuse());
        }
        Ok(Self { epoch_day: day_of(year, month, day) })
    }

    /// The days of a month, or zero for a month outside 1 through 12.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out as int == if 1 <= month <= 12 { month_days(year as int, month as int) } else { 0 },
    ))]
    pub fn month_length(year: i32, month: u32) -> u32 {
        match month {
            2 => if leap_year(year) { 29 } else { 28 },
            4 | 6 | 9 | 11 => 30,
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            _ => 0,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.day_spec()))]
    pub fn epoch_day(self) -> i64 { self.epoch_day }

    /// Returns `(year, one-based month, one-based day)` without allocation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures
            real(out.0 as int, out.1 as int, out.2 as int),
            day_number(out.0 as int, out.1 as int, out.2 as int) == self.day_spec(),
    ))]
    pub fn ymd(self) -> (i32, u32, u32) { date_of(self.epoch_day) }

    /// Returns Monday=1 through Sunday=7.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures out == (self.day_spec() + 3) % 7 + 1,
    ))]
    pub fn iso_day_of_week(self) -> u32 {
        // 1 January 1970 is a Thursday, and the days added are whole weeks and three days.
        ((self.epoch_day + 365_243_219_169) as u64 % 7) as u32 + 1
    }

    /// The number of the day in its year, where 1 January is 1.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures
            1 <= out <= 366,
            forall|year: int, month: int, day: int|
                real(year, month, day) && #[trigger] day_number(year, month, day) == self.day_spec() ==>
                    out == self.day_spec() - day_number(year, 1, 1) + 1 && out <= year_days(year),
    ))]
    pub fn day_of_year(self) -> u32 {
        let date = self.ymd();
        #[cfg(verus_keep_ghost)]
        proof! {
            let (y, m, d) = (date.0 as int, date.1 as int, date.2 as int);
            if !(MIN_CALENDAR_YEAR <= y <= MAX_CALENDAR_YEAR) { outside_the_calendar(y, m, d); }
            a_date_is_a_day_of_its_year(y, m, d);
            assert forall|year: int, month: int, day: int|
                real(year, month, day) && #[trigger] day_number(year, month, day) == self.day_spec()
                implies year == y by { one_date_a_day(year, month, day, y, m, d); }
        }
        (self.epoch_day - day_of(date.0, 1, 1)) as u32 + 1
    }

    /// The number of the ISO 8601 week, which runs from Monday to Sunday. The first days of January can lie in the last week
    /// of the year before, and the last days of December in week 1 of the next year.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures 1 <= out <= 53, exists|year: int| in_week(self.day_spec(), year, out as int),
    ))]
    pub fn iso_week(self) -> u32 {
        let date = self.ymd();
        let year = date.0;
        #[cfg(verus_keep_ghost)]
        proof! {
            if !(MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR) { outside_the_calendar(date.0 as int, date.1 as int, date.2 as int); }
        }
        let before = year_length(year - 1) as i32;
        let length = year_length(year) as i32;
        // The day of `year` that is the Thursday of this week, counted on past both ends of the year.
        let thursday = self.day_of_year() as i32 + 4 - self.iso_day_of_week() as i32;
        let place = if thursday < 1 { thursday + before } else if thursday > length { thursday - length } else { thursday };
        let week = (place - 1) as u32 / 7 + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (y, day) = (year as int, self.day_spec());
            assert(day_number(date.0 as int, date.1 as int, date.2 as int) == day);
            assert(thursday_of(day) == day_number(y, 1, 1) + thursday - 1);
            next_year_start(y - 2);
            next_year_start(y - 1);
            let of = if thursday < 1 { y - 1 } else if thursday > year_days(y) { y + 1 } else { y };
            assert(in_week(day, of, week as int));
        }
        week
    }
}
