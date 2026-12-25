use crate::civil_date::{
    day_number, in_calendar, in_week, one_date_a_day, real, thursday_of, within_its_year, year_starts_rise, CivilDate,
};
use vstd::prelude::*;

verus! {

/// The date of a day is on that day, and it is the only real date that is.
fn a_day_has_one_date(date: CivilDate) -> (out: (i32, u32, u32))
    requires in_calendar(date.day_spec()),
    ensures
        day_number(out.0 as int, out.1 as int, out.2 as int) == date.day_spec(),
        forall|year: int, month: int, day: int|
            real(year, month, day) && #[trigger] day_number(year, month, day) == date.day_spec() ==>
                year == out.0 && month == out.1 && day == out.2,
{
    let out = date.ymd();
    proof {
        assert forall|year: int, month: int, day: int|
            real(year, month, day) && #[trigger] day_number(year, month, day) == date.day_spec() implies
                year == out.0 && month == out.1 && day == out.2 by {
            one_date_a_day(year, month, day, out.0 as int, out.1 as int, out.2 as int);
        }
    }
    out
}

/// Week 1 of a year has its first Thursday. Monday, the first day of a week, has the number 1: 5 January 1970 was one.
proof fn the_first_week_has_the_first_thursday(day: int, year: int)
    requires in_week(day, year, 1),
    ensures
        day_number(year, 1, 1) <= thursday_of(day) < day_number(year, 1, 1) + 7,
        thursday_of(day) - 3 <= day <= thursday_of(day) + 3,
        (thursday_of(day) + 3) % 7 + 1 == 4,
        (day_number(1970, 1, 5) + 3) % 7 + 1 == 1,
{
}

/// 4 January lies in week 1 of its year, whatever its weekday.
proof fn the_fourth_of_january_lies_in_the_first_week(year: int)
    ensures in_week(day_number(year, 1, 4), year, 1),
{
}

/// A day lies in one week of one year.
proof fn a_day_lies_in_one_week(day: int, year: int, week: int, other_year: int, other_week: int)
    requires in_week(day, year, week), in_week(day, other_year, other_week),
    ensures year == other_year, week == other_week,
{
    if year < other_year { year_starts_rise(year - 1, other_year - 1); }
    if other_year < year { year_starts_rise(other_year - 1, year - 1); }
}

/// A later year has a later day, whatever the month.
proof fn a_later_year_is_later(y1: int, m1: int, d1: int, y2: int, m2: int, d2: int)
    requires real(y1, m1, d1), real(y2, m2, d2), y1 + 1 < y2,
    ensures day_number(y1, m1, d1) < day_number(y2, m2, d2),
{
    within_its_year(y1, m1, d1);
    within_its_year(y2, m2, d2);
    year_starts_rise(crate::civil_date::march_year(y1, m1), crate::civil_date::march_year(y2, m2));
}

}
