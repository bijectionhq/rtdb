use crate::civil_date::{day_number, in_calendar, one_date_a_day, real, within_its_year, year_starts_rise, CivilDate};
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
