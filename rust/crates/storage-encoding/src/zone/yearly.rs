//! The offset at an instant, from the changes of a zone that its data lists and from those that recur every year.
//!
//! [`offset_at`] reads the instant and the data of the zone and nothing else ([`zone_of`]). LAW `a_calm_zone_is_steady`: a
//! zone whose data is [`calm`] changes at most once within any three days, in every year. That premise is finite, and
//! [`is_calm`] decides it for each zone before the zone database answers anything.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use super::{offsets, overflow};
#[cfg(verus_keep_ghost)]
use super::offsets::{Zone, apart_changes_are_steady, ascending, last_by, steady, turns};
#[cfg(verus_keep_ghost)]
use crate::calendar::{
    MAX_CALENDAR_YEAR, MIN_CALENDAR_YEAR, day_in_calendar, day_number, month_days, real, within_its_year, year_starts_rise,
};
use {crate::{calendar::CivilDate, tzdb::Rule}, rtdb_value::error::Result};

#[path = "yearly/yearly_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod yearly_step;
use yearly_step as step;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn new_year(year: int) -> int { day_number(year, 1, 1) }

pub open spec fn holds(year: int, day: int) -> bool { new_year(year) <= day < new_year(year + 1) }

pub open spec fn year_of(day: int) -> int { choose|year: int| #[trigger] holds(year, day) }

/// Monday is 1 and Sunday 7.
pub open spec fn weekday(day: int) -> int { (day + 3) % 7 + 1 }

/// The day of the month that a rule names. A negative one counts from the end of the month.
pub open spec fn named_day(rule: Rule, year: int) -> int {
    let month = rule.month as int;
    day_number(year, month, if rule.day < 0 { month_days(year, month) + 1 + rule.day } else { rule.day as int })
}

/// The day of the change: the named day, or the first such weekday from there on, or back from there where the day counts
/// from the end. A change at 24:00 belongs to the next day.
pub open spec fn change_day(rule: Rule, year: int) -> int {
    let day = named_day(rule, year);
    let on = if rule.weekday == 0 { day }
        else if rule.day < 0 { day - (weekday(day) - rule.weekday) % 7 }
        else { day + (rule.weekday - weekday(day)) % 7 };
    if rule.end_of_day { on + 1 } else { on }
}

/// The offset of the clock by which a rule names its time.
pub open spec fn clock_of(rule: Rule) -> int {
    if rule.definition == 0 { 0 } else if rule.definition == 1 { rule.before as int } else { rule.standard as int }
}

/// The instant at which the rule changes the offset in a year.
pub open spec fn falls(rule: Rule, year: int) -> int { change_day(rule, year) * 86_400 + rule.second - clock_of(rule) }

/// The offset at `second` by the changes of one year, from the rule `from` on.
pub open spec fn told(yearly: Seq<Rule>, year: int, second: int, from: int) -> int
    decreases yearly.len() - from,
{
    if from >= yearly.len() { yearly.last().after as int }
    else if second < falls(yearly[from], year) { yearly[from].before as int }
    else { told(yearly, year, second, from + 1) }
}

/// The offset after the last listed change at or before `second`.
pub open spec fn listed_at(initial: i32, listed: Seq<(i64, i32)>, second: int) -> int
    decreases listed.len(),
{
    if listed.len() == 0 { initial as int }
    else if listed.last().0 <= second { listed.last().1 as int }
    else { listed_at(initial, listed.drop_last(), second) }
}

/// A recurring change takes effect at its own second, through the instant before the next change.
proof fn between_yearly_changes(yearly: Seq<Rule>, year: int, from: int, second: int)
    requires
        0 <= from, from + 1 < yearly.len(),
        falls(yearly[from], year) <= second < falls(yearly[from + 1], year),
    ensures told(yearly, year, second, from) == yearly[from + 1].before,
{
    reveal_with_fuel(told, 2);
}

/// Until the final listed change takes effect, its predecessor still sets the offset.
proof fn between_listed_changes(initial: i32, listed: Seq<(i64, i32)>, second: int)
    requires
        2 <= listed.len(),
        listed[listed.len() - 2].0 <= second < listed.last().0,
    ensures listed_at(initial, listed, second) == listed[listed.len() - 2].1,
{
    reveal_with_fuel(listed_at, 2);
    assert(listed.drop_last().last() == listed[listed.len() - 2]);
}

/// The yearly changes go on after the last listed one, in the year that the clock shows by the offset that this one left.
pub open spec fn offset_in(initial: i32, listed: Seq<(i64, i32)>, yearly: Seq<Rule>, second: int) -> int {
    if listed.len() > 0 && yearly.len() > 0 && listed.last().0 < second {
        told(yearly, year_of((second + listed.last().1) / 86_400), second, 0)
    } else {
        listed_at(initial, listed, second)
    }
}

pub open spec fn zone_of(initial: i32, listed: Seq<(i64, i32)>, yearly: Seq<Rule>) -> Zone {
    |second: int| offset_in(initial, listed, yearly, second)
}

pub open spec fn within(offset: i32) -> bool { -64_800 <= offset <= 64_800 }

/// The change lies in the months from February to November, on a day that every month has.
pub open spec fn regular(rule: Rule) -> bool {
    2 <= rule.month <= 11 && (1 <= rule.day <= 28 || -28 <= rule.day <= -1) && rule.second < 86_400
        && within(rule.standard) && within(rule.before) && within(rule.after)
}

pub open spec fn lie_apart(listed: Seq<(i64, i32)>) -> bool {
    forall|a: int, b: int| 0 <= a < b < listed.len() ==> (#[trigger] listed[b]).0 - (#[trigger] listed[a]).0 >= 259_200
}

/// A month lies between two rules, and each starts at the offset that the one before it left.
pub open spec fn follow(yearly: Seq<Rule>) -> bool {
    &&& forall|at: int| 0 <= at < yearly.len() ==> regular(#[trigger] yearly[at])
    &&& forall|a: int, b: int| #![trigger yearly[a], yearly[b]] 0 <= a < b < yearly.len() ==> yearly[a].month + 2 <= yearly[b].month
}

/// What the data of a zone must meet for the laws about dates and times. The changes of a year begin where those of the
/// year before end, and the last listed change is itself the last yearly one of its year.
pub open spec fn calm(initial: i32, listed: Seq<(i64, i32)>, yearly: Seq<Rule>) -> bool {
    &&& within(initial)
    &&& forall|at: int| 0 <= at < listed.len() ==> within((#[trigger] listed[at]).1)
    &&& lie_apart(listed)
    &&& listed.len() > 0 && yearly.len() > 0 ==> {
        &&& follow(yearly)
        &&& yearly.last().after == yearly[0].before
        &&& yearly.last().after == listed.last().1
        &&& exists|year: int| #[trigger] falls(yearly.last(), year) == listed.last().0
    }
}

proof fn new_years_rise(a: int, b: int)
    requires a < b,
    ensures new_year(a) + 365 <= new_year(b),
{
    year_starts_rise(a - 1, b - 1);
}

proof fn a_date_lies_in_its_year(year: int, month: int, day: int)
    requires real(year, month, day),
    ensures holds(year, day_number(year, month, day)),
{
    within_its_year(year, month, day);
    year_starts_rise(year - 1, year);
}

proof fn a_later_year_holds(day: int, year: int)
    requires new_year(year) <= day,
    ensures exists|y: int| #[trigger] holds(y, day),
    decreases day - new_year(year),
{
    new_years_rise(year, year + 1);
    if day < new_year(year + 1) { assert(holds(year, day)); } else { a_later_year_holds(day, year + 1); }
}

proof fn an_earlier_year_holds(day: int, year: int)
    requires day < new_year(year),
    ensures exists|y: int| #[trigger] holds(y, day),
    decreases new_year(year) - day,
{
    new_years_rise(year - 1, year);
    if new_year(year - 1) <= day { assert(holds(year - 1, day)); } else { an_earlier_year_holds(day, year - 1); }
}

/// Each day lies in one year.
proof fn a_day_has_its_year(day: int)
    ensures holds(year_of(day), day),
{
    if new_year(1970) <= day { a_later_year_holds(day, 1970); } else { an_earlier_year_holds(day, 1970); }
}

proof fn the_year_is(day: int, year: int)
    requires holds(year, day),
    ensures year_of(day) == year,
{
    a_day_has_its_year(day);
    let other = year_of(day);
    if other + 1 < year { new_years_rise(other + 1, year); }
    if year + 1 < other { new_years_rise(year + 1, other); }
}

proof fn a_month_lies_in_its_year(year: int, month: int)
    requires 2 <= month <= 11,
    ensures
        new_year(year) + 31 <= day_number(year, month, 1),
        day_number(year, month, 1) + 61 <= new_year(year + 1),
{
    year_starts_rise(year - 1, year);
}

proof fn a_month_between(year: int, month: int, later: int)
    requires 2 <= month, month + 2 <= later <= 11,
    ensures day_number(year, month, 1) + 59 <= day_number(year, later, 1),
{
    year_starts_rise(year - 1, year);
}

proof fn a_change_falls_near_its_month(rule: Rule, year: int)
    requires regular(rule),
    ensures ({
        let first = day_number(year, rule.month as int, 1);
        &&& first <= named_day(rule, year) <= first + 30
        &&& (first - 6) * 86_400 - 64_800 <= falls(rule, year) <= (first + 34) * 86_400 + 151_199
    }),
{
    let first = day_number(year, rule.month as int, 1);
    assert(28 <= month_days(year, rule.month as int) <= 31);
    assert(first - 6 <= change_day(rule, year) <= first + 34);
}

/// A clock of any offset shows the change days away from a new year.
proof fn a_change_falls_inside_its_year(rule: Rule, year: int)
    requires regular(rule),
    ensures
        new_year(year) * 86_400 + 400_000 <= falls(rule, year),
        falls(rule, year) + 400_000 <= new_year(year + 1) * 86_400,
{
    a_change_falls_near_its_month(rule, year);
    a_month_lies_in_its_year(year, rule.month as int);
}

proof fn rules_fall_in_order(yearly: Seq<Rule>, a: int, b: int, year: int)
    requires follow(yearly), 0 <= a < b < yearly.len(),
    ensures falls(yearly[a], year) + 259_200 <= falls(yearly[b], year),
{
    assert(regular(yearly[a]) && regular(yearly[b]));
    a_change_falls_near_its_month(yearly[a], year);
    a_change_falls_near_its_month(yearly[b], year);
    a_month_between(year, yearly[a].month as int, yearly[b].month as int);
}

/// Two yearly changes lie three days apart, in one year and across years.
proof fn yearly_changes_lie_apart(yearly: Seq<Rule>, a: int, one: int, b: int, other: int)
    requires
        follow(yearly), 0 <= a < yearly.len(), 0 <= b < yearly.len(), falls(yearly[a], one) < falls(yearly[b], other),
    ensures falls(yearly[a], one) + 259_200 <= falls(yearly[b], other),
{
    assert(regular(yearly[a]) && regular(yearly[b]));
    a_change_falls_inside_its_year(yearly[a], one);
    a_change_falls_inside_its_year(yearly[b], other);
    if one == other {
        if a < b { rules_fall_in_order(yearly, a, b, one); }
        if b < a { rules_fall_in_order(yearly, b, a, one); }
    } else if one < other {
        if one + 1 < other { new_years_rise(one + 1, other); }
    } else {
        if other + 1 < one { new_years_rise(other + 1, one); }
    }
}

proof fn a_told_offset_is_within(yearly: Seq<Rule>, year: int, second: int, from: int)
    requires follow(yearly), 0 <= from, 0 < yearly.len(),
    ensures -64_800 <= told(yearly, year, second, from) <= 64_800,
    decreases yearly.len() - from,
{
    assert(regular(yearly[yearly.len() - 1]));
    if from < yearly.len() {
        assert(regular(yearly[from]));
        a_told_offset_is_within(yearly, year, second, from + 1);
    }
}

proof fn a_listed_offset_is_within(initial: i32, listed: Seq<(i64, i32)>, second: int)
    requires within(initial), forall|at: int| 0 <= at < listed.len() ==> within((#[trigger] listed[at]).1),
    ensures -64_800 <= listed_at(initial, listed, second) <= 64_800,
    decreases listed.len(),
{
    if listed.len() > 0 {
        assert(within(listed[listed.len() - 1].1));
        let rest = listed.drop_last();
        assert forall|at: int| 0 <= at < rest.len() implies within((#[trigger] rest[at]).1) by { assert(rest[at] == listed[at]); }
        a_listed_offset_is_within(initial, rest, second);
    }
}

/// Within one year the offset turns only at a change of that year.
proof fn a_year_turns_at_a_change(yearly: Seq<Rule>, year: int, second: int, from: int)
    requires 0 <= from, told(yearly, year, second - 1, from) != told(yearly, year, second, from),
    ensures exists|at: int| 0 <= at < yearly.len() && #[trigger] falls(yearly[at], year) == second,
    decreases yearly.len() - from,
{
    if from < yearly.len() {
        if second < falls(yearly[from], year) {
        } else if second - 1 < falls(yearly[from], year) {
            assert(falls(yearly[from], year) == second);
        } else {
            a_year_turns_at_a_change(yearly, year, second, from + 1);
        }
    }
}

/// Once all changes of a year are past, the offset is what the last one left.
proof fn a_past_year_leaves_its_last_offset(yearly: Seq<Rule>, year: int, second: int, from: int)
    requires 0 <= from, forall|at: int| from <= at < yearly.len() ==> #[trigger] falls(yearly[at], year) <= second,
    ensures told(yearly, year, second, from) == yearly.last().after,
    decreases yearly.len() - from,
{
    if from < yearly.len() {
        assert(falls(yearly[from], year) <= second);
        a_past_year_leaves_its_last_offset(yearly, year, second, from + 1);
    }
}

proof fn a_list_turns_at_its_changes(initial: i32, listed: Seq<(i64, i32)>, second: int)
    requires listed_at(initial, listed, second - 1) != listed_at(initial, listed, second),
    ensures exists|at: int| 0 <= at < listed.len() && (#[trigger] listed[at]).0 == second,
    decreases listed.len(),
{
    if listed.len() > 0 {
        if listed.last().0 <= second {
            assert(listed[listed.len() - 1].0 == second);
        } else {
            let rest = listed.drop_last();
            a_list_turns_at_its_changes(initial, rest, second);
            let at = choose|at: int| 0 <= at < rest.len() && (#[trigger] rest[at]).0 == second;
            assert(listed[at].0 == second);
        }
    }
}

/// `second` is a change that the data lists, or a yearly one after the last of these.
pub open spec fn changed_at(listed: Seq<(i64, i32)>, yearly: Seq<Rule>, second: int) -> bool {
    ||| exists|at: int| 0 <= at < listed.len() && (#[trigger] listed[at]).0 == second
    ||| listed.len() > 0 && yearly.len() > 0 && listed.last().0 < second
        && exists|at: int, year: int| 0 <= at < yearly.len() && #[trigger] falls(yearly[at], year) == second
}

/// A new year changes no offset.
proof fn a_new_year_turns_nothing(listed: Seq<(i64, i32)>, yearly: Seq<Rule>, year: int, second: int)
    requires
        calm(0, listed, yearly), listed.len() > 0, yearly.len() > 0,
        second + listed.last().1 == new_year(year) * 86_400,
    ensures told(yearly, year - 1, second - 1, 0) == told(yearly, year, second, 0),
{
    assert(within(listed[listed.len() - 1].1));
    assert forall|at: int| 0 <= at < yearly.len() implies #[trigger] falls(yearly[at], year - 1) <= second - 1 by {
        assert(regular(yearly[at]));
        a_change_falls_inside_its_year(yearly[at], year - 1);
    }
    a_past_year_leaves_its_last_offset(yearly, year - 1, second - 1, 0);
    assert(regular(yearly[0]));
    a_change_falls_inside_its_year(yearly[0], year);
}

/// The yearly changes take over at the offset that the last listed one left.
proof fn the_yearly_changes_take_over(listed: Seq<(i64, i32)>, yearly: Seq<Rule>)
    requires calm(0, listed, yearly), listed.len() > 0, yearly.len() > 0,
    ensures ({
        let second = listed.last().0 + 1;
        told(yearly, year_of((second + listed.last().1) / 86_400), second, 0) == listed.last().1
    }),
{
    let last = listed.last().0 as int;
    let lasting = listed.last().1 as int;
    assert(within(listed[listed.len() - 1].1));
    let year = choose|year: int| #[trigger] falls(yearly.last(), year) == last;
    assert(regular(yearly[yearly.len() - 1]));
    a_change_falls_inside_its_year(yearly.last(), year);
    let day = (last + 1 + lasting) / 86_400;
    assert(holds(year, day));
    the_year_is(day, year);
    assert forall|at: int| 0 <= at < yearly.len() implies #[trigger] falls(yearly[at], year) <= last + 1 by {
        if at < yearly.len() - 1 { rules_fall_in_order(yearly, at, yearly.len() - 1, year); }
    }
    a_past_year_leaves_its_last_offset(yearly, year, last + 1, 0);
}

/// The offset turns only at a listed or a yearly change.
proof fn a_calm_zone_turns_only_at_a_change(initial: i32, listed: Seq<(i64, i32)>, yearly: Seq<Rule>, second: int)
    requires
        calm(initial, listed, yearly),
        offset_in(initial, listed, yearly, second - 1) != offset_in(initial, listed, yearly, second),
    ensures changed_at(listed, yearly, second),
{
    if listed.len() > 0 && yearly.len() > 0 && listed.last().0 < second {
        let lasting = listed.last().1 as int;
        assert(calm(0, listed, yearly));
        if listed.last().0 == second - 1 {
            the_yearly_changes_take_over(listed, yearly);
        } else {
            let (before, day) = ((second - 1 + lasting) / 86_400, (second + lasting) / 86_400);
            a_day_has_its_year(before);
            a_day_has_its_year(day);
            let (one, other) = (year_of(before), year_of(day));
            if one == other {
                a_year_turns_at_a_change(yearly, one, second, 0);
            } else {
                assert(day == before + 1);
                if new_year(one + 1) > day { the_year_is(day, one); }
                assert(day == new_year(one + 1));
                new_years_rise(one + 1, one + 2);
                the_year_is(day, one + 1);
                assert(second + lasting == day * 86_400);
                a_new_year_turns_nothing(listed, yearly, other, second);
            }
        }
    } else {
        a_list_turns_at_its_changes(initial, listed, second);
    }
}

proof fn changes_lie_apart(initial: i32, listed: Seq<(i64, i32)>, yearly: Seq<Rule>, one: int, other: int)
    requires calm(initial, listed, yearly), changed_at(listed, yearly, one), changed_at(listed, yearly, other), one < other,
    ensures one + 259_200 <= other,
{
    let top = listed.len() - 1;
    if exists|at: int| 0 <= at < listed.len() && (#[trigger] listed[at]).0 == other {
        let b = choose|at: int| 0 <= at < listed.len() && (#[trigger] listed[at]).0 == other;
        if b < top { assert(listed[top].0 - listed[b].0 >= 259_200); }
        let a = choose|at: int| 0 <= at < listed.len() && (#[trigger] listed[at]).0 == one;
        if b < a { assert(listed[a].0 - listed[b].0 >= 259_200); }
        assert(a < b);
    } else {
        let (b, late) = choose|at: int, year: int| 0 <= at < yearly.len() && #[trigger] falls(yearly[at], year) == other;
        let last = choose|year: int| #[trigger] falls(yearly.last(), year) == listed.last().0;
        if exists|at: int| 0 <= at < listed.len() && (#[trigger] listed[at]).0 == one {
            let a = choose|at: int| 0 <= at < listed.len() && (#[trigger] listed[at]).0 == one;
            if a < top { assert(listed[top].0 - listed[a].0 >= 259_200); }
            yearly_changes_lie_apart(yearly, yearly.len() - 1, last, b, late);
        } else {
            let (a, early) = choose|at: int, year: int| 0 <= at < yearly.len() && #[trigger] falls(yearly[at], year) == one;
            yearly_changes_lie_apart(yearly, a, early, b, late);
        }
    }
}

// LAW: a zone whose data is calm changes at most once within any three days.
pub proof fn a_calm_zone_is_steady(initial: i32, listed: Seq<(i64, i32)>, yearly: Seq<Rule>)
    requires calm(initial, listed, yearly),
    ensures steady(zone_of(initial, listed, yearly)),
{
    let zone = zone_of(initial, listed, yearly);
    assert forall|second: int| -64_800 <= #[trigger] zone(second) <= 64_800 by {
        a_listed_offset_is_within(initial, listed, second);
        if listed.len() > 0 && yearly.len() > 0 {
            a_told_offset_is_within(yearly, year_of((second + listed.last().1) / 86_400), second, 0);
        }
    }
    assert forall|one: int, other: int| #[trigger] turns(zone, one) && #[trigger] turns(zone, other) && one < other
        implies one + 259_200 <= other by {
        a_calm_zone_turns_only_at_a_change(initial, listed, yearly, one);
        a_calm_zone_turns_only_at_a_change(initial, listed, yearly, other);
        changes_lie_apart(initial, listed, yearly, one, other);
    }
    apart_changes_are_steady(zone);
}

proof fn the_last_by_is_listed(initial: i32, listed: Seq<(i64, i32)>, second: i64, at: int)
    requires last_by(listed, second, at),
    ensures listed_at(initial, listed, second as int) == listed[at].1,
    decreases listed.len(),
{
    let top = listed.len() - 1;
    if at < top {
        assert(second < listed[top].0);
        let rest = listed.drop_last();
        assert forall|later: int| at < later < rest.len() implies second < (#[trigger] rest[later]).0 by {
            assert(rest[later] == listed[later]);
        }
        the_last_by_is_listed(initial, rest, second, at);
    }
}

proof fn before_all_that_is_listed(initial: i32, listed: Seq<(i64, i32)>, second: i64)
    requires forall|at: int| 0 <= at < listed.len() ==> second < (#[trigger] listed[at]).0,
    ensures listed_at(initial, listed, second as int) == initial,
    decreases listed.len(),
{
    if listed.len() > 0 {
        assert(second < listed[listed.len() - 1].0);
        let rest = listed.drop_last();
        assert forall|at: int| 0 <= at < rest.len() implies second < (#[trigger] rest[at]).0 by { assert(rest[at] == listed[at]); }
        before_all_that_is_listed(initial, rest, second);
    }
}

/// A day a year or more inside the calendar lies in a year that has a neighbour on each side.
proof fn a_year_inside_the_calendar(day: int, year: int)
    requires -365_232_000_000 <= day <= 365_232_000_000, holds(year, day),
    ensures MIN_CALENDAR_YEAR < year < MAX_CALENDAR_YEAR,
{
    assert(new_year(999_999_999) == 365_241_780_107);
    assert(new_year(-999_999_998) == -365_243_218_797);
    if 999_999_999 < year { new_years_rise(999_999_999, year); }
    if year + 1 < -999_999_998 { new_years_rise(year + 1, -999_999_998); }
}

} // verus!

/// The instant at which the rule changes the offset in `year`. A date that the calendar lacks is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(second) ==> second == falls(*rule, year as int),
    regular(*rule) && MIN_CALENDAR_YEAR < year < MAX_CALENDAR_YEAR ==> out is Ok,
))]
fn falls_in(rule: &Rule, year: i32) -> Result<i64> {
    let month = rule.month as u32;
    let day = step::month_day(rule.day, CivilDate::month_length(year, month));
    #[cfg(verus_keep_ghost)]
    proof! {
        if regular(*rule) && MIN_CALENDAR_YEAR < year < MAX_CALENDAR_YEAR {
            assert(28 <= month_days(year as int, month as int) <= 31);
            assert(real(year as int, month as int, day as int));
            a_change_falls_near_its_month(*rule, year as int);
            a_month_lies_in_its_year(year as int, month as int);
            day_in_calendar(year as int, 1, 1);
            day_in_calendar(year + 1, 1, 1);
        }
    }
    let named = match CivilDate::from_ymd(year, month, day) { Ok(date) => date, Err(refusal) => return Err(refusal) };
    let on = named.iso_day_of_week();
    let to_weekday = if step::is_dated(rule.weekday) {
        0
    } else if step::counts_from_end(rule.day) {
        step::back_to_weekday(on, rule.weekday)
    } else {
        ((rule.weekday as u32 + 7 - on) % 7) as i64
    };
    let moved = named.plus_days(if rule.end_of_day { to_weekday + 1 } else { to_weekday });
    let date = match moved { Ok(date) => date, Err(refusal) => return Err(refusal) };
    let clock = match rule.definition { 0 => 0, 1 => rule.before, _ => rule.standard };
    Ok(step::instant_of(date.epoch_day(), rule.second, clock))
}

/// The offset in force at `second` in a zone with the offset `initial`, then the `listed` changes, then the `yearly` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(offset) ==> ascending(listed@) ==> offset == zone_of(initial, listed@, yearly@)(second as int),
    calm(initial, listed@, yearly@) && -31_556_000_000_000_000 <= second <= 31_556_000_000_000_000 ==> out is Ok,
))]
pub(super) fn offset_at(initial: i32, listed: &[(i64, i32)], yearly: &[Rule], second: i64) -> Result<i32> {
    let count = listed.len();
    if !step::goes_on(count, yearly.len()) || second <= listed[count - 1].0 {
        let found = offsets::in_force(listed, second);
        #[cfg(verus_keep_ghost)]
        proof! {
            if ascending(listed@) {
                if let Some(offset) = found {
                    let at = choose|at: int| #[trigger] last_by(listed@, second, at) && offset == listed@[at].1;
                    the_last_by_is_listed(initial, listed@, second, at);
                } else {
                    before_all_that_is_listed(initial, listed@, second);
                }
            }
        }
        return Ok(step::offset_or_initial(found, initial));
    }
    let lasting = listed[count - 1].1;
    #[cfg(verus_keep_ghost)]
    proof! { if calm(initial, listed@, yearly@) { assert(within(listed@[count - 1].1)); } }
    let Some(reading) = second.checked_add(lasting as i64) else { return Err(overflow()); };
    let Some(day) = reading.checked_div_euclid(86_400) else { return Err(overflow()); };
    let date = match CivilDate::from_epoch_day(day) { Ok(date) => date, Err(refusal) => return Err(refusal) };
    let named = date.ymd();
    let year = named.0;
    #[cfg(verus_keep_ghost)]
    proof! {
        a_date_lies_in_its_year(named.0 as int, named.1 as int, named.2 as int);
        the_year_is(day as int, year as int);
        if -365_232_000_000 <= day <= 365_232_000_000 { a_year_inside_the_calendar(day as int, year as int); }
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < listed@.len(), at <= yearly@.len(),
            told(yearly@, year as int, second as int, 0) == told(yearly@, year as int, second as int, at as int),
            zone_of(initial, listed@, yearly@)(second as int) == told(yearly@, year as int, second as int, 0),
            calm(initial, listed@, yearly@) && -31_556_000_000_000_000 <= second <= 31_556_000_000_000_000
                ==> MIN_CALENDAR_YEAR < year < MAX_CALENDAR_YEAR,
        decreases yearly@.len() - at,
    ))]
    while at < yearly.len() {
        let rule = &yearly[at];
        #[cfg(verus_keep_ghost)]
        proof! { if calm(initial, listed@, yearly@) { assert(regular(yearly@[at as int])); } }
        let change = match falls_in(rule, year) { Ok(change) => change, Err(refusal) => return Err(refusal) };
        if second < change { return Ok(rule.before); }
        at += 1;
    }
    Ok(yearly[yearly.len() - 1].after)
}

/// Whether the data of a zone is [`calm`]. The zone database is refused if one of its zones is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> calm(initial, listed@, yearly@)))]
pub(super) fn is_calm(initial: i32, listed: &[(i64, i32)], yearly: &[Rule]) -> bool {
    if initial < -64_800 || 64_800 < initial { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= listed@.len(),
            forall|n: int| 0 <= n < at ==> within((#[trigger] listed@[n]).1),
            forall|a: int, b: int| 0 <= a < b < at ==> (#[trigger] listed@[b]).0 - (#[trigger] listed@[a]).0 >= 259_200,
        decreases listed@.len() - at,
    ))]
    while at < listed.len() {
        let (second, offset) = listed[at];
        if offset < -64_800 || 64_800 < offset { return false; }
        if at > 0 && (second as i128) - (listed[at - 1].0 as i128) < 259_200 { return false; }
        at += 1;
    }
    if listed.len() == 0 || yearly.len() == 0 { return true; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= yearly@.len(),
            forall|n: int| 0 <= n < at ==> regular(#[trigger] yearly@[n]),
            forall|a: int, b: int| #![trigger yearly@[a], yearly@[b]] 0 <= a < b < at ==> yearly@[a].month + 2 <= yearly@[b].month,
        decreases yearly@.len() - at,
    ))]
    while at < yearly.len() {
        let rule = &yearly[at];
        if rule.month < 2 || 11 < rule.month || rule.day < -28 || rule.day == 0 || 28 < rule.day || rule.second >= 86_400 { return false; }
        if rule.standard < -64_800 || 64_800 < rule.standard || rule.before < -64_800 || 64_800 < rule.before
            || rule.after < -64_800 || 64_800 < rule.after { return false; }
        if at > 0 && rule.month - 2 < yearly[at - 1].month { return false; }
        at += 1;
    }
    let (last, lasting) = listed[listed.len() - 1];
    let rule = &yearly[yearly.len() - 1];
    if rule.after != yearly[0].before || rule.after != lasting { return false; }
    let Some(reading) = last.checked_add(lasting as i64) else { return false; };
    let Some(day) = reading.checked_div_euclid(86_400) else { return false; };
    let date = match CivilDate::from_epoch_day(day) { Ok(date) => date, Err(_) => return false };
    let year = date.ymd().0;
    let change = match falls_in(rule, year) { Ok(change) => change, Err(_) => return false };
    if change != last { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(falls(yearly@.last(), year as int) == listed@.last().0); }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn rule(month: u8, day: i8, second: u32, definition: u8, before: i32, after: i32) -> Rule {
        Rule { month, day, weekday: 7, second, end_of_day: false, definition, standard: before.min(after), before, after }
    }

    /// (Unrun.)
    #[test]
    fn a_yearly_change_falls_on_its_weekday_by_its_clock() {
        // The second Sunday of March at 02:00 of New York, and the last one at 01:00 UTC.
        assert_eq!(falls_in(&rule(3, 8, 7_200, 1, -18_000, -14_400), 2007), Ok(1_173_596_400));
        assert_eq!(falls_in(&rule(3, -1, 3_600, 0, 3_600, 7_200), 2024), Ok(1_711_846_800));
        assert!(falls_in(&rule(2, 30, 0, 0, 0, 3_600), 2024).is_err());
        let next_day = Rule { end_of_day: true, ..rule(3, -1, 3_600, 0, 3_600, 7_200) };
        assert_eq!(falls_in(&next_day, 2024), Ok(1_711_846_800 + 86_400));
    }

    /// (Unrun.)
    #[test]
    fn the_yearly_changes_go_on_after_the_listed_ones() {
        let yearly = [rule(3, -1, 3_600, 0, 3_600, 7_200), rule(10, -1, 3_600, 0, 7_200, 3_600)];
        let autumn = falls_in(&yearly[1], 2023).unwrap();
        let listed = [(autumn - 20_000_000, 7_200), (autumn, 3_600)];
        assert!(is_calm(3_600, &listed, &yearly));
        assert!(!is_calm(3_600, &[(autumn - 200_000, 7_200), (autumn, 3_600)], &yearly), "less than three days");
        assert!(!is_calm(3_600, &[(autumn - 1, 3_600)], &yearly), "the last listed change is no yearly one");
        let at = |second| offset_at(3_600, &listed, &yearly, second).unwrap();
        assert_eq!([autumn - 20_000_001, autumn - 1, autumn, autumn + 1].map(at), [3_600, 7_200, 3_600, 3_600]);
        assert_eq!([1_711_846_799, 1_711_846_800].map(at), [3_600, 7_200]);
    }
}
