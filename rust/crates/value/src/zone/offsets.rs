//! Which offset is in force at an instant, and which one a local clock reading takes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use super::overflow;
#[cfg(verus_keep_ghost)]
use crate::calendar::{day_number, in_calendar, months_after, months_lead, one_date_a_day, real};
use crate::{calendar::CivilDate, error::Result};

#[cfg(verus_keep_ghost)]
verus! {

/// A zone: the offset in force at each second.
pub type Zone = spec_fn(int) -> int;

/// The zone has one offset wherever a clock can show the reading `local`.
pub open spec fn unchanged(zone: Zone, local: int, offset: int) -> bool {
    forall|at: int| local - 64_800 <= at <= local + 64_800 ==> #[trigger] zone(at) == offset
}

/// Wherever a clock can show the reading `local`, the zone has the offset `before` until `second` and then `after`.
pub open spec fn changes(zone: Zone, local: int, second: int, before: int, after: int) -> bool {
    &&& local - 64_800 < second <= local + 64_800 && before != after
    &&& forall|at: int| local - 64_800 <= at <= local + 64_800
            ==> #[trigger] zone(at) == if at < second { before } else { after }
}

/// The clock moved forward past the reading.
pub open spec fn in_gap(second: int, before: int, after: int, local: int) -> bool {
    second + before <= local < second + after
}

/// The clock moved back and showed the reading a second time.
pub open spec fn shown_twice(second: int, before: int, after: int, local: int) -> bool {
    second + after <= local < second + before
}

/// The offset that the reading `local` takes. A reading in a gap takes the offset before it. One that is shown twice takes
/// the first, unless the second is `asked` for. Every other one takes the offset of the clock that shows it.
pub open spec fn takes(zone: Zone, local: int, asked: Option<i32>, offset: int) -> bool {
    &&& forall|only: int| #[trigger] unchanged(zone, local, only) ==> offset == only
    &&& forall|second: int, before: int, after: int| #[trigger] changes(zone, local, second, before, after) ==> offset ==
            if in_gap(second, before, after, local) { before }
            else if shown_twice(second, before, after, local) { if asked matches Some(wish) && wish == after { after } else { before } }
            else if local < second + before { before }
            else { after }
    &&& zone(local - offset) == offset || offset == zone(local - 64_800)
}

/// The reading `to` has the time of day of `from`, and its date lies `months` and then `days` after the date of `from`.
pub open spec fn leads(from: int, months: int, days: int, to: int) -> bool {
    exists|day: int| #[trigger] months_lead(from / 86_400, months, day)
        && in_calendar(from / 86_400) && in_calendar(day) && in_calendar(day + days)
        && to == (day + days) * 86_400 + from % 86_400
}

pub open spec fn ascending(transitions: Seq<(i64, i32)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < transitions.len() ==> (#[trigger] transitions[i]).0 < (#[trigger] transitions[j]).0
}

/// The transition `at` is the last one at or before `second`.
pub open spec fn last_by(transitions: Seq<(i64, i32)>, second: i64, at: int) -> bool {
    0 <= at < transitions.len() && transitions[at].0 <= second
        && forall|later: int| at < later < transitions.len() ==> second < (#[trigger] transitions[later]).0
}

/// The months lead to one day.
proof fn one_landing(from: int, months: int, a: int, b: int)
    requires months_lead(from, months, a), months_lead(from, months, b),
    ensures a == b,
{
    let (y1, m1, d1) = choose|year: int, month: int, day: int| #![trigger day_number(year, month, day)]
        real(year, month, day) && day_number(year, month, day) == from && ({
            let (y, m, d) = months_after(year, month, day, months);
            a == day_number(y, m, d)
        });
    let (y2, m2, d2) = choose|year: int, month: int, day: int| #![trigger day_number(year, month, day)]
        real(year, month, day) && day_number(year, month, day) == from && ({
            let (y, m, d) = months_after(year, month, day, months);
            b == day_number(y, m, d)
        });
    one_date_a_day(y1, m1, d1, y2, m2, d2);
}

} // verus!

/// The offset after the last of the ascending `transitions` at or before `second`, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ascending(transitions@) ==> match out {
    Some(offset) => exists|at: int| #[trigger] last_by(transitions@, second, at) && offset == transitions@[at].1,
    None => forall|at: int| 0 <= at < transitions@.len() ==> second < (#[trigger] transitions@[at]).0,
}))]
pub(super) fn in_force(transitions: &[(i64, i32)], second: i64) -> Option<i32> {
    let (mut low, mut high) = (0usize, transitions.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= transitions@.len(),
            ascending(transitions@) ==> {
                &&& forall|at: int| 0 <= at < low ==> (#[trigger] transitions@[at]).0 <= second
                &&& forall|at: int| high <= at < transitions@.len() ==> second < (#[trigger] transitions@[at]).0
            },
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        if transitions[middle].0 <= second { low = middle + 1; } else { high = middle; }
    }
    if low == 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ascending(transitions@) { assert(last_by(transitions@, second, low - 1)); }
    }
    Some(transitions[low - 1].1)
}

/// The offset that a local reading takes between the one in force before it and the one after it. `before_shows` and
/// `after_shows` say whether a clock at that offset showed the reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    before_shows && !after_shows ==> out == before,
    !before_shows && after_shows ==> out == after,
    !before_shows && !after_shows ==> out == before,
    before_shows && after_shows ==> out == (if preferred == Some(after) { after } else { before }),
))]
pub(super) fn chosen(before: i32, after: i32, before_shows: bool, after_shows: bool, preferred: Option<i32>) -> i32 {
    let asked = match preferred {
        Some(offset) => offset == after,
        None => false,
    };
    if after_shows && (!before_shows || asked) { after } else { before }
}

/// The offset that the reading `local` takes in the zone that `at` reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(zone): Ghost<Zone>
    requires
        forall|second: i128| #[trigger] call_requires(at, (second,)),
        forall|second: i128, told: Result<i32>| #[trigger] call_ensures(at, (second,), told) && told is Ok
            ==> told->Ok_0 == zone(second as int),
        forall|second: int| -64_800 <= #[trigger] zone(second) <= 64_800,
    ensures
        out matches Ok(offset) ==> takes(zone, local as int, asked, offset as int) && -64_800 <= offset <= 64_800,
        out matches Err(refusal) ==> exists|second: i128| #[trigger] call_ensures(at, (second,), Err(refusal)),
))]
pub(super) fn taken_by<F: Fn(i128) -> Result<i32>>(at: F, local: i64, asked: Option<i32>) -> Result<i32> {
    let before = match at(local as i128 - 64_800) { Ok(offset) => offset, Err(refusal) => return Err(refusal) };
    let after = match at(local as i128 + 64_800) { Ok(offset) => offset, Err(refusal) => return Err(refusal) };
    if before == after { return Ok(before); }
    let shown = match at(local as i128 - before as i128) { Ok(offset) => offset == before, Err(refusal) => return Err(refusal) };
    let shown_after = match at(local as i128 - after as i128) { Ok(offset) => offset == after, Err(refusal) => return Err(refusal) };
    Ok(chosen(before, after, shown, shown_after, asked))
}

/// The instant at which a clock shows the time of day that it shows at `second`, on the date `months` and then `days` later.
/// A reading that is shown twice keeps the offset of `second` where it can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(zone): Ghost<Zone>
    requires
        forall|second: i128| #[trigger] call_requires(at, (second,)),
        forall|second: i128, told: Result<i32>| #[trigger] call_ensures(at, (second,), told) && told is Ok
            ==> told->Ok_0 == zone(second as int),
        forall|second: int| -64_800 <= #[trigger] zone(second) <= 64_800,
    ensures
        out matches Ok(moved) ==> exists|reading: int, offset: int| {
            &&& #[trigger] leads(second + zone(second as int), months as int, days as int, reading)
            &&& #[trigger] takes(zone, reading, Some(zone(second as int) as i32), offset)
            &&& moved == reading - offset
        },
        out matches Err(refusal) ==> {
            ||| exists|asked: i128| #[trigger] call_ensures(at, (asked,), Err(refusal))
            ||| forall|reading: int| !#[trigger] leads(second + zone(second as int), months as int, days as int, reading)
        },
))]
pub(super) fn moved<F: Fn(i128) -> Result<i32>>(at: F, second: i64, months: i64, days: i64) -> Result<i64> {
    let offset = match at(second as i128) { Ok(offset) => offset, Err(refusal) => return Err(refusal) };
    let Some(from) = second.checked_add(offset as i64) else { return Err(overflow()); };
    let Some(day) = from.checked_div_euclid(86_400) else { return Err(overflow()); };
    let start = match CivilDate::from_epoch_day(day) { Ok(date) => date, Err(refusal) => return Err(refusal) };
    let date = match start.plus_months(months) { Ok(date) => date, Err(refusal) => return Err(refusal) };
    let landed = match date.plus_days(days) {
        Ok(date) => date,
        Err(refusal) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: int| #[trigger] months_lead(day as int, months as int, other) implies other == date.day_spec() by {
                    one_landing(day as int, months as int, other, date.day_spec());
                }
            }
            return Err(refusal);
        }
    };
    let reading = landed.epoch_day() * 86_400 + (from - day * 86_400);
    #[cfg(verus_keep_ghost)]
    proof! { assert(leads(from as int, months as int, days as int, reading as int)); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(zone) }
    let taken = taken_by(at, reading, Some(offset));
    match taken { Ok(taken) => Ok(reading - taken as i64), Err(refusal) => Err(refusal) }
}

/// Whether no clock showed `local`, because the transition at `second` moved the clock past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (second + before <= local < second + after)))]
pub(super) fn skips(second: i64, before: i32, after: i32, local: i64) -> bool {
    let passed = local as i128 - second as i128;
    before as i128 <= passed && passed < after as i128
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_offset_in_force_is_that_of_the_last_transition() {
        let transitions = [(-5, 1), (0, 2), (7, 3)];
        for second in -8..10 {
            let expected = transitions.iter().rev().find(|(at, _)| *at <= second).map(|(_, offset)| *offset);
            assert_eq!(in_force(&transitions, second), expected);
        }
        assert_eq!(in_force(&[], 0), None);
        assert_eq!([99, 100, 109, 110].map(|local| skips(100, 0, 10, local)), [false, true, true, false]);
        assert!(!skips(100, 10, 0, 105), "an overlap skips nothing");
    }

    const HOUR: i64 = 3_600;
    const DAY: i64 = 24 * HOUR;

    /// One hour ahead from `second` on, or one hour ahead until then.
    fn zone(second: i64, forward: bool) -> impl Fn(i128) -> Result<i32> + Copy {
        move |at| Ok(if (at >= i128::from(second)) == forward { 3_600 } else { 0 })
    }

    /// (Unrun.)
    #[test]
    fn a_move_keeps_the_time_of_day_through_a_gap_and_a_double_hour() {
        // On the day 1 the clock goes from 02:00 to 03:00.
        let spring = zone(DAY + 2 * HOUR, true);
        assert_eq!(moved(spring, 12 * HOUR, 0, 1), Ok(DAY + 11 * HOUR), "a day of 23 hours");
        assert_eq!(moved(spring, 2 * HOUR + 60, 0, 1), Ok(DAY + 2 * HOUR + 60), "02:01 is skipped and becomes 03:01");
        // On the day 1 the clock goes from 03:00 back to 02:00.
        let autumn = zone(DAY + 2 * HOUR, false);
        assert_eq!(moved(autumn, 11 * HOUR, 0, 1), Ok(DAY + 12 * HOUR), "a day of 25 hours");
        assert_eq!(moved(autumn, HOUR + 60, 0, 1), Ok(DAY + HOUR + 60), "from before, the first 02:01");
        assert_eq!(moved(autumn, 2 * DAY + 2 * HOUR + 60, 0, -1), Ok(DAY + 2 * HOUR + 60), "from after, the second 02:01");
        // 31 January 1970 and a month.
        assert_eq!(moved(|_| Ok(0), 30 * DAY, 1, 0), Ok(58 * DAY));
        assert!(moved(|_| Ok(0), i64::MAX, 0, 0).is_err());
        assert!(moved(|_| Ok(0), 0, i64::MAX, 0).is_err());
        assert!(moved(|_| Ok(0), 0, 0, i64::MAX).is_err());
    }
}
