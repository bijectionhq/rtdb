//! Which offset is in force at an instant, and which one a local clock reading takes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use super::overflow;

#[path = "offsets_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod offsets_step;
use offsets_step as step;
#[cfg(verus_keep_ghost)]
use crate::calendar::{day_number, in_calendar, months_after, months_lead, one_date_a_day, real};
use {crate::calendar::CivilDate, rtdb_value::error::Result};

#[cfg(verus_keep_ghost)]
verus! {

/// A zone: the offset in force at each second.
pub type Zone = spec_fn(int) -> int;

/// Successful reads agree with this clock. A refusal says nothing about the offset.
pub open spec fn reads_zone<F: Fn(i128) -> Result<i32>>(at: F, zone: Zone) -> bool {
    &&& forall|second: i128, told: Result<i32>| #[trigger] call_ensures(at, (second,), told) && told is Ok
        ==> told->Ok_0 == zone(second as int)
    &&& forall|second: int| -64_800 <= #[trigger] zone(second) <= 64_800
}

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

pub open spec fn whole(second: Option<i64>) -> Option<int> {
    match second { Some(second) => Some(second as int), None => None }
}

/// For three days from `from` on, the zone has the offset `before` until `second` and then `after`.
pub open spec fn one_change_at(zone: Zone, from: int, second: int, before: int, after: int) -> bool {
    forall|at: int| from <= at <= from + 259_200 ==> #[trigger] zone(at) == if at < second { before } else { after }
}

pub open spec fn one_change(zone: Zone, from: int) -> bool {
    exists|second: int, before: int, after: int| #[trigger] one_change_at(zone, from, second, before, after)
}

/// The changes of the zone lie three days apart, and its offsets are those of a clock. Three days hold every instant at
/// which a clock can show one of two readings that lie within 36 hours. LAW `a_calm_zone_is_steady` in `yearly.rs` derives
/// it from a finite check of the data, and a test makes that check of every zone. A new edition of the data must pass it.
pub open spec fn steady(zone: Zone) -> bool {
    &&& forall|at: int| -64_800 <= #[trigger] zone(at) <= 64_800
    &&& forall|from: int| #[trigger] one_change(zone, from)
}

/// Where the reading `local` stands: at the offset of the clock that shows it first, or, where no clock shows it, before
/// the change that skipped it.
pub open spec fn resolves(zone: Zone, local: int, offset: int, skipped: Option<int>) -> bool {
    &&& takes(zone, local, None, offset)
    &&& match skipped {
        None => zone(local - offset) == offset,
        Some(second) => exists|before: int, after: int| #[trigger] changes(zone, local, second, before, after)
            && in_gap(second, before, after, local),
    }
}

proof fn resolves_gap(zone: Zone, local: int, offset: int, second: int, before: int, after: int)
    requires
        takes(zone, local, None, offset),
        changes(zone, local, second, before, after),
        in_gap(second, before, after, local),
    ensures
        resolves(zone, local, offset, Some(second)),
{
    let skipped = Some(second);
    assert(skipped->0 == second);
    assert(changes(zone, local, skipped->0, before, after));
    assert(in_gap(skipped->0, before, after, local));
}

/// A reading beside the one change near it is shown before it, or shown after it, or skipped by it.
proof fn beside_one_change(zone: Zone, local: int, second: int, before: int, after: int, offset: int, skipped: Option<int>)
    requires
        forall|at: int| local - 64_800 <= at <= local + 64_800 ==> #[trigger] zone(at) == if at < second { before } else { after },
        -64_800 <= before <= 64_800, -64_800 <= after <= 64_800,
        resolves(zone, local, offset, skipped),
    ensures ({
        ||| local - before < second && offset == before && skipped is None
        ||| local - before >= second && local - after >= second && offset == after && skipped is None
        ||| in_gap(second, before, after, local) && offset == before && skipped == Some(second)
    }),
{
    let (low, high) = (local - 64_800, local + 64_800);
    if skipped is Some {
        let change = skipped->0;
        let (x, y) = choose|x: int, y: int| #[trigger] changes(zone, local, change, x, y) && in_gap(change, x, y, local);
        assert(zone(change) == y && zone(change - 1) == x);
    }
    if low < second <= high && before != after {
        assert(changes(zone, local, second, before, after));
        assert(zone(second) == after && zone(second - 1) == before);
        if skipped is None && in_gap(second, before, after, local) { assert(zone(local - before) == after); }
    } else {
        let only = if second <= low || before == after { after } else { before };
        assert(unchanged(zone, local, only));
    }
}

// LAW: a later reading never resolves earlier, and one reading resolves one way. A skipped reading stands just before the
// change that skipped it.
pub proof fn a_later_reading_never_resolves_earlier(
    zone: Zone, one: int, offset: int, skipped: Option<int>, later: int, later_offset: int, later_skipped: Option<int>,
)
    requires
        steady(zone), one <= later,
        resolves(zone, one, offset, skipped), resolves(zone, later, later_offset, later_skipped),
    ensures
        one == later ==> offset == later_offset && skipped == later_skipped,
        one < later ==> match (skipped, later_skipped) {
            (None, None) => one - offset < later - later_offset,
            (Some(change), None) => change <= later - later_offset,
            (None, Some(change)) => one - offset < change,
            (Some(change), Some(other)) => change <= other,
        },
{
    if later - one > 129_600 {
        if skipped is None { assert(-64_800 <= zone(one - offset) <= 64_800); }
        if later_skipped is None { assert(-64_800 <= zone(later - later_offset) <= 64_800); }
    } else {
        let from = one - 64_800;
        assert(one_change(zone, from));
        let (second, x, y) = choose|second: int, x: int, y: int| #[trigger] one_change_at(zone, from, second, x, y);
        // An offset that the three days do not show says nothing, so the other one stands in for it.
        let before = if second <= from { y } else { x };
        let after = if second > from + 259_200 { x } else { y };
        assert(zone(from) == before);
        assert(zone(from + 259_200) == after);
        assert forall|at: int| from <= at <= from + 259_200 implies #[trigger] zone(at) == if at < second { before } else { after } by {}
        beside_one_change(zone, one, second, before, after, offset, skipped);
        beside_one_change(zone, later, second, before, after, later_offset, later_skipped);
    }
}

/// The offset at `second` is another one than just before.
pub open spec fn turns(zone: Zone, second: int) -> bool { zone(second - 1) != zone(second) }

proof fn without_a_turn_one_offset(zone: Zone, from: int, to: int)
    requires from <= to, forall|at: int| from < at <= to ==> !#[trigger] turns(zone, at),
    ensures forall|at: int| from <= at <= to ==> #[trigger] zone(at) == zone(from),
    decreases to - from,
{
    if from < to {
        without_a_turn_one_offset(zone, from, to - 1);
        assert(!turns(zone, to));
    }
}

// LAW: a zone whose offset turns only at instants that lie three days apart is steady.
pub proof fn apart_changes_are_steady(zone: Zone)
    requires
        forall|at: int| -64_800 <= #[trigger] zone(at) <= 64_800,
        forall|one: int, other: int| #[trigger] turns(zone, one) && #[trigger] turns(zone, other) && one < other
            ==> one + 259_200 <= other,
    ensures steady(zone),
{
    assert forall|from: int| #[trigger] one_change(zone, from) by {
        let end = from + 259_200;
        if exists|at: int| from < at <= end && #[trigger] turns(zone, at) {
            let change = choose|at: int| from < at <= end && #[trigger] turns(zone, at);
            without_a_turn_one_offset(zone, from, change - 1);
            without_a_turn_one_offset(zone, change, end);
            assert(one_change_at(zone, from, change, zone(from), zone(change)));
        } else {
            without_a_turn_one_offset(zone, from, end);
            assert(one_change_at(zone, from, from, zone(from), zone(from)));
        }
    }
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
        let middle = step::middle_index(low, high);
        if step::in_effect(transitions[middle].0, second) { low = middle + 1; } else { high = middle; }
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
    let asked = step::requested(preferred, after);
    if after_shows && (!before_shows || asked) { after } else { before }
}

/// The offset that the reading `local` takes in the zone that `at` reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|second: i128| #[trigger] call_requires(at, (second,)),
        exists|zone: Zone| #[trigger] reads_zone(at, zone),
    ensures
        out matches Ok(offset) ==> -64_800 <= offset <= 64_800,
        forall|zone: Zone| #[trigger] reads_zone(at, zone) ==>
            (out matches Ok(offset) ==> takes(zone, local as int, asked, offset as int)),
        out matches Err(refusal) ==> exists|second: i128| #[trigger] call_ensures(at, (second,), Err(refusal)),
))]
pub(super) fn taken_by<F: Fn(i128) -> Result<i32>>(at: F, local: i64, asked: Option<i32>) -> Result<i32> {
    #[cfg(verus_keep_ghost)]
    proof! {
        let clock = choose|zone: Zone| #[trigger] reads_zone(at, zone);
        assert forall|second: i128, offset: i32| #[trigger] call_ensures(at, (second,), Ok(offset))
            implies -64_800 <= offset <= 64_800 by { assert(clock(second as int) == offset); }
    }
    let before = match at(local as i128 - 64_800) { Ok(offset) => offset, Err(refusal) => return Err(refusal) };
    let after = match at(local as i128 + 64_800) { Ok(offset) => offset, Err(refusal) => return Err(refusal) };
    if before == after { return Ok(before); }
    let shown = match at(step::candidate(local, before)) { Ok(offset) => offset == before, Err(refusal) => return Err(refusal) };
    let shown_after = match at(step::candidate(local, after)) { Ok(offset) => offset == after, Err(refusal) => return Err(refusal) };
    Ok(chosen(before, after, shown, shown_after, asked))
}

/// The instant at which a clock shows the time of day that it shows at `second`, on the date `months` and then `days` later.
/// A reading that is shown twice keeps the offset of `second` where it can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|second: i128| #[trigger] call_requires(at, (second,)),
        exists|zone: Zone| #[trigger] reads_zone(at, zone),
    ensures
        forall|zone: Zone| #[trigger] reads_zone(at, zone) ==> match out {
            Ok(moved) => exists|reading: int, offset: int| {
                &&& #[trigger] leads(second + zone(second as int), months as int, days as int, reading)
                &&& #[trigger] takes(zone, reading, Some(zone(second as int) as i32), offset)
                &&& moved == reading - offset
            },
            Err(refusal) => {
                ||| exists|asked: i128| #[trigger] call_ensures(at, (asked,), Err(refusal))
                ||| forall|reading: int| !#[trigger] leads(second + zone(second as int), months as int, days as int, reading)
            },
        },
))]
pub(super) fn moved<F: Fn(i128) -> Result<i32>>(at: F, second: i64, months: i64, days: i64) -> Result<i64> {
    let offset = match at(second as i128) {
        Ok(offset) => offset,
        Err(refusal) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(call_ensures(at, (second as i128,), Err(refusal))); }
            return Err(refusal);
        }
    };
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
    let taken = taken_by(at, reading, Some(offset));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|zone: Zone| #[trigger] reads_zone(at, zone) && taken is Ok implies {
            &&& leads(second + zone(second as int), months as int, days as int, reading as int)
            &&& takes(zone, reading as int, Some(zone(second as int) as i32), taken->Ok_0 as int)
        } by { assert(zone(second as int) == offset); }
    }
    match taken { Ok(taken) => Ok(reading - taken as i64), Err(refusal) => Err(refusal) }
}

/// The second in (`low`, `high`] at which the offset `before` of `low` ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        -20_000_000_000_000_000_000 <= low < high <= 20_000_000_000_000_000_000,
        forall|second: i128| #[trigger] call_requires(at, (second,)),
    ensures
        out matches Ok(second) ==> low < second <= high,
        forall|zone: Zone| #[trigger] reads_zone(at, zone) && zone(low as int) == before && zone(high as int) != before
            ==> (out matches Ok(second) ==> zone(second - 1) == before && zone(second as int) != before),
        out matches Err(refusal) ==> exists|second: i128| #[trigger] call_ensures(at, (second,), Err(refusal)),
))]
fn end_of<F: Fn(i128) -> Result<i32>>(at: F, low: i128, high: i128, before: i32) -> Result<i128> {
    let (mut held, mut ended) = (low, high);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            -20_000_000_000_000_000_000 <= low <= held < ended <= high <= 20_000_000_000_000_000_000,
            forall|second: i128| #[trigger] call_requires(at, (second,)),
            forall|zone: Zone| #[trigger] reads_zone(at, zone) && zone(low as int) == before && zone(high as int) != before
                ==> zone(held as int) == before && zone(ended as int) != before,
        decreases ended - held,
    ))]
    while ended - held > 1 {
        let middle = step::middle_second(held, ended);
        let offset = match at(middle) {
            Ok(offset) => offset,
            Err(refusal) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(call_ensures(at, (middle,), Err(refusal))); }
                return Err(refusal);
            }
        };
        if offset == before { held = middle; } else { ended = middle; }
    }
    Ok(ended)
}

/// The offset at which the reading `local` resolves and, if no clock showed it, the change that skipped it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|second: i128| #[trigger] call_requires(at, (second,)),
        exists|zone: Zone| #[trigger] reads_zone(at, zone),
    ensures
        out matches Ok(found) ==> -64_800 <= found.0 <= 64_800,
        forall|zone: Zone| #[trigger] reads_zone(at, zone) && steady(zone)
            ==> (out matches Ok(found) ==> resolves(zone, local as int, found.0 as int, whole(found.1))),
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::ZONE_TIME_OVERFLOW)
            || exists|second: i128| #[trigger] call_ensures(at, (second,), Err(refusal)),
))]
pub(super) fn located<F: Fn(i128) -> Result<i32> + Copy>(at: F, local: i64) -> Result<(i32, Option<i64>)> {
    let taken = taken_by(at, local, None);
    let offset = match taken { Ok(offset) => offset, Err(refusal) => return Err(refusal) };
    let cand = step::candidate(local, offset);
    let shown = match at(cand) {
        Ok(there) => there == offset,
        Err(refusal) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(call_ensures(at, (cand,), Err(refusal))); }
            return Err(refusal);
        }
    };
    if shown { return Ok((offset, None)); }
    let (low, high) = step::window(local);
    let (before, after) = match step::endpoints(at, low, high) {
        Ok(pair) => pair,
        Err(refusal) => return Err(refusal),
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|zone: Zone| #[trigger] reads_zone(at, zone) && steady(zone) implies before != after by {
            assert(one_change(zone, low as int));
            let (second, x, y) = choose|second: int, x: int, y: int| #[trigger] one_change_at(zone, low as int, second, x, y);
            assert(zone(low as int) == before && zone(high as int) == after);
            if before == after {
                assert(unchanged(zone, local as int, before as int));
                assert(zone(local - offset) == before);
            }
        }
    }
    // Two changes within three days. No zone has them, and then nothing says which one skipped the reading.
    if before == after { return Ok((offset, None)); }
    let ended = end_of(at, low, high, before);
    let second = match ended { Ok(second) => second, Err(refusal) => return Err(refusal) };
    if !step::representable(second) { return Err(overflow()); }
    #[cfg(verus_keep_ghost)]
    proof! {
        let s: i64 = second as i64;
        assert(s as int == second as int);
        assert forall|zone: Zone| #[trigger] reads_zone(at, zone) && steady(zone)
            implies resolves(zone, local as int, offset as int, whole(Some(s))) by {
            assert(one_change(zone, low as int));
            let (change, x, y) = choose|t: int, x: int, y: int| #[trigger] one_change_at(zone, low as int, t, x, y);
            assert(zone(low as int) == before && zone(high as int) == after);
            assert(changes(zone, local as int, change, before as int, after as int));
            assert(zone(local - offset) != offset);
            assert(zone(second as int) != before && zone(second - 1) == before);
            assert(second == change);
            assert(takes(zone, local as int, None, offset as int));
            assert(changes(zone, local as int, s as int, before as int, after as int));
            assert(in_gap(s as int, before as int, after as int, local as int));
            resolves_gap(zone, local as int, offset as int, s as int, before as int, after as int);
            assert(whole(Some(s)) == Some(s as int));
            assert(resolves(zone, local as int, offset as int, whole(Some(s))));
        }
    }
    Ok((offset, Some(second as i64)))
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

    #[test]
    fn a_skipped_reading_names_the_change_that_skipped_it() {
        let forward = |second: i128| Ok(if second >= 100_000 { 3_600 } else { 0 });
        let back = |second: i128| Ok(if second >= 100_000 { 0 } else { 3_600 });
        assert_eq!([99_999, 100_000, 103_599, 103_600].map(|local| located(forward, local).unwrap()),
            [(0, None), (0, Some(100_000)), (0, Some(100_000)), (3_600, None)]);
        assert_eq!([99_999, 100_000, 103_599, 103_600].map(|local| located(back, local).unwrap()),
            [(3_600, None), (3_600, None), (3_600, None), (0, None)], "a double hour skips nothing");
    }
}
