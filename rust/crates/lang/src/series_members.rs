//! Integer series membership and calendar series progress.
//!
//! Verus area `series_members` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_ITEMS: usize = i32::MAX as usize;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Direction { Ascending, Descending }

/// Calendar components take precedence over elapsed time when their signs differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (months == 0 && days == 0 && nanos == 0),
    out == Some(Direction::Ascending) <==> (months > 0 || (months == 0 && (days > 0 || (days == 0 && nanos > 0)))),
    out == Some(Direction::Descending) <==> (months < 0 || (months == 0 && (days < 0 || (days == 0 && nanos < 0)))),
))]
pub(crate) fn direction(months: i32, days: i32, nanos: i64) -> Option<Direction> {
    let first = if months != 0 { months as i64 } else if days != 0 { days as i64 } else { nanos };
    if first > 0 { Some(Direction::Ascending) } else if first < 0 { Some(Direction::Descending) } else { None }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn before(a: (i64, i64), b: (i64, i64)) -> bool {
    a.0 < b.0 || (a.0 == b.0 && a.1 < b.1)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if way is Ascending { before(a, b) } else { before(b, a) }),
))]
pub(crate) fn advances(way: Direction, a: (i64, i64), b: (i64, i64)) -> bool {
    let (left, right) = match way {
        Direction::Ascending => (a, b),
        Direction::Descending => (b, a),
    };
    if left.0 == right.0 { left.1 < right.1 } else { left.0 < right.0 }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CalendarStep {
    Done,
    TooMany,
    Emit { count: usize, last: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn calendar_result(
    way: Direction, at: (i64, i64), end: (i64, i64), inclusive: bool, emitted: usize, finished: bool, out: CalendarStep,
) -> bool {
    &&& (out is Done) <==> (finished || !((inclusive && at == end)
        || (if way is Ascending { before(at, end) } else { before(end, at) })))
    &&& (out is TooMany) <==> (!(out is Done) && emitted >= 0x7fff_ffff)
    &&& out matches CalendarStep::Emit { count, last } ==> (count == emitted + 1
        && count <= 0x7fff_ffff && last == (at == end))
}

pub(crate) open spec fn growth_slots(used: usize) -> int {
    if used >= 0x7fff_ffff { 0 }
    else if used < 16 { 16 }
    else if 2 * used <= 0x7fff_ffff { used as int }
    else { 0x7fff_ffff - used }
}

}

/// An exhausted series stops before the count check, including at the exact item limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    calendar_result(way, at, end, inclusive, emitted, finished, out),
))]
pub(crate) fn calendar_step(
    way: Direction, at: (i64, i64), end: (i64, i64), inclusive: bool, emitted: usize, finished: bool,
) -> CalendarStep {
    let last = at.0 == end.0 && at.1 == end.1;
    if finished || !(advances(way, at, end) || (inclusive && last)) { return CalendarStep::Done; }
    if emitted >= MAX_ITEMS { return CalendarStep::TooMany; }
    CalendarStep::Emit { count: emitted + 1, last }
}

/// Progress is committed when a point is admitted, before the caller materializes it.
/// The temporal evaluator owns the date or timestamp and its calendar conversion.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct CalendarCursor {
    pub(crate) way: Direction,
    inclusive: bool,
    emitted: usize,
    finished: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
impl CalendarCursor {
    pub(crate) closed spec fn state(&self) -> (Direction, bool, usize, bool) {
        (self.way, self.inclusive, self.emitted, self.finished)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CalendarCursor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.state() == (way, inclusive, 0usize, false),
    ))]
    pub(crate) fn begin(way: Direction, inclusive: bool) -> Self {
        Self { way, inclusive, emitted: 0, finished: false }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        ({
            let prior = old(self).state();
            &&& calendar_result(prior.0, at, end, prior.1, prior.2, prior.3, out)
            &&& final(self).state() == match out {
                CalendarStep::Emit { count, last } => (prior.0, prior.1, count, last),
                CalendarStep::Done | CalendarStep::TooMany => prior,
            }
        }),
    ))]
    pub(crate) fn take(&mut self, at: (i64, i64), end: (i64, i64)) -> CalendarStep {
        let step = calendar_step(self.way, at, end, self.inclusive, self.emitted, self.finished);
        if let CalendarStep::Emit { count, last } = step {
            self.emitted = count;
            self.finished = last;
        }
        step
    }
}

/// At a full buffer, double capacity with a minimum increment of sixteen, capped by the list limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == growth_slots(used),
    used < 0x7fff_ffff ==> 0 < out && used + out <= 0x7fff_ffff,
))]
pub(crate) fn growth(used: usize) -> usize {
    if used >= MAX_ITEMS { return 0; }
    let left = MAX_ITEMS - used;
    let wanted = if used < 16 { 16 } else { used };
    if wanted < left { wanted } else { left }
}

/// Add the nonnegative remainder of the stride after applying its whole seconds.
/// The preceding whole-second addition has already been checked for overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= nano < 1_000_000_000, 0 <= remainder < 1_000_000_000,
    ensures
        out is None <==> (second == i64::MAX && nano + remainder >= 1_000_000_000),
        out matches Some(point) ==> 0 <= point.1 < 1_000_000_000
            && point.0 * 1_000_000_000 + point.1 == second * 1_000_000_000 + nano + remainder,
))]
pub(crate) fn carry_nanos(second: i64, nano: i64, remainder: i64) -> Option<(i64, i64)> {
    let sum = nano + remainder;
    if sum < 1_000_000_000 {
        Some((second, sum))
    } else if second == i64::MAX {
        None
    } else {
        Some((second + 1, sum - 1_000_000_000))
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ClockStep {
    Overflow,
    WrongDirection,
    Move((i64, i64)),
}

/// Apply elapsed nanoseconds after the calendar move and check progress against the original instant.
/// The intermediate whole second must fit before the fractional carry is applied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= at.1 < 1_000_000_000,
    ensures ({
        let base = calendar as int + (elapsed as int) / 1_000_000_000;
        let target = calendar * 1_000_000_000 + at.1 + elapsed;
        let original = at.0 * 1_000_000_000 + at.1;
        &&& (out is Overflow) <==> (base < i64::MIN || base > i64::MAX
            || target >= (i64::MAX as int + 1) * 1_000_000_000)
        &&& (out is WrongDirection) <==> (!(out is Overflow)
            && if way is Ascending { target <= original } else { target >= original })
        &&& out matches ClockStep::Move(next) ==> (0 <= next.1 < 1_000_000_000
            && next.0 * 1_000_000_000 + next.1 == target)
    }),
))]
pub(crate) fn clock_step(way: Direction, at: (i64, i64), calendar: i64, elapsed: i64) -> ClockStep {
    let Some(whole) = elapsed.checked_div_euclid(1_000_000_000) else { return ClockStep::Overflow };
    let Some(rest) = elapsed.checked_rem_euclid(1_000_000_000) else { return ClockStep::Overflow };
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(elapsed as int, 1_000_000_000);
        vstd::arithmetic::div_mod::lemma_mod_bound(elapsed as int, 1_000_000_000);
    }
    let Some(second) = calendar.checked_add(whole) else { return ClockStep::Overflow };
    let Some(next) = carry_nanos(second, at.1, rest) else { return ClockStep::Overflow };
    if advances(way, at, next) { ClockStep::Move(next) } else { ClockStep::WrongDirection }
}

/// Why a series has no count.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Uncounted {
    /// A step of zero never leaves the start.
    NoStep,
    /// More members than a list can hold.
    TooMany,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The member of a series that comes after `index` others.
pub open spec fn member(start: int, step: int, index: int) -> int { start + step * index }

/// Whether a series that goes by `step` towards `end` still gives the number `at`.
pub open spec fn gives(at: int, end: int, step: int, inclusive: bool) -> bool {
    if at == end { inclusive } else if step > 0 { at < end } else { end < at }
}

}

/// How many members the series has: those before `end` on the way there, and `end` itself where the series is inclusive and
/// steps on it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err::<u32, Uncounted>(Uncounted::NoStep) <==> step == 0,
    out == Err::<u32, Uncounted>(Uncounted::TooMany) ==> gives(member(start as int, step as int, 0x7fff_ffff), end as int, step as int, inclusive),
    out matches Ok(count) ==> count <= 0x7fff_ffff && forall|index: int| 0 <= index ==>
        (gives(#[trigger] member(start as int, step as int, index), end as int, step as int, inclusive) <==> index < count),
))]
pub fn member_count(start: i64, end: i64, step: i64, inclusive: bool) -> Result<u32, Uncounted> {
    if step == 0 { return Err(Uncounted::NoStep); }
    let (ahead, stride) = if step > 0 { (end as i128 - start as i128, step as i128) } else { (start as i128 - end as i128, -(step as i128)) };
    if ahead < 0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|index: int| 0 <= index implies !gives(#[trigger] member(start as int, step as int, index), end as int, step as int, inclusive) by {
                assert(stride * index >= 0) by (nonlinear_arith) requires stride >= 1, index >= 0;
                assert(step > 0 ==> step * index == stride * index);
                assert(step < 0 ==> step * index == -(stride * index)) by (nonlinear_arith) requires step < 0 ==> step == -stride;
            }
        }
        return Ok(0);
    }
    let (ahead, stride) = (ahead as u128, stride as u128);
    let (whole, rest) = (ahead / stride, ahead % stride);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(ahead as int, stride as int);
        assert(whole <= ahead) by (nonlinear_arith) requires ahead == stride * whole + rest, stride >= 1, rest >= 0, whole >= 0;
    }
    let count = if inclusive || rest != 0 { whole + 1 } else { whole };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|index: int| 0 <= index implies
            (gives(#[trigger] member(start as int, step as int, index), end as int, step as int, inclusive) <==> index < count) by {
            assert(step > 0 ==> step * index == stride * index);
            assert(step < 0 ==> step * index == -(stride * index)) by (nonlinear_arith) requires step < 0 ==> step == -stride;
            if index < whole {
                assert(stride * index < stride * whole) by (nonlinear_arith) requires index < whole, stride >= 1;
            } else if index > whole {
                assert(stride * index >= stride * whole + stride) by (nonlinear_arith) requires index >= whole + 1, stride >= 1;
            }
        }
    }
    if count > 0x7fff_ffff { Err(Uncounted::TooMany) } else { Ok(count as u32) }
}

/// The member after `index` others. Each member that [`member_count`] counts lies between the start and the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i64::MIN <= member(start as int, step as int, index as int) <= i64::MAX,
    ensures out == member(start as int, step as int, index as int),
))]
pub fn member_at(start: i64, step: i64, index: u32) -> i64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(-0x8000_0000_0000_0000_0000_0000 <= step * index <= 0x8000_0000_0000_0000_0000_0000) by (nonlinear_arith)
            requires -0x8000_0000_0000_0000 <= step <= 0x8000_0000_0000_0000, 0 <= index <= 0x1_0000_0000;
    }
    (start as i128 + step as i128 * index as i128) as i64
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IntegerSeries {
    start: i64,
    step: i64,
    len: u32,
}

#[cfg(verus_keep_ghost)]
verus! {
impl IntegerSeries {
    pub closed spec fn length(self) -> int { self.len as int }

    pub closed spec fn number(self, index: int) -> int {
        member(self.start as int, self.step as int, index)
    }

    pub closed spec fn valid(self) -> bool {
        self.length() <= 0x7fff_ffff && forall|i: int| 0 <= i < self.length() ==>
            i64::MIN <= #[trigger] self.number(i) <= i64::MAX
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl IntegerSeries {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == Err::<IntegerSeries, Uncounted>(Uncounted::NoStep) <==> step == 0,
        out == Err::<IntegerSeries, Uncounted>(Uncounted::TooMany) ==>
            gives(member(start as int, step as int, 0x7fff_ffff), end as int, step as int, inclusive),
        out matches Ok(s) ==> s.valid() && 0 <= s.length() <= 0x7fff_ffff
            && forall|i: int| 0 <= i ==> (#[trigger] s.number(i) == member(start as int, step as int, i)
                && (i < s.length() <==> gives(s.number(i), end as int, step as int, inclusive))),
    ))]
    pub(crate) fn new(start: i64, end: i64, step: i64, inclusive: bool) -> Result<Self, Uncounted> {
        let len = match member_count(start, end, step, inclusive) {
            Ok(count) => count,
            Err(why) => return Err(why),
        };
        let series = Self { start, step, len };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < series.length() implies
                i64::MIN <= #[trigger] series.number(i) <= i64::MAX by {
                assert(gives(member(start as int, step as int, i), end as int, step as int, inclusive));
                if step > 0 {
                    assert(step * i >= 0) by (nonlinear_arith) requires step > 0, i >= 0;
                } else {
                    assert(step * i <= 0) by (nonlinear_arith) requires step < 0, i >= 0;
                }
            }
        }
        Ok(series)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.length()))]
    pub fn row_count(self) -> usize {
        self.len as usize
    }

    /// A successful construction has already checked the SQL INTEGER limit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures 0 <= out, out as int == self.length(),
    ))]
    pub(crate) fn cardinality(self) -> i32 {
        self.len as i32
    }

    /// The scalar subscript reads the same member as the materialized list, without constructing it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out is Some <==> (0 <= subscript < self.length()),
            out matches Some(value) ==> value == self.number(subscript as int),
    ))]
    pub(crate) fn lookup(self, subscript: i128) -> Option<i64> {
        match crate::places::element_index(subscript, 0, self.row_count()) {
            Some(index) => Some(self.at(index)),
            None => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(), index < self.length(),
        ensures out == self.number(index as int),
    ))]
    pub fn at(self, index: usize) -> i64 {
        assert!(index < self.row_count());
        #[cfg(verus_keep_ghost)]
        proof! { assert(i64::MIN <= self.number(index as int) <= i64::MAX); }
        member_at(self.start, self.step, index as u32)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_final_endpoint_exhausts_the_cursor_before_the_limit_check() {
        use CalendarStep::{Done, Emit, TooMany};
        let mut cursor = CalendarCursor::begin(Direction::Descending, true);
        assert_eq!(cursor.take((1, 1), (1, 0)), Emit { count: 1, last: false });
        cursor.emitted = MAX_ITEMS - 1;
        assert_eq!(cursor.take((1, 0), (1, 0)), Emit { count: MAX_ITEMS, last: true });
        assert_eq!(cursor.take((1, 0), (1, 0)), Done);
        let mut full = CalendarCursor::begin(Direction::Ascending, true);
        full.emitted = MAX_ITEMS;
        assert_eq!(full.take((1, 0), (1, 0)), TooMany);
        assert_eq!(full.take((1, 1), (1, 0)), Done);
    }

    #[test]
    fn a_descending_series_ends_at_its_cardinality() {
        let series = IntegerSeries::new(9, -3, -4, true).unwrap();
        assert_eq!(series.cardinality(), 4);
        assert_eq!(series.lookup(0), Some(9));
        assert_eq!(series.lookup(3), Some(-3));
        for index in [i128::MIN, -1, 4, i128::MAX] {
            assert_eq!(series.lookup(index), None);
        }
        let empty = IntegerSeries::new(1, 1, 1, false).unwrap();
        assert_eq!(empty.cardinality(), 0);
        assert_eq!(empty.lookup(0), None);
        let full = IntegerSeries::new(0, i64::from(i32::MAX), 1, false).unwrap();
        assert_eq!(full.cardinality(), i32::MAX);
        assert_eq!(full.lookup(i128::from(i32::MAX) - 1), Some(i64::from(i32::MAX) - 1));
        assert_eq!(full.lookup(i128::from(i32::MAX)), None);
    }

    #[test]
    fn elapsed_time_can_undo_calendar_progress() {
        use ClockStep::{Move, Overflow, WrongDirection};
        use Direction::{Ascending, Descending};
        assert_eq!(clock_step(Descending, (0, 0), 0, -1), Move((-1, 999_999_999)));
        assert_eq!(clock_step(Ascending, (0, 0), 1, -1_000_000_000), WrongDirection);
        assert_eq!(clock_step(Ascending, (0, 0), 1, -1_000_000_001), WrongDirection);
        assert_eq!(clock_step(Ascending, (0, 2), 1, -1), Move((1, 1)));
        assert_eq!(clock_step(Ascending, (0, 1), i64::MAX, 999_999_999), Overflow);
        assert_eq!(clock_step(Descending, (0, 1), i64::MIN, -1), Overflow);
    }

    #[test]
    fn growth_stops_at_the_list_limit_and_carries_stop_at_the_last_second() {
        assert_eq!(growth(0), 16);
        assert_eq!(growth(17), 17);
        assert_eq!(growth(MAX_ITEMS - 1), 1);
        assert_eq!(growth(MAX_ITEMS), 0);
        assert_eq!(carry_nanos(-1, 1, 999_999_999), Some((0, 0)));
        assert_eq!(carry_nanos(i64::MAX, 0, 999_999_999), Some((i64::MAX, 999_999_999)));
        assert_eq!(carry_nanos(i64::MAX, 1, 999_999_999), None);
    }

    #[test]
    fn calendar_progress_uses_subseconds_and_stops_before_charging_another_row() {
        let way = direction(0, -1, 1).unwrap();
        assert_eq!(direction(0, 0, 0), None);
        assert_eq!(direction(1, -2, -3), Some(Direction::Ascending));
        assert!(advances(way, (1, 2), (1, 1)));
        assert!(!advances(way, (1, 2), (1, 2)));
        let limit = i32::MAX as usize;
        let at_end = |inclusive, count, finished| calendar_step(way, (1, 1), (1, 1), inclusive, count, finished);
        assert_eq!(at_end(true, limit - 1, false), CalendarStep::Emit { count: limit, last: true });
        assert_eq!(at_end(true, limit, true), CalendarStep::Done);
        assert_eq!(at_end(false, limit, false), CalendarStep::Done);
        assert_eq!(at_end(true, limit, false), CalendarStep::TooMany);
    }

    /// (Unrun.)
    #[test]
    fn a_series_has_the_members_that_a_walk_meets() {
        for start in -4..=4 {
            for end in -4..=4 {
                for step in [-5, -3, -2, -1, 1, 2, 3, 5] {
                    for inclusive in [false, true] {
                        let mut walked = Vec::new();
                        let mut at: i64 = start;
                        while (at - end) * step < 0 || (inclusive && at == end) { walked.push(at); at += step; }
                        let count = member_count(start, end, step, inclusive).unwrap();
                        let members: Vec<i64> = (0..count).map(|index| member_at(start, step, index)).collect();
                        assert_eq!(members, walked, "{start} {end} {step} {inclusive}");
                        let series = IntegerSeries::new(start, end, step, inclusive).unwrap();
                        assert_eq!(series.row_count(), walked.len());
                        for (index, expected) in walked.iter().enumerate() {
                            assert_eq!(series.at(index), *expected);
                        }
                    }
                }
            }
        }
        assert_eq!(member_count(1, 5, 0, true), Err(Uncounted::NoStep));
        assert_eq!(member_count(i64::MIN, i64::MAX, 1, true), Err(Uncounted::TooMany));
        assert_eq!(member_count(1, i64::from(i32::MAX), 1, true), Ok(i32::MAX as u32));
        assert_eq!(member_count(i64::MIN, i64::MAX, i64::MAX, true), Ok(3));
        assert_eq!(member_at(i64::MIN, i64::MAX, 2), i64::MAX - 1);
        assert_eq!(member_at(i64::MAX, i64::MIN, 1), -1);
    }
}
