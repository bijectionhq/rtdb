//! Which part of one version a read over some bounds shows, and that it shows each part once.
//!
//! A version holds an instant of valid time from the system time that it began at until a newer version of the row took the
//! instant over. A read gives that part as fragments: spans of valid time, each with one span of system time. [`each_shown`] takes
//! them from the ceiling of the row, and [`each_uncovered`] from the instants that newer versions cover at a point of system time.
//! Both hand each fragment to one step. [`Asked`] says which instants a read wants, and [`all_told`] that the fragments
//! show each of these once and nothing else.
//!
//! Verus area `shown_fragments`.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{time::EventOp, valid_coverage::ValidCoverage};
use rtdb_value::{time::{Interval, TemporalBounds}, timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ceiling_step::cell_in;
#[cfg(verus_keep_ghost)]
use super::{ceiling_step::{covers, disjoint_cells, increasing, meets, valid_ceiling}, row_ceiling::{ends_in, its_cell_tells}};
#[cfg(verus_keep_ghost)]
use crate::each_step::{led, nothing_led, one_more_step};

/// What a read shows of a version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ResolvedImage {
    Value,
    Absent,
    Erased,
}

/// A version of a row, and what a read asks of it.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Asked {
    /// The valid time that the version holds.
    pub(super) valid_time: Interval,
    /// The system time that the version began at.
    pub(super) from: Timestamp,
    pub(super) bounds: TemporalBounds,
    /// Whether a fragment ends where the valid time of the bounds does. Its system time is never clipped.
    pub(super) clamp: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Some time lies in both.
pub(super) open spec fn overlap(a: (i64, i64), b: (i64, i64)) -> bool { a.0 < a.1 && b.0 < b.1 && a.0 < b.1 && b.0 < a.1 }

impl Asked {
    /// The read wants the instant: the version holds it, the bounds have it, and the version was shown there at some system time
    /// of the bounds. `until` says when each instant stopped being shown.
    pub(super) open spec fn wants(self, until: spec_fn(int) -> i64, at: int) -> bool {
        &&& self.valid_time.holds(at) && self.bounds.valid_time.holds(at)
        &&& overlap((self.from.0, until(at)), self.bounds.system_time.ends())
    }

    /// The fragment meets the bounds, and tells of each instant that it holds from when until when the version was shown there.
    pub(super) open spec fn right(self, until: spec_fn(int) -> i64, item: TemporalBounds) -> bool {
        &&& item.system_time.ends().0 == self.from.0
        &&& overlap(item.system_time.ends(), self.bounds.system_time.ends())
        &&& overlap(item.valid_time.ends(), self.bounds.valid_time.ends())
        &&& forall|at: int| #[trigger] item.valid_time.holds(at) ==> self.valid_time.holds(at) && until(at) == item.system_time.ends().1
            && (self.clamp ==> self.bounds.valid_time.holds(at))
    }

    /// `found` is what the read shows of the instants from `lower` up to `upper`, which all stopped being shown at `end`.
    pub(super) open spec fn piece_of(self, lower: i64, upper: i64, end: i64, found: Option<TemporalBounds>) -> bool {
        &&& found is Some <==> overlap((lower, upper), self.bounds.valid_time.ends())
            && overlap((self.from.0, end), self.bounds.system_time.ends())
        &&& found matches Some(item) ==> {
            &&& item.system_time.ends() == (self.from.0, end)
            &&& overlap(item.valid_time.ends(), self.bounds.valid_time.ends())
            &&& forall|at: int| #[trigger] item.valid_time.holds(at)
                <==> lower <= at < upper && (self.clamp ==> self.bounds.valid_time.holds(at))
        }
    }

    /// The fragments are right, no instant is in two, and each instant below `upto` that the read wants is in one.
    pub(super) open spec fn told_below(self, until: spec_fn(int) -> i64, items: Seq<TemporalBounds>, upto: int) -> bool {
        &&& forall|i: int| 0 <= i < items.len() ==> self.right(until, #[trigger] items[i])
        &&& forall|i: int, at: int| 0 <= i < items.len() && #[trigger] items[i].valid_time.holds(at) ==> at < upto
        &&& apart(items)
        &&& forall|at: int| at < upto && #[trigger] self.wants(until, at) ==> tells(items, at)
    }
}

/// One of the fragments holds the instant.
pub(super) open spec fn tells(items: Seq<TemporalBounds>, at: int) -> bool {
    exists|i: int| 0 <= i < items.len() && #[trigger] items[i].valid_time.holds(at)
}

/// No instant is in two fragments.
pub(super) open spec fn apart(items: Seq<TemporalBounds>) -> bool {
    forall|i: int, j: int, at: int| #![trigger items[i].valid_time.holds(at), items[j].valid_time.holds(at)]
        0 <= i < j < items.len() ==> !(items[i].valid_time.holds(at) && items[j].valid_time.holds(at))
}

/// The fragments are all that the read shows of the version: each instant that it wants once, none that it does not, and each with
/// the time that it was shown for.
pub(super) open spec fn all_told(asked: Asked, until: spec_fn(int) -> i64, items: Seq<TemporalBounds>) -> bool {
    &&& forall|i: int| 0 <= i < items.len() ==> asked.right(until, #[trigger] items[i])
    &&& apart(items)
    &&& forall|at: int| #[trigger] asked.wants(until, at) ==> tells(items, at)
}

/// When an instant stopped being shown, as the cells of a ceiling say.
pub(super) open spec fn ending(valid_times: Seq<Timestamp>, ceilings: Seq<Timestamp>) -> spec_fn(int) -> i64 {
    |at: int| ends_in(valid_times, ceilings, at as i64)
}

/// The same at a point of system time: an instant that a newer version covers was not shown at all.
pub(super) open spec fn open_end(covered: ValidCoverage) -> spec_fn(int) -> i64 {
    |at: int| if covered.defines(at) { i64::MIN } else { i64::MAX }
}

/// The fragments handed to `step` from `start` to `last` are all that `asked` wants.
pub(super) open spec fn showed<A, E, F: Fn(A, TemporalBounds) -> Result<A, E>>(
    step: F, start: A, last: A, asked: Asked, until: spec_fn(int) -> i64,
) -> bool {
    exists|items: Seq<TemporalBounds>| #[trigger] led(step, start, last, items) && all_told(asked, until, items)
}

/// The cells from the first through the last are those that the span meets.
pub(super) open spec fn window(valid_times: Seq<Timestamp>, ceilings: Seq<Timestamp>, span: (i64, i64), cells: (usize, usize)) -> bool {
    &&& cells.0 <= cells.1 < ceilings.len()
    &&& span.0 < span.1 ==> forall|cell: int| 0 <= cell < ceilings.len() ==>
        (cells.0 <= cell <= cells.1) == #[trigger] meets(valid_times, cell, Timestamp(span.0), Timestamp(span.1))
}

/// The parts of the span in its cells follow each other without a gap, from its start through its end.
proof fn cells_follow(valid_times: Seq<Timestamp>, ceilings: Seq<Timestamp>, span: (i64, i64), cells: (usize, usize), cell: int)
    requires valid_ceiling(valid_times, ceilings), window(valid_times, ceilings, span, cells), span.0 < span.1, cells.0 <= cell <= cells.1,
    ensures
        valid_times[cell].0 < span.1, span.0 < valid_times[cell + 1].0,
        cell == cells.0 ==> valid_times[cell].0 <= span.0, cell > cells.0 ==> span.0 <= valid_times[cell].0,
        cell == cells.1 ==> span.1 <= valid_times[cell + 1].0, cell < cells.1 ==> valid_times[cell + 1].0 <= span.1,
{
    let (lower, upper) = (Timestamp(span.0), Timestamp(span.1));
    assert(increasing(valid_times));
    assert(meets(valid_times, cell, lower, upper));
    if cell > 0 { assert(meets(valid_times, cell - 1, lower, upper) == (cells.0 <= cell - 1)); }
    if cell + 1 < ceilings.len() { assert(meets(valid_times, cell + 1, lower, upper) == (cell + 1 <= cells.1)); }
}

/// Every instant of a cell stopped being shown when the cell says.
proof fn a_cell_has_one_end(valid_times: Seq<Timestamp>, ceilings: Seq<Timestamp>, cell: int)
    requires valid_ceiling(valid_times, ceilings), 0 <= cell < ceilings.len(),
    ensures forall|at: int| valid_times[cell].0 <= at < valid_times[cell + 1].0
        ==> #[trigger] ending(valid_times, ceilings)(at) == ceilings[cell].0,
{
    assert forall|at: int| valid_times[cell].0 <= at < valid_times[cell + 1].0
        implies #[trigger] ending(valid_times, ceilings)(at) == ceilings[cell].0 by {
        let last = valid_times.len() - 1;
        if cell + 1 < last { assert(valid_times[cell + 1].0 < valid_times[last].0); }
        let point = at as i64;
        let told = its_cell_tells(valid_times, ceilings, point);
        assert(covers(valid_times, cell, point));
        disjoint_cells(valid_times, cell, told, point);
    }
}

pub(super) open spec fn with(items: Seq<TemporalBounds>, found: Option<TemporalBounds>) -> Seq<TemporalBounds> {
    match found { Some(item) => items.push(item), None => items }
}

/// What was told below `upto` and the next piece tell all below the end of the piece, if the read wants nothing between them.
proof fn one_more_piece(
    asked: Asked, until: spec_fn(int) -> i64, items: Seq<TemporalBounds>, upto: int,
    lower: i64, upper: i64, end: i64, found: Option<TemporalBounds>,
)
    requires
        asked.told_below(until, items, upto), upto <= lower <= upper, asked.piece_of(lower, upper, end, found),
        forall|at: int| upto <= at < lower ==> !#[trigger] asked.wants(until, at),
        forall|at: int| lower <= at < upper ==> #[trigger] until(at) == end,
        forall|at: int| lower <= at < upper ==> #[trigger] asked.valid_time.holds(at),
    ensures asked.told_below(until, with(items, found), upper as int),
{
    let now = with(items, found);
    assert forall|i: int| 0 <= i < now.len() implies asked.right(until, #[trigger] now[i]) by {
        if i < items.len() {
            assert(now[i] == items[i]);
        } else {
            assert forall|at: int| #[trigger] now[i].valid_time.holds(at) implies asked.valid_time.holds(at)
                && until(at) == now[i].system_time.ends().1 && (asked.clamp ==> asked.bounds.valid_time.holds(at)) by {
                assert(until(at) == end);
            }
        }
    }
    assert forall|i: int, at: int| 0 <= i < now.len() && #[trigger] now[i].valid_time.holds(at) implies at < upper by {
        if i < items.len() { assert(now[i] == items[i]); assert(items[i].valid_time.holds(at)); }
    }
    assert forall|i: int, j: int, at: int| #![trigger now[i].valid_time.holds(at), now[j].valid_time.holds(at)]
        0 <= i < j < now.len() implies !(now[i].valid_time.holds(at) && now[j].valid_time.holds(at)) by {
        assert(now[i] == items[i]);
        if j < items.len() { assert(now[j] == items[j]); }
        if now[i].valid_time.holds(at) { assert(items[i].valid_time.holds(at)); }
    }
    assert forall|at: int| at < upper && #[trigger] asked.wants(until, at) implies tells(now, at) by {
        if at < upto {
            let i = choose|i: int| 0 <= i < items.len() && #[trigger] items[i].valid_time.holds(at);
            assert(now[i] == items[i]);
            assert(now[i].valid_time.holds(at));
        } else {
            assert(lower <= at);
            assert(until(at) == end);
            assert(found is Some);
            assert(now[items.len() as int].valid_time.holds(at));
        }
    }
}

}

/// What a winning event shows. An erase shows nothing of itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> op is Erase,
    out matches Some(image) ==> {
        &&& image is Value <==> op is Put
        &&& image is Absent <==> op is Delete
        &&& image is Erased <==> op is Redacted
    },
))]
pub(super) fn image_of(op: EventOp) -> Option<ResolvedImage> {
    match op {
        EventOp::Put => Some(ResolvedImage::Value),
        EventOp::Delete => Some(ResolvedImage::Absent),
        EventOp::Redacted => Some(ResolvedImage::Erased),
        EventOp::Erase => None,
    }
}

/// What the read shows of the instants from `lower` up to `upper`, which all stopped being shown at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures asked.piece_of(lower.0, upper.0, end.0, out)))]
fn piece(asked: Asked, lower: Timestamp, upper: Timestamp, end: Timestamp) -> Option<TemporalBounds> {
    if asked.from.0 >= end.0 { return None; }
    let valid_time = match Interval::ascending(lower, upper) { Some(span) => span, None => return None };
    let system_time = match Interval::ascending(asked.from, end) { Some(span) => span, None => return None };
    let found = asked.bounds.admit_fragment(TemporalBounds { valid_time, system_time }, asked.clamp);
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(item) = found {
            let wanted = asked.bounds.valid_time.ends();
            let first = if lower.0 > wanted.0 { lower.0 as int } else { wanted.0 as int };
            assert(valid_time.holds(first) && asked.bounds.valid_time.holds(first));
            assert(item.valid_time.holds(first));
            assert forall|at: int| #[trigger] item.valid_time.holds(at)
                <==> lower.0 <= at < upper.0 && (asked.clamp ==> asked.bounds.valid_time.holds(at)) by {
                assert(valid_time.holds(at) == (lower.0 <= at < upper.0));
            }
        }
    }
    found
}

/// Hands `step` each fragment of the version that the read shows, ascending. `cells` are the cells of the ceiling that the version
/// meets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        valid_ceiling(valid_times@, ceilings@), window(valid_times@, ceilings@, asked.valid_time.ends(), cells),
        forall|state: A, item: TemporalBounds| #[trigger] call_requires(step, (state, item)),
    ensures
        out matches Ok(last) ==> showed(step, start, last, asked, ending(valid_times@, ceilings@)),
        out matches Err(refused) ==> exists|state: A, item: TemporalBounds| #[trigger] call_ensures(step, (state, item), Err::<A, E>(refused)),
))]
pub(super) fn each_shown<A, E, F: Fn(A, TemporalBounds) -> Result<A, E>>(
    valid_times: &[Timestamp], ceilings: &[Timestamp], cells: (usize, usize), asked: Asked, start: A, step: F,
) -> Result<A, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost until = ending(valid_times@, ceilings@);
        let ghost span = asked.valid_time.ends();
        let ghost first = start;
        let ghost mut items: Seq<TemporalBounds> = Seq::empty();
    }
    #[cfg(verus_keep_ghost)]
    proof! { nothing_led::<A, TemporalBounds, E, F>(step, first); }
    let (lower, upper) = (asked.valid_time.lower(), asked.valid_time.upper());
    if lower.0 >= upper.0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all_told(asked, ending(valid_times@, ceilings@), items));
            assert(led(step, start, start, items));
        }
        return Ok(start);
    }
    let mut state = start;
    let mut cell = cells.0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first == start,
            cells.0 <= cell <= cells.1, cells.1 < ceilings@.len(), valid_ceiling(valid_times@, ceilings@),
            window(valid_times@, ceilings@, span, cells),
            span == asked.valid_time.ends(), lower.0 == span.0, upper.0 == span.1, span.0 < span.1,
            until == ending(valid_times@, ceilings@),
            forall|state: A, item: TemporalBounds| #[trigger] call_requires(step, (state, item)),
            led(step, first, state, items),
            asked.told_below(until, items, if cell == cells.0 { span.0 as int } else { valid_times@[cell as int].0 as int }),
        decreases cells.1 - cell,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof! {
            cells_follow(valid_times@, ceilings@, span, cells, cell as int);
            a_cell_has_one_end(valid_times@, ceilings@, cell as int);
        }
        let (from, to, end) = cell_in(valid_times, ceilings, cell, (lower, upper));
        let found = piece(asked, from, to, end);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = state; let ghost told = items; }
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_piece(asked, until, told, from.0 as int, from.0, to.0, end.0, found);
            items = with(told, found);
        }
        if let Some(item) = found {
            state = match step(state, item) {
                Ok(next) => next,
                Err(refused) => return Err(refused),
            };
            #[cfg(verus_keep_ghost)]
            proof! { one_more_step(step, first, was, state, told, item); }
        }
        if cell == cells.1 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(to.0 == span.1);
                assert forall|at: int| #[trigger] asked.wants(until, at) implies tells(items, at) by { assert(asked.valid_time.holds(at)); }
                assert(all_told(asked, ending(valid_times@, ceilings@), items));
                assert(led(step, start, state, items));
            }
            return Ok(state);
        }
        cell += 1;
    }
}

/// Hands `step` each fragment of the version that no newer version covers, ascending. The read is at a point of system time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires covered.wf(), forall|state: A, item: TemporalBounds| #[trigger] call_requires(step, (state, item)),
    ensures
        out matches Ok(last) ==> showed(step, start, last, asked, open_end(*covered)),
        out matches Err(refused) ==> exists|state: A, item: TemporalBounds| #[trigger] call_ensures(step, (state, item), Err::<A, E>(refused)),
))]
pub(super) fn each_uncovered<A, E, F: Fn(A, TemporalBounds) -> Result<A, E>>(
    covered: &ValidCoverage, asked: Asked, start: A, step: F,
) -> Result<A, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost until = open_end(*covered);
        let ghost span = asked.valid_time.ends();
        let ghost first = start;
        let ghost mut items: Seq<TemporalBounds> = Seq::empty();
    }
    #[cfg(verus_keep_ghost)]
    proof! { nothing_led::<A, TemporalBounds, E, F>(step, first); }
    let (lower, upper) = (asked.valid_time.lower().0, asked.valid_time.upper().0);
    let mut state = start;
    let mut from = lower;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first == start,
            covered.wf(), span == asked.valid_time.ends(), lower == span.0, upper == span.1, lower <= from, from <= upper || from == lower,
            until == open_end(*covered),
            forall|state: A, item: TemporalBounds| #[trigger] call_requires(step, (state, item)),
            led(step, first, state, items), asked.told_below(until, items, from as int),
        decreases upper - from,
    ))]
    loop {
        let (begins, ends) = match covered.first_uncovered(from, upper) {
            Some(part) => part,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|at: int| #[trigger] asked.wants(until, at) implies tells(items, at) by {
                        assert(asked.valid_time.holds(at));
                        if at >= from { assert(covered.defines(at)); assert(until(at) == i64::MIN); }
                    }
                    assert(all_told(asked, open_end(*covered), items));
                    assert(led(step, start, state, items));
                }
                return Ok(state);
            }
        };
        let found = piece(asked, Timestamp(begins), Timestamp(ends), Timestamp(i64::MAX));
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = state; let ghost told = items; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| from <= at < begins implies !#[trigger] asked.wants(until, at) by {
                assert(covered.defines(at));
                assert(until(at) == i64::MIN);
            }
            assert forall|at: int| begins <= at < ends implies #[trigger] until(at) == i64::MAX by { assert(!covered.defines(at)); }
            one_more_piece(asked, until, told, from as int, begins, ends, i64::MAX, found);
            items = with(told, found);
        }
        if let Some(item) = found {
            state = match step(state, item) {
                Ok(next) => next,
                Err(refused) => return Err(refused),
            };
            #[cfg(verus_keep_ghost)]
            proof! { one_more_step(step, first, was, state, told, item); }
        }
        from = ends;
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn span(lower: i64, upper: i64) -> Interval { Interval::from_micros(lower, upper).unwrap() }

    fn asked(clamp: bool) -> Asked {
        let bounds = TemporalBounds { valid_time: span(5, 25), system_time: span(40, 60) };
        Asked { valid_time: span(0, 40), from: Timestamp(10), bounds, clamp }
    }

    fn listed(mut seen: Vec<TemporalBounds>, item: TemporalBounds) -> Result<Vec<TemporalBounds>, ()> {
        seen.push(item);
        Ok(seen)
    }

    #[test]
    fn a_version_is_shown_in_each_cell_until_the_cell_ends() {
        let times = |all: &[i64]| all.iter().copied().map(Timestamp).collect::<Vec<_>>();
        // From 10 up to 15 the version ended before the bounds begin, and from 15 up to 20 before it began itself.
        let (valid, ends) = (times(&[i64::MIN, 10, 15, 20, i64::MAX]), times(&[50, 30, 10, i64::MAX]));
        let told = |clamp| each_shown(&valid, &ends, (0, 3), asked(clamp), Vec::new(), listed);
        let fragment = |valid_time, until| TemporalBounds { valid_time, system_time: span(10, until) };
        assert_eq!(told(true), Ok(vec![fragment(span(5, 10), 50), fragment(span(20, 25), i64::MAX)]));
        assert_eq!(told(false), Ok(vec![fragment(span(0, 10), 50), fragment(span(20, 40), i64::MAX)]));
    }

    #[test]
    fn what_newer_versions_cover_is_not_shown() {
        let mut covered = ValidCoverage::new();
        covered.cover(10, 20);
        let told = each_uncovered(&covered, asked(true), Vec::new(), listed).unwrap();
        assert_eq!(told.iter().map(|item| item.valid_time).collect::<Vec<_>>(), [span(5, 10), span(20, 25)]);
        covered.cover(-5, 50);
        assert_eq!(each_uncovered(&covered, asked(true), Vec::new(), listed), Ok(Vec::new()));
    }
}
