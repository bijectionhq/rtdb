//! What a read over some bounds shows of one version of a row.

use vstd::prelude::*;

use crate::{
    ceiling_step::{cell_window, covers, valid_ceiling}, each_step::led, row_ceiling::{RowCeiling, ends_in, its_cell_tells},
    shown_step::{Asked, all_told, each_shown, each_uncovered, ending, open_end, overlap, tells}, time::TemporalBounds,
    timestamp::Timestamp, valid_coverage::ValidCoverage,
};

verus! {

/// Two accounts that agree on each instant of the version admit the same fragments.
proof fn accounts_that_agree(asked: Asked, one: spec_fn(int) -> i64, other: spec_fn(int) -> i64, items: Seq<TemporalBounds>)
    requires all_told(asked, one, items), forall|at: int| #[trigger] asked.valid_time.holds(at) ==> one(at) == other(at),
    ensures all_told(asked, other, items),
{
    assert forall|i: int| 0 <= i < items.len() implies asked.right(other, #[trigger] items[i]) by {
        assert(asked.right(one, items[i]));
    }
    assert forall|at: int| #[trigger] asked.wants(other, at) implies tells(items, at) by {
        assert(asked.valid_time.holds(at));
        assert(asked.wants(one, at));
    }
}

/// SHOWN-1: a read shows a version over a row's ceiling at each instant until the ceiling says that a newer one took it over. With
/// ROW-EVENTS-4 this is the time that the next newer version of the instant began at.
fn a_version_is_shown_until_its_ceiling<A, E, F: Fn(A, TemporalBounds) -> Result<A, E>>(
    ceiling: &RowCeiling, asked: Asked, start: A, step: F,
) -> (out: Result<A, E>)
    requires
        ceiling.wf(), ceiling.in_cells(), forall|state: A, item: TemporalBounds| #[trigger] call_requires(step, (state, item)),
        asked.valid_time.ends().0 <= asked.valid_time.ends().1,
    ensures out matches Ok(last) ==> exists|items: Seq<TemporalBounds>| #[trigger] led(step, start, last, items)
        && all_told(asked, |at: int| ceiling.ends_at(at as i64), items),
{
    let (bounds, ends) = match ceiling.cells() { Some(cells) => cells, None => { proof { assert(false); } return Ok(start); } };
    let (lower, upper) = (asked.valid_time.lower(), asked.valid_time.upper());
    proof { assert(lower == Timestamp(asked.valid_time.ends().0) && upper == Timestamp(asked.valid_time.ends().1)); }
    let cells = cell_window(bounds, ends, lower, upper);
    let out = each_shown(bounds, ends, cells, asked, start, step);
    proof {
        if out is Ok {
            let last = out->Ok_0;
            let one = ending(bounds@, ends@);
            let other = |at: int| ceiling.ends_at(at as i64);
            let items = choose|items: Seq<TemporalBounds>| #[trigger] led(step, start, last, items) && all_told(asked, one, items);
            assert forall|at: int| #[trigger] asked.valid_time.holds(at) implies one(at) == other(at) by {
                let cell = its_cell_tells(bounds@, ends@, at as i64);
                assert(covers(bounds@, cell, at as i64));
            }
            accounts_that_agree(asked, one, other, items);
        }
    }
    out
}

/// SHOWN-2: each point of valid and system time at which the version was shown, and which the bounds have, lies in one fragment and
/// in no second one. A fragment holds no point at which the version was not shown.
proof fn each_point_is_shown_once(asked: Asked, until: spec_fn(int) -> i64, items: Seq<TemporalBounds>, at: int, time: int)
    requires all_told(asked, until, items),
    ensures
        asked.valid_time.holds(at) && asked.bounds.valid_time.holds(at) && asked.bounds.system_time.holds(time)
            && asked.from.0 <= time < until(at) ==> exists|i: int| 0 <= i < items.len()
                && (#[trigger] items[i]).valid_time.holds(at) && items[i].system_time.holds(time),
        forall|i: int, j: int| 0 <= i < items.len() && 0 <= j < items.len() && (#[trigger] items[i]).valid_time.holds(at)
            && (#[trigger] items[j]).valid_time.holds(at) ==> i == j,
        forall|i: int| 0 <= i < items.len() && (#[trigger] items[i]).valid_time.holds(at) && items[i].system_time.holds(time)
            ==> asked.valid_time.holds(at) && asked.from.0 <= time < until(at),
{
    if asked.valid_time.holds(at) && asked.bounds.valid_time.holds(at) && asked.bounds.system_time.holds(time)
        && asked.from.0 <= time < until(at) {
        assert(overlap((asked.from.0, until(at)), asked.bounds.system_time.ends()));
        assert(asked.wants(until, at));
        let i = choose|i: int| 0 <= i < items.len() && #[trigger] items[i].valid_time.holds(at);
        assert(asked.right(until, items[i]));
    }
    assert forall|i: int| 0 <= i < items.len() && (#[trigger] items[i]).valid_time.holds(at) && items[i].system_time.holds(time)
        implies asked.valid_time.holds(at) && asked.from.0 <= time < until(at) by {
        assert(asked.right(until, items[i]));
    }
    assert forall|i: int, j: int| 0 <= i < items.len() && 0 <= j < items.len() && (#[trigger] items[i]).valid_time.holds(at)
        && (#[trigger] items[j]).valid_time.holds(at) implies i == j by {
        if i < j { assert(!(items[i].valid_time.holds(at) && items[j].valid_time.holds(at))); }
        if j < i { assert(!(items[j].valid_time.holds(at) && items[i].valid_time.holds(at))); }
    }
}

/// SHOWN-3: a clipped fragment stays within the valid time of the bounds.
proof fn a_clipped_fragment_stays_in_the_bounds(asked: Asked, until: spec_fn(int) -> i64, items: Seq<TemporalBounds>, i: int, at: int)
    requires all_told(asked, until, items), asked.clamp, 0 <= i < items.len(), items[i].valid_time.holds(at),
    ensures asked.bounds.valid_time.holds(at),
{
    assert(asked.right(until, items[i]));
}

/// SHOWN-4: at a point of system time the two ways to read want the same instants, if the covered ones are those that a newer
/// version had taken over by then.
proof fn both_ways_want_the_same(asked: Asked, covered: ValidCoverage, until: spec_fn(int) -> i64, at: int)
    requires
        asked.bounds.system_time.ends().0 + 1 == asked.bounds.system_time.ends().1,
        covered.defines(at) == (until(at) <= asked.bounds.system_time.ends().0),
    ensures asked.wants(open_end(covered), at) == asked.wants(until, at),
{
}

/// SHOWN-5: at a point of system time the read shows just the instants that no newer version covers.
fn what_is_covered_is_not_shown<A, E, F: Fn(A, TemporalBounds) -> Result<A, E>>(
    covered: &ValidCoverage, asked: Asked, start: A, step: F,
) -> (out: Result<A, E>)
    requires
        covered.wf(), asked.clamp, forall|state: A, item: TemporalBounds| #[trigger] call_requires(step, (state, item)),
        overlap((asked.from.0, i64::MAX), asked.bounds.system_time.ends()),
    ensures out matches Ok(last) ==> exists|items: Seq<TemporalBounds>| #[trigger] led(step, start, last, items)
        && forall|at: int| #[trigger] tells(items, at)
            == (asked.valid_time.holds(at) && asked.bounds.valid_time.holds(at) && !covered.defines(at)),
{
    let out = each_uncovered(covered, asked, start, step);
    proof {
        if out is Ok {
            let last = out->Ok_0;
            let until = open_end(*covered);
            let items = choose|items: Seq<TemporalBounds>| #[trigger] led(step, start, last, items) && all_told(asked, until, items);
            assert forall|at: int| #[trigger] tells(items, at)
                == (asked.valid_time.holds(at) && asked.bounds.valid_time.holds(at) && !covered.defines(at)) by {
                if tells(items, at) {
                    let i = choose|i: int| 0 <= i < items.len() && #[trigger] items[i].valid_time.holds(at);
                    assert(asked.right(until, items[i]));
                }
                if asked.valid_time.holds(at) && asked.bounds.valid_time.holds(at) && !covered.defines(at) {
                    assert(asked.wants(until, at));
                }
            }
        }
    }
    out
}

}
