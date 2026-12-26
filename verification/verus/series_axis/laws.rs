// What the series operators say about one series, over their contracts.

use crate::series_axis::*;
use vstd::prelude::*;

verus! {

/// Every planned grid is also admissible as an explicit list of readings.
fn planned_is_listed(from: i64, to: i64, every: i64, origin: i64) {
    if let Ok((first, count)) = grid_plan(from, to, every, origin) {
        let times = grid_times(first, every, count);
        let verdict = listed_grid(times.as_slice());
        assert(times@[count - 1] < to);
        assert(verdict == Listed::Ready);
    }
}

/// Every emitted index has a slot in each admitted column, even in a clipped frame.
fn clipped_column(at: i64, samples: usize, spacing: &Spacing, entries: usize, from: i64, to: i64, next: i64, i: usize) {
    if frame_size_valid(samples) && column_aligned(entries, samples) {
        if let Ok(()) = place(at, samples, spacing) {
            let (start, end) = frame_bounds(at, samples, spacing, from, to, next);
            assert(start <= i < end ==> i < entries);
        }
    }
}

/// Panes of one range follow each other: the start of a later pane is not before the end of an earlier one.
proof fn panes_follow(cut: Cut, a: int, b: int)
    requires cut.made(), 0 <= a < b < cut.panes(),
    ensures cut.at(a + 1) <= cut.at(b),
{
    if let Cut::Even { every, .. } = cut {
        assert(every * (a + 1) <= every * b) by (nonlinear_arith) requires every > 0, a + 1 <= b;
    }
}

/// SERIES-AXIS-1: a sample is in one pane at most, so no window counts it twice.
proof fn a_sample_has_one_pane(cut: Cut, a: int, b: int, at: int)
    requires cut.made(), cut.holds(a, at), cut.holds(b, at),
    ensures a == b,
{
    if a < b { panes_follow(cut, a, b); }
    if b < a { panes_follow(cut, b, a); }
}

/// SERIES-AXIS-2: the samples of a frame in `[from, to)` are those between two counts, each at a later instant.
fn a_range_of_a_frame(at: i64, samples: usize, spacing: &Spacing, from: i64, to: i64) -> (out: (usize, usize))
    requires framed(at, samples, *spacing),
    ensures forall|i: int| 0 <= i < samples ==> (out.0 <= i < out.1) == (from <= at + #[trigger] offset_of(*spacing, i) < to),
{
    (before(at, samples, spacing, from), before(at, samples, spacing, to))
}

/// Each accepted grid supplies the endpoint premise of support, including a singleton.
fn listed_endpoints(times: &[i64], gap: i64, method: Method)
    requires gap > 0,
{
    if let Listed::Ready = listed_grid(times) {
        let first = times[0];
        let last = times[times.len() - 1];
        proof {
            if times.len() > 1 {
                assert(times@[0] < times@[times@.len() - 1]);
            }
        }
        let _range = support(method, gap, first, last);
    }
}

/// SERIES-AXIS-3: a caller that selects the samples of the support alone gets every reading as from all samples.
fn the_support_is_enough(method: Method, gap: i64, first: i64, last: i64, at: i64, below: Option<i64>, next: Option<i64>)
    requires
        gap > 0, first <= at <= last < i64::MAX, below is Some ==> below->0 < at, next is Some ==> at <= next->0 < i64::MAX,
{
    let range = support(method, gap, first, last);
    let said = basis(method, gap, at, below, next);
    assert(said == decided(method, gap, at, kept(range, below), kept(range, next)));
}

}
