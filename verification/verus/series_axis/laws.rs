// What the series operators say about one series, over their contracts.

use crate::series_axis::*;
use vstd::prelude::*;

verus! {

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
