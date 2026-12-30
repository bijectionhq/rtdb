//! The cut of a page's rows into neighbouring ranges, one for each piece of parallel work.
//!
//! How long a range is, is a guess about speed. [`tiles`] takes any length and leaves out no row and repeats none.
//! `verification/verus/row_tiles` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `ranges` stand one behind the other and hold exactly the rows before `end`. Each starts at a multiple of `step`, and
/// none is empty or longer than `step`.
pub open spec fn tiled(ranges: Seq<Range<usize>>, step: int, end: int) -> bool {
    &&& ranges.len() == 0 ==> end == 0
    &&& ranges.len() > 0 ==> ranges[0].start == 0 && ranges.last().end == end
    &&& forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).start == i * step
        && ranges[i].start < ranges[i].end <= ranges[i].start + step
    &&& forall|i: int| 0 < i < ranges.len() ==> ranges[i - 1].end == (#[trigger] ranges[i]).start
}

/// Each row before `end` stands in one range.
pub proof fn a_row_has_one_tile(ranges: Seq<Range<usize>>, step: int, end: int, row: int)
    requires tiled(ranges, step, end), 0 <= row < end,
    ensures
        exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).start <= row < ranges[i].end,
        forall|i: int, j: int| 0 <= i < ranges.len() && 0 <= j < ranges.len()
            && (#[trigger] ranges[i]).start <= row < ranges[i].end && (#[trigger] ranges[j]).start <= row < ranges[j].end
            ==> i == j,
    decreases ranges.len(),
{
    let last = ranges.len() - 1;
    if row < ranges[last].start {
        let fewer = ranges.drop_last();
        assert(ranges[last - 1].end == ranges[last].start);
        assert(tiled(fewer, step, ranges[last].start as int)) by {
            assert forall|i: int| 0 <= i < fewer.len() implies fewer[i] == ranges[i] by {}
        }
        a_row_has_one_tile(fewer, step, ranges[last].start as int, row);
        let at = choose|i: int| 0 <= i < fewer.len() && (#[trigger] fewer[i]).start <= row < fewer[i].end;
        assert(ranges[at].start <= row < ranges[at].end);
    } else {
        assert(ranges[last].start <= row < ranges[last].end);
    }
    assert forall|i: int, j: int| 0 <= i < ranges.len() && 0 <= j < ranges.len()
        && (#[trigger] ranges[i]).start <= row < ranges[i].end && (#[trigger] ranges[j]).start <= row < ranges[j].end
        implies i == j by {
        if i < j { starts_after(ranges, step, end, i, j); }
        if j < i { starts_after(ranges, step, end, j, i); }
    }
}

proof fn starts_after(ranges: Seq<Range<usize>>, step: int, end: int, before: int, after: int)
    requires tiled(ranges, step, end), 0 <= before < after < ranges.len(),
    ensures ranges[before].end <= ranges[after].start,
    decreases after - before,
{
    assert(ranges[after - 1].end == ranges[after].start);
    if before < after - 1 {
        starts_after(ranges, step, end, before, after - 1);
        assert(ranges[after - 1].start < ranges[after - 1].end);
    }
}

}

/// Cuts the rows before `end` into ranges of `step` rows. The last one holds what is left.
#[cfg_attr(verus_keep_ghost, verus_spec(ranges =>
    requires step > 0,
    ensures tiled(ranges@, step as int, end as int),
))]
pub fn tiles(end: usize, step: usize) -> Vec<Range<usize>> {
    let mut ranges: Vec<Range<usize>> = Vec::with_capacity((end / step).saturating_add(1));
    let mut start = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            step > 0, start <= end, tiled(ranges@, step as int, start as int),
            start < end ==> start == ranges@.len() * step,
        decreases end - start,
    ))]
    while start < end {
        let stop = if end - start > step { start + step } else { end };
        #[cfg(verus_keep_ghost)]
        proof! {
            let count = ranges@.len() as int;
            assert((count + 1) * step == count * step + step) by (nonlinear_arith);
        }
        ranges.push(start..stop);
        start = stop;
    }
    ranges
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn tiles_hold_every_row_once_in_order() {
        for (end, step, expected) in [
            (0, 5, vec![]), (3, 5, vec![0..3]), (5, 5, vec![0..5]), (11, 5, vec![0..5, 5..10, 10..11]),
            (2, 1, vec![0..1, 1..2]), (7, usize::MAX, vec![0..7]),
        ] {
            assert_eq!(tiles(end, step), expected, "{end} rows by {step}");
        }
    }
}
