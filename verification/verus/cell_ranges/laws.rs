//! What a copy of nested cells relies on: the ranges that it walks have the cells that it was given.

use crate::cell_ranges::{CellRange, CellRanges, cells_of, gathered};
use vstd::prelude::*;

verus! {

/// Ranges that are added one after another have the cells of all of them, in order, however they were joined.
fn joined_ranges_keep_every_cell(ranges: &[CellRange]) -> (out: Option<CellRanges>)
    ensures out matches Some(all) ==> all.cells() == gathered(ranges@) && all.cells() == gathered(all.ranges()),
{
    let mut all = CellRanges::new();
    let mut at = 0usize;
    proof {
        reveal(gathered);
        assert(ranges@.take(0) =~= Seq::empty());
        assert(all.cells() =~= gathered(ranges@.take(0)));
    }
    while at < ranges.len()
        invariant at <= ranges@.len(), all.well(), all.cells() == gathered(ranges@.take(at as int)),
        decreases ranges@.len() - at,
    {
        if !all.push(ranges[at]) { return None; }
        proof {
            reveal(gathered);
            let more = ranges@.take(at + 1);
            assert(more.drop_last() =~= ranges@.take(at as int));
            assert(more.last() == ranges@[at as int]);
            assert(gathered(more) == gathered(ranges@.take(at as int)) + cells_of(ranges@[at as int]));
        }
        at += 1;
    }
    proof { assert(ranges@.take(at as int) =~= ranges@); }
    Some(all)
}

/// A list without elements adds no cell, so the offset behind it is the one before it.
fn an_empty_range_adds_no_cell(ranges: CellRanges, source: usize, start: usize) -> (out: (usize, usize))
    requires ranges.well(),
    ensures out.0 == out.1,
{
    let mut ranges = ranges;
    let before = ranges.len();
    let _ = ranges.push(CellRange::Source { source, start, end: start });
    proof { assert(cells_of(CellRange::Source { source, start, end: start }).len() == 0); }
    (before, ranges.len())
}

}
