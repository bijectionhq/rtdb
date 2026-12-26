//! What a filter over an unnest relies on: the rows that it keeps read what the candidate rows read.

use crate::unnest_runs::{UnnestPiece, UnnestRuns};
use vstd::prelude::*;

verus! {

/// Rows that are kept read as they were given, whether they join the last run or open one.
fn kept_rows_read_as_they_were_given(runs: UnnestRuns, count: usize, piece: UnnestPiece) -> (out: Option<UnnestRuns>)
    requires runs.well(),
    ensures
        out matches Some(later) ==> later.well() && runs.grows(later, count as int, piece),
        out matches Some(later) ==> later.tail() == if runs.continues(piece) { runs.tail() } else { Some(piece) },
        out is None ==> !piece.has_room(count as int) || runs.total() + count > usize::MAX,
{
    let mut later = runs;
    let added = if later.goes_on(piece) { later.lengthen(count, piece) } else { later.push(count, piece) };
    if added { Some(later) } else { None }
}

/// Each of the rows `start..end` in `run` stands in `out`, `first` places behind the start of the run, and reads the same.
spec fn windowed(runs: UnnestRuns, run: int, start: int, end: int, out: UnnestRuns, first: int) -> bool {
    forall|row: int, other: int, at: int| #[trigger] runs.holds(run, row) && #[trigger] out.holds(other, at)
        && start <= row < end && at == row - runs.starts(run) - first ==> out.reads(other, at) == runs.reads(run, row)
}

/// A window on a run has exactly the rows of the run in it, and they read what they read before.
fn a_window_reads_as_its_rows(runs: UnnestRuns, run: usize, start: usize, end: usize) -> (out: UnnestRuns)
    requires runs.well(), run < runs.size(), start <= end,
    ensures out.well(), exists|first: int| #[trigger] windowed(runs, run as int, start as int, end as int, out, first),
{
    let (piece, count) = runs.cut(run, start, end);
    let mut out = UnnestRuns::new();
    let ghost empty = out;
    let _ = out.push(count, piece);
    proof {
        let first = choose|first: int| #[trigger] runs.cuts(run as int, start as int, end as int, first, count as int, piece);
        assert(empty.grows(out, count as int, piece));
        assert(windowed(runs, run as int, start as int, end as int, out, first));
    }
    out
}

/// Elements that are told to be one slice can be lent: the slice has, row by row, the element of each row.
fn lent_elements_are_those_of_the_rows(runs: UnnestRuns, start: usize, end: usize, pages: Ghost<Seq<Seq<int>>>)
    -> (out: Option<(usize, usize)>)
    requires runs.well(),
    ensures out matches Some((source, from)) ==>
        forall|run: int, row: int| start <= row < end && #[trigger] runs.holds(run, row) ==>
            (runs.reads(run, row).1 matches Some((page, element))
                && pages@[page][element] == pages@[source as int][from + (row - start)]),
{
    match runs.elements(start, end) {
        Some((source, elements)) => Some((source, elements.start)),
        None => None,
    }
}

}
