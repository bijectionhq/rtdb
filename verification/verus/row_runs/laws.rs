//! What a view of a page relies on when it looks up what it knows of a row by the run that holds it.

use crate::row_runs::{RowRuns, additional_runs, filled_runs};
use vstd::prelude::*;

verus! {

/// Growth starts exactly at exhaustion, and any smaller request misses the target.
fn minimum_growth(count: usize, capacity: usize, target: usize, proposed: usize)
    requires count <= capacity, capacity < target,
{
    let full = filled_runs(count, capacity);
    if let Some(recorded) = full {
        let ask = additional_runs(count, target);
        assert(recorded == count && recorded + ask == target && ask > 0);
        assert((count + proposed >= target) == (ask <= proposed));
    } else {
        assert(count + 1 <= capacity);
    }
}

/// The first run starts at row zero regardless of how many slots the page reserved.
fn first_run_after_reservation(slots: usize, rows: usize, page: usize, row: usize) -> (out: (usize, usize))
    requires row < rows,
    ensures out == (0usize, row),
{
    let mut runs = RowRuns::with_capacity(slots);
    let _ = runs.push(rows, page);
    runs.place(row)
}

/// No row lies in two runs, so what is kept for a run is kept for each of its rows once.
proof fn one_run_holds_a_row<T>(runs: RowRuns<T>, a: int, b: int, row: int)
    requires runs.well(), runs.holds(a, row), runs.holds(b, row),
    ensures a == b,
{
    if a < b { assert(runs.ends(a) <= runs.ends(b - 1)); }
    if b < a { assert(runs.ends(b) <= runs.ends(a - 1)); }
}

/// The rows of a run that is added are found in it, at the places they were added in.
fn an_added_row_is_found_where_it_was_added<T>(runs: RowRuns<T>, added: usize, item: T, offset: usize) -> (out: (usize, usize))
    requires runs.well(), offset < added, runs.total() + added <= usize::MAX,
    ensures out.0 == runs.size(), out.1 == offset,
{
    let mut runs = runs;
    let ghost before = runs;
    let first = runs.rows();
    let _ = runs.push(added, item);
    let out = runs.place(first + offset);
    proof {
        let last = before.size();
        assert(runs.starts(last) == before.total()) by {
            if last > 0 { assert(runs.ends(last - 1) == before.ends(last - 1)); }
        }
        assert(runs.holds(last, first + offset));
        one_run_holds_a_row(runs, out.0 as int, last, first + offset);
    }
    out
}

/// A run that is added moves no row that was there.
fn an_added_run_moves_no_row<T>(runs: RowRuns<T>, added: usize, item: T, row: usize) -> (out: (usize, usize))
    requires runs.well(), row < runs.total(), runs.total() + added <= usize::MAX,
    ensures runs.holds(out.0 as int, row as int), out.1 == row - runs.starts(out.0 as int),
{
    let mut runs = runs;
    let ghost before = runs;
    let old = runs.place(row);
    let _ = runs.push(added, item);
    let out = runs.place(row);
    proof {
        let at = old.0 as int;
        assert(runs.ends(at) == before.ends(at));
        assert(runs.starts(at) == before.starts(at)) by {
            if at > 0 { assert(runs.ends(at - 1) == before.ends(at - 1)); }
        }
        assert(runs.holds(at, row as int));
        one_run_holds_a_row(runs, out.0 as int, at, row as int);
    }
    out
}

}
