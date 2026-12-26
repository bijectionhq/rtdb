//! What a read of one point answers from the versions of a row, newest first.

use crate::cell_step::{Cell, Met, hides_older, shown_slice};
use crate::steps::contains;
use crate::time::EventOp;
use vstd::prelude::*;

verus! {

/// POINT-CELL-1: the slice that a version shows has the point, lies in the version, and holds no instant of a newer version.
fn a_shown_slice_meets_no_newer_version(
    point: i64, cap: i64, newer: EventOp, newer_from: i64, newer_valid: (i64, i64), from: i64, valid: (i64, i64),
)
    requires point < i64::MAX, newer_from < cap,
{
    let mut cell = Cell::around(point);
    if let Met::Next = cell.meet(newer, newer_from, cap, newer_valid) {
        let ghost before = cell;
        if let Met::Shown(part) = cell.meet(EventOp::Put, from, cap, valid) {
            assert(contains(part, point) && contains(valid, point));
            assert forall|at: i64| #[trigger] contains(part, at) implies !contains(newer_valid, at) by { assert(before.free(at)); }
        }
    }
}

/// POINT-CELL-2: once a version hides what is older from every read of a point, no older version answers for the point.
fn a_version_that_hides_the_older_ones_answers(op: EventOp, from: i64, valid: (i64, i64), at: i64, point: i64)
    requires at < i64::MAX, point < i64::MAX,
{
    if hides_older(op, from, valid, at, (point, point + 1)) {
        let mut cell = Cell::around(point);
        let met = cell.meet(op, from, at + 1, valid);
        assert(!(met is Next));
    }
}

/// POINT-CELL-3: switching rows drops every old breakpoint, and clamping preserves exactly the requested chronon.
fn a_new_row_answers_without_previous_breakpoints(initial: Cell, point: i64, clamp: bool, from: i64, valid: (i64, i64))
    requires initial.wf(), initial.at() == point, from < i64::MAX, contains(valid, point),
{
    let mut cell = initial;
    cell.begin_version(false);
    let ghost before = cell;
    let met = cell.meet(EventOp::Put, from, i64::MAX, valid);
    assert(met is Shown);
    if let Met::Shown(part) = met {
        let answer = shown_slice(clamp, (point, point + 1), part);
        assert(contains(answer, point));
        assert forall|at: i64| #[trigger] contains(answer, at) == (contains(valid, at) && (!clamp || at == point)) by {
            assert(before.free(at) == (at < i64::MAX));
            assert(contains(part, at) == contains(valid, at));
        }
    }
}

}
