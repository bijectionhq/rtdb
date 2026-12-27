//! Composition laws for windows, operator types, fork ends and the rows of an owner.

use crate::{adapter_changes_w33_step as feed, finish_step as window, lapse_w33_step as fork};
use vstd::prelude::*;

verus! {

/// A walk over the runs of a partition gets nearer to its end with each run, and never passes it.
proof fn a_walk_over_runs_ends(rows: int, start: int, differs: Option<usize>)
    requires 0 <= start < rows,
    ensures 0 <= rows - window::run_stop(rows, start, differs) < rows - start,
{
}

/// A run ends before the end of its rows only at a row that differs.
proof fn a_run_ends_early_only_at_another_value(rows: int, start: int, differs: Option<usize>)
    requires window::run_stop(rows, start, differs) < rows,
    ensures differs is Some, window::run_stop(rows, start, differs) == start + 1 + differs->0,
{
}

/// Where nothing is known of the operands, only an operator that asks nothing of them has a type.
proof fn an_unknown_type_meets_only_an_open_demand(demand: window::Demand)
    requires window::met(demand, false, false, false, false),
    ensures demand is Nothing, window::given(demand) is Truth,
{
}

/// The end of a reservation in microseconds keeps the order of the ends in milliseconds.
proof fn reservations_end_in_order(one: int, other: int)
    requires one <= other,
    ensures fork::nearest(one * 1000) <= fork::nearest(other * 1000),
{
}

/// Which rows of a table an owner of all of it holds.
proof fn an_owner_of_all_holds_each_row(held: bool)
    ensures feed::owned(None), feed::owned(Some(held)) == held,
{
}

}
