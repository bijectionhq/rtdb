//! Composition laws for the decisions used by the five production callers.

use crate::{selected_move_step, untaken_jobs_step};
use vstd::prelude::*;

verus! {

/// A head selects at most one move.
proof fn a_head_selects_at_most_one_move<B>(control: Option<(u128, B)>, one: u128, other: u128)
    requires
        selected_move_step::names(control, one),
        selected_move_step::names(control, other),
    ensures one == other,
{
}



/// The series of a counter and its count stand at one index, so no count is exported under the name of another kind.
proof fn a_count_stands_beside_its_kind<K, V>(rows: Seq<(K, V)>, at: int)
    requires 0 <= at < rows.len(),
    ensures
        untaken_jobs_step::firsts(rows).len() == untaken_jobs_step::seconds(rows).len(),
        (untaken_jobs_step::firsts(rows)[at], untaken_jobs_step::seconds(rows)[at]) == rows[at],
{
}

}
