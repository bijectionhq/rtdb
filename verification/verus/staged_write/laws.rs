//! What a write keeps when it is staged and when it moves to a later position.

use crate::placing_step::{Placing, placing};
use crate::rebind_step::{Beside, NOTHING, loses_nothing, stands_at};
use vstd::prelude::*;

verus! {

/// A write that is rebuilt from its tables alone carried nothing else: no erase, no table and no index edit goes missing.
fn a_rebuilt_write_is_whole(carried: Beside) -> (out: bool)
    ensures out ==> !carried.erased_series && !carried.sql_tables && !carried.renewed && !carried.index_changes
        && !carried.labels && !carried.index && !carried.automatic_expiries,
{
    loses_nothing(carried, NOTHING)
}

/// Two events that a rebind numbers by their places had different ordinals before, in the same order.
fn the_order_of_events_stays(first: Option<u64>, second: Option<u64>, at: u64, later: u64) -> (out: bool)
    requires at < later,
    ensures out ==> first is Some && second is Some && first->0 < second->0,
{
    let one = stands_at(first, at);
    let other = stands_at(second, later);
    one && other
}

/// A second declaration never moves a table that the first one placed.
fn a_placed_table_never_moves(same: bool, home: bool) -> (out: Placing)
    ensures !(out is Place),
{
    placing(same, false, home)
}

}
