//! What a write keeps when it is staged and when it moves to a later position.

use crate::placing_step::{Placing, placing};
use crate::rebind_step::{Beside, NOTHING, loses_nothing, stands_at};
use crate::slab_step::{cell_end, padding};
use vstd::prelude::*;

verus! {

/// A column starting at a word boundary uses no padding.
/// Otherwise it starts at the very next word.
fn alignment_skips_no_word(bytes: usize) -> (out: usize)
    ensures
        (bytes + out) % 8 == 0,
        bytes + out <= bytes + 7,
        bytes % 8 == 0 ==> out == 0,
        bytes % 8 != 0 ==> bytes + out == bytes - bytes % 8 + 8,
{
    padding(bytes)
}

/// Two adjacent cells give exactly their combined length, including empty cells.
/// Once a prefix overflows the offset, no suffix can restore it.
fn consecutive_offsets(start: i32, first: usize, second: usize) -> (out: Option<i32>)
    requires start >= 0,
    ensures
        out is None <==> start + first + second > i32::MAX,
        out matches Some(end) ==> end == start + first + second && start <= end,
{
    match cell_end(start, first) {
        Some(next) => cell_end(next, second),
        None => None,
    }
}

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
