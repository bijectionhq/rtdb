//! Composition laws for the decisions used by the six production callers.

use crate::{encode_step, firing_step, join_key_step};
use crate::capture_step::{Change, asks_anew, cleared, is_stopped};

use vstd::prelude::*;

verus! {

/// The sealed position of the same cut settles every query that goes on.
proof fn a_position_of_the_same_cut_seals(cut: encode_step::SectionCut, other: encode_step::SectionCut)
    ensures
        !encode_step::unsealed(Some(cut), Some(cut)),
        !encode_step::unsealed(None, None),
        encode_step::unsealed(Some(cut), None),
        encode_step::unsealed(Some(cut), Some(other)) <==> cut != other,
{
}

proof fn the_highest_id_ignores_the_order(left: Option<u32>, right: Option<u32>)
    ensures join_key_step::highest(left, right) == join_key_step::highest(right, left),
{
}

proof fn a_layout_costs_the_same_either_way(left: usize, right: usize, held: usize)
    ensures join_key_step::layout(left as int, right as int, held as int)
        == join_key_step::layout(right as int, left as int, held as int),
{
}

/// A compressed failure row owns exactly its own key positions.
proof fn rows_share_no_cell(i: int, j: int, key: int, other: int, width: int)
    requires 0 <= i < j, 0 <= key < width, 0 <= other < width,
    ensures i * width + key < j * width + other,
{
    assert(i * width + width <= j * width) by (nonlinear_arith)
        requires i + 1 <= j, width > 0;
}

fn a_submitted_statement_cannot_be_stopped<H, W>(detached: H) {
    let watch = cleared::<H, W>(detached);
    let stopped = is_stopped(watch.stopped, Change::Stop { has_work: watch.work.is_some() });
    let asks = asks_anew(Some(stopped));
    assert(watch.work is None && !stopped && !asks);
}

/// A repeated stop gives the same answer and a renewed snapshot never inherits the stop.
fn a_second_stop_changes_nothing(previous: bool, has_work: bool) {
    let first = is_stopped(previous, Change::Stop { has_work });
    let again = is_stopped(first, Change::Stop { has_work });
    let kept = asks_anew(Some(again));
    let renewed = asks_anew(None);
    assert(first == again);
    assert(kept == (previous || has_work) && !renewed);
}

/// Starting work clears even a stop on the same held transaction.
fn a_new_statement_was_not_stopped(previous: bool) {
    let fresh = is_stopped(previous, Change::Begin);
    let asks = asks_anew(Some(fresh));
    assert(!fresh && !asks);
}

/// A time has one number of whole minutes, and a longer time never has fewer.
proof fn minutes_follow_the_time(millis: int, longer: int, one: int, other: int)
    requires millis <= longer, firing_step::minutes_in(millis, one), firing_step::minutes_in(longer, other),
    ensures one <= other, millis == longer ==> one == other,
{
}

}
