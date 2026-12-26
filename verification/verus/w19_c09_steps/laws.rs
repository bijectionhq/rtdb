//! Composition laws for the decisions used by the six production callers.

use crate::{edep_step, encode_step, firing_step, join_key_step};
use crate::capture_step::{Change, asks_anew, cleared, is_stopped};
use crate::edep_step::Opening;
use vstd::prelude::*;

verus! {

/// No empty or mixed page may omit its cut.
fn one_other_answer_ends_the_span(count: usize) {
    let mixed = edep_step::spans_databases(count, false);
    let empty = edep_step::spans_databases(0, true);
    assert(!mixed && !empty);
}

/// A negative observation waits for nothing, and cannot erase a positive observation of zero.
fn nothing_seen_is_no_version(version: u64) {
    let empty = edep_step::seen(None);
    let value = edep_step::seen(Some(version));
    assert(empty is None);
    let page = edep_step::newest(empty, value);
    let progress = edep_step::newest(value, empty);
    assert(page == Ok(Some((Opening::SingleLog, version))));
    assert(progress == page);
}

/// A cut only admits its own opening, whether a version was observed or not.
fn custody_opening_agrees(placed: bool) {
    let opening = edep_step::opening_of(placed);
    let encodable = edep_step::has_wire_form(opening);
    let accepted = edep_step::opened(Some(opening));
    assert(encodable == accepted && accepted == !placed);
}

/// A change page covers both observations regardless of which one is ahead.
fn newest_covers_both(page: u64, progress: u64) {
    let first = edep_step::seen(Some(page));
    let second = edep_step::seen(Some(progress));
    let joined = edep_step::newest(first, second);
    let reversed = edep_step::newest(second, first);
    assert(joined == reversed);
    assert(joined == Ok(Some((Opening::SingleLog, if page > progress { page } else { progress }))));
}

/// The sealed position of the same cut settles every query that goes on.
proof fn a_position_of_the_same_cut_seals(goes_on: bool)
    ensures !encode_step::unsealed(goes_on, true, true), !encode_step::unsealed(false, false, false),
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
