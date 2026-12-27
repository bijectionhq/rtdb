//! Composition laws for the decisions of interest hubs, shared feeds, views, failover orders, upkeep pauses and head annexes.

use crate::{head_annex_w39_step, shared_step, state_step, upkeep_step, view_step};
use vstd::prelude::*;

verus! {

/// A follower that has not read a commit which is let go is sent to the history, and never told that nothing changed.
proof fn a_forgotten_commit_is_read_in_the_history(from: u64, at: u64, cursor: u64)
    requires cursor < at,
    ensures !state_step::carried(Some(state_step::later_of(from, at)), cursor),
{
}

/// Two pages can move a cursor in either order.
proof fn cursors_ignore_the_order_of_positions(cursor: u64, one: u64, other: u64)
    ensures
        state_step::later_of(state_step::later_of(cursor, one), other)
            == state_step::later_of(state_step::later_of(cursor, other), one),
{
}

/// Whatever the stream carries at a cursor it still carries once that cursor has gone on.
proof fn a_carried_cursor_stays_carried(from: Option<u64>, cursor: u64, position: u64)
    requires state_step::carried(from, cursor),
    ensures state_step::carried(from, state_step::later_of(cursor, position)),
{
}

/// The orders in flight never pass the limit of the stream, and an answer makes room for one more.
proof fn an_answer_gives_one_credit_back(limit: usize, in_flight: usize)
    requires 0 < in_flight <= limit,
    ensures
        in_flight + state_step::beyond(limit, in_flight) == limit,
        state_step::beyond(limit, state_step::beyond(in_flight, 1) as usize) == state_step::beyond(limit, in_flight) + 1,
{
}

/// An interest covers later pages only where somebody asked for it and it joined at the cursor of the feed.
proof fn only_an_asked_interest_joins_here(asked: bool, at: u64, cursor: u64)
    ensures shared_step::joined_at(asked, at, cursor) is Here <==> (asked && at == cursor),
{
}

/// A lapsed authority ends the feed also where its notice names an interest that is not on it.
proof fn a_lapse_ends_the_feed_for_every_interest(followed: bool)
    ensures
        shared_step::ending(true, followed) is Feed,
        !(shared_step::ending(false, followed) is Feed),
{
}

/// A view that is taken keeps a column, and its top k holds at least one row and fits one answer.
proof fn a_view_without_a_fault_can_be_kept(columns: usize, again: bool, limit: Option<u32>, most: u32)
    requires view_step::fault(columns, again, limit, most) is None,
    ensures columns > 0, !again, limit is Some ==> 1 <= limit->Some_0 <= most,
{
}

/// A pause that doubles from one that is not over the last is never shorter than it, and stays at the last.
proof fn pauses_grow_up_to_the_last(pause: u64, last: u64)
    requires pause <= last,
    ensures pause <= upkeep_step::twice(pause, last) <= last, upkeep_step::twice(last, last) == last,
{
}

/// A stamp that was added stands afterwards, also where it filled the set.
proof fn an_added_stamp_stands(count: usize, limit: usize)
    requires head_annex_w39_step::stamped(false, count, limit) is Added,
    ensures
        count + 1 <= limit,
        head_annex_w39_step::stamped(true, (count + 1) as usize, limit) is Stands,
{
}

}
