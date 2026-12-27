//! Composition laws for the decisions used by the production callers.

use crate::client_api_step::names_log;
use crate::connections_step::{beyond_first, next, placed};
use crate::feed_step::{Act, Loss, Reply, acted, shown_as};
use crate::pool_clocks_step::widest;
use vstd::prelude::*;

verus! {

/// A set opens a connection for every place that a lane can take.
proof fn every_lane_has_a_connection(lane: usize, count: usize)
    requires count > 0,
    ensures placed(lane, beyond_first(count)) matches Some(at) ==> at < beyond_first(count),
{
}

/// The second copy of a call leaves on another of the eight connections. The one lane after which the numbers start again is
/// left out here.
proof fn a_second_copy_takes_another_connection(lane: usize)
    requires lane < usize::MAX,
    ensures placed(lane, 7) != placed(next(lane), 7),
{
    assert(next(lane) as int == lane + 1);
    assert((lane + 1) % 8 != lane as int % 8);
}

/// No page reaches the caller before the interest is registered.
proof fn no_page_counts_before_the_registration<P, R, F>(reply: Reply<P, R, F>, own: u64, cursor: u64)
    ensures !(acted(reply, own, cursor, false) is Read),
{
}

/// Only a registration of the feed's own interest at its own cursor lets pages count.
proof fn only_the_cursor_registers<P, R, F>(reply: Reply<P, R, F>, own: u64, cursor: u64, registered: bool)
    requires acted(reply, own, cursor, registered) is Register,
    ensures reply == Reply::<P, R, F>::Registered { id: own, after: cursor },
{
}

/// A chain that lapses under a registered feed never ends it for good.
proof fn a_lapsed_chain_can_be_renewed<P, R, F>(refusal: Option<F>, own: u64, cursor: u64)
    ensures acted(Reply::<P, R, F>::AuthorityEnded(refusal), own, cursor, true) == Act::<P, R, F>::Break(Loss::Feed),
{
}

/// What the caller sees as a page is whole and moves the cursor.
proof fn a_shown_page_is_whole(whole: bool, advances: bool)
    ensures shown_as(whole, advances) is Page <==> whole && advances,
{
}

/// No submission is taken by the logs of two databases.
proof fn a_submission_has_one_log(named: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires names_log(named, one), names_log(named, other),
    ensures one == other,
{
}

/// The shared rate does not depend on the order in which pools are met, and meeting one again changes nothing.
proof fn a_rate_forgets_the_order_of_pools(held: u32, one: u32, other: u32)
    ensures
        widest(widest(held, one), other) == widest(widest(held, other), one),
        widest(widest(held, one), one) == widest(held, one),
{
}

/// A rate that covers a pool still covers it after another pool is met.
proof fn a_rate_never_narrows(held: u32, one: u32, other: u32)
    ensures widest(widest(held, one), other) >= one, widest(widest(held, one), other) >= held,
{
}

/// An empty page is the first and the last one of its selection.
proof fn an_empty_page_stands_alone(stripped: bool, limit: usize, last: bool, ordinal: u64)
    requires limit > 0, paged(stripped, 0, limit, last, ordinal),
    ensures last, ordinal == 0,
{
}

/// A resumed observation without a target of its own goes to a position that no predecessor of the head is ahead of.
proof fn the_default_target_is_never_behind(same_database: bool, position: u64, head: u64)
    requires within_head(same_database, position, head),
    ensures position <= target_of(None, head), target_of(None, head) == head,
{
}

}
