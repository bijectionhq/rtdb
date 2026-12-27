//! Laws over the decisions of orders, rights, service groups, refusals, cyclic listings and custodian pages.

use crate::caller_w40_step::{ToldOrder, ToldRight, order_number, right_number};
use crate::collection_w40_step::{Lap, Turn, turned};
use crate::log_address_w40_step::{ServicePool, service_name};
use crate::messages_w40_step::accounted;
use crate::observation_w40_step::paged;
use crate::submit_stream_w40_step::below;
use vstd::prelude::*;

verus! {

/// Each right has its own number, so a cell never tells one for another.
proof fn rights_have_their_own_numbers(one: ToldRight, other: ToldRight)
    requires right_number(one) == right_number(other),
    ensures one == other,
{
}

proof fn orders_have_their_own_numbers(one: ToldOrder, other: ToldOrder)
    requires order_number(one) == order_number(other),
    ensures one == other,
{
}

/// The number of an unset enum gives nothing.
proof fn zero_names_no_right_and_no_order(right: ToldRight, order: ToldOrder)
    ensures right_number(right) != 0, order_number(order) != 0,
{
}

/// Neither service group is the one that Logkeeper keeps for its keepers, so each names an owner group.
proof fn a_service_group_is_not_that_of_the_keepers(pool: ServicePool)
    ensures service_name(pool) != "keepers"@,
{
    reveal_strlit("control");
    reveal_strlit("ingress");
    reveal_strlit("keepers");
    assert("keepers"@[0] == 'k');
    match pool {
        ServicePool::Control => { assert("control"@[0] == 'c'); }
        ServicePool::Ingress => { assert("ingress"@[0] == 'i'); }
    }
}

proof fn the_service_groups_have_two_names()
    ensures service_name(ServicePool::Control) != service_name(ServicePool::Ingress),
{
    reveal_strlit("control");
    reveal_strlit("ingress");
    assert("control"@[0] == 'c');
    assert("ingress"@[0] == 'i');
}

/// A restore that undid a head cannot tell both that it kept the head and that it discarded it.
proof fn an_undone_head_has_one_end(named: bool)
    ensures accounted(true, true, named) != accounted(true, false, named),
{
}

/// A higher floor calls no fewer times early.
proof fn a_higher_floor_leaves_no_time_in(low: i64, high: i64, at: Option<i64>)
    requires low <= high, below(Some(low), at),
    ensures below(Some(high), at),
{
}

/// A token that came before ends the scan, whatever its age.
proof fn a_circle_is_refused(lap: Lap)
    ensures turned(Some(lap), true) is Refused,
{
}

/// A scan that goes on is one step older, and still within the interval of its checkpoint. So the checkpoint moves in the end.
proof fn a_scan_stays_within_its_interval(lap: Lap, repeats: bool)
    ensures turned(Some(lap), repeats) matches Turn::Further { age } ==> age == lap.age + 1 && age < lap.interval,
{
}

/// The next checkpoint lasts twice as long, and never less than one step. So a circle of any length fits in the end.
proof fn a_checkpoint_lasts_twice_as_long(lap: Lap, repeats: bool)
    ensures turned(Some(lap), repeats) matches Turn::Checkpoint { interval } ==> interval == 2 * lap.interval && 0 < interval,
{
}

/// A manifest whose page is empty has no other page.
proof fn an_empty_page_is_the_only_one(full: usize, terminal: bool, ordinal: u64)
    requires 0 < full, paged(0, full, terminal, ordinal),
    ensures terminal, ordinal == 0,
{
}

/// A page with another after it is full, so no page hides that units are left out.
proof fn a_page_before_the_last_is_full(units: usize, full: usize, ordinal: u64)
    requires paged(units, full, false, ordinal),
    ensures units == full,
{
}

}
