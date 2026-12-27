//! Laws that hold between the decisions of the four modules.

use crate::{bloom_step, judge_w30_step, pager_step, runner_step};
use vstd::prelude::*;

verus! {

/// A page that a transaction retires cannot come back to its own allocator, nor to that of the next one.
proof fn a_retired_page_rests_for_one_transaction(tx: int, oldest: int)
    ensures
        !pager_step::reusable(tx, tx, oldest),
        !pager_step::reusable(tx + 1, tx, oldest),
{
}

/// A page that is safe beside the earliest pin is safe beside each pin.
proof fn the_earliest_pin_speaks_for_all(tx: int, freed: int, held: u64, pin: u64)
    requires pager_step::reusable(tx, freed, pager_step::earliest(held, pin) as int),
    ensures
        pager_step::reusable(tx, freed, held as int),
        pager_step::reusable(tx, freed, pin as int),
{
}

/// The order in which the pins are read does not matter.
proof fn the_earliest_pin_ignores_the_order(held: u64, one: u64, other: u64)
    ensures pager_step::earliest(pager_step::earliest(held, one), other)
        == pager_step::earliest(pager_step::earliest(held, other), one),
{
}

/// A reader that has pinned zero keeps every page that was retired.
proof fn a_pin_of_zero_keeps_every_page(tx: int, freed: int)
    requires 0 <= freed,
    ensures !pager_step::reusable(tx, freed, 0),
{
}

/// Two charges come to the same time in either order, also at the end of the range.
proof fn charges_come_in_any_order(elapsed: int, one: int, other: int)
    requires 0 <= elapsed, 0 <= one, 0 <= other,
    ensures runner_step::charge(runner_step::charge(elapsed, one), other)
        == runner_step::charge(runner_step::charge(elapsed, other), one),
{
}

/// The regions of a filter have room for every entry, and one region fewer has not.
proof fn a_filter_has_room_for_its_entries(entries: int)
    requires 0 < entries,
    ensures
        entries <= 32 * bloom_step::regions(entries),
        32 * (bloom_step::regions(entries) - 1) < entries,
{
}

/// The bytes of whole regions divide into the same regions again, so a filter that was built opens.
proof fn a_built_filter_opens(regions: int)
    requires 0 <= regions,
    ensures
        bloom_step::sized(regions) / 64 == regions,
        bloom_step::sized(regions) % 64 == 0,
{
}

/// A step that is not a whole region leads to another bit.
proof fn a_step_leads_to_another_bit(bit: int, stride: int)
    requires 0 <= bit < 512, 0 < stride < 512,
    ensures bloom_step::follows(bit, stride) != bit,
{
}

/// Each bit of a byte has a mask of its own.
proof fn each_bit_has_its_own_mask(one: int, other: int)
    requires 0 <= one < 8, 0 <= other < 8, bloom_step::lone_bit(one) == bloom_step::lone_bit(other),
    ensures one == other,
{
}

/// An attachment without a descendant is that of no binding.
proof fn an_attachment_names_its_descendant()
    ensures
        !judge_w30_step::names_database(None),
        !judge_w30_step::names_database(Some(0usize)),
{
}

}
