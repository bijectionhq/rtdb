//! Composition laws for the counters of the sketch, the levels of a compaction and the clearance of a row.

use vstd::prelude::*;

verus! {

/// A touch keeps a counter inside its half of the byte.
proof fn a_counter_never_passes_its_half(count: int)
    requires 0 <= count <= 15,
    ensures 0 <= cms_step::raised(count) <= 15, cms_step::raised(count) >= count,
{
}

/// Aging never raises a counter, and one touch after it does not reach the greatest value.
proof fn an_aged_counter_has_room(count: int)
    requires 0 <= count <= 15,
    ensures cms_step::raised(count / 2) <= 8,
{
}

/// An estimate grows with each of its parts.
proof fn an_estimate_grows_with_its_parts(first: int, least: int, more: int)
    requires least <= more,
    ensures cms_step::capped(first, least) <= cms_step::capped(first, more),
{
}

/// A deeper level holds more, so a merge moves files toward room.
proof fn a_deeper_level_holds_more(base: int, level: u8, deeper: u8)
    requires base > 0, level < deeper, deeper <= 2,
    ensures scheduler_step::sized(base, level) < scheduler_step::sized(base, deeper),
{
}

/// The three stalls are told apart by their rank.
proof fn a_stall_is_known_by_its_rank(one: scheduler_step::WriteStall, other: scheduler_step::WriteStall)
    requires scheduler_step::stall_rank(one) == scheduler_step::stall_rank(other),
    ensures one == other,
{
}



}
