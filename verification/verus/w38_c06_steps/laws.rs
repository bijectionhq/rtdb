//! Composition laws for the decisions used by the five production callers.

use crate::{archive_w38_step, egress_w38_step, pipeline_w38_step, trust_roots_w38_step};
use vstd::prelude::*;

verus! {

/// A submission that starts and leaves gives its place back.
proof fn a_place_is_given_back(active: usize)
    requires active < usize::MAX,
    ensures pipeline_w38_step::lowered(pipeline_w38_step::raised(active, true) as usize, true) == active,
{
}

/// An entry waits for exactly those that it was counted behind: what one comparison adds, the same one takes away.
proof fn each_that_is_met_counts_once(behind: usize, meets: bool)
    requires behind < usize::MAX,
    ensures pipeline_w38_step::lowered(pipeline_w38_step::raised(behind, meets) as usize, meets) == behind,
{
}

/// Two places in bounds that stand for the same prefix are the same place.
proof fn a_prefix_has_one_place(one: (usize, usize, u64), other: (usize, usize, u64))
    requires
        one.1 < 32, one.2 < 64, other.1 < 32, other.2 < 64,
        archive_w38_step::prefix_at(one) == archive_w38_step::prefix_at(other),
    ensures one == other,
{
}

/// A unit that was added is found.
proof fn a_marked_bit_is_held(word: u64, bit: u64)
    requires bit < 64,
    ensures archive_w38_step::holds(archive_w38_step::with_bit(word, bit), bit),
{
    assert((word | (1u64 << bit)) & (1u64 << bit) != 0u64) by (bit_vector) requires bit < 64u64;
}

/// Adding a unit changes what is said of no other prefix: it hides none, and makes none up.
proof fn a_mark_leaves_the_other_bits(word: u64, bit: u64, other: u64)
    requires bit < 64, other < 64, bit != other,
    ensures
        archive_w38_step::holds(archive_w38_step::with_bit(word, bit), other) == archive_w38_step::holds(word, other),
{
    assert(((word | (1u64 << bit)) & (1u64 << other) != 0u64) == (word & (1u64 << other) != 0u64)) by (bit_vector)
        requires bit < 64u64, other < 64u64, bit != other;
}

/// Once a policy lists a port, only listed ones are let through.
proof fn a_listed_port_closes_the_others(listed: bool)
    ensures egress_w38_step::permitted(false, listed) == listed,
{
}

/// Authority over some rows of a database never raises its floor.
proof fn a_narrower_reader_raises_no_floor(covers: bool, reads: bool, writes: bool)
    ensures !trust_roots_w38_step::whole(covers, false, reads, writes),
{
}

}
