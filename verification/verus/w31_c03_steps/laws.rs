//! Composition laws for the decisions of archive indexes, key seeks and terminal acts.

use crate::{archive_step, reader_w31_step, terminal_w31_step};
use terminal_w31_step::DropFound;
use vstd::prelude::*;

verus! {

/// A target that includes a point includes each one before it, so the leading points are those that it includes.
proof fn what_a_target_includes_is_a_prefix(earlier: u64, later: u64, target: u64)
    requires earlier <= later, archive_step::reached(later, target),
    ensures archive_step::reached(earlier, target),
{
}

/// The order of entries passes over the ones between, in the sequence and in time.
proof fn entries_stay_in_order(prior: (u64, u64), seq: u64, first: u64, last: u64, later: u64, from: u64, to: u64)
    requires
        archive_step::going_on(prior, seq, first, last),
        archive_step::going_on((seq, last), later, from, to),
    ensures
        archive_step::going_on(prior, later, from, to),
        first <= from,
{
}

/// No entry goes on from itself, so an index never holds one twice in a row.
proof fn no_entry_follows_itself(seq: u64, first: u64, last: u64)
    ensures !archive_step::going_on((seq, last), seq, first, last),
{
}

/// A pin that an epoch keeps is one that a restore from its base can serve.
proof fn a_kept_pin_lies_at_or_after_the_base(pinned: u64, base: u64, earlier: u64)
    requires archive_step::reached(base, pinned), earlier <= base,
    ensures archive_step::reached(earlier, pinned),
{
}

/// Each candidate adds the same room, so the charge never shrinks while a count goes on.
proof fn each_candidate_adds_its_room(candidates: nat)
    ensures
        reader_w31_step::held_bytes(candidates as int + 1) == reader_w31_step::held_bytes(candidates as int) + 64,
        reader_w31_step::held_bytes(candidates as int) >= 4096,
{
}

/// What a drop finds open at the head tells apart the two scopes, and neither end is open.
proof fn an_open_head_is_no_end(one: bool, other: bool)
    ensures
        (DropFound::Open { observed: one }) == (DropFound::Open { observed: other }) ==> one == other,
        !((DropFound::Open { observed: one }) is Over) && !((DropFound::Open { observed: one }) is Dropped),
{
}

}
