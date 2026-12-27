//! Composition laws for the chain of an archived extent and for the SQL statements that join.

use crate::{decisions_step, scheduled_operation_step};
use vstd::prelude::*;

verus! {

/// No position is given twice: each body lies behind the one before it.
proof fn a_position_is_never_given_again(prior: u64)
    requires decisions_step::followed(prior) is Some,
    ensures decisions_step::followed(prior)->0 > prior,
{
}

/// Bodies behind different positions take different positions.
proof fn two_positions_have_two_successors(one: u64, other: u64)
    requires one != other, decisions_step::followed(one) is Some,
    ensures decisions_step::followed(one) != decisions_step::followed(other),
{
}

/// The frame of a body that was read already is never taken again.
proof fn a_repeated_frame_does_not_follow(prior: u64, committed: u64, same_digest: bool)
    requires decisions_step::followed(prior) is Some,
    ensures decisions_step::linked(prior, decisions_step::followed(prior)->0, committed, same_digest) is Skips,
{
}

/// A frame that follows states one position, in its count and in its stamp, and the digest of the chain.
proof fn a_link_agrees_with_its_stamp(counted: u64, next: u64, committed: u64, same_digest: bool)
    requires decisions_step::linked(counted, next, committed, same_digest) is Follows,
    ensures counted == next, committed == next, same_digest,
{
}

/// Each frame leaves less of the extent, so a read ends.
proof fn a_frame_leaves_less(left: u64, frame: u64)
    requires frame > 0, decisions_step::behind(left, frame) is Some,
    ensures decisions_step::behind(left, frame)->0 < left,
{
}

/// A read ends well only where its frames fill the extent: the last one takes exactly what is left.
proof fn the_last_frame_fills_the_extent(left: u64, frame: u64)
    ensures decisions_step::behind(left, frame) == Some(0u64) <==> frame == left,
{
}

/// An equal text under another binding never joins.
proof fn no_statement_joins_across_bindings(same_text: bool)
    ensures !scheduled_operation_step::one_statement(same_text, false),
{
}

}
