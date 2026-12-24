//! The extent is the answer that the walk waits for.

use crate::{contract::Law, extent_read::*, walk::{Extent, holder_true}};
use vstd::prelude::*;

verus! {

/// A finished descent is a true answer to the walk's question what holds `at`.
proof fn an_extent_answers_the_walk<S, K, E>(at: u64, extent: Extent<S, E>)
    requires <ExtentRead<S, K, E> as Law<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>>>::meets(at, Ok(extent)),
    ensures holder_true(at, extent),
{
}

/// While any keeper can still serve a position, no descent gives it up.
proof fn a_given_up_position_is_served_by_nobody<S, K, E>(at: u64, through: u64, evidence: Vec<E>, id: u128, position: int)
    requires
        <ExtentRead<S, K, E> as Law<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>>>::meets(
            at, Ok(Extent::Unreadable { through, evidence })),
        at <= position <= through,
    ensures !serves(id, position),
{
}

}
