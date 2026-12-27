//! Composition laws for the order of the submissions of one handle and for the refusals that it reads back.

use crate::submit_refusal_w37_step::{self, Raised};
use vstd::prelude::*;

verus! {





proof fn each_that_leaves_counts_once(behind: usize, count: nat)
    requires count <= behind,
    ensures after(behind, count) == behind - count,
    decreases count,
{
    reveal(after);
    if count > 0 {
        each_that_leaves_counts_once(behind, (count - 1) as nat);
    }
}


/// Two refusals name the same operation and reference only where they carry the same ordinals.
proof fn binding_indices_tell_ordinals_apart(one: (Option<u32>, Option<u32>), other: (Option<u32>, Option<u32>))
    requires
        submit_refusal_w37_step::indices(one.0, one.1) is Some,
        submit_refusal_w37_step::indices(one.0, one.1) == submit_refusal_w37_step::indices(other.0, other.1),
    ensures one == other,
{
}

/// The writer sends the value of a fence with its version or neither, and such a refusal is never torn.
proof fn a_whole_state_is_read_back<V>(state: Option<(V, u64)>)
    ensures
        state matches Some(held) ==> submit_refusal_w37_step::together(Some(held.0), Some(held.1)) == Raised::At(held.0, held.1),
        state is None ==> submit_refusal_w37_step::together(None::<V>, None) is Unread,
{
}

}
