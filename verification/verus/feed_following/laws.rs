// A pool feed subscription, over every run of the loop that carries it out (`rtdb_effects::actor::drive_exclusive`).
use crate::exclusive::{ExclusiveLaw, every_turn_keeps_the_invariant, runs};
use crate::following::{FeedNews, Following};
use vstd::prelude::*;

verus! {

/// Whatever the keeper and the subscriber answer, a subscription never counts more refusals than it may.
pub(crate) proof fn no_run_outlasts_its_refusals(
    most: u32, states: Seq<Following>, messages: Seq<FeedNews>, count: nat,
)
    requires
        runs(states, messages), count <= messages.len(),
        call_ensures(Following::new, (most,), states[0]),
    ensures states[count as int].holds(),
{
    every_turn_keeps_the_invariant(states, messages, count);
}

} // verus!
