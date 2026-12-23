// The pauses of the writer's recovery and of its log relief (`rtdb_writer` `next_pause`).
use crate::pause_step::{pause_after, paused};
use vstd::prelude::*;

verus! {

/// A pause grows until it is the longest, and stays there.
proof fn a_pause_grows_to_the_longest(pause: u64, first: u64, longest: u64)
    requires 0 < pause <= longest,
    ensures
        pause <= paused(Some(pause), first, longest) <= longest,
        pause < longest ==> pause < paused(Some(pause), first, longest),
        paused(Some(longest), first, longest) == longest,
{
}

/// A step that keeps failing never runs again without a pause.
pub fn a_step_never_spins(previous: Option<u64>, first: u64, longest: u64)
    requires
        0 < first <= longest,
        previous matches Some(pause) ==> 0 < pause <= longest,
{
    let next = pause_after(previous, first, longest);
    assert(0 < next <= longest);
}

}
