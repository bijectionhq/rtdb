// A pool feed subscription, over every run of the loop that carries it out (`rtdb_effects::actor::drive_exclusive`).
use crate::exclusive::{ExclusiveLaw, World, every_turn_keeps_the_invariant};
use crate::following::Following;
use vstd::prelude::*;

verus! {

/// Whatever the keeper and the subscriber answer, a subscription never counts more refusals than it may.
pub(crate) fn no_run_outlasts_its_refusals<W: World<Following>>(most: u32, world: &mut W, turns: usize) -> (out: Following)
    ensures out.holds(),
{
    every_turn_keeps_the_invariant(Following::new(most), world, turns)
}

} // verus!
