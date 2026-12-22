// One tenure of a due shard, over every run of the loop that carries it out (`rtdb_effects::actor::drive_exclusive`).
use crate::exclusive::{ExclusiveLaw, World, every_turn_keeps_the_invariant};
use crate::tenure::Tenure;
use vstd::prelude::*;

verus! {

/// Whatever the tenure hears and in whatever order, a tenure under pressure reads, merges and splits nothing.
pub(crate) fn no_sweep_works_on_the_queue<T, W: World<Tenure<T>>>(split: bool, world: &mut W, turns: usize) -> (out: Tenure<T>)
    ensures out.holds(),
{
    every_turn_keeps_the_invariant(Tenure::new(split), world, turns)
}

} // verus!
