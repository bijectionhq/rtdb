// One tenure of a due shard, over every run of the loop that carries it out (`rtdb_effects::actor::drive_exclusive`).
use crate::exclusive::{ExclusiveLaw, every_turn_keeps_the_invariant, runs};
use crate::tenure::{Tenure, TenureNews};
use vstd::prelude::*;

verus! {

/// Whatever the tenure hears and in whatever order, a tenure under pressure reads, merges and splits nothing.
pub(crate) proof fn no_sweep_works_on_the_queue<T>(
    split: bool, states: Seq<Tenure<T>>, messages: Seq<TenureNews<T>>, count: nat,
)
    requires
        runs(states, messages), count <= messages.len(),
        call_ensures(Tenure::<T>::new, (split,), states[0]),
    ensures states[count as int].holds(),
{
    every_turn_keeps_the_invariant(states, messages, count);
}

} // verus!
