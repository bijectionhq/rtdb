// One pass at a time, over every run of the loop that carries the passes out (`rtdb_effects::actor::drive`).
use crate::contract::{Schedule, every_run_keeps_the_invariant};
use crate::passes::{PassNews, Passes, StartPass};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// However reports, ends of passes and a stop interleave, at most one pass runs, and none once the actor has stopped.
pub(crate) fn no_run_has_two_passes<T: Schedule<PassNews, StartPass, Passes>>(
    schedule: &mut T, turns: usize,
) -> (out: (Passes, Ghost<Multiset<StartPass>>))
    ensures
        out.1@.len() <= 1,
        out.0 is Stopped ==> out.1@.len() == 0,
{
    broadcast use vstd::multiset::group_multiset_axioms;
    every_run_keeps_the_invariant(Passes::Resting, Ghost(Multiset::empty()), schedule, turns)
}

} // verus!
