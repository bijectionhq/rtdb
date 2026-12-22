// The due director, over every run of the loop that carries its decisions out (`rtdb_effects::actor::drive`).
use crate::contract::{Schedule, every_run_keeps_the_invariant};
use crate::director::{Director, DirectorNews, DirectorStart, admits, named, one_of_each, reads, serves, tally};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// However reviews, answers and a stop interleave, one directory read, one wait for a slot and one worker for each shard
/// run at a time.
pub(crate) fn no_run_serves_a_shard_twice_at_a_time<K: Ord + Clone, H: Default, S, T>(
    schedule: &mut T, turns: usize,
) -> (out: (Director<K, H>, Ghost<Multiset<DirectorStart<K, H, S>>>))
    where T: Schedule<DirectorNews<K, H, S>, DirectorStart<K, H, S>, Director<K, H>>
    requires named::<K>(),
    ensures
        tally(out.1@, reads()) <= 1,
        tally(out.1@, admits()) <= 1,
        forall|k: K| tally(out.1@, #[trigger] serves(k)) <= 1,
{
    let first = Director::<K, H>::new();
    proof { crate::director::nothing_runs_at_first::<K, H, S>(&first); }
    let out = every_run_keeps_the_invariant(first, Ghost(Multiset::empty()), schedule, turns);
    proof { one_of_each(&out.0, out.1@); }
    out
}

} // verus!
