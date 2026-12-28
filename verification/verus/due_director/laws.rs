// The due director, over every run of the loop that carries its decisions out (`rtdb_effects::actor::drive`).
use crate::contract::{Turn, every_run_keeps_the_invariant, runs};
use crate::director::{Director, DirectorNews, DirectorStart, admits, named, one_of_each, reads, serves, tally};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// However reviews, answers and a stop interleave, one directory read, one wait for a slot and one worker for each shard
/// run at a time.
pub(crate) proof fn no_run_serves_a_shard_twice_at_a_time<K: Ord + Clone, H: Default, S>(
    cores: Seq<Director<K, H>>, lives: Seq<Multiset<DirectorStart<K, H, S>>>,
    turns: Seq<Turn<DirectorNews<K, H, S>, DirectorStart<K, H, S>>>, count: nat,
)
    requires
        named::<K>(), runs(cores, lives, turns), count <= turns.len(),
        call_ensures(Director::<K, H>::new, (), cores[0]), lives[0] == Multiset::<DirectorStart<K, H, S>>::empty(),
    ensures
        tally(lives[count as int], reads()) <= 1,
        tally(lives[count as int], admits()) <= 1,
        forall|k: K| tally(lives[count as int], #[trigger] serves(k)) <= 1,
{
    crate::director::nothing_runs_at_first::<K, H, S>(&cores[0]);
    every_run_keeps_the_invariant(cores, lives, turns, count);
    one_of_each(&cores[count as int], lives[count as int]);
}

} // verus!
