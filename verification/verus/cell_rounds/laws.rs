// The rounds of a cell's reader, over every run of the loop that carries them out (`rtdb_effects::actor::drive`).
use crate::contract::{Turn, every_run_keeps_the_invariant, runs};
use crate::rounds::{Round, RoundNews, Rounds, nothing_runs_at_first, one_round};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// However the two kinds fall due, no two rounds run at a time.
pub(crate) proof fn no_run_has_two_rounds(
    cores: Seq<Rounds>, lives: Seq<Multiset<Round>>, turns: Seq<Turn<RoundNews, Round>>, count: nat,
)
    requires
        runs(cores, lives, turns), count <= turns.len(),
        cores[0] == Rounds::Resting, lives[0] == Multiset::<Round>::empty(),
    ensures lives[count as int].len() <= 1,
{
    nothing_runs_at_first(&cores[0]);
    every_run_keeps_the_invariant(cores, lives, turns, count);
    one_round(&cores[count as int], lives[count as int]);
}

} // verus!
