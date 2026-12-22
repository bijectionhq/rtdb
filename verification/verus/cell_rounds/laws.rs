// The rounds of a cell's reader, over every run of the loop that carries them out (`rtdb_effects::actor::drive`).
use crate::contract::{Schedule, every_run_keeps_the_invariant};
use crate::rounds::{Round, RoundNews, Rounds, nothing_runs_at_first, one_round};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// However the two kinds fall due, no two rounds run at a time.
pub(crate) fn no_run_has_two_rounds<T: Schedule<RoundNews, Round, Rounds>>(
    schedule: &mut T, turns: usize,
) -> (out: (Rounds, Ghost<Multiset<Round>>))
    ensures out.1@.len() <= 1,
{
    let first = Rounds::Resting;
    proof { nothing_runs_at_first(&first); }
    let out = every_run_keeps_the_invariant(first, Ghost(Multiset::empty()), schedule, turns);
    proof { one_round(&out.0, out.1@); }
    out
}

} // verus!
