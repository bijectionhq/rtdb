// One pass at a time, over every run of the loop that carries the passes out (`rtdb_effects::actor::drive`).
use crate::contract::{Turn, every_run_keeps_the_invariant, runs};
use crate::passes::{PassNews, Passes, StartPass};
use vstd::{multiset::Multiset, prelude::*};

verus! {

fn stop_cancels_the_followup_pass(again: bool) {
    let running = Passes::Passing { again };
    let ended = PassNews::Ended;
    let (reported, starts_on_report) = running.turn(PassNews::Due);
    let (stopping, starts_on_stop) = running.turn(PassNews::Stop);
    assert(!starts_on_report && !starts_on_stop);

    let (next, restarts) = reported.turn(ended);
    let (last, starts_after_stop) = stopping.turn(ended);
    assert(restarts && next == (Passes::Passing { again: false }));
    assert(!starts_after_stop && last is Stopped);
}

/// However reports, ends of passes and a stop interleave, at most one pass runs, and none once the actor has stopped.
pub(crate) proof fn no_run_has_two_passes(
    cores: Seq<Passes>, lives: Seq<Multiset<StartPass>>, turns: Seq<Turn<PassNews, StartPass>>, count: nat,
)
    requires
        runs(cores, lives, turns), count <= turns.len(),
        cores[0] == Passes::Resting, lives[0] == Multiset::<StartPass>::empty(),
    ensures
        lives[count as int].len() <= 1,
        cores[count as int] is Stopped ==> lives[count as int].len() == 0,
{
    broadcast use vstd::multiset::group_multiset_axioms;
    every_run_keeps_the_invariant(cores, lives, turns, count);
}

} // verus!
