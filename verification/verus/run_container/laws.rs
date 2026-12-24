// What a probe of a serialized Bloom filter relies on: no value of a run or of a list is denied.

use crate::low_values::{listed, low, Lows};
use crate::place_walk::{stands, Container, PlaceWalk};
use crate::run_step::{covered, first, last, Runs};
use vstd::prelude::*;

verus! {

/// RUN-CONTAINER-1: where the runs are admitted, a probe finds every value of every run.
fn no_value_of_a_run_is_denied(runs: &[[u8; 4]], cardinality: usize, low: u16, at: Ghost<int>) -> (found: Option<bool>)
    requires 0 <= at@ < runs@.len(), first(runs@[at@]) <= low <= last(runs@[at@]),
    ensures found is None || found == Some(true),
{
    match Runs::admit(runs, cardinality) {
        Some(admitted) => {
            assert(covered(admitted.all(), low as int));
            Some(admitted.holds(low))
        }
        None => None,
    }
}

/// RUN-CONTAINER-2: where the list is admitted, a probe finds every value of it.
fn no_value_of_a_list_is_denied(values: &[[u8; 2]], wanted: u16, at: Ghost<int>) -> (found: Option<bool>)
    requires 0 <= at@ < values@.len(), low(values@[at@]) == wanted,
    ensures found is None || found == Some(true),
{
    match Lows::admit(values) {
        Some(admitted) => {
            assert(listed(admitted.all(), wanted as int));
            Some(admitted.holds(wanted))
        }
        None => None,
    }
}

/// RUN-CONTAINER-3: a walk of the containers denies a probe only where some place stands in none of them.
fn a_denied_probe_has_a_place_in_no_container<C: Container, const K: usize>(places: &[u32; K], containers: &[(u16, C)]) -> (out: Option<bool>)
    ensures out == Some(false) ==> exists|i: int| 0 <= i < K && forall|c: int| 0 <= c < containers@.len()
        ==> !stands(#[trigger] places@[i], (#[trigger] containers@[c]).0, &containers@[c].1),
{
    let mut walk = PlaceWalk::over(places);
    let mut at = 0usize;
    while at < containers.len()
        invariant
            at <= containers@.len(), walk.sought() == places@,
            forall|i: int, c: int| 0 <= i < K && 0 <= c < at && stands(#[trigger] places@[i], (#[trigger] containers@[c]).0, &containers@[c].1)
                ==> walk.met(i),
        decreases containers@.len() - at,
    {
        let ghost before = walk;
        if !walk.take(containers[at].0, &containers[at].1) { return None; }
        proof {
            assert forall|i: int, c: int| 0 <= i < K && 0 <= c < at + 1
                && stands(#[trigger] places@[i], (#[trigger] containers@[c]).0, &containers@[c].1) implies walk.met(i) by {
                if c < at { assert(before.met(i)); }
            }
        }
        at += 1;
    }
    let all = walk.all();
    proof {
        if !all {
            let i = choose|i: int| 0 <= i < K && !#[trigger] walk.met(i);
            assert forall|c: int| 0 <= c < containers@.len()
                implies !stands(places@[i], (#[trigger] containers@[c]).0, &containers@[c].1) by {}
        }
    }
    Some(all)
}

}
