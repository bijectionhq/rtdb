//! Selection of the database floor and the witnesses retained by a parked fork.

use crate::floors_w41_step::wrote_nothing;
use crate::head_access_step::{FloorCut, incarnation_floor, needs_birth, starting_floor};
use vstd::prelude::*;

verus! {

/// Model successful reads in own_floor. An available fork image matters only if the caller consults it.
fn only_an_unwritten_parked_fork_can_use_the_cold_frontier(
    recorded: FloorCut, birth: Option<Option<FloorCut>>, parked: Option<u64>, image: Option<u64>,
) {
    let selected = if needs_birth(recorded.position) {
        let cold = if birth.is_none() && wrote_nothing(parked) { image } else { None };
        starting_floor(recorded.time, birth, cold)
    } else {
        recorded
    };
    if recorded.position != 0 {
        assert(selected == recorded);
    } else {
        match birth {
            Some(Some(point)) => assert(selected == point),
            Some(None) => assert(selected == recorded),
            None => {
                assert(selected.time == recorded.time);
                match (parked, image) {
                    (Some(0), Some(version)) => assert(selected.position == version),
                    _ => assert(selected.position == 0),
                }
            },
        }
    }
}

/// A lower bound brings its own time. Ties keep the earlier selection, including an absent time.
fn inherited_floors_keep_the_winning_witness(
    time: Option<i64>, inherited: u64, cap: FloorCut, child: FloorCut,
) {
    let database = starting_floor(time, None, Some(inherited));
    let live = incarnation_floor(database, None, Some(child));
    let retired = incarnation_floor(database, Some(cap), Some(child));
    assert(child.position < inherited ==> live == child);
    assert(child.position >= inherited ==> live.position == inherited && live.time == time);
    if child.position < cap.position && child.position < inherited {
        assert(retired == child);
    } else if cap.position < inherited {
        assert(retired == cap);
    } else {
        assert(retired.position == inherited && retired.time == time);
    }
}

}
