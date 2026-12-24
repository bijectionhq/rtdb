use crate::floor::{Denied, GenerationFloor, judge};
use vstd::prelude::*;

verus! {

// LAW: a purged generation is never written again, whatever is joined to the floor and whatever a publication says.
fn a_purged_generation_never_returns(
    purged: u64, named: u64, held: GenerationFloor, joined: GenerationFloor, published: Option<Option<u64>>,
)
    requires named <= purged,
{
    let floor = held.including_purge(Some(purged)).later(joined);
    let judged = judge(named, floor, published);
    assert(judged is Err);
    assert(judged->Err_0 is Below);
}

// LAW: the family learns of an arm's purge just the generation that it closed.
fn the_family_closes_what_the_arm_purged(purged: u64) {
    let closed = GenerationFloor::after(purged).closed();
    assert(closed == Some(purged));
}

// LAW: a floor that is stored never falls, and one that would not rise is not stored.
fn a_stored_floor_only_rises(held: GenerationFloor, minimum: GenerationFloor) {
    match held.raised_to(minimum) {
        Some(raised) => {
            let joined = held.later(minimum);
            assert(held.first() < raised.first() && raised.first() == joined.first());
        }
        None => {
            let joined = held.later(minimum);
            assert(joined.first() == held.first());
        }
    }
}

// LAW: a writer without a live publication is told to try again only where its generation may still be open.
fn an_unproved_write_may_still_be_open(named: u64, floor: GenerationFloor) {
    let judged = judge(named, floor, None);
    assert(judged == Err::<(), Denied>(Denied::Unproved) <==> floor.first() <= named);
}

}
