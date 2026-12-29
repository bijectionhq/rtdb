//! A decoded catalog page is gone at the second end of a turn after it was read, however often it is used.
//!
//! The model is one page and any order of reads from storage and ends of turns. Use is no step, since it changes nothing.
//! The turns are one per half of the page's age, which is the text of the task that ends them.

use vstd::prelude::*;

use super::page_age::stale;

verus! {

pub enum Step {
    /// The page is read from storage, under a key that is live.
    Read,
    /// The turn ends.
    Turn,
}

pub struct Cached {
    pub here: bool,
    pub read_in: int,
    pub turn: int,
    /// How many turns have ended since the page was read.
    pub ended: int,
}

pub open spec fn next(before: Cached, step: Step) -> Cached {
    match step {
        Step::Read => Cached { here: true, read_in: before.turn, turn: before.turn, ended: 0 },
        Step::Turn => Cached {
            here: before.here && !stale(before.read_in, before.turn),
            read_in: before.read_in, turn: before.turn + 1, ended: before.ended + 1,
        },
    }
}

#[verifier::opaque]
pub open spec fn ran(steps: Seq<Step>) -> Cached
    decreases steps.len()
{
    if steps.len() == 0 {
        Cached { here: false, read_in: 0, turn: 0, ended: 0 }
    } else {
        next(ran(steps.drop_last()), steps.last())
    }
}

pub open spec fn young(page: Cached) -> bool {
    &&& page.ended >= 0
    &&& page.read_in + page.ended == page.turn
    &&& page.here ==> page.ended <= 1
}

pub proof fn a_page_is_gone_at_its_second_turn(steps: Seq<Step>)
    ensures young(ran(steps)), ran(steps).ended >= 2 ==> !ran(steps).here
    decreases steps.len()
{
    reveal(ran);
    if steps.len() > 0 {
        a_page_is_gone_at_its_second_turn(steps.drop_last());
        assert(ran(steps) == next(ran(steps.drop_last()), steps.last()));
    }
}

} // verus!
