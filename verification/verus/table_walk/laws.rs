//! One item that fails ends no walk for the items behind it.
//!
//! TABLE-WALK-1, that a walk ends only with the answer of every item, is the contract of [`Walk::turn`]. The loop `each` cannot end in
//! another way, because it returns [`Answers`](super::walk::Answers) and nothing else forms them (by search, the crate could).

use super::walk::{Turn, Walk};
use vstd::prelude::*;

verus! {

/// TABLE-WALK-2: the item behind one that failed is worked on next, and the one that failed is named.
fn a_failure_goes_on(walk: Walk<u32, (), ()>) -> (out: Option<Walk<u32, (), ()>>)
    requires
        walk.whole(),
        walk.passed() < walk.list().len(),
    ensures
        out matches Some(next) && {
            &&& next.whole()
            &&& next.list() == walk.list()
            &&& next.passed() == walk.passed() + 1
            &&& next.bad().last().0 == walk.list()[walk.passed() as int]
        },
{
    match walk.turn() {
        Turn::Work(_, asked) => Some(asked.answer(Err(()))),
        Turn::Over(_) => None,
    }
}

}
