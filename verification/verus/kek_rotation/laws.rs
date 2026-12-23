//! A pool's KEK generations rise by one for each rotation. An order is settled only where its successor is known to exist.

use super::kek_rotation::{Asked, Ending, Told, asked, ending, replaced_by};
use vstd::prelude::*;

verus! {

/// The newest generation that an answer names, if it names one.
spec fn named(told: Told) -> Option<int> {
    match told {
        Told::Replaced { by } => Some(by as int),
        Told::Other { newest } => Some(newest as int),
        Told::Unasked => None,
    }
}

/// KEK-1: an answer settles an order only if it names a generation after the replaced one.
fn a_settled_order_has_its_successor(told: Told, replaces: u32) {
    let end = ending(told, replaces);
    assert(!(end is Unknown) ==> (named(told) matches Some(newest) && newest > replaces));
}

/// KEK-2: a request that runs again after its successor stands is the same rotation, and one after a later rotation runs
/// nothing.
fn a_repeat_starts_no_second_rotation(replaces: u32)
    requires replaces < u32::MAX - 1,
{
    let after_one = asked(replaces + 1, replaces);
    assert(after_one is Runs);
    let after_two = asked(replaces + 2, replaces);
    assert(after_two is Passed);
}

/// KEK-3: the order that created a generation is the one whose request that generation answers.
fn the_creating_order_is_answered_by_its_generation(generation: u32) {
    if let Some(replaced) = replaced_by(generation) {
        let end = ending(Told::Replaced { by: generation }, replaced);
        assert(end is Stands);
    }
}

}
