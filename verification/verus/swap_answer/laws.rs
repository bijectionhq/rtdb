//! What a key home that gave no value lets a caller conclude about the swap floor.

use super::swap_answer::{HomeRefusal, leaves_closure_owed, proves_no_floor};
use vstd::prelude::*;

verus! {

/// SWAP-ANSWER-1: a floor that may stand is never read as absent, and a close that failed for another reason than
/// contention reaches the caller.
fn an_unknown_answer_is_told(refusal: HomeRefusal)
    requires refusal is Other || refusal is Unanswered,
{
    let none_stands = proves_no_floor(refusal);
    let owed = leaves_closure_owed(refusal);
    assert(!none_stands && !owed);
}

/// SWAP-ANSWER-2: a held slot says nothing about the floor, so a read under it is refused while its closure stays owed.
fn a_held_slot_is_no_floor(refusal: HomeRefusal)
    requires refusal is Busy,
{
    let none_stands = proves_no_floor(refusal);
    let owed = leaves_closure_owed(refusal);
    assert(!none_stands && owed);
}

}
