use vstd::prelude::*;

use crate::entry_step::{judge_entry, Entry};

verus! {

/// A seat held only to erase answers every other use that the database is suspended, also once it is handed off or closing.
pub fn a_held_erase_seat_never_answers_not_held(handed_off: bool, serving: bool) {
    let answer = judge_entry(true, false, handed_off, serving);
    assert(answer is Suspended);
}

pub fn an_erasure_enters_a_serving_erase_seat() {
    let answer = judge_entry(true, true, false, true);
    assert(answer is Entered);
}

}
