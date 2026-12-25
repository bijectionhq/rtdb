// What an arm of a due relies on when it finds the item armed already.
use crate::meet_step::{Meeting, answers, meeting};
use vstd::prelude::*;

verus! {

/// An act may have read before the arm. The first arm that meets its claim leaves a mark, whatever else the arm brings.
fn no_arm_is_lost_to_an_act_that_read_before_it(forward: bool, renews: bool, extends: bool, always: bool) {
    let met = meeting(forward, renews, true, true, extends, always);
    assert(met is Written);
}

/// An arm takes no item away from the node that holds it.
fn an_arm_moves_no_item_that_is_claimed(forward: bool, renews: bool, marks: bool, extends: bool, always: bool) {
    let met = meeting(forward, renews, true, marks, extends, always);
    assert(!(met is Forward) && !(met is Renewed));
}

/// An attempt that takes a timer over makes it a new one, so the clear of the earlier attempt does not hit it.
fn a_timer_that_is_taken_over_is_a_new_one(extends: bool, always: bool) {
    let met = meeting(false, true, false, false, extends, always);
    assert(met is Renewed);
}

/// Two obligations of one kind that only a token tells apart never answer for each other.
fn an_obligation_with_a_token_answers_for_itself_alone(same_deadline: bool, for_now: bool, retimed: bool) {
    let same = answers(false, false, same_deadline, for_now, retimed);
    assert(!same);
}

}
