// The one authority cut of a cell.
use crate::cut_step::{HeldCut, activating, beginning};
use vstd::prelude::*;

verus! {

/// CUT-1: once a plan stands, no beginning writes.
fn the_first_plan_stands(held: HeldCut) {
    let out = beginning(Some(held), ());
    assert(!(out is Write));
}

/// CUT-2: an active cut is written by neither step, whatever the caller brings.
fn an_active_cut_is_final(same_plan: bool, same_closure: bool) {
    let begin = beginning(Some(HeldCut::Active { same_plan, same_closure }), ());
    let activate = activating(Some(HeldCut::Active { same_plan, same_closure }), ());
    assert(!(begin is Write) && !(activate is Write));
}

/// CUT-3: a closure is written only over the plan that it closes.
fn only_a_begun_plan_becomes_active() {
    let unbegun = activating(None, ());
    let foreign = activating(Some(HeldCut::Closing { same_plan: false }), ());
    assert(unbegun is Refuse && foreign is Refuse);
}

}
