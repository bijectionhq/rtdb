// When an armed item fires sooner than it stands (Lean `RTDB.Due.Arming`).
use crate::arm_step::{brings_forward, fires_again_now};
use vstd::prelude::*;

verus! {

/// An arm for now moves an unclaimed item that waits as an earlier act asked.
pub fn a_request_for_now_is_not_absorbed(advance: bool) {
    let moved = brings_forward(advance, true, true, false, true);
    assert(moved);
}

/// No arm moves a claimed item, whose act still runs.
pub fn a_claim_keeps_its_time(advance: bool, owes_now: bool, as_asked: bool, sooner: bool) {
    let moved = brings_forward(advance, owes_now, as_asked, true, sooner);
    assert(!moved);
}

/// Only an arm that may move any item moves one that waits or backs off, so reports do not raise the rate of a failing act.
pub fn a_report_leaves_a_waiting_item(owes_now: bool, claimed: bool, sooner: bool) {
    let moved = brings_forward(false, owes_now, false, claimed, sooner);
    assert(!moved);
}

/// The later time that an act names does not stand over an arm that met its claim.
pub fn a_met_claim_fires_again(every_end: bool) {
    let now = fires_again_now(every_end, true, true, true);
    assert(now);
}

/// A claim that no arm met keeps the time that its fire named.
pub fn an_unmet_claim_waits(every_end: bool, succeeded: bool, pays_all: bool) {
    let now = fires_again_now(every_end, succeeded, pays_all, false);
    assert(!now);
}

}
