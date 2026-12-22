// A node of a cell with regional recovery answers a read only under a young observation that its cell still serves
// (RTDB `Read.ReturnedRegion`).
use crate::region_answer::{RegionAnswer, admit_region, region_answer};
use vstd::prelude::*;

verus! {

/// REGION-ANSWER-1: once a replacement was observed, no later observation makes the node answer again.
fn a_replaced_cell_never_answers(witnessed: bool, age_us: u64, lives_us: u64) {
    let out = region_answer(true, witnessed, age_us, lives_us);
    assert(out is Replaced);
}

/// REGION-ANSWER-2: an observation answers nothing once its life is over.
fn an_observation_ends(replaced: bool, witnessed: bool, age_us: u64, lives_us: u64)
    requires
        lives_us <= age_us,
{
    let out = region_answer(replaced, witnessed, age_us, lives_us);
    assert(!(out is Served));
}

/// REGION-ANSWER-3: a node that never reached the witness answers nothing.
fn an_unwitnessed_node_answers_nothing(replaced: bool, age_us: u64, lives_us: u64) {
    let out = region_answer(replaced, false, age_us, lives_us);
    assert(!(out is Served));
}

/// REGION-ANSWER-4: a healthy region that reaches the witness answers.
fn a_healthy_region_answers(age_us: u64, lives_us: u64)
    requires
        age_us < lives_us,
{
    let out = region_answer(false, true, age_us, lives_us);
    assert(out is Served);
}

/// REGION-ANSWER-5: nothing clears an answer of a cell that was replaced, or of a node whose observation ended.
fn no_evidence_without_a_serving_region(replaced: bool, witnessed: bool, age_us: u64, lives_us: u64)
    requires
        replaced || !witnessed || lives_us <= age_us,
{
    let out = admit_region(Some(region_answer(replaced, witnessed, age_us, lives_us)));
    assert(out is Err);
}

/// REGION-ANSWER-6: a cell without regional recovery answers, since no replacement of it can exist.
fn a_cell_without_recovery_answers() {
    let out = admit_region(None);
    assert(out is Ok);
}

} // verus!
