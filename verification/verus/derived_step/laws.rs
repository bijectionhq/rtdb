// What the writer does with the files of a derived job (`rtdb_writer` `FlushWriter::publish_derived`).
use crate::derived_step::{DerivedStep, PlanningRoot, derived_step, keeps_judgement};
use vstd::prelude::*;

verus! {

/// Only a record that the catalog takes is published, with its sketches, and never against a root it was not planned at.
pub fn only_a_current_record_is_published(applied: bool, lacks_sketches: bool, root: PlanningRoot)
{
    let step = derived_step(applied, lacks_sketches, root);
    assert(step is Publish ==> applied && !lacks_sketches && (root is Unbound || root is Same));
}

/// A refusal of the catalog is the answer, whatever moved meanwhile.
pub fn a_refusal_is_answered(lacks_sketches: bool, root: PlanningRoot)
{
    let step = derived_step(false, lacks_sketches, root);
    assert(step is Answer);
}

/// Missing sketches require a new preparation before a planning root can decide the outcome.
pub fn missing_sketches_take_precedence(root: PlanningRoot) {
    let step = derived_step(true, true, root);
    assert(step is SketchesMoved);
}

/// A job with its sketches can proceed exactly when its planning root permits it.
pub fn the_root_selects_the_next_step(root: PlanningRoot) {
    let step = derived_step(true, false, root);
    match root {
        PlanningRoot::Unknown => assert(step is NoWriter),
        PlanningRoot::Moved => assert(step is RootMoved),
        PlanningRoot::Unbound | PlanningRoot::Same => assert(step is Publish),
    }
}

/// Even at the same head, changing the compaction horizon invalidates the preparation.
pub fn the_same_head_requires_the_same_horizon(prepared_horizon: i64, horizon: i64) {
    let kept = keeps_judgement(true, prepared_horizon, horizon);
    assert(kept <==> prepared_horizon == horizon);
}

/// A judgement made at another head is never used.
pub fn a_judgement_of_another_head_is_made_again(prepared_horizon: i64, horizon: i64)
{
    let kept = keeps_judgement(false, prepared_horizon, horizon);
    assert(!kept);
}

}
