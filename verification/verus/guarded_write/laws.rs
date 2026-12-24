// What the callers of a guarded write rely on.
use crate::{
    adapter::AppendMark, effects::{Effects, RowEffect}, generation_floor::GenerationLease, model::BindingRetirement,
    reservation::Turn, submission::GuardedWrite, submit::{SubmitWork, decision::Binding},
};
use vstd::prelude::*;

verus! {

/// A request without a typed submission takes nothing that the writer binds to one: it stays what was admitted.
fn a_request_without_a_submission_takes_nothing(
    request: GuardedWrite, decision: Option<Binding>, lease: Option<GenerationLease>, retirement: Option<BindingRetirement>,
    work: Option<SubmitWork>, append: AppendMark, turn: Turn, span: bool,
)
    requires request.adapter is None,
{
    let bound = request.with_decision(decision).with_generation_lease(lease).with_span(span);
    let bound = bound.with_binding_retirement(retirement).with_submit_work(work).with_append_mark(append);
    let bound = bound.with_turn(turn).with_closed_ancestors();
    assert(bound == request);
    let leased = bound.has_generation_lease();
    let planned = bound.plans_held_copies();
    assert(!leased && !planned);
}

/// A request that only validates neither erases nor writes, whichever of its branches applies.
fn a_request_that_only_validates_changes_nothing(request: &GuardedWrite) {
    if request.validates_only() {
        let used = request.then.used().and(request.otherwise.used());
        assert(!used.erases && !used.writes);
    }
}

/// An erase is told among the effects of its branch, wherever it stands in it.
fn an_erase_is_told_wherever_it_stands(rows: Vec<RowEffect>, at: usize)
    requires at < rows@.len(), rows@[at as int].erases(),
{
    let branch = Effects::rows(rows);
    let used = branch.used();
    assert(branch.rows@[at as int].erases());
    assert(used.erases);
}

}
