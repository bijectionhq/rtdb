// What the callers of a guarded write rely on.
use crate::{
    adapter::AppendMark, erase::binding::AdoptionEvidence, effects::{CatalogEffect, Effects, RowEffect}, generation_floor::GenerationLease, id::{EntityId, TableRef},
    looked_up::OwnAnswers, model::{BindingRetirement, Declaration, FenceAdmission, FenceGate, FencePremises},
    reservation::Turn, submission::GuardedWrite, submit::{SubmitWork, decision::Binding}, timestamp::Timestamp,
};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// A request without a typed submission takes nothing that the writer binds to one: it stays what was admitted.
fn a_request_without_a_submission_takes_nothing(
    request: GuardedWrite, decision: Option<Binding>, lease: Option<GenerationLease>, retirement: Option<BindingRetirement>,
    work: Option<SubmitWork>, append: AppendMark, turn: Turn, span: bool, own: Arc<OwnAnswers>, evidence: Arc<AdoptionEvidence>,
)
    requires request.adapter is None,
{
    let bound = request.with_decision(decision).with_generation_lease(lease).with_span(span);
    let bound = bound.with_binding_retirement(retirement).with_submit_work(work).with_append_mark(append);
    let bound = bound.with_turn(turn).with_closed_ancestors();
    let bound = bound.with_looked_up(own).with_binding_adoption(evidence);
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

/// The rights to an erase are judged at the table that it names.
fn an_erase_tells_the_table_that_it_names(table: TableRef, ids: Vec<EntityId>, permit_digest: Option<[u8; 32]>) {
    let erase = RowEffect::Erase { table, ids, permit_digest };
    let told = erase.table();
    assert(*told == table);
}

/// So are the rights to a declaration.
fn a_declaration_tells_the_table_that_it_names(table: TableRef, change: Declaration) {
    let declare = CatalogEffect::Declare { table, change };
    let told = declare.table();
    assert(*told == table);
}

}
