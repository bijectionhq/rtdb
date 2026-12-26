// What the callers of a guarded write rely on.
use crate::{
    adapter::AppendMark, erase::binding::AdoptionEvidence, effects::{CatalogEffect, Effects, RowEffect}, generation_floor::GenerationLease, id::{EntityId, TableRef},
    looked_up::OwnAnswers, model::{BindingRetirement, Declaration, FenceAdmission, FenceGate, FencePremises},
    reservation::Turn, submission::GuardedWrite, submit::{SubmitWork, decision::Binding}, timestamp::Timestamp,
};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Even an empty payload is a present tag. Without Permit provenance it cannot be committed.
fn a_client_tag_survives_only_with_provenance(
    write: GuardedWrite, version: u32, payload: &[u8], permit: Option<u64>,
) {
    match crate::admission::ClientAdmissionTag::checked(version, payload) {
        Err(_) => { assert(version != 1 || payload@.len() > 1024); }
        Ok(tag) => {
            assert(version == 1 && payload@.len() <= 1024);
            let bound = write.with_client_admission_tag(Some(tag));
            match crate::submission::evidence(permit, bound.client_admission_tag) {
                Err(_) => { assert(permit is None); }
                Ok(Some((provenance, Some(kept)))) => {
                    let bytes = kept.payload();
                    assert(permit == Some(provenance) && bytes@ == payload@);
                }
                Ok(None) | Ok(Some((_, None))) => { assert(false); }
            }
        }
    }
}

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

/// A write without a typed submission is refused where the writer relies on what it binds. So a fence, its gate and its
/// lineage never go missing in silence.
fn a_write_without_a_submission_takes_no_fence(
    stamped: GuardedWrite, fenced: GuardedWrite, gated: GuardedWrite, admitted: GuardedWrite, counted: GuardedWrite, leased: GuardedWrite,
    cover: Option<u64>, fences: FencePremises, gate: FenceGate, admission: FenceAdmission, count: u64, live_until: Option<Timestamp>,
)
    requires
        stamped.adapter is None, fenced.adapter is None, gated.adapter is None, admitted.adapter is None, counted.adapter is None,
        leased.adapter is None,
{
    let taken = stamped.with_custody_edep(cover).is_ok() || fenced.with_fence_premises(fences).is_ok()
        || gated.with_fence_gate(gate).is_ok() || admitted.with_fence_admission(admission).is_ok()
        || counted.with_fence_read_count(count).is_ok() || leased.with_publication_lease(live_until).is_ok();
    assert(!taken);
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
