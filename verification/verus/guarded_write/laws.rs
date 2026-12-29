// What the callers of a guarded write rely on.
use crate::{
    adapter::AppendMark, effects::{CatalogEffect, Effects, RowEffect}, id::{EntityId, TableRef},
    looked_up::OwnAnswers, model::Declaration,
    reservation::Turn, submit::{SubmitWork, decision::Binding}, timestamp::Timestamp,
};
use std::sync::Arc;

type GuardedWrite = crate::submission::GuardedWrite<SubmitWork, crate::query_witness::QueryReplay>;
use vstd::prelude::*;

verus! {

fn the_default_branch_needs_no_write_or_erase_rights() {
    let branch = Effects::default();
    let used = branch.used();
    assert(!used.writes && !used.erases);
}

/// A request without a typed submission takes nothing that the writer binds to one: it stays what was admitted.
fn a_request_without_a_submission_takes_nothing(
    request: GuardedWrite, decision: Option<Binding>,
    work: Option<SubmitWork>, append: AppendMark, turn: Turn, span: bool, own: Arc<OwnAnswers>,
)
    requires request.adapter is None,
{
    let bound = request.with_decision(decision).with_span(span);
    let bound = bound.with_submit_work(work).with_append_mark(append);
    let bound = bound.with_turn(turn).with_closed_ancestors();
    let bound = bound.with_looked_up(own);
    assert(bound == request);
    let refused = bound.with_expected_incarnation(None);
    assert(refused is Err);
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
fn an_erase_tells_the_table_that_it_names(table: TableRef, ids: Vec<EntityId>) {
    let erase = RowEffect::Erase { table, ids };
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
