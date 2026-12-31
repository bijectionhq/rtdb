// What the callers of a guarded write rely on.
use crate::{
    adapter::AppendMark, admission_step::{agree_incarnation, strongest}, effects::CatalogEffect, id::{EntityId, TableRef},
    looked_up::OwnAnswers, model::{Declaration, PlacedEntity, Row},
    reservation::Turn, submit::{DatabaseIncarnation, SubmitWork, decision::Binding}, timestamp::Timestamp,
};
use std::sync::Arc;

type Effects = crate::effects::Effects<Row, PlacedEntity, Declaration>;
type RowEffect = crate::effects::RowEffect<Row, PlacedEntity>;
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

/// The first part fixes the incarnation of a publication, and every later part must name the same one.
fn the_parts_of_a_publication_name_one_incarnation(first: DatabaseIncarnation, second: DatabaseIncarnation) {
    let held = agree_incarnation(None, first);
    assert(held == Some(first));
    let agreed = agree_incarnation(held, second);
    assert(agreed is Some <==> first == second);
}

/// However many prefixes prove a guard, the evidence kept is one of them and covers as much as any.
fn repeated_prefixes_never_lose_coverage(held: (u64, [u8; 32]), first: (u64, [u8; 32]), second: (u64, [u8; 32])) {
    let kept = strongest(held, first);
    let last = strongest(kept, second);
    assert(last == held || last == first || last == second);
    assert(last.0 >= held.0 && last.0 >= first.0 && last.0 >= second.0);
}

}
