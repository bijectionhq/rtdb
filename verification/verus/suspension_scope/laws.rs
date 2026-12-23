// What a caller may conclude from the answer for the writer epoch that it names.
use crate::fork_list_step::ForkGrowth;
use crate::suspension_step::{more_forks, scope_answer, MoreForks, ScopeAnswer, Stands};
use vstd::prelude::*;

verus! {

/// A receipt lets its reader drop or restore the database, so at most one epoch gets it.
pub fn two_epochs_never_get_one_receipt(a: u64, b: u64, current: u64, retired: u64, stands: Stands)
    requires a != b,
{
    let first = scope_answer(a, current, retired, stands);
    let second = scope_answer(b, current, retired, stands);
    assert(!(first is Receipt && second is Receipt));
}

/// While a suspension stands or its resume is under way, no epoch is told that the database runs.
pub fn a_held_database_never_runs(asked: u64, current: u64, retired: u64, epoch: u64) {
    let out = scope_answer(asked, current, retired, Stands::Held { epoch });
    assert(!(out is Running));
}

/// The caller that suspended can always read its receipt back, also after the resume retired its epoch.
pub fn the_suspended_epoch_reads_its_receipt(epoch: u64, current: u64, retired: u64) {
    let out = scope_answer(epoch, current, retired, Stands::Held { epoch });
    assert(out is Receipt);
}

/// No erase under a suspension and no resume that is not done makes a later epoch look as if the suspension had ended.
/// `retired` and `current` are free, so this holds after any number of erases.
pub fn a_later_epoch_is_told_of_the_suspension(asked: u64, current: u64, retired: u64, epoch: u64)
    requires epoch < asked,
{
    let out = scope_answer(asked, current, retired, Stands::Held { epoch });
    assert(out is AnotherSuspension);
}

/// Following the epoch that a refusal of a retired one names ends after one step: at the receipt of the suspension that
/// stands, or at the serving writer. Only where the head's own epoch is retired does it end at the answer that no writer is
/// in force. The named epoch is a later one, so a caller whose steps meet changes of the head never comes back to an epoch.
/// The end of a database is answered before this decision, for every epoch.
pub fn a_retired_epoch_leads_to_where_the_database_stands(asked: u64, current: u64, retired: u64, stands: Stands) {
    if let ScopeAnswer::Retired { in_force } = scope_answer(asked, current, retired, stands) {
        let next = scope_answer(in_force, current, retired, stands);
        assert(asked < in_force);
        assert(stands is Held ==> next is Receipt);
        assert(stands is Suspending ==> next is NotYet);
        assert(stands is Serving ==> in_force == current);
        assert(stands is Serving && retired < current ==> next is Running);
        assert(stands is Serving && current <= retired ==> next is NoWriter);
    }
}

/// Only a page that carries the receipt says that a suspension keeps its list complete.
pub fn a_page_without_a_receipt_never_claims_a_suspension(growth: ForkGrowth) {
    let out = more_forks(growth, false);
    assert(!(out is WhileSuspended));
}

}
