// What a caller may conclude from the answer for the writer epoch that it names.
use crate::fork_list_step::ForkGrowth;
use crate::suspension_step::{more_forks, scope_answer, MoreForks, ScopeAnswer, Stands};
use vstd::prelude::*;

verus! {

/// A receipt lets its reader drop or restore the database, so at most one epoch gets it.
pub fn two_epochs_never_get_one_receipt(a: u64, b: u64, retired: u64, stands: Stands)
    requires a != b,
{
    let first = scope_answer(a, retired, stands);
    let second = scope_answer(b, retired, stands);
    assert(!(first is Receipt && second is Receipt));
}

/// While a suspension stands or its resume is under way, no epoch is told that the database runs.
pub fn a_held_database_never_runs(asked: u64, retired: u64, epoch: u64) {
    let out = scope_answer(asked, retired, Stands::Held { epoch });
    assert(!(out is Running));
}

/// The caller that suspended can always read its receipt back, also after the resume retired its epoch.
pub fn the_suspended_epoch_reads_its_receipt(epoch: u64, retired: u64) {
    let out = scope_answer(epoch, retired, Stands::Held { epoch });
    assert(out is Receipt);
}

/// Only a page that carries the receipt says that a suspension keeps its list complete.
pub fn a_page_without_a_receipt_never_claims_a_suspension(growth: ForkGrowth) {
    let out = more_forks(growth, false);
    assert(!(out is WhileSuspended));
}

}
