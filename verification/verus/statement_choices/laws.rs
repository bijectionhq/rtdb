//! What the choices of a session's statement keep.

use super::arrow_step::{ArrowBinds, ArrowOpens, arrow_binds, arrow_opens};
use super::placement_step::{Absent, absent, takes};
use super::prepared_result::PreparedResult;
use super::rebind_step::{Rebinds, plans_in_the_query, rebinds};
use super::show_step::{ProgressAsked, Shown, needs_progress_authority, progress_shown};
use vstd::prelude::*;

verus! {

/// CHOICE-1: a request that no session bound hears the same of a database that is not here as of one that does not exist.
fn an_unbound_request_never_hears_that_a_placement_is_gone(same_name: Option<bool>) {
    let hears = absent(false, same_name);
    assert(hears is NotAdmitted);
}

/// CHOICE-2: a bound request is served by its own attachment or by none. It waits only for the one of its own name.
fn a_bound_request_takes_no_other_attachment(same_name: Option<bool>) {
    let taken = takes(Some(false));
    assert(!taken);
    let hears = absent(true, same_name);
    assert(hears is Follows ==> same_name == Some(true));
    assert(!(hears is NotAdmitted));
}

/// CHOICE-3: every SHOW that reads the progress of a database is one that only a reader of every row may run.
fn a_show_of_progress_needs_the_authority(shown: Shown, checked: bool) {
    let reads = progress_shown(shown, checked);
    let guarded = needs_progress_authority(ProgressAsked::Shows(shown));
    assert(reads.await_token || reads.snapshot_token || reads.last_error || reads.databases ==> guarded);
}

/// CHOICE-4: a statement that writes binds no query, and no argument is dropped or missed.
fn a_statement_binds_with_all_its_arguments(writes: bool, given: usize, parameters: usize) {
    let binds = rebinds(writes, given, parameters);
    assert(binds is Binds ==> !writes && given == parameters);
}

/// CHOICE-5: a plan is made a second time at most once, since the query's budget is then the one that it is made in.
fn a_plan_is_made_again_only_in_another_budget(ran_out: bool) {
    let again = plans_in_the_query(ran_out, true);
    assert(!again);
}

/// CHOICE-6: a tracked query opens with one argument for each parameter, and never by the way that records no read.
fn a_tracked_query_records_its_reads(empty: bool, plain: bool, all_given: bool) {
    let opens = arrow_opens(empty, plain, true, all_given);
    assert(!(opens is Direct));
    assert(!(opens is Values) ==> all_given && !empty);
}

/// CHOICE-7: a row that no rule binds is read as values, and never opens under types that are not its own.
fn a_row_that_no_rule_binds_is_read_as_values(track: bool, collections: bool) {
    let binds = arrow_binds(track, false, collections, false, false);
    assert(binds is Values);
}

/// CHOICE-8: a write has a use of its rows, and none of the ways that a query alone is opened by.
fn a_write_is_no_query(result: &PreparedResult) {
    let writes = result.is_dml();
    let used = result.row_use();
    let projects = result.projects_parameters();
    let confines = result.confines_iid_scan();
    assert(writes == (used is Some));
    assert(writes ==> !projects && !confines);
}

} // verus!
