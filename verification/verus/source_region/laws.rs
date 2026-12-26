// An erase of a family imported from a lost region is not purged by what this storage domain destroyed alone
// (RTDB `Erase.ReplacedRegion`).
use crate::source_region::{PurgeStanding, carried_observation, purge_standing};
use vstd::prelude::*;

verus! {

fn a_carried_purge_records_the_exact_stamp(destroyed: bool, pending: bool, recorded: Option<i64>, at: i64) {
    let observed = carried_observation(destroyed, pending, recorded);
    assert(observed == Some(at) <==> (destroyed && !pending && recorded == Some(at)));
    let repeated = carried_observation(destroyed, pending, observed);
    assert(repeated == observed);
}

/// SOURCE-REGION-1: no settlement of this storage domain purges an erase while a lost region has no statement.
fn an_imported_family_waits_for_a_statement(settled_here: bool) {
    let out = purge_standing(settled_here, true);
    assert(!(out is Purged));
}

/// SOURCE-REGION-2: the lost region is named only once nothing is owed here.
fn a_region_is_named_only_after_everything_here_settled(region_outstanding: bool) {
    let out = purge_standing(false, region_outstanding);
    assert(out is Owed);
}

/// SOURCE-REGION-3: a family founded here, or one whose every lost region is stated destroyed, is purged by its receipt.
fn a_family_no_region_holds_is_purged_by_its_receipt() {
    let out = purge_standing(true, false);
    assert(out is Purged);
}

}
