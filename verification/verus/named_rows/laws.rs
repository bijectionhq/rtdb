// What a review that passes says of the keys in the live deadline index.
//
// Left open: that the caller gives every row that the index names, that what an erase reached is what the ledger entries say, and that the
// census of the newest root holds every version that is in force now or later. A version whose valid time is over is in no
// census, so its row holds the erase until the sweep takes its entry out.

use crate::named_rows::{NamedRow, Reached, holds_erase, stands};
use vstd::prelude::*;

verus! {

/// LAW: where the review passes, no row that lost versions is named without a version that is left.
pub(crate) fn a_passed_review_names_no_ended_row(rows: &[NamedRow], at: usize)
    requires at < rows@.len(), rows@[at as int].reached,
{
    if holds_erase(rows).is_none() {
        assert(exists|i: int| 0 <= i < rows@[at as int].versions@.len()
            && stands(#[trigger] rows@[at as int].versions@[i]));
    }
}

/// LAW: a named row of which the newest root has no version holds the erase that reached it.
pub(crate) fn a_named_row_without_a_version_holds(rows: &[NamedRow], at: usize)
    requires at < rows@.len(), rows@[at as int].reached, rows@[at as int].versions@.len() == 0,
{
    let held = holds_erase(rows);
    assert(!crate::named_rows::may_stay(rows@[at as int]));
    assert(held is Some);
}

/// LAW: a row that was written again after its erase does not hold it, so an erase ends also where its rows come back.
pub(crate) fn a_row_written_again_holds_nothing(rows: &[NamedRow], erase: u64, again: usize)
    requires
        rows@.len() == 1, again < rows@[0].versions@.len(), rows@[0].versions@[again as int].shown,
        rows@[0].versions@[again as int].reached == Reached::Through(erase),
        rows@[0].versions@[again as int].version > erase,
{
    let held = holds_erase(rows);
    assert(stands(rows@[0].versions@[again as int]));
    assert(held is None);
}

}
