//! What a file that was masked under two marks may claim, and what an admitted rewrite applied.

use crate::ledger_mark::{LedgerMark, admit_publication};
use crate::mask_step::{PublicationAdmission, reaching};
use vstd::prelude::*;

verus! {

/// An admitted plan that grants no ledger mask cannot have missed an erase in the current chain.
fn no_current_erase_without_a_planned_entry(planned: &LedgerMark, current: &LedgerMark)
{
    let grants_mask = planned.has_erase();
    if let PublicationAdmission::Admit = admit_publication(planned, current) {
        if !grants_mask {
            assert forall|k: int| 0 <= k < current.0@.len() implies (#[trigger] current.0@[k]).1 is None by {
                assert(planned.at(current.0@[k].0) is None);
                assert(planned.at(current.0@[k].0) == current.0@[k].1);
            }
            let present = current.has_erase();
            assert(!present);
        }
    }
}

/// LEDGER-MARK-1: a root with versions masked under either of two marks claims no erase that one of the two lacked.
fn the_older_mark_claims_only_what_both_applied(one: &LedgerMark, other: &LedgerMark, erases: &LedgerMark)
{
    let claimed = one.earliest(other);
    if claimed.covers(erases) {
        assert forall|k: int| 0 <= k < erases.0@.len() implies
            reaching(one.at(erases.0@[k].0), (#[trigger] erases.0@[k]).1) && reaching(other.at(erases.0@[k].0), erases.0@[k].1) by {
            assert(reaching(claimed.at(erases.0@[k].0), erases.0@[k].1));
        }
        let both = one.covers(erases) && other.covers(erases);
        assert(both);
    }
}

/// LEDGER-MARK-2: a rewrite that is admitted applied every erase that counts, and none that doesn't.
fn an_admitted_rewrite_applied_what_counts(planned: &LedgerMark, current: &LedgerMark)
{
    if let PublicationAdmission::Admit = admit_publication(planned, current) {
        let applied = planned.covers(current);
        assert(applied);
        assert(forall|k: int| 0 <= k < current.0@.len() ==> reaching((#[trigger] current.0@[k]).1, planned.at(current.0@[k].0)));
    }
}

}
