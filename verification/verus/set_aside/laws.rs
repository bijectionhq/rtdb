//! One damaged head stops no other database, and nobody mistakes an unread head for a damaged one.

use super::set_aside::{LedgerMark, Place, Seen, disposable, place, waits};
use vstd::prelude::*;

verus! {

/// SET-ASIDE-1: a head that is damaged serves nothing. It is no home and nobody disposes of it.
fn a_damaged_head_serves_nothing() {
    let out = place(Seen::Damaged);
    assert(!(out is Home) && !(out is Open));
    let drops = disposable(out);
    assert(!drops);
}

/// SET-ASIDE-2: a head that nobody could read keeps the rebuild open.
fn an_unread_head_keeps_the_rebuild_open() {
    let out = place(Seen::Unread);
    assert(out is Open);
}

/// SET-ASIDE-3: a rebuild that goes on past a damaged head passes over no ledger of its lineage. `ledger` is the truth, and
/// a home marks its annex before it is one.
fn a_rebuild_passes_over_no_ledger(mark: LedgerMark, named: bool, ledger: Ghost<bool>) -> (goes_on: bool)
    requires ledger@ && mark is Unmarked ==> named,
    ensures goes_on ==> !ledger@,
{
    !waits(mark, named)
}

/// SET-ASIDE-4: a damaged head that is certainly no ledger of the lineage holds up nobody.
fn a_damaged_head_that_is_no_ledger_holds_up_nobody() {
    let out = waits(LedgerMark::Unmarked, false);
    assert(!out);
}

}
