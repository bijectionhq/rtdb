//! No reading that fails now ends a database, and no order ends commits that it could not have seen.
use crate::drop_judge_step::{
    Hidden, Incident, LedgerWord, Ledgers, Ordered, UnderRestore, Unparkable, fits_incident, ledger_word, may_precede_commits, names_no_freeze,
    drop_epoch_for, takes_no_suspension, under_restore,
};
use vstd::prelude::*;

verus! {

/// An outage of the ledgers alone is no reason to end a head that a writer could still park.
fn an_outage_ends_nothing() {
    let word = ledger_word(Ledgers::Unread { for_good: false }, false);
    assert(!(word is Never));
}

/// An order over a head that nobody can suspend is taken only with the epoch of the head and without a fence, and only if that
/// epoch committed nothing.
fn an_order_without_a_freeze_misses_no_commit(why: Unparkable, named: Option<u64>, head: u64, fence: bool, tail: bool, rolled: bool)
    requires !(why is LastVersions),
{
    let refused = names_no_freeze(Some(why), false, named, head, fence);
    let reported = drop_epoch_for(None, head);
    let late = may_precede_commits(Some(why), false, true, tail, rolled);
    assert(!refused && !late <==> (named is None || named == Some(reported)) && !fence && !tail && !rolled);
}

/// Where a suspension stands over a broken ledger, the order names that suspension and not the head.
fn a_suspension_is_named_where_one_stands(why: Unparkable, frozen: u64, head: u64)
    requires !(why is LastVersions),
{
    let barred = takes_no_suspension(false, Some(why), true);
    let reported = drop_epoch_for(Some(frozen), head);
    assert(reported == frozen);
    assert(!barred);
}

/// Without the owner's statement, a restore that can still be finished keeps its database.
fn a_restore_that_can_be_finished_keeps_its_database(ledgers_open: bool, damaged: bool) {
    let settles = under_restore(Hidden::Settles, ledgers_open, damaged, false);
    let stamp = under_restore(Hidden::Stamp { lost: false }, ledgers_open, damaged, false);
    let unread = under_restore(Hidden::Unread, ledgers_open, damaged, false);
    assert(settles is Finishable || settles is AskLedgers || settles is AskOwner);
    assert(stamp is Finishable || stamp is AskLedgers || stamp is AskOwner);
    assert(unread is AskReceipt);
}

/// The order for one incident never reads as the order for another one.
fn another_incident_is_refused(replaced: bool, of_this: bool) {
    let fits = fits_incident(Ordered::Quarantine { replaced }, Incident::Kept { of_this, named: false });
    assert(!fits);
}

}
