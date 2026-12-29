//! No reading that fails now ends a database, and no order ends commits that it could not have seen.
use crate::drop_judge_step::{
    LedgerWord, Ledgers, Unparkable, drop_epoch_for, ledger_word, may_precede_commits, takes_no_suspension,
};
use vstd::prelude::*;

verus! {

/// An outage of the ledgers alone is no reason to end a head that a writer could still park.
fn an_outage_ends_nothing() {
    let word = ledger_word(Ledgers::Unread { for_good: false }, false);
    assert(!(word is Never));
}

/// A scoped order passes over an unfrozen head only where the log ends where the writer of that epoch found it.
fn an_order_without_a_freeze_misses_no_commit(why: Unparkable, head: u64, opened_at: u64, tip: u64)
    requires opened_at <= tip,
{
    let reported = drop_epoch_for(None, head);
    let late = may_precede_commits(Some(why), false, true, opened_at, tip);
    assert(reported == head);
    assert(!late <==> opened_at == tip);
}

/// Where a suspension stands over a broken ledger, the order names that suspension and not the head.
fn a_suspension_is_named_where_one_stands(why: Unparkable, frozen: u64, head: u64) {
    let barred = takes_no_suspension(false, Some(why), true);
    let reported = drop_epoch_for(Some(frozen), head);
    assert(reported == frozen);
    assert(!barred);
}

}
