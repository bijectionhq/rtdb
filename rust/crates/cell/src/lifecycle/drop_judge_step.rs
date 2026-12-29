//! When a Drop may end a head that no writer can park, and which record says so of an End. Verus area `drop_judge`.
//!
//! A database whose head takes no suspension cannot be frozen before its Drop is ordered. So a Drop of one needs a reason that
//! lasts, and an order that no commit can have followed. A reading that fails now is no such reason, unless the owner stated
//! that what only a writer could still tell is given up.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why no writer can park an open log, so that a Drop has to end the database directly.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unparkable {
    /// An erase ledger that every writer of the database reads lost an entry.
    LostEntry,
    /// Such a ledger lists an entry that cannot be read under a mark at no position. It is damaged for good, or the order gives
    /// up what only a writer could still tell.
    UnreadEntry,
}

/// What the erase ledgers say that every writer of the database reads.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ledgers {
    /// Every entry that a writer needs is there and opens.
    Whole,
    Lost,
    /// An entry is listed and does not open. `for_good` says that no later reading opens it.
    Unread { for_good: bool },
}

/// What follows for a writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LedgerWord {
    /// The ledgers keep no writer out.
    Opens,
    /// No writer opens or parks the head again.
    Never(Unparkable),
    /// Nothing is known now. A later reading decides it.
    NotNow,
}

/// `gives_up` is the statement of the order that what only a writer could still tell is given up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Opens <==> ledgers is Whole,
    out is NotNow <==> ledgers == (Ledgers::Unread { for_good: false }) && !gives_up,
    out matches LedgerWord::Never(why) ==> why is LostEntry && ledgers is Lost || why is UnreadEntry && ledgers is Unread,
))]
pub(super) fn ledger_word(ledgers: Ledgers, gives_up: bool) -> LedgerWord {
    match ledgers {
        Ledgers::Whole => LedgerWord::Opens,
        Ledgers::Lost => LedgerWord::Never(Unparkable::LostEntry),
        Ledgers::Unread { for_good } => {
            if for_good || gives_up { LedgerWord::Never(Unparkable::UnreadEntry) } else { LedgerWord::NotNow }
        }
    }
}

/// Whether an erase ledger keeps every writer from opening. Then the head takes no suspension either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> unparkable == Some(Unparkable::LostEntry) || unparkable == Some(Unparkable::UnreadEntry),
))]
pub(super) fn is_of_ledger(unparkable: Option<Unparkable>) -> bool {
    matches!(unparkable, Some(Unparkable::LostEntry | Unparkable::UnreadEntry))
}

/// Whether nothing can suspend the head, so that its own epoch may stand in an order for the one that a suspension froze. A
/// suspension that stands over a lost entry keeps its own epoch and fence, and an order names those.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> quarantined || (unparkable is Some && !suspended),
))]
pub(super) fn takes_no_suspension(quarantined: bool, unparkable: Option<Unparkable>, suspended: bool) -> bool {
    quarantined || (unparkable.is_some() && !suspended)
}

/// The refusal names the suspension's scope even if the parked head has since changed epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    suspended is None ==> out == writer_epoch,
    suspended is Some ==> suspended == Some(out),
))]
pub(super) fn drop_epoch_for(suspended: Option<u64>, writer_epoch: u64) -> u64 {
    match suspended { Some(epoch) => epoch, None => writer_epoch }
}

/// Whether a scoped order can precede a commit in a writer epoch without a suspension.
/// `opened_at` is the last record that the writer of that epoch found, and `tip` the last one of the log now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_barred_unsuspended(unparkable, suspended) && scoped && opened_at < tip,
))]
pub(super) fn may_precede_commits(
    unparkable: Option<Unparkable>, suspended: bool, scoped: bool, opened_at: u64, tip: u64,
) -> bool {
    is_of_ledger(unparkable) && scoped && !suspended && opened_at < tip
}

#[cfg(verus_keep_ghost)]
verus! {

/// A ledger bars every writer, and nobody suspended the head.
pub(super) open spec fn is_barred_unsuspended(unparkable: Option<Unparkable>, suspended: bool) -> bool {
    !suspended && (unparkable == Some(Unparkable::LostEntry) || unparkable == Some(Unparkable::UnreadEntry))
}

} // verus!
