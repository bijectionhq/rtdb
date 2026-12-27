//! When a Drop may end a head that no writer can park, and which record says so of an End. Verus area `drop_judge`.
//!
//! A database whose head takes no suspension cannot be frozen before its Drop is ordered. So a Drop of one needs a reason that
//! lasts, and an order that no commit can have followed. A reading that fails now is no such reason, unless the owner stated
//! that what only a writer could still tell is given up.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why no writer can park a `Open` head, so that a Drop has to end it directly.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unparkable {
    /// Only the terminal reserve of its versions is left.
    LastVersions,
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
    out <==> quarantined || unparkable == Some(Unparkable::LastVersions) || (unparkable is Some && !suspended),
))]
pub(super) fn takes_no_suspension(quarantined: bool, unparkable: Option<Unparkable>, suspended: bool) -> bool {
    quarantined || match unparkable {
        Some(Unparkable::LastVersions) => true,
        Some(Unparkable::LostEntry | Unparkable::UnreadEntry) => !suspended,
        None => false,
    }
}

/// The refusal names the suspension's scope even if the parked head has since changed epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    suspended is None ==> out == writer_epoch,
    suspended is Some ==> suspended == Some(out),
))]
pub(super) fn drop_epoch_for(suspended: Option<u64>, writer_epoch: u64) -> u64 {
    match suspended { Some(epoch) => epoch, None => writer_epoch }
}

/// Whether an order is void over a head that a ledger bars and nobody suspended. Nothing froze it, so the order can only name
/// the epoch of the head itself, and no fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_barred_unsuspended(unparkable, suspended)
        && (names_fence || (named is Some && named != Some(writer_epoch))),
))]
pub(super) fn names_no_freeze(
    unparkable: Option<Unparkable>, suspended: bool, named: Option<u64>, writer_epoch: u64, names_fence: bool,
) -> bool {
    let names_other_epoch = match named { Some(epoch) => epoch != writer_epoch, None => false };
    is_of_ledger(unparkable) && !suspended && (names_other_epoch || names_fence)
}

/// Whether the order can have been issued before a commit of the writer epoch it names. Without a suspension nothing else puts
/// the holds that it was issued over behind the last commit. `read_holds`: the order names an epoch or a reading of the holds.
/// `tail`: the last segment holds a record. `rolled`: the epoch had segments before this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_barred_unsuspended(unparkable, suspended) && read_holds && (tail || rolled),
))]
pub(super) fn may_precede_commits(
    unparkable: Option<Unparkable>, suspended: bool, read_holds: bool, tail: bool, rolled: bool,
) -> bool {
    is_of_ledger(unparkable) && read_holds && !suspended && (tail || rolled)
}

/// What the receipt of a restore that hides the head says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Hidden {
    /// It could not be read now.
    Unread,
    /// It is proven unreadable.
    Unreadable,
    /// The restore is a stamp, which its keepers finish. `lost`: the order brings evidence that they are gone.
    Stamp { lost: bool },
    /// The restore can be finished from its receipt or its record.
    Settles,
}

/// Whether a Drop may end the database under the restore.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum UnderRestore {
    /// The receipt could not be read, and the order gives up what only a writer could tell.
    UnreadReceipt,
    UnreadableReceipt,
    /// Only if the keepers of the stamp are shown to be gone.
    LostStamp,
    /// The last try to finish it met damage, and the order gives up what only a writer could tell.
    DamagedBase,
    /// The receipt must be read first.
    AskReceipt,
    /// The erase ledgers must be read first.
    AskLedgers,
    /// The restore met damage, and only the statement of the owner ends the database under it.
    AskOwner,
    /// Somebody may still finish the restore.
    Finishable,
}

/// `ledgers_open` says that no entry of the ledgers was unread, and `damaged` that the last try to finish the restore said that
/// something is damaged or gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // Without the owner's statement only a proof ends the database.
    !gives_up && (out is UnreadReceipt || out is UnreadableReceipt || out is LostStamp || out is DamagedBase)
        ==> hidden is Unreadable && out is UnreadableReceipt || hidden == (Hidden::Stamp { lost: true }) && out is LostStamp,
    // With it, what was read as good still counts.
    out is DamagedBase ==> gives_up && damaged && ledgers_open,
    out is UnreadReceipt ==> gives_up && hidden is Unread,
    // Nothing is told of a restore while a reading is owed.
    out is AskReceipt <==> hidden is Unread && !gives_up,
    out is Finishable ==> ledgers_open && !damaged && (hidden is Settles || hidden == (Hidden::Stamp { lost: false })),
    out is AskOwner ==> damaged && !gives_up,
    out is AskLedgers <==> !ledgers_open && (hidden is Settles || hidden == (Hidden::Stamp { lost: false })),
))]
pub(super) fn under_restore(hidden: Hidden, ledgers_open: bool, damaged: bool, gives_up: bool) -> UnderRestore {
    match hidden {
        Hidden::Unread => if gives_up { UnderRestore::UnreadReceipt } else { UnderRestore::AskReceipt },
        Hidden::Unreadable => UnderRestore::UnreadableReceipt,
        Hidden::Stamp { lost: true } => UnderRestore::LostStamp,
        Hidden::Stamp { lost: false } | Hidden::Settles => {
            if !ledgers_open {
                UnderRestore::AskLedgers
            } else if !damaged {
                UnderRestore::Finishable
            } else if gives_up {
                UnderRestore::DamagedBase
            } else {
                UnderRestore::AskOwner
            }
        }
    }
}

/// Over what the order of a Drop was made, as the record of its End states it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ordered {
    /// Nobody ordered it: no caller was told of the database.
    ByNobody,
    Ordinary,
    /// A quarantine. `replaced`: it stood at the version that the End replaced.
    Quarantine { replaced: bool },
}

/// The incident that the record of an End carries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Incident {
    None,
    /// `of_this`: it is one of this database. `named`: the order names its digest.
    Kept { of_this: bool, named: bool },
}

/// Whether the order in the record of an End over the last segment fits the incident that the record carries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // A quarantined database ended under the order for exactly this incident.
    out && ordered is Quarantine ==> ordered == (Ordered::Quarantine { replaced: true })
        && incident == (Incident::Kept { of_this: true, named: true }),
    // No order for an ordinary head ends a quarantined one.
    out && ordered is Ordinary ==> incident is None,
    // An incident of another database says nothing of this one.
    out && incident is Kept ==> incident matches Incident::Kept { of_this: true, .. },
    // What was written so is read again.
    ordered == (Ordered::Quarantine { replaced: true }) && incident == (Incident::Kept { of_this: true, named: true }) ==> out,
    incident is None && !(ordered is Quarantine) ==> out,
    incident matches Incident::Kept { of_this: true, .. } && ordered is ByNobody ==> out,
))]
pub(super) fn fits_incident(ordered: Ordered, incident: Incident) -> bool {
    match (ordered, incident) {
        (Ordered::Quarantine { replaced }, Incident::Kept { of_this, named }) => replaced && of_this && named,
        (Ordered::Quarantine { .. }, Incident::None) => false,
        (Ordered::Ordinary, Incident::Kept { .. }) => false,
        (Ordered::ByNobody, Incident::Kept { of_this, .. }) => of_this,
        (Ordered::Ordinary | Ordered::ByNobody, Incident::None) => true,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A ledger bars every writer, and nobody suspended the head.
pub(super) open spec fn is_barred_unsuspended(unparkable: Option<Unparkable>, suspended: bool) -> bool {
    !suspended && (unparkable == Some(Unparkable::LostEntry) || unparkable == Some(Unparkable::UnreadEntry))
}

} // verus!
