//! Which way a restore goes on from what is recorded. Every fact was read before.
//!
//! `verification/verus/restore_path` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands under the key of an order.
#[derive(Clone, Copy)]
pub enum KeyWord {
    Absent,
    /// The receipt of a restore that undoes commits. It is stored once its record is committed and its segment is closed.
    Rewind,
    /// The receipt of a stamp, which undoes nothing.
    Stamp,
    GivenUp,
}

/// How a repeat of an order meets the head.
#[derive(Clone, Copy)]
pub enum Entry {
    /// The order hides the head already.
    Pending,
    /// The order is over, and its receipt answers for it.
    Recorded,
    /// Nothing is recorded of the order.
    Fresh,
}

/// The two heads of a restore that hides the public one, by their versions.
#[derive(Clone, Copy)]
pub struct Hidden {
    pub base: u64,
    pub working: u64,
    /// The private head is parked.
    pub parked: bool,
    pub word: KeyWord,
}

/// What is left of a restore that hides the head.
#[derive(Clone, Copy)]
pub enum Resume {
    /// Only to show the private head.
    Show,
    /// To build the head from the receipt. No keeper of the segment is asked.
    FromReceipt,
    /// The attempt, which finds out itself whether its record is committed.
    Attempt,
}

/// Where the order of a restore stands that another caller left.
#[derive(Clone, Copy)]
pub enum LeftOrder {
    /// It was given up, and the head goes back to its base.
    GivenUp,
    Rewind,
    /// The stamp's head is parked, so its receipt says enough.
    ParkedStamp,
    /// The record in the private segment.
    Record,
    /// Nothing says what was ordered. Refused.
    Unknown,
}

/// What a receipt says of the parked base that it was written over, or what the base says of itself.
#[derive(Clone, Copy)]
pub struct Over {
    /// The version of the restore's marker.
    pub at: u64,
    /// The last position of the root.
    pub through: u64,
    /// The marker of the restore before.
    pub previous: Option<u64>,
}

/// Whether a restore can be finished from its receipt.
#[derive(Clone, Copy)]
pub enum Fit {
    Fits,
    /// The erases read now miss one that the restore applied. Refused.
    ErasesMissing,
    /// The receipt was written over another base. Refused.
    OtherBase,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The record of the restore is committed for certain: its private head is parked over it, or its receipt is stored.
pub open spec fn committed(hidden: Hidden) -> bool {
    hidden.working > hidden.base && hidden.parked || hidden.word is Rewind
}

} // verus!

/// An order starts only where nothing is recorded of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Pending <==> pending,
        out is Fresh <==> !pending && !recorded,
))]
pub fn enter(pending: bool, recorded: bool) -> Entry {
    if pending {
        Entry::Pending
    } else if recorded {
        Entry::Recorded
    } else {
        Entry::Fresh
    }
}

/// A restore whose record is committed for certain is finished, and never tried again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Attempt <==> !committed(hidden),
        out is Show <==> hidden.working > hidden.base && hidden.parked,
))]
pub fn resume(hidden: Hidden) -> Resume {
    if hidden.working > hidden.base && hidden.parked {
        Resume::Show
    } else if matches!(hidden.word, KeyWord::Rewind) {
        Resume::FromReceipt
    } else {
        Resume::Attempt
    }
}

/// Whether the word under the key alone ends the restore, so that no keeper of its segment is needed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (word is Rewind || word is GivenUp)))]
pub fn decided(word: KeyWord) -> bool { matches!(word, KeyWord::Rewind | KeyWord::GivenUp) }

/// `segment` says that the private head has a segment, so it is not parked yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is GivenUp <==> word is GivenUp,
        out is Rewind <==> word is Rewind,
        out is ParkedStamp <==> word is Stamp && !segment,
        out is Unknown <==> word is Absent && !segment,
))]
pub fn left(word: KeyWord, segment: bool) -> LeftOrder {
    match (word, segment) {
        (KeyWord::GivenUp, _) => LeftOrder::GivenUp,
        (KeyWord::Rewind, _) => LeftOrder::Rewind,
        (KeyWord::Stamp, false) => LeftOrder::ParkedStamp,
        (KeyWord::Stamp | KeyWord::Absent, true) => LeftOrder::Record,
        (KeyWord::Absent, false) => LeftOrder::Unknown,
    }
}

/// Whether a receipt over `receipt` finishes the restore of `base`. `same_root` compares the two roots, and `erases` says
/// that the reading of the erases that stands now covers each one that the restore applied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fits <==> erases && same_root && receipt == base,
        out is ErasesMissing <==> !erases,
))]
pub fn fit(receipt: Over, base: Over, same_root: bool, erases: bool) -> Fit {
    let same_previous = match (receipt.previous, base.previous) {
        (Some(receipt), Some(base)) => receipt == base,
        (None, None) => true,
        _ => false,
    };
    if !erases {
        Fit::ErasesMissing
    } else if receipt.at == base.at && receipt.through == base.through && same_previous && same_root {
        Fit::Fits
    } else {
        Fit::OtherBase
    }
}
