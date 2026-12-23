//! When a key that was first used at another birth of its name is free again.
//!
//! `verification/verus/transaction_basis` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How much of the original birth's history a lookup read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum History {
    /// All of it, to a position at or above the first use of the key.
    Whole,
    /// The part that survived a declared loss.
    Survived,
}

/// What became of the lookup of a key that has no receipt to answer with.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Lookup {
    Missed(History),
    /// It failed, so it says nothing of the key.
    Unread,
}

/// What the caller is told of the key.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Key {
    /// Nothing was decided under it.
    Released,
    /// The write under it may be in the history that was lost.
    HistoryLost,
    Unknown,
}

/// The history that a directory at `position` shows of a key first used at `first_claim`. `lost`: the birth ended in a
/// declared loss, so its successor answers. `None` where the directory is older than the first use of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(History::Whole) <==> !lost && first_claim <= position,
    out == Some(History::Survived) <==> lost,
))]
pub fn history_read(lost: bool, position: u64, first_claim: u64) -> Option<History> {
    if lost {
        Some(History::Survived)
    } else if position < first_claim {
        None
    } else {
        Some(History::Whole)
    }
}

/// A key is released only by a miss in its whole history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Released <==> lookup == Lookup::Missed(History::Whole),
    out is HistoryLost <==> lookup == Lookup::Missed(History::Survived),
))]
pub(crate) fn settled(lookup: Lookup) -> Key {
    match lookup {
        Lookup::Missed(History::Whole) => Key::Released,
        Lookup::Missed(History::Survived) => Key::HistoryLost,
        Lookup::Unread => Key::Unknown,
    }
}

#[cfg(test)]
#[test]
fn a_directory_older_than_the_key_and_a_lost_history_release_nothing() {
    assert_eq!(history_read(false, 7, 7), Some(History::Whole));
    assert_eq!(history_read(false, 6, 7), None);
    assert_eq!(history_read(true, 9, 7), Some(History::Survived));
    assert_eq!(settled(Lookup::Missed(History::Whole)), Key::Released);
    assert_eq!(settled(Lookup::Missed(History::Survived)), Key::HistoryLost);
    assert_eq!(settled(Lookup::Unread), Key::Unknown);
}
