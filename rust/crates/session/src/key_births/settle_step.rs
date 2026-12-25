//! When a key that was first used at another birth of its name is free again.
//!
//! `verification/verus/transaction_basis` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What became of the database that a key was first used at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Original {
    /// Its log can still take the first send, which can be on its way or wait at the writer.
    Live,
    /// Its log has ended, so nobody can append to it any more.
    Ended,
    /// It ended in a declared loss, so its successor answers.
    Lost,
}

/// How much of the original birth's history a lookup read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum History {
    /// All of it so far, to a position at or above the first use of the key. More can follow.
    SoFar,
    /// All that there will ever be.
    Whole,
    /// The part that survived a declared loss.
    Survived,
}

/// What became of the lookup of a key that has no receipt to answer with.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lookup {
    Missed(History),
    /// It failed, so it says nothing of the key.
    Unread,
}

/// What the caller is told of the key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Key {
    /// Nothing was decided under it.
    Released,
    /// No receipt yet. The first send can still be decided.
    Open,
    /// The write under it may be in the history that was lost.
    HistoryLost,
    Unknown,
}

/// The history that a directory at `position` shows of a key first used at `first_claim`. `None` where the directory is
/// older than the first use of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(History::SoFar) <==> original is Live && first_claim <= position,
    out == Some(History::Whole) <==> original is Ended && first_claim <= position,
    out == Some(History::Survived) <==> original is Lost,
))]
pub fn history_read(original: Original, position: u64, first_claim: u64) -> Option<History> {
    match original {
        Original::Lost => Some(History::Survived),
        Original::Live => if position < first_claim { None } else { Some(History::SoFar) },
        Original::Ended => if position < first_claim { None } else { Some(History::Whole) },
    }
}

/// A key is released only by a miss in a history that can no longer grow. The horizon of the key does not release it: the
/// writer refuses a send past it, but the receipt of an earlier one can be deleted from then on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Released <==> lookup == Lookup::Missed(History::Whole),
    out is Open <==> lookup == Lookup::Missed(History::SoFar),
    out is HistoryLost <==> lookup == Lookup::Missed(History::Survived),
))]
pub(crate) fn settled(lookup: Lookup) -> Key {
    match lookup {
        Lookup::Missed(History::Whole) => Key::Released,
        Lookup::Missed(History::SoFar) => Key::Open,
        Lookup::Missed(History::Survived) => Key::HistoryLost,
        Lookup::Unread => Key::Unknown,
    }
}

#[cfg(test)]
#[test]
fn only_a_miss_at_a_database_that_has_ended_releases_a_key() {
    assert_eq!(history_read(Original::Live, 7, 7), Some(History::SoFar));
    assert_eq!(history_read(Original::Ended, 7, 7), Some(History::Whole));
    assert_eq!(history_read(Original::Live, 6, 7), None);
    assert_eq!(history_read(Original::Ended, 6, 7), None);
    assert_eq!(history_read(Original::Lost, 9, 7), Some(History::Survived));
    assert_eq!(settled(Lookup::Missed(History::Whole)), Key::Released);
    assert_eq!(settled(Lookup::Missed(History::SoFar)), Key::Open);
    assert_eq!(settled(Lookup::Missed(History::Survived)), Key::HistoryLost);
    assert_eq!(settled(Lookup::Unread), Key::Unknown);
}
