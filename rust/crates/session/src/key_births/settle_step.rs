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
// lean-link: transaction_basis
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
// lean-link: transaction_basis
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
// lean-link: transaction_basis
pub(crate) enum Lookup {
    Missed(History),
    /// It failed, so it says nothing of the key.
    Unread,
}

/// What the caller is told of the key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Key {
    /// Nothing was decided under it.
    Released,
    /// No receipt yet. The first send can still be decided.
    Open,
    /// The write under it may be in the history that was lost.
    HistoryLost,
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.receiptBirth
pub(super) open spec fn receipt_birth(recorded: [u8; 16], named: [u8; 16]) -> bool {
    recorded == named
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.homeOnly
pub(super) open spec fn home_only(anchored: bool) -> bool {
    !anchored
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.historyAt
pub(crate) open spec fn history_at(original: Original, position: u64, first_claim: u64) -> Option<History> {
    if original is Lost { Some(History::Survived) }
    else if position < first_claim { None }
    else if original is Live { Some(History::SoFar) }
    else { Some(History::Whole) }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.keyAfterMiss
pub(crate) open spec fn key_after_miss(lookup: Lookup) -> Key {
    match lookup {
        Lookup::Missed(history) => match history {
            History::Whole => Key::Released,
            History::SoFar => Key::Open,
            History::Survived => Key::HistoryLost,
        },
        Lookup::Unread => Key::Unknown
    }
}

}

/// A lost birth shows only what survived, regardless of the successor's position.
/// Otherwise the directory must reach the first claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == history_at(original, position, first_claim),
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
    out == key_after_miss(lookup),
    out is Released <==> lookup == Lookup::Missed(History::Whole),
    out is Open <==> lookup == Lookup::Missed(History::SoFar),
    out is HistoryLost <==> lookup == Lookup::Missed(History::Survived),
    out is Unknown <==> lookup is Unread,
))]
pub(crate) fn settled(lookup: Lookup) -> Key {
    match lookup {
        Lookup::Missed(History::Whole) => Key::Released,
        Lookup::Missed(History::SoFar) => Key::Open,
        Lookup::Missed(History::Survived) => Key::HistoryLost,
        Lookup::Unread => Key::Unknown,
    }
}

/// A lookup failure never supplies a history. Preserve the original expiry refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match read {
        Ok(history) => Ok(key_after_miss(Lookup::Missed(history))),
        Err(pair) => if pair.0 { Err(pair.1) } else { Ok(Key::Unknown) },
    },
    out == Ok(Key::Released) <==> read == Ok(History::Whole),
))]
pub(super) fn without_receipt<E>(read: Result<History, (bool, E)>) -> Result<Key, E> {
    let lookup = match read {
        Ok(history) => Lookup::Missed(history),
        Err((true, expired)) => return Err(expired),
        Err((false, _)) => Lookup::Unread,
    };
    Ok(settled(lookup))
}

/// A node with no binding service keeps every key at Home.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == home_only(anchor is Some),
    out <==> anchor is None,
))]
pub(super) fn at_home<A>(anchor: Option<A>) -> bool {
    anchor.is_none()
}

/// Without a binding from Control, an inherited receipt cannot answer for the named birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if recorded == named { Some(receipt) } else { None },
    out is Some <==> receipt_birth(recorded, named),
))]
pub(super) fn local_receipt<T>(recorded: [u8; 16], named: [u8; 16], receipt: T) -> Option<T> {
    if recorded == named {
        #[cfg(verus_keep_ghost)]
        proof! { assert(recorded =~= named); }
        Some(receipt)
    } else {
        None
    }
}

#[cfg(test)]
#[test]
fn a_failed_lookup_keeps_only_the_exact_expiry_diagnosis() {
    assert_eq!(without_receipt(Err((true, 23))), Err(23));
    assert_eq!(without_receipt(Err((false, 23))), Ok(Key::Unknown));
    assert_eq!(without_receipt::<u8>(Ok(History::Whole)), Ok(Key::Released));
    assert_eq!(without_receipt::<u8>(Ok(History::SoFar)), Ok(Key::Open));
    assert_eq!(without_receipt::<u8>(Ok(History::Survived)), Ok(Key::HistoryLost));
}

#[cfg(test)]
#[test]
fn an_inherited_receipt_cannot_answer_without_a_binding() {
    let named = [1; 16];
    let mut other = named;
    other[15] = 2;
    assert_eq!(local_receipt(named, named, 17), Some(17));
    assert_eq!(local_receipt(other, named, 17), None);
}

#[cfg(test)]
#[test]
fn only_a_miss_at_a_database_that_has_ended_releases_a_key() {
    assert_eq!(history_read(Original::Live, 7, 7), Some(History::SoFar));
    assert_eq!(history_read(Original::Ended, 7, 7), Some(History::Whole));
    assert_eq!(history_read(Original::Live, 6, 7), None);
    assert_eq!(history_read(Original::Ended, 6, 7), None);
    assert_eq!(history_read(Original::Lost, 9, 7), Some(History::Survived));
    assert_eq!(history_read(Original::Lost, 0, u64::MAX), Some(History::Survived));
    assert_eq!(settled(Lookup::Missed(History::Whole)), Key::Released);
    assert_eq!(settled(Lookup::Missed(History::SoFar)), Key::Open);
    assert_eq!(settled(Lookup::Missed(History::Survived)), Key::HistoryLost);
    assert_eq!(settled(Lookup::Unread), Key::Unknown);
}
