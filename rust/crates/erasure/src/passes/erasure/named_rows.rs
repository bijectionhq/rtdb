//! Whether the review of an erase may pass over the entries that the expiry indexes have of the rows that it reached.
//!
//! An entry holds the key of a row beside an end. It belongs to the version of the row that has this end, so it may stay while such
//! a version stands. Another version of the row does not keep it. Otherwise the erase stays owed. The sweep takes the entry out
//! on its day at the latest.
//!
//! Which entries there are, and which versions the newest root shows of a row, stays with the caller. The Verus area is
//! `named_rows`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An entry of an expiry index for a row that the erase reached.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct NamedEnd {
    /// The end that the entry names, in microseconds.
    pub at: i64,
    /// The ends of all versions of the row that stand in the newest root, whatever valid time they hold for. An end that cannot
    /// be read is not among them.
    pub left: Vec<i64>,
    /// The entry is of the same root as `left`, or the erase took this end. Any other end can be that of a version which is newer
    /// than the root, and says nothing of the erase.
    pub asked: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a version that stands has the end that the entry names, or the entry is not asked.
pub(super) open spec fn may_stay(entry: NamedEnd) -> bool {
    !entry.asked || entry.left@.contains(entry.at)
}

}

/// In a group with several places, matching bytes count only for an unambiguous placement prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (alone || (unique_prefix && matches_prefix)),
))]
// lean-link: erase_review = RTDB.Erase.Review.IdentifiesPlace
pub(super) fn identifies_place(alone: bool, unique_prefix: bool, matches_prefix: bool) -> bool {
    alone || (unique_prefix && matches_prefix)
}

/// Whether the entry belongs to a version that stands, or is not asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == may_stay(*entry)))]
fn has_its_version(entry: &NamedEnd) -> bool {
    if !entry.asked { return true; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= entry.left@.len(), entry.asked, forall|j: int| 0 <= j < i ==> #[trigger] entry.left@[j] != entry.at,
        decreases entry.left@.len() - i,
    ))]
    while i < entry.left.len() {
        if entry.left[i] == entry.at {
            #[cfg(verus_keep_ghost)]
            proof! { assert(entry.left@[i as int] == entry.at); }
            return true;
        }
        i += 1;
    }
    false
}

/// The first of `entries` that keeps the erase owed, `None` where the review may pass over them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> forall|i: int| 0 <= i < entries@.len() ==> may_stay(#[trigger] entries@[i]),
    out matches Some(at) ==> at < entries@.len() && !may_stay(entries@[at as int]),
    out matches Some(at) ==> (forall|j: int| 0 <= j < at ==> may_stay(#[trigger] entries@[j])),
))]
pub(super) fn holds_erase(entries: &[NamedEnd]) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= entries@.len(), forall|j: int| 0 <= j < i ==> may_stay(#[trigger] entries@[j]),
        decreases entries@.len() - i,
    ))]
    while i < entries.len() {
        if !has_its_version(&entries[i]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!may_stay(entries@[i as int])); }
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Only a positive sighting in the current root releases a group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !(sighting matches Some(live) && live),
))]
// lean-link: erase_review = RTDB.Erase.Review.NameRetained
pub(super) fn retains_name(sighting: Option<bool>) -> bool {
    match sighting { Some(live) => !live, None => true }
}

/// Live expiry entries require review even when the ledger cannot identify the rows it reached
/// or the row key cannot be split. Only a known exclusion can skip the review.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(taken matches Some(named) && !named)))]
// lean-link: erase_review = RTDB.Erase.Review.AsksLiveEnd
pub(super) fn asks_live_end(taken: Option<bool>) -> bool {
    match taken { Some(named) => named, None => true }
}

/// Bind the expiry entry to the ends shown for that same row before asking whether it holds the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.at == at,
    out.left@ == left@,
    out.asked == (taken != Some(false)),
    may_stay(out) == (taken == Some(false) || left@.contains(at)),
))]
pub(super) fn named_end(at: i64, left: Vec<i64>, taken: Option<bool>) -> NamedEnd {
    NamedEnd { at, left, asked: asks_live_end(taken) }
}
