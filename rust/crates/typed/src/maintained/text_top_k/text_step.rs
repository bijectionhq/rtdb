//! How the corpus counts of a maintained text list follow a commit, when they force a refill, and what an entry is charged.
//!
//! `verification/verus/w18_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a list finds when it compares its index with the one that stands now.
#[derive(Clone, Copy)]
pub(super) enum IndexCheck {
    Stands,
    /// The list was given up before.
    Over,
    Moved,
}

/// What is known of a row before a commit.
#[derive(Clone, Copy)]
pub(super) enum Prior {
    Absent,
    Known,
    Unknown,
}

/// What a changed row does to a list whose corpus counts are those of a published epoch.
#[derive(Clone, Copy)]
pub(super) enum EpochTouch {
    /// Its text stays, and so do the counts.
    Stays,
    /// Nobody knows what it was.
    Unread,
    Drifts,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A number that a signed count holds, or none past either end.
pub(super) open spec fn counted(total: int) -> Option<i128> {
    if i128::MIN <= total <= i128::MAX { Some(total as i128) } else { None }
}

/// The bytes of a list with these pairs, or none where an address does not reach them.
pub(super) open spec fn listed(pairs: Option<usize>) -> Option<u64> {
    match pairs {
        Some(bytes) => if bytes + 24 <= usize::MAX { Some((bytes + 24) as u64) } else { None },
        None => None,
    }
}

/// Whether a term may stand in as many documents as `count` where the corpus has `documents`.
pub(super) open spec fn stands_in(count: i128, documents: i128) -> bool { 0 <= count <= documents }

}

/// Whether a term stands in a document that holds it `frequency` times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> frequency == 0))]
pub(super) fn occurs(frequency: u32) -> bool { frequency > 0 }

/// Whether a term adds to a score: the document holds it, and the query has it and scores by it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> frequency != 0 && scoring == Some(true)))]
pub(super) fn adds_score(frequency: u32, scoring: Option<bool>) -> bool {
    match scoring { Some(scoring) => scoring && frequency > 0, None => false }
}

/// Whether a seed can be kept: its index has no router, and its counts stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(routed || !counts_stand)))]
pub(super) fn seeds(routed: bool, counts_stand: bool) -> bool { counts_stand && !routed }

/// What a list that is `over` or not finds of an index that is the `same` or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Over <==> over,
        out is Moved <==> !over && !same,
))]
pub(super) fn index_check(over: bool, same: bool) -> IndexCheck {
    if over { IndexCheck::Over } else if same { IndexCheck::Stands } else { IndexCheck::Moved }
}

/// Whether a change contradicts the list: it calls a row new that the list holds. To count it would count its document twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> resident && prior is Absent))]
pub(super) fn counts_twice(resident: bool, prior: Prior) -> bool {
    match prior { Prior::Absent => resident, Prior::Known | Prior::Unknown => false }
}

/// What a row does to the counts of an epoch. `same_text` says that it stays, with the same length and the same terms.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unread <==> prior is Unknown,
        out is Stays <==> prior is Known && same_text,
))]
pub(super) fn epoch_touch(prior: Prior, same_text: bool) -> EpochTouch {
    match prior {
        Prior::Unknown => EpochTouch::Unread,
        Prior::Known => if same_text { EpochTouch::Stays } else { EpochTouch::Drifts },
        Prior::Absent => EpochTouch::Drifts,
    }
}

/// A count with one more. `None` past its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(count + 1)))]
pub(super) fn one_more(count: i128) -> Option<i128> {
    if count < i128::MAX { Some(count + 1) } else { None }
}

/// A count with one less. `None` past its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(count - 1)))]
pub(super) fn one_less(count: i128) -> Option<i128> {
    if count > i128::MIN { Some(count - 1) } else { None }
}

/// The tokens of a corpus with a document of `length` more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(total + length)))]
pub(super) fn longer(total: i128, length: u32) -> Option<i128> {
    if total <= i128::MAX - length as i128 { Some(total + length as i128) } else { None }
}

/// The tokens of a corpus with a document of `length` less.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(total - length)))]
pub(super) fn shorter(total: i128, length: u32) -> Option<i128> {
    if total >= i128::MIN + length as i128 { Some(total - length as i128) } else { None }
}

/// Whether the counts of a corpus stand: none is below zero, there is one for each of `terms`, and no term stands in more
/// documents than there are.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 <= documents && 0 <= length && frequencies@.len() == terms
        && (forall|i: int| 0 <= i < frequencies@.len() ==> stands_in(#[trigger] frequencies@[i], documents)),
))]
pub(super) fn counts_stand(documents: i128, length: i128, frequencies: &[i128], terms: usize) -> bool {
    if documents < 0 || length < 0 || frequencies.len() != terms {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= frequencies@.len(),
            0 <= documents, 0 <= length, frequencies@.len() == terms,
            forall|i: int| 0 <= i < next ==> stands_in(#[trigger] frequencies@[i], documents),
        decreases frequencies@.len() - next,
    ))]
    while next < frequencies.len() {
        let count = frequencies[next];
        if count < 0 || documents < count {
            return false;
        }
        next += 1;
    }
    true
}

/// Whether other counts end the list: a row that it never saw could now stand before one that it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !changed || whole))]
pub(super) fn drifts(changed: bool, whole: bool) -> bool { changed && !whole }

/// What the terms of an entry take: the bytes of their `pairs`, where those could be counted, and the 24 bytes of their list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == listed(pairs)))]
pub(super) fn terms_bytes(pairs: Option<usize>) -> Option<u64> {
    match pairs {
        Some(bytes) => if bytes <= usize::MAX - 24 { Some((bytes + 24) as u64) } else { None },
        None => None,
    }
}

/// What an entry is charged: its terms and its row. It is the most there can be where either could not be counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        terms is None ==> out == u64::MAX,
        terms matches Some(bytes) ==> out == (if bytes + row <= u64::MAX { (bytes + row) as u64 } else { u64::MAX }),
))]
pub(super) fn entry_charge(terms: Option<u64>, row: u64) -> u64 {
    match terms {
        Some(terms) => if row <= u64::MAX - terms { terms + row } else { u64::MAX },
        None => u64::MAX,
    }
}

/// What an entry takes beside its row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if row <= entry { entry - row } else { 0 })))]
pub(super) fn beside(entry: usize, row: usize) -> usize {
    if row <= entry { entry - row } else { 0 }
}
