//! Which sets of votes a seat and a database keep.
//!
//! `verification/rtdb/dependencies/seat_custody` mounts this file.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{Lsn, SegmentId};
#[cfg(verus_keep_ghost)]
use vstd::{pervasive::cloned, prelude::*};

use super::quorum_step;

/// The newest segments of a database whose votes are kept. A segment lives a day unless its database parks or its writer
/// changes, and a retry is answered for a day, so older sets serve no retry of a database that stays seated.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_SEGMENTS: usize = 16;

/// A quorum's votes for the batch of one segment that ends at `last`. Nothing is proved until `HeldVotes::check`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Kept<V> {
    pub last: Lsn,
    pub votes: V,
}

/// One database's stored sets, the segment stored last at the end.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Ledger<V> {
    pub(crate) sets: Vec<(SegmentId, Kept<V>)>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Set `i` is the first one of `segment`.
pub(crate) open spec fn stored<V>(sets: Seq<(SegmentId, Kept<V>)>, segment: SegmentId, i: int) -> bool {
    0 <= i < sets.len() && sets[i].0 == segment && forall|j: int| 0 <= j < i ==> (#[trigger] sets[j]).0 != segment
}

pub(crate) open spec fn absent<V>(sets: Seq<(SegmentId, Kept<V>)>, segment: SegmentId) -> bool {
    forall|j: int| 0 <= j < sets.len() ==> (#[trigger] sets[j]).0 != segment
}

/// `sets` without its oldest one, when it holds more than a ledger keeps.
pub(crate) open spec fn newest<V>(sets: Seq<(SegmentId, Kept<V>)>) -> Seq<(SegmentId, Kept<V>)> {
    if sets.len() > 16 { sets.remove(0) } else { sets }
}

/// `after` is the ledger `before` once `new`, the copy of `kept`, is the newest set and the only one of `segment` that
/// its first place gave up.
pub(crate) open spec fn takes_place<V: Clone>(
    before: Seq<(SegmentId, Kept<V>)>, segment: SegmentId, kept: Kept<V>, new: Kept<V>, after: Seq<(SegmentId, Kept<V>)>,
) -> bool {
    &&& new.last == kept.last
    &&& cloned(kept.votes, new.votes)
    &&& absent(before, segment) ==> after == newest(before.push((segment, new)))
    &&& forall|i: int| #[trigger] stored(before, segment, i) ==>
        before[i].1.last.0 < kept.last.0 && after == newest(before.remove(i).push((segment, new)))
}

proof fn one_place<V>(sets: Seq<(SegmentId, Kept<V>)>, segment: SegmentId, i: int, j: int)
    requires stored(sets, segment, i), stored(sets, segment, j),
    ensures i == j,
{
    if i < j { assert(sets[i].0 != segment); }
    if j < i { assert(sets[j].0 != segment); }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<V> Kept<V> {
    /// The later of two sets of one segment, which also holds every batch of the earlier one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == next || held == Some(out),
            out.last.0 >= next.last.0,
            held matches Some(kept) ==> out.last.0 >= kept.last.0,
            held == Some(out) || held is None || held.unwrap().last.0 < next.last.0,
    ))]
    pub(crate) fn latest(held: Option<Self>, next: Self) -> Self {
        match held {
            Some(held) => if quorum_step::reaches_past(Some(held.last.0), next.last.0) { next } else { held },
            None => next,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<V> Ledger<V> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sets@.len() == 0))]
    pub(crate) fn empty() -> Self { Self { sets: Vec::new() } }

    /// Where the set of `segment` stands, or the number of sets when it has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out <= self.sets@.len(),
            out < self.sets@.len() ==> stored(self.sets@, segment, out as int),
            out == self.sets@.len() ==> absent(self.sets@, segment),
    ))]
    fn place(&self, segment: SegmentId) -> usize {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.sets@.len(),
                forall|j: int| 0 <= j < at ==> (#[trigger] self.sets@[j]).0 != segment,
            decreases self.sets@.len() - at,
        ))]
        while at < self.sets.len() {
            if self.sets[at].0.0 == segment.0 { return at; }
            at += 1;
        }
        at
    }

    /// Whether the ledger changed: a set at or below the segment's stored one adds nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !out ==> final(self).sets@ == old(self).sets@ && exists|i: int|
                #[trigger] stored(old(self).sets@, segment, i) && old(self).sets@[i].1.last.0 >= kept.last.0,
            out ==> exists|new: Kept<V>|
                #[trigger] takes_place(old(self).sets@, segment, *kept, new, final(self).sets@),
            old(self).sets@.len() <= 16 ==> final(self).sets@.len() <= 16,
    ))]
    pub(crate) fn keep(&mut self, segment: SegmentId, kept: &Kept<V>) -> bool
    where V: Clone {
        let at = self.place(segment);
        if at < self.sets.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| #[trigger] stored(old(self).sets@, segment, i) implies i == at by {
                    one_place(old(self).sets@, segment, i, at as int);
                }
            }
            if !quorum_step::reaches_past(Some(self.sets[at].1.last.0), kept.last.0) { return false; }
            self.sets.remove(at);
        }
        let new = Kept { last: kept.last, votes: kept.votes.clone() };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost named = new; }
        self.sets.push((segment, new));
        if self.sets.len() > MAX_SEGMENTS { self.sets.remove(0); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(cloned(kept.votes, named.votes));
            if at < old(self).sets@.len() {
                assert(!absent(old(self).sets@, segment)) by { assert(old(self).sets@[at as int].0 == segment); }
                assert(self.sets@ == newest(old(self).sets@.remove(at as int).push((segment, named))));
            } else {
                assert forall|i: int| !(#[trigger] stored(old(self).sets@, segment, i)) by {
                    if 0 <= i < old(self).sets@.len() { assert(old(self).sets@[i].0 != segment); }
                }
                assert(self.sets@ == newest(old(self).sets@.push((segment, named))));
            }
            assert(takes_place(old(self).sets@, segment, *kept, named, self.sets@));
        }
        true
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> absent(self.sets@, segment),
            forall|i: int| #[trigger] stored(self.sets@, segment, i) ==> out == Some(self.sets@[i].1),
    ))]
    pub(crate) fn of(self, segment: SegmentId) -> Option<Kept<V>> {
        let at = self.place(segment);
        if at == self.sets.len() { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.sets@[at as int].0 == segment);
            assert forall|i: int| #[trigger] stored(self.sets@, segment, i) implies i == at by {
                one_place(self.sets@, segment, i, at as int);
            }
        }
        let mut sets = self.sets;
        let (_, kept) = sets.remove(at);
        Some(kept)
    }
}
