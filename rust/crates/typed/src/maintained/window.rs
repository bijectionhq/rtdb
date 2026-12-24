//! The entries of a maintained ranked window.
//!
//! `window_step` decides where an entry goes, and [`Window`] carries the decision out over its two maps. Its contract
//! speaks of any source: whatever entries the window stood for before a call, it stands for the changed ones after it.
//! The maps are taken as given (`window_maps`). The Verus area is `ranked_window`.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::window_maps::{self as maps, Entries, Places, RankedKey, RefillReason, TopKOrder};
use super::window_step::{certified, place, Place};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::window_step::{
    a_certified_window_answers, a_placed_entry_keeps_the_window, answers, before, compares, counted, grown, holds, placed, Offer, Seen,
};

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::reject_recursive_types(S))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::reject_recursive_types(K))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::reject_recursive_types(R))]
pub(super) struct Window<S, K, R> {
    order: TopKOrder,
    capacity: usize,
    max_bytes: u64,
    pub(super) retained_bytes: u64,
    pub(super) entries: Entries<S, K, R>,
    pub(super) places: Places<S, K>,
    /// Where the entries that the window does not keep begin. Without one it keeps every entry of the source.
    pub(super) cutoff: Option<RankedKey<S, K>>,
    /// Why the window gave up its entries, once it did.
    ended: Option<RefillReason>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

impl<S: Ord + Clone, K: Ord + Clone, R> Window<S, K, R> {
    pub(super) closed spec fn seen(self) -> Seen<RankedKey<S, K>> {
        Seen { kept: maps::kept(self.entries), count: maps::number(self.entries) as int, cut: self.cutoff }
    }

    /// The window has room for an entry, its entries hold no more bytes than it may, and each key has the place of its one entry.
    pub(super) closed spec fn sound(self) -> bool {
        &&& 0 < self.capacity && maps::number(self.entries) <= self.capacity
        &&& self.retained_bytes <= self.max_bytes
        &&& forall|rank: RankedKey<S, K>| #[trigger] maps::kept(self.entries)(rank)
            == (maps::placed_at(self.places, maps::key_of(rank)) == Some(rank))
        &&& forall|key: K| #[trigger] maps::placed_at(self.places, key) matches Some(rank) ==> maps::key_of(rank) == key
    }

    pub(super) closed spec fn over(self) -> bool { self.ended is Some }

    /// The window keeps no entry, and no key has a place.
    pub(super) open spec fn empty(self) -> bool {
        &&& self.seen().count == 0
        &&& forall|rank: RankedKey<S, K>| !#[trigger] (self.seen().kept)(rank)
        &&& forall|key: K| !#[trigger] self.has(key)
    }

    pub(super) closed spec fn ranked(self, key: K) -> Option<RankedKey<S, K>> { maps::placed_at(self.places, key) }

    pub(super) closed spec fn has(self, key: K) -> bool { maps::placed_at(self.places, key) is Some }

    pub(super) open spec fn stands(self, source: spec_fn(RankedKey<S, K>) -> bool) -> bool {
        holds(maps::order::<S, K>(), self.seen(), source)
    }
}

/// The source without the entries of `key`.
pub(super) open spec fn without<S, K>(source: spec_fn(RankedKey<S, K>) -> bool, key: K) -> spec_fn(RankedKey<S, K>) -> bool {
    |rank: RankedKey<S, K>| source(rank) && maps::key_of(rank) != key
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<S: Ord + Clone, K: Ord + Clone, R> Window<S, K, R> {
    /// A window of a source of which every entry ranks at or past `cutoff`, or which is empty without one.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires 0 < capacity,
        ensures
            out.sound(),
            out.empty() && !out.over(),
            forall|source: spec_fn(RankedKey<S, K>) -> bool|
                (forall|rank: RankedKey<S, K>| #[trigger] source(rank) ==> !before(maps::order::<S, K>(), cutoff, rank))
                    ==> #[trigger] out.stands(source),
    ))]
    pub(super) fn new(order: TopKOrder, capacity: usize, max_bytes: u64, cutoff: Option<RankedKey<S, K>>) -> Self {
        Self { order, capacity, max_bytes, retained_bytes: 0, entries: maps::no_entries(), places: maps::no_places(), cutoff, ended: None }
    }

    /// Gives up every entry. What the window stood for has to be read again.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(self).over() && final(self).empty()))]
    pub(super) fn end(&mut self, reason: RefillReason) {
        self.entries = maps::no_entries();
        self.places = maps::no_places();
        self.retained_bytes = 0;
        self.cutoff = None;
        self.ended = Some(reason);
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.over()))]
    pub(super) fn is_over(&self) -> bool { self.ended.is_some() }

    /// Whether the window keeps every entry of its source.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out ==> !self.over(),
        out ==> forall|source: spec_fn(RankedKey<S, K>) -> bool, rank: RankedKey<S, K>|
            #[trigger] self.stands(source) ==> #[trigger] (self.seen().kept)(rank) == source(rank),
        !out ==> self.over() || self.seen().cut is Some,
    ))]
    pub(super) fn is_whole(&self) -> bool { !self.is_over() && self.cutoff.is_none() }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.seen().count))]
    pub(super) fn len(&self) -> usize { maps::len(&self.entries) }

    /// Whether an entry stays behind the first `limit`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (self.seen().count > limit)))]
    pub(super) fn runs_past(&self, limit: usize) -> bool { self.len() > limit }

    /// The score that the one entry of `key` ranks by.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out is Some == self.has(*key),
        out matches Some(score) ==> self.ranked(*key) matches Some(rank) && rank.score == *score,
    ))]
    pub(super) fn score(&self, key: &K) -> Option<&S> { maps::score(&self.places, key) }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.has(*key)))]
    pub(super) fn knows(&self, key: &K) -> bool { self.score(key).is_some() }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out == before(maps::order::<S, K>(), self.seen().cut, *rank),
    ))]
    pub(super) fn is_before_cutoff(&self, rank: &RankedKey<S, K>) -> bool {
        match &self.cutoff {
            Some(bound) => maps::precedes(rank, bound),
            None => true,
        }
    }

    /// Takes the entry of `key` out. Whether it was there. The source loses every entry of the key, seen or not.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(),
            out == old(self).has(*key),
            forall|other: K| #[trigger] final(self).has(other) == (other != *key && old(self).has(other)),
            forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] old(self).stands(source)
                ==> final(self).stands(without(source, *key)),
    ))]
    pub(super) fn retract(&mut self, key: &K) -> bool {
        let rank = match maps::recall(&mut self.places, self.order, key) {
            Some(rank) => rank,
            None => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { self.lost(*old(self), *key); }
                return false;
            }
        };
        if let Some(bytes) = maps::take(&mut self.entries, &rank) {
            self.retained_bytes = self.retained_bytes.saturating_sub(bytes);
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(maps::kept(old(self).entries)(rank) == (maps::placed_at(old(self).places, maps::key_of(rank)) == Some(rank)));
            self.lost(*old(self), *key);
        }
        true
    }

    /// Gives the window an entry whose key has none. `bytes` is what the entry holds, or `None` past `u64`. Whether memory
    /// took it: the caller drops the window otherwise.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(self).sound(), !old(self).has(maps::key_of(rank)),
        ensures
            out ==> final(self).sound(),
            out ==> forall|key: K| #[trigger] final(self).has(key) ==> key == maps::key_of(rank) || old(self).has(key),
            out ==> forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] old(self).stands(source) && !source(rank)
                ==> final(self).stands(grown(source, rank)),
    ))]
    pub(super) fn offer(&mut self, rank: RankedKey<S, K>, row: R, bytes: Option<u64>) -> bool {
        let full = maps::len(&self.entries) >= self.capacity;
        let before_last = match maps::last(&self.entries) {
            Some(last) => full && maps::precedes(&rank, last),
            None => false,
        };
        let below = self.is_before_cutoff(&rank);
        let to = place(below, full, before_last);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost was = *self;
            let ghost new = rank;
            let ghost last = maps::greatest(self.entries);
        }
        let taken = match to {
            Place::Pass => true,
            Place::Admit => self.admit(rank, row, bytes),
            Place::Bound => {
                self.cutoff = Some(rank);
                true
            }
            Place::Evict => {
                if let Some((last, freed)) = maps::take_last(&mut self.entries) {
                    maps::forget(&mut self.places, &last);
                    self.retained_bytes = self.retained_bytes.saturating_sub(freed);
                    self.cutoff = Some(last);
                }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(maps::kept(was.entries)(last) == (maps::placed_at(was.places, maps::key_of(last)) == Some(last)));
                }
                self.admit(rank, row, bytes)
            }
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if taken {
                maps::ordered::<S, K>();
                assert forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] was.stands(source) && !source(new)
                    implies self.stands(grown(source, new)) by {
                    let offer = Offer {
                        order: maps::order::<S, K>(), window: was.seen(), source, new, last, capacity: was.capacity as int,
                    };
                    assert(compares(offer, below, full, before_last));
                    a_placed_entry_keeps_the_window(offer, below, full, before_last, to);
                    let next = placed(offer, to);
                    assert forall|other: RankedKey<S, K>| #[trigger] (self.seen().kept)(other)
                        == (grown(source, new)(other) && before(offer.order, self.seen().cut, other)) by {
                        assert((next.kept)(other) == (grown(source, new)(other) && before(offer.order, next.cut, other)));
                    }
                }
            }
        }
        taken
    }

    /// Keeps an entry, unless its bytes pass the bound.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            old(self).sound(),
            !old(self).has(maps::key_of(rank)),
            maps::number(old(self).entries) < old(self).capacity,
        ensures
            out ==> final(self).sound(),
            out ==> final(self).cutoff == old(self).cutoff,
            out ==> maps::number(final(self).entries) == maps::number(old(self).entries) + 1,
            out ==> forall|other: RankedKey<S, K>| #[trigger] maps::kept(final(self).entries)(other)
                == (other == rank || maps::kept(old(self).entries)(other)),
            out ==> forall|key: K| #[trigger] final(self).has(key) == (key == maps::key_of(rank) || old(self).has(key)),
    ))]
    fn admit(&mut self, rank: RankedKey<S, K>, row: R, bytes: Option<u64>) -> bool {
        let bytes = match bytes {
            Some(bytes) => bytes,
            None => return false,
        };
        let retained = match self.retained_bytes.checked_add(bytes) {
            Some(retained) => retained,
            None => return false,
        };
        if retained > self.max_bytes { return false; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(maps::kept(self.entries)(rank) == (maps::placed_at(self.places, maps::key_of(rank)) == Some(rank)));
        }
        maps::note(&mut self.places, &rank);
        maps::put(&mut self.entries, rank, row, bytes);
        self.retained_bytes = retained;
        true
    }

    /// Whether the first `limit` entries of the window are those of its source.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out == (self.seen().cut is None || self.seen().count > limit),
            out ==> forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] self.stands(source)
            ==> answers(maps::order::<S, K>(), self.seen(), source, limit as int),
    ))]
    pub(super) fn is_certified(&self, limit: usize) -> bool {
        let complete = self.cutoff.is_none();
        let kept = maps::len(&self.entries);
        let out = certified(complete, kept, limit);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if out {
                maps::ordered::<S, K>();
                assert forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] self.stands(source)
                    implies answers(maps::order::<S, K>(), self.seen(), source, limit as int) by {
                    assert(counted(maps::order::<S, K>(), self.seen(), source, complete, kept));
                    a_certified_window_answers(maps::order::<S, K>(), self.seen(), source, complete, kept, limit);
                }
            }
        }
        out
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

impl<S: Ord + Clone, K: Ord + Clone, R> Window<S, K, R> {
    /// A window that lost the entry of `key`, and nothing else, stands for the source without that key.
    proof fn lost(self, was: Self, key: K)
        requires
            was.sound(),
            self.cutoff == was.cutoff,
            forall|rank: RankedKey<S, K>| #[trigger] maps::kept(self.entries)(rank)
                == (maps::kept(was.entries)(rank) && maps::placed_at(was.places, key) != Some(rank)),
        ensures
            forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] was.stands(source) ==> self.stands(without(source, key)),
    {
        let order = maps::order::<S, K>();
        assert forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] was.stands(source)
            implies self.stands(without(source, key)) by {
            assert forall|rank: RankedKey<S, K>| #[trigger] (self.seen().kept)(rank)
                == (without(source, key)(rank) && before(order, self.seen().cut, rank)) by {
                assert((was.seen().kept)(rank) == (source(rank) && before(order, was.seen().cut, rank)));
                assert(maps::kept(was.entries)(rank) == (maps::placed_at(was.places, maps::key_of(rank)) == Some(rank)));
                if maps::placed_at(was.places, key) == Some(rank) { assert(maps::key_of(rank) == key); }
            }
        }
    }
}

}
