//! The entries of a maintained ranked window.
//!
//! `window_step` decides where an entry goes, and [`Window`] carries the decision out over its two maps. Its contract
//! speaks of any source: whatever entries the window stood for before a call, it stands for the changed ones after it.
//! Its maps are those of `window_maps`, and the proof asks for a lawful order of scores and keys, which `window_key` shows
//! of those that the service uses. The Verus area is `ranked_window`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_value::comparison::{comparison, same};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::btree_map_inv};

use super::ranked_key::{RankedKey, TopKOrder};
#[cfg(verus_keep_ghost)]
use super::ranked_key::{a_tie_is_one_of_all_parts, ordered};
use super::ranked_plan::RefillReason;
use super::window_key::Again;
use super::window_maps::{self as maps, Entries, Places};
use super::window_step::{certified, place, Place};
#[cfg(verus_keep_ghost)]
use super::window_step::{
    a_certified_window_answers, a_grown_source_is_closed, a_placed_entry_keeps_the_window, answers, before, closed, compares, counted, grown,
    holds, placed, ties, Offer, Seen,
};

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(S))]
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(K))]
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(R))]
pub(super) struct Window<S, K, R> {
    order: TopKOrder,
    capacity: usize,
    max_bytes: u64,
    pub(super) retained_bytes: u64,
    pub(super) entries: Entries<S, K, R>,
    places: Places<S, K>,
    /// Where the entries that the window does not keep begin. Without one it keeps every entry of the source.
    pub(super) cutoff: Option<RankedKey<S, K>>,
    /// Why the window gave up its entries, once it did.
    ended: Option<RefillReason>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<S: Again, K: Again, R> Window<S, K, R> {
    pub(super) closed spec fn seen(self) -> Seen<RankedKey<S, K>> {
        Seen { kept: maps::kept(self.entries), count: maps::number(self.entries) as int, cut: self.cutoff }
    }

    pub(super) closed spec fn held(self) -> Entries<S, K, R> { self.entries }

    /// The window has room for an entry, its entries hold no more bytes than it may, and each key has the place of its one entry.
    pub(super) closed spec fn sound(self) -> bool {
        &&& ordered::<S, K>()
        &&& btree_map_inv(&self.entries) && btree_map_inv(&self.places)
        &&& 0 < self.capacity && maps::number(self.entries) <= self.capacity
        &&& self.retained_bytes <= self.max_bytes
        &&& forall|rank: RankedKey<S, K>| #[trigger] maps::kept(self.entries)(rank)
            == (rank.order == self.order && maps::placed_at(self.places)(rank))
    }

    /// The direction that every entry ranks in.
    pub(super) closed spec fn direction(self) -> TopKOrder { self.order }

    pub(super) closed spec fn over(self) -> bool { self.ended is Some }

    /// The window keeps no entry, and no key has a place.
    pub(super) open spec fn empty(self) -> bool {
        &&& self.seen().count == 0
        &&& forall|rank: RankedKey<S, K>| !#[trigger] (self.seen().kept)(rank)
        &&& forall|key: K| !#[trigger] self.has(key)
    }

    pub(super) closed spec fn scored(self, key: K, score: S) -> bool { maps::scored(self.places, key, score) }

    pub(super) closed spec fn has(self, key: K) -> bool { maps::has(self.places, key) }

    pub(super) open spec fn stands(self, source: spec_fn(RankedKey<S, K>) -> bool) -> bool {
        closed(maps::order::<S, K>(), source) && holds(maps::order::<S, K>(), self.seen(), source)
    }
}

/// The source without the entries of `key`.
pub(super) open spec fn without<S: Ord, K: Ord>(source: spec_fn(RankedKey<S, K>) -> bool, key: K) -> spec_fn(RankedKey<S, K>) -> bool {
    |rank: RankedKey<S, K>| source(rank) && !same(rank.key, key)
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S: Again, K: Again, R> Window<S, K, R> {
    /// A window of a source of which every entry ranks at or past `cutoff`, or which is empty without one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 < capacity,
        ensures
            ordered::<S, K>() ==> out.sound() && out.empty(),
            !out.over() && out.direction() == order,
            forall|source: spec_fn(RankedKey<S, K>) -> bool| closed(maps::order::<S, K>(), source)
                && (forall|rank: RankedKey<S, K>| #[trigger] source(rank) ==> !before(maps::order::<S, K>(), cutoff, rank))
                    ==> #[trigger] out.stands(source),
    ))]
    pub(super) fn new(order: TopKOrder, capacity: usize, max_bytes: u64, cutoff: Option<RankedKey<S, K>>) -> Self {
        Self { order, capacity, max_bytes, retained_bytes: 0, entries: maps::no_entries(), places: maps::no_places(), cutoff, ended: None }
    }

    /// Gives up every entry. What the window stood for has to be read again.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).over(),
        ordered::<S, K>() ==> final(self).empty(),
        old(self).sound() ==> final(self).sound(),
    ))]
    pub(super) fn end(&mut self, reason: RefillReason) {
        self.entries = maps::no_entries();
        self.places = maps::no_places();
        self.retained_bytes = 0;
        self.cutoff = None;
        self.ended = Some(reason);
    }

    /// Takes every entry out, to rank it anew. The window keeps its cutoff.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound() && final(self).empty(),
            final(self).direction() == old(self).direction(),
            final(self).seen().cut == old(self).seen().cut,
            final(self).over() == old(self).over(),
            out == old(self).held(),
    ))]
    pub(super) fn take_all(&mut self) -> Entries<S, K, R> {
        let mut taken = maps::no_entries();
        std::mem::swap(&mut self.entries, &mut taken);
        self.places = maps::no_places();
        self.retained_bytes = 0;
        taken
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.over()))]
    pub(super) fn is_over(&self) -> bool { self.ended.is_some() }

    /// Whether the window keeps every entry of its source.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> !self.over(),
        out ==> forall|source: spec_fn(RankedKey<S, K>) -> bool, rank: RankedKey<S, K>|
            #[trigger] self.stands(source) ==> #[trigger] (self.seen().kept)(rank) == source(rank),
        !out ==> self.over() || self.seen().cut is Some,
    ))]
    pub(super) fn is_whole(&self) -> bool { !self.is_over() && self.cutoff.is_none() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.seen().count))]
    pub(super) fn len(&self) -> usize { maps::len(&self.entries) }

    /// Whether an entry stays behind the first `limit`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.seen().count > limit)))]
    pub(super) fn runs_past(&self, limit: usize) -> bool { self.len() > limit }

    /// The score that the one entry of `key` ranks by.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures out is Some == self.has(*key), out matches Some(score) ==> self.scored(*key, *score),
    ))]
    pub(super) fn score(&self, key: &K) -> Option<&S> { maps::score(&self.places, key) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.sound(), ensures out == self.has(*key)))]
    pub(super) fn knows(&self, key: &K) -> bool { self.score(key).is_some() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures ordered::<S, K>() ==> out == before(maps::order::<S, K>(), self.seen().cut, *rank),
    ))]
    pub(super) fn is_before_cutoff(&self, rank: &RankedKey<S, K>) -> bool {
        match &self.cutoff {
            Some(bound) => maps::precedes(rank, bound),
            None => true,
        }
    }

    /// Takes the entry of `key` out. Whether it was there. The source loses every entry of the key, seen or not.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound() && final(self).direction() == old(self).direction(),
            out == old(self).has(*key),
            forall|other: K| #[trigger] final(self).has(other) == (!same(other, *key) && old(self).has(other)),
            forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] old(self).stands(source)
                ==> final(self).stands(without(source, *key)),
    ))]
    pub(super) fn retract(&mut self, key: &K) -> bool {
        let rank = match maps::recall(&mut self.places, self.order, key) {
            Some(rank) => rank,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|rank: RankedKey<S, K>| #[trigger] maps::placed_at(old(self).places)(rank) implies !same(rank.key, *key) by {
                        maps::a_placed_key_is_held(old(self).places, rank);
                        if same(rank.key, *key) { maps::one_key_has_one_place(old(self).places, rank.key, *key); }
                    }
                    self.lost(*old(self), *key);
                }
                return false;
            }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost gone = rank; }
        if let Some(bytes) = maps::take(&mut self.entries, rank) {
            self.retained_bytes = self.retained_bytes.saturating_sub(bytes);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(maps::kept(old(self).entries)(gone));
            self.is_sound_without(*old(self), gone, *key);
            self.lost(*old(self), *key);
        }
        true
    }

    /// Gives the window an entry whose key has none. `bytes` is what the entry holds, or `None` past `u64`. Whether memory
    /// took it: the caller drops the window otherwise, for the entry is in the source and may be missing here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), rank.order == old(self).direction(), !old(self).has(rank.key),
        ensures
            final(self).sound() && final(self).direction() == old(self).direction(),
            forall|key: K| #[trigger] final(self).has(key) ==> same(key, rank.key) || old(self).has(key),
            out ==> forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] old(self).stands(source) && !source(rank)
                ==> final(self).stands(grown(maps::order::<S, K>(), source, rank)),
    ))]
    pub(super) fn offer(&mut self, rank: RankedKey<S, K>, row: R, bytes: Option<u64>) -> bool {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost was = *self;
            let ghost new = rank;
            let ghost mut end = rank;
        }
        let full = maps::len(&self.entries) >= self.capacity;
        let before_last = match maps::last(&self.entries) {
            Some(last) => {
                #[cfg(verus_keep_ghost)]
                proof! { end = *last; }
                full && maps::precedes(&rank, last)
            }
            None => false,
        };
        let below = self.is_before_cutoff(&rank);
        let to = place(below, full, before_last);
        let taken = match to {
            Place::Pass => true,
            Place::Admit => self.admit(rank, row, bytes),
            Place::Bound => {
                self.cutoff = Some(rank);
                true
            }
            Place::Evict => {
                if let Some((last, freed)) = maps::take_last(&mut self.entries) {
                    let _ = maps::forget(&mut self.places, &last.key);
                    self.retained_bytes = self.retained_bytes.saturating_sub(freed);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        comparison::<K>();
                        maps::one_last_entry(was.entries, end, last, new);
                        end = last;
                        self.is_sound_without(was, last, last.key);
                    }
                    self.cutoff = Some(last);
                }
                self.admit(rank, row, bytes)
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            if taken {
                maps::ranks_have_a_weak_order::<S, K>();
                assert forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] was.stands(source) && !source(new)
                    implies self.stands(grown(maps::order::<S, K>(), source, new)) by {
                    let offer = Offer {
                        order: maps::order::<S, K>(), window: was.seen(), source, new, last: end, capacity: was.capacity as int,
                    };
                    assert(compares(offer, below, full, before_last));
                    a_placed_entry_keeps_the_window(offer, below, full, before_last, to);
                    a_grown_source_is_closed(offer.order, source, new);
                    let next = placed(offer, to);
                    assert forall|other: RankedKey<S, K>| #[trigger] (self.seen().kept)(other)
                        == (grown(offer.order, source, new)(other) && before(offer.order, self.seen().cut, other)) by {
                        assert((next.kept)(other) == (grown(offer.order, source, new)(other) && before(offer.order, next.cut, other)));
                        assert(ties(offer.order, other, new) == same(other, new));
                        assert(ties(offer.order, other, end) == same(other, end));
                    }
                }
            }
        }
        taken
    }

    /// Keeps an entry, unless its bytes pass the bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).sound(),
            rank.order == old(self).order,
            !old(self).has(rank.key),
            maps::number(old(self).entries) < old(self).capacity,
        ensures
            final(self).sound() && final(self).order == old(self).order,
            !out ==> *final(self) == *old(self),
            out ==> final(self).cutoff == old(self).cutoff,
            out ==> maps::number(final(self).entries) == maps::number(old(self).entries) + 1,
            out ==> forall|other: RankedKey<S, K>| #[trigger] maps::kept(final(self).entries)(other)
                == (same(other, rank) || maps::kept(old(self).entries)(other)),
            out ==> forall|key: K| #[trigger] final(self).has(key) == (same(key, rank.key) || old(self).has(key)),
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
        #[cfg(verus_keep_ghost)]
        proof! {
            a_tie_is_one_of_all_parts::<S, K>();
            if maps::kept(self.entries)(rank) { maps::a_placed_key_is_held(self.places, rank); }
        }
        maps::note(&mut self.places, &rank);
        maps::put(&mut self.entries, rank, row, bytes);
        self.retained_bytes = retained;
        true
    }

    /// Whether the first `limit` entries of the window are those of its source.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (self.seen().cut is None || self.seen().count > limit),
            out && ordered::<S, K>() ==> forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] self.stands(source)
                ==> answers(maps::order::<S, K>(), self.seen(), source, limit as int),
    ))]
    pub(super) fn is_certified(&self, limit: usize) -> bool {
        let complete = self.cutoff.is_none();
        let kept = maps::len(&self.entries);
        let out = certified(complete, kept, limit);
        #[cfg(verus_keep_ghost)]
        proof! {
            if out && ordered::<S, K>() {
                maps::ranks_have_a_weak_order::<S, K>();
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

#[cfg(verus_keep_ghost)]
verus! {

impl<S: Again, K: Again, R> Window<S, K, R> {
    /// A sound window that lost the entry `gone` and the place of its key is sound, and it keeps no entry of the key.
    proof fn is_sound_without(self, was: Self, gone: RankedKey<S, K>, key: K)
        requires
            was.sound(),
            maps::kept(was.entries)(gone),
            same(gone.key, key),
            self.order == was.order, self.capacity == was.capacity, self.max_bytes == was.max_bytes,
            self.retained_bytes <= self.max_bytes,
            btree_map_inv(&self.entries), btree_map_inv(&self.places),
            maps::number(self.entries) <= maps::number(was.entries),
            forall|rank: RankedKey<S, K>| #[trigger] maps::kept(self.entries)(rank)
                == (!same(rank, gone) && maps::kept(was.entries)(rank)),
            maps::left(was.places, self.places, key),
        ensures
            self.sound(),
            forall|rank: RankedKey<S, K>| #[trigger] maps::kept(self.entries)(rank)
                == (maps::kept(was.entries)(rank) && !same(rank.key, key)),
    {
        comparison::<K>();
        a_tie_is_one_of_all_parts::<S, K>();
        assert(maps::placed_at(was.places)(gone));
        assert forall|rank: RankedKey<S, K>| #[trigger] maps::kept(was.entries)(rank) implies same(rank, gone) == same(rank.key, key) by {
            assert(maps::placed_at(was.places)(rank));
            if same(rank, gone) { assert(same(rank.key, gone.key)); }
            if same(rank.key, key) {
                assert(same(key, gone.key));
                assert(same(rank.key, gone.key));
                maps::one_place(was.places, rank, gone);
            }
        }
        assert forall|rank: RankedKey<S, K>| #[trigger] maps::kept(self.entries)(rank)
            == (rank.order == self.order && maps::placed_at(self.places)(rank)) by {
            assert(maps::kept(was.entries)(rank) == (rank.order == was.order && maps::placed_at(was.places)(rank)));
            assert(maps::placed_at(self.places)(rank) == (!same(rank.key, key) && maps::placed_at(was.places)(rank)));
        }
    }

    /// A window that lost the entry of `key`, and nothing else, stands for the source without that key.
    proof fn lost(self, was: Self, key: K)
        requires
            was.sound(),
            self.cutoff == was.cutoff,
            forall|rank: RankedKey<S, K>| #[trigger] maps::kept(self.entries)(rank)
                == (maps::kept(was.entries)(rank) && !same(rank.key, key)),
        ensures
            forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] was.stands(source) ==> self.stands(without(source, key)),
    {
        let order = maps::order::<S, K>();
        maps::ranks_have_a_weak_order::<S, K>();
        a_tie_is_one_of_all_parts::<S, K>();
        comparison::<K>();
        assert forall|source: spec_fn(RankedKey<S, K>) -> bool| #[trigger] was.stands(source)
            implies self.stands(without(source, key)) by {
            let left = without(source, key);
            assert forall|a: RankedKey<S, K>, b: RankedKey<S, K>| #[trigger] left(a) && #[trigger] ties(order, a, b) implies left(b) by {
                assert(source(a) && source(b));
                assert(same(a, b));
                if same(b.key, key) { assert(same(a.key, b.key)); assert(same(a.key, key)); }
            }
            assert forall|rank: RankedKey<S, K>| #[trigger] (self.seen().kept)(rank)
                == (without(source, key)(rank) && before(order, self.seen().cut, rank)) by {
                assert((was.seen().kept)(rank) == (source(rank) && before(order, was.seen().cut, rank)));
            }
        }
    }
}

}
