//! The two ordered maps of a ranked window, as `window.rs` uses them.
//!
//! One map holds the entries by their rank, the worst first: so the last entry of the window is the first that the map gives.
//! The other holds the score of each key that has an entry. Ranks and keys that compare equal are one here, whatever else
//! tells them apart. The proof asks for a lawful order of scores and keys, and that a clone compares equal to its original
//! ([`lawful`]). The Verus area is `ranked_window`.

#![allow(unexpected_cfgs)]

use std::{cmp::Ordering, collections::BTreeMap};

use rtdb_value::lookup;
#[cfg(verus_keep_ghost)]
use rtdb_value::comparison::{comparison, same};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_ord}, prelude::*, std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec}};

use super::ranked_key::{RankedKey, TopKOrder, Worst};
#[cfg(verus_keep_ghost)]
use super::ranked_key::{a_tie_is_one_of_all_parts, clones_keep, ordered, ranks_are_ordered, three_ranks_compare};
#[cfg(verus_keep_ghost)]
use super::window_step::{ties, weak};

/// A row beside the bytes that it was admitted with, by its rank, the worst first.
pub(super) type Entries<S, K, R> = BTreeMap<Worst<S, K>, (R, u64)>;
/// The score of each key that has an entry.
pub(super) type Places<S, K> = BTreeMap<K, S>;

#[cfg(verus_keep_ghost)]
verus! {

/// What the proof asks of the types of scores and keys.
pub open spec fn lawful<S: Ord + Clone, K: Ord + Clone>() -> bool {
    ordered::<S, K>() && clones_keep::<S>() && clones_keep::<K>()
}

pub open spec fn order<S: Ord, K: Ord>() -> spec_fn(RankedKey<S, K>, RankedKey<S, K>) -> bool {
    |a: RankedKey<S, K>, b: RankedKey<S, K>| a.cmp_spec(&b) is Less
}

/// The ranks of the entries.
pub open spec fn kept<S: Ord, K: Ord, R>(entries: Entries<S, K, R>) -> spec_fn(RankedKey<S, K>) -> bool {
    |rank: RankedKey<S, K>| exists|held: Worst<S, K>| #[trigger] entries@.contains_key(held) && same(rank, held.0)
}

pub open spec fn number<S, K, R>(entries: Entries<S, K, R>) -> nat { spec_btree_map_len(&entries) as nat }

pub open spec fn is_last<S: Ord, K: Ord, R>(entries: Entries<S, K, R>, last: RankedKey<S, K>) -> bool {
    &&& kept(entries)(last)
    &&& forall|rank: RankedKey<S, K>| #[trigger] kept(entries)(rank) ==> same(rank, last) || order::<S, K>()(rank, last)
}

pub open spec fn has<S, K: Ord>(places: Places<S, K>, key: K) -> bool {
    exists|held: K| #[trigger] places@.contains_key(held) && same(key, held)
}

/// The key has an entry with this score.
pub open spec fn scored<S: Ord, K: Ord>(places: Places<S, K>, key: K, score: S) -> bool {
    exists|held: K| #[trigger] places@.contains_key(held) && same(key, held) && same(score, places@[held])
}

/// The key of the rank has an entry with its score.
pub open spec fn placed_at<S: Ord, K: Ord>(places: Places<S, K>) -> spec_fn(RankedKey<S, K>) -> bool {
    |rank: RankedKey<S, K>| scored(places, rank.key, rank.score)
}

/// The order of the ranks, as the window's laws ask for it.
pub proof fn ranks_have_a_weak_order<S: Ord, K: Ord>()
    requires ordered::<S, K>(),
    ensures
        weak(order::<S, K>()),
        forall|a: RankedKey<S, K>, b: RankedKey<S, K>| #[trigger] ties(order::<S, K>(), a, b) == same(a, b),
{
    let order = order::<S, K>();
    assert forall|a: RankedKey<S, K>| !#[trigger] order(a, a) by { three_ranks_compare(a, a, a); }
    assert forall|a: RankedKey<S, K>, b: RankedKey<S, K>, c: RankedKey<S, K>|
        #[trigger] order(a, b) && #[trigger] order(b, c) implies order(a, c) by { three_ranks_compare(a, b, c); }
    assert forall|a: RankedKey<S, K>, b: RankedKey<S, K>, c: RankedKey<S, K>|
        #[trigger] order(a, c) implies #[trigger] order(a, b) || order(b, c) by { three_ranks_compare(a, b, c); }
    assert forall|a: RankedKey<S, K>, b: RankedKey<S, K>| #[trigger] ties(order, a, b) == same(a, b) by { three_ranks_compare(a, b, a); }
}

/// The last entry is one, whatever form it is told in.
pub proof fn one_last_entry<S: Ord, K: Ord, R>(entries: Entries<S, K, R>, one: RankedKey<S, K>, other: RankedKey<S, K>, rank: RankedKey<S, K>)
    requires ordered::<S, K>(), is_last(entries, one), is_last(entries, other),
    ensures same(one, other), order::<S, K>()(rank, one) == order::<S, K>()(rank, other),
{
    three_ranks_compare(one, other, one);
    three_ranks_compare(rank, one, other);
    three_ranks_compare(rank, other, one);
}

/// A key has one entry.
pub proof fn one_place<S: Ord, K: Ord>(places: Places<S, K>, one: RankedKey<S, K>, other: RankedKey<S, K>)
    requires ordered::<S, K>(), btree_map_inv(&places), placed_at(places)(one), placed_at(places)(other), same(one.key, other.key),
    ensures same(one.score, other.score),
{
    comparison::<K>();
    comparison::<S>();
    let a = choose|held: K| #[trigger] places@.contains_key(held) && same(one.key, held) && same(one.score, places@[held]);
    let b = choose|held: K| #[trigger] places@.contains_key(held) && same(other.key, held) && same(other.score, places@[held]);
    assert(same(a, one.key));
    assert(same(a, other.key));
    assert(same(a, b));
    assert(a == b);
    assert(same(places@[b], other.score));
}

/// A rank that is placed has a key that is.
pub proof fn a_placed_key_is_held<S: Ord, K: Ord>(places: Places<S, K>, rank: RankedKey<S, K>)
    requires placed_at(places)(rank),
    ensures has(places, rank.key),
{
    let held = choose|held: K| #[trigger] places@.contains_key(held) && same(rank.key, held) && same(rank.score, places@[held]);
    assert(places@.contains_key(held));
}

/// Keys that compare equal have a place both or neither.
pub proof fn one_key_has_one_place<S, K: Ord>(places: Places<S, K>, one: K, other: K)
    requires obeys_cmp::<K>(), same(one, other), has(places, one),
    ensures has(places, other),
{
    comparison::<K>();
    let held = choose|held: K| #[trigger] places@.contains_key(held) && same(one, held);
    assert(same(other, one));
    assert(same(other, held));
}

/// The entry at `held` leaves the entries.
proof fn an_entry_leaves<S: Ord, K: Ord, R>(before: Entries<S, K, R>, after: Entries<S, K, R>, rank: RankedKey<S, K>, held: Worst<S, K>)
    requires
        ordered::<S, K>(), btree_map_inv(&before),
        before@.contains_key(held), same(rank, held.0), after@ == before@.remove(held),
    ensures
        number(before) == number(after) + 1,
        forall|other: RankedKey<S, K>| #[trigger] kept(after)(other) == (!same(other, rank) && kept(before)(other)),
{
    broadcast use axiom_key_obeys_cmp_spec_meaning, axiom_spec_btree_map_len;
    ranks_are_ordered::<S, K>();
    comparison::<RankedKey<S, K>>();
    comparison::<Worst<S, K>>();
    before@.lemma_remove_key_len(held);
    assert(same(held.0, rank));
    assert forall|other: RankedKey<S, K>| #[trigger] kept(after)(other) == (!same(other, rank) && kept(before)(other)) by {
        if kept(after)(other) {
            let found = choose|found: Worst<S, K>| #[trigger] after@.contains_key(found) && same(other, found.0);
            assert(before@.contains_key(found) && found != held);
            if same(other, rank) {
                assert(same(other, held.0));
                assert(same(found.0, other));
                assert(same(found.0, held.0));
                assert(same(held.0, found.0));
                assert(found.cmp_spec(&held) is Equal);
            }
        }
        if !same(other, rank) && kept(before)(other) {
            let found = choose|found: Worst<S, K>| #[trigger] before@.contains_key(found) && same(other, found.0);
            if found == held { assert(same(other, held.0)); }
            assert(after@.contains_key(found));
        }
    }
}

/// The place at `held` is given up.
proof fn a_key_is_gone<S: Ord, K: Ord>(before: Places<S, K>, after: Places<S, K>, key: K, held: K)
    requires
        ordered::<S, K>(), before@.contains_key(held), same(key, held), after@ == before@.remove(held),
        btree_map_inv(&before),
    ensures left(before, after, key),
{
    comparison::<K>();
    assert forall|other: K| #[trigger] has(after, other) == (!same(other, key) && has(before, other)) by {
        if has(after, other) {
            let found = choose|found: K| #[trigger] after@.contains_key(found) && same(other, found);
            assert(before@.contains_key(found) && found != held);
            if same(other, key) { assert(same(found, other)); assert(same(found, key)); assert(same(found, held)); }
        }
        if !same(other, key) && has(before, other) {
            let found = choose|found: K| #[trigger] before@.contains_key(found) && same(other, found);
            if found == held { assert(same(held, key)); }
            assert(after@.contains_key(found));
        }
    }
    assert forall|other: RankedKey<S, K>| #[trigger] placed_at(after)(other) == (!same(other.key, key) && placed_at(before)(other)) by {
        if placed_at(after)(other) {
            let found = choose|found: K| #[trigger] after@.contains_key(found) && same(other.key, found) && same(other.score, after@[found]);
            assert(before@.contains_key(found));
            assert(has(after, other.key));
        }
        if !same(other.key, key) && placed_at(before)(other) {
            let found = choose|found: K| #[trigger] before@.contains_key(found) && same(other.key, found) && same(other.score, before@[found]);
            if found == held { assert(same(held, key)); }
            assert(after@.contains_key(found));
        }
    }
}

/// `after` has every place of `before` but that of `key`.
pub open spec fn left<S: Ord, K: Ord>(before: Places<S, K>, after: Places<S, K>, key: K) -> bool {
    &&& forall|other: K| #[trigger] has(after, other) == (!same(other, key) && has(before, other))
    &&& forall|other: RankedKey<S, K>| #[trigger] placed_at(after)(other) == (!same(other.key, key) && placed_at(before)(other))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_map_inv(&out),
    forall|rank: RankedKey<S, K>| !#[trigger] kept(out)(rank),
    ordered::<S, K>() ==> number(out) == 0,
))]
pub(super) fn no_entries<S: Ord, K: Ord, R>() -> Entries<S, K, R> {
    let out = BTreeMap::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use axiom_key_obeys_cmp_spec_meaning, axiom_spec_btree_map_len;
        assert(out@.dom() =~= Set::empty());
        if ordered::<S, K>() { ranks_are_ordered::<S, K>(); }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_map_inv(&out),
    forall|key: K| !#[trigger] has(out, key),
    forall|rank: RankedKey<S, K>| !#[trigger] placed_at(out)(rank),
))]
pub(super) fn no_places<S: Ord, K: Ord>() -> Places<S, K> { BTreeMap::new() }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ordered::<S, K>() ==> out == order::<S, K>()(*left, *right),
))]
pub(super) fn precedes<S: Ord, K: Ord>(left: &RankedKey<S, K>, right: &RankedKey<S, K>) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(obeys_cmp_ord); }
    matches!(left.cmp(right), Ordering::Less)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == number(*entries)))]
pub(super) fn len<S: Ord, K: Ord, R>(entries: &Entries<S, K, R>) -> usize { entries.len() }

/// The last entry of the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered::<S, K>(), btree_map_inv(entries),
    ensures
        out is None == (number(*entries) == 0),
        out matches Some(rank) ==> is_last(*entries, *rank),
))]
pub(super) fn last<S: Ord, K: Ord, R>(entries: &Entries<S, K, R>) -> Option<&RankedKey<S, K>> {
    let mut walk = entries.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use axiom_key_obeys_cmp_spec_meaning, axiom_spec_btree_map_len;
        ranks_are_ordered::<S, K>();
        comparison::<RankedKey<S, K>>();
        let all = IteratorSpec::remaining(&walk);
        let ranks = all.map_values(|kv: (&Worst<S, K>, &(R, u64))| *kv.0);
        axiom_increasing_seq_meaning(ranks);
        if all.len() > 0 {
            let first = ranks[0];
            assert(entries@.contains_key(*all[0].0));
            assert(same(first.0, first.0));
            assert forall|rank: RankedKey<S, K>| #[trigger] kept(*entries)(rank)
                implies same(rank, first.0) || order::<S, K>()(rank, first.0) by {
                let held = choose|held: Worst<S, K>| #[trigger] entries@.contains_key(held) && same(rank, held.0);
                assert(all.contains((&held, &entries@[held])));
                let at = choose|at: int| 0 <= at < all.len() && all[at] == (&held, &entries@[held]);
                assert(ranks[at] == held);
                if at > 0 { assert(ranks[0].cmp_spec(&ranks[at]) is Less); }
                three_ranks_compare(rank, held.0, first.0);
            }
            assert(is_last(*entries, first.0));
        }
    }
    match walk.next() {
        Some((worst, _)) => Some(&worst.0),
        None => None,
    }
}

/// Keeps an entry whose rank has none.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires ordered::<S, K>(), btree_map_inv(old(entries)), !kept(*old(entries))(rank),
    ensures
        btree_map_inv(final(entries)),
        number(*final(entries)) == number(*old(entries)) + 1,
        forall|other: RankedKey<S, K>| #[trigger] kept(*final(entries))(other) == (same(other, rank) || kept(*old(entries))(other)),
))]
pub(super) fn put<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>, rank: RankedKey<S, K>, row: R, bytes: u64) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost start = *entries;
        let ghost new = Worst(rank);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        ranks_are_ordered::<S, K>();
        comparison::<RankedKey<S, K>>();
    }
    let had = entries.insert(Worst(rank), (row, bytes));
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use axiom_key_obeys_cmp_spec_meaning, axiom_spec_btree_map_len, vstd::set::lemma_set_insert_len;
        if had is Some {
            let held = choose|held: Worst<S, K>| #[trigger] start@.contains_key(held) && new.cmp_spec(&held) is Equal;
            assert(same(held.0, new.0));
            assert(same(new.0, held.0));
            assert(kept(start)(new.0));
        }
        if start@.contains_key(new) { assert(same(new.0, new.0)); assert(kept(start)(new.0)); }
        assert(entries@ == start@.insert(new, entries@[new]));
        assert(entries@.dom() =~= start@.dom().insert(new));
        assert forall|other: RankedKey<S, K>| #[trigger] kept(*entries)(other) == (same(other, new.0) || kept(start)(other)) by {
            if kept(*entries)(other) {
                let found = choose|found: Worst<S, K>| #[trigger] entries@.contains_key(found) && same(other, found.0);
                if found != new { assert(start@.contains_key(found)); }
            }
            if same(other, new.0) { assert(entries@.contains_key(new)); }
            if kept(start)(other) {
                let found = choose|found: Worst<S, K>| #[trigger] start@.contains_key(found) && same(other, found.0);
                assert(entries@.contains_key(found));
            }
        }
    }
    let _ = had;
}

/// Takes the entry of a rank out. The bytes of the entry that left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered::<S, K>(), btree_map_inv(old(entries)),
    ensures
        btree_map_inv(final(entries)),
        out is Some == kept(*old(entries))(rank),
        number(*old(entries)) == number(*final(entries)) + (if out is Some { 1nat } else { 0 }),
        forall|other: RankedKey<S, K>| #[trigger] kept(*final(entries))(other) == (!same(other, rank) && kept(*old(entries))(other)),
))]
pub(super) fn take<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>, rank: RankedKey<S, K>) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *entries; }
    let worst = Worst(rank);
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
        ranks_are_ordered::<S, K>();
        comparison::<RankedKey<S, K>>();
        assert(obeys_cmp::<&Worst<S, K>>());
    }
    let left = entries.remove(&worst);
    #[cfg(verus_keep_ghost)]
    proof! {
        if left is Some {
            let held = choose|held: Worst<S, K>| #[trigger] start@.contains_key(held) && worst.cmp_spec(&held) is Equal
                && entries@ == start@.remove(held);
            assert(same(held.0, rank));
            assert(same(rank, held.0));
            an_entry_leaves(start, *entries, rank, held);
        } else {
            if kept(start)(rank) {
                let held = choose|held: Worst<S, K>| #[trigger] start@.contains_key(held) && same(rank, held.0);
                assert(same(held.0, rank));
                assert(worst.cmp_spec(&held) is Equal);
            }
            broadcast use axiom_key_obeys_cmp_spec_meaning, axiom_spec_btree_map_len;
            assert forall|other: RankedKey<S, K>| #[trigger] kept(*entries)(other) == (!same(other, rank) && kept(start)(other)) by {
                if kept(start)(other) && same(other, rank) {
                    let held = choose|held: Worst<S, K>| #[trigger] start@.contains_key(held) && same(other, held.0);
                    assert(same(rank, other));
                    assert(same(rank, held.0));
                }
            }
        }
    }
    match left {
        Some((_, bytes)) => Some(bytes),
        None => None,
    }
}

/// Takes the last entry out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lawful::<S, K>(), btree_map_inv(old(entries)),
    ensures
        btree_map_inv(final(entries)),
        out is None == (number(*old(entries)) == 0),
        out is None ==> *final(entries) == *old(entries),
        out matches Some(entry) ==> is_last(*old(entries), entry.0)
            && number(*old(entries)) == number(*final(entries)) + 1
            && forall|other: RankedKey<S, K>| #[trigger] kept(*final(entries))(other)
                == (!same(other, entry.0) && kept(*old(entries))(other)),
))]
pub(super) fn take_last<S: Ord + Clone, K: Ord + Clone, R>(entries: &mut Entries<S, K, R>) -> Option<(RankedKey<S, K>, u64)> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *entries; }
    let (rank, asked) = match last(entries) {
        Some(rank) => (rank.again(), rank.again()),
        None => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        let first = choose|first: RankedKey<S, K>| is_last(start, first) && same(first, rank) && same(first, asked);
        ranks_are_ordered::<S, K>();
        comparison::<RankedKey<S, K>>();
        a_tie_is_as_last(start, first, rank);
        a_tie_is_as_last(start, first, asked);
        assert(same(rank, first));
        assert(same(rank, asked));
        assert forall|other: RankedKey<S, K>| #[trigger] same(other, asked) == same(other, rank) by {
            if same(other, asked) { assert(same(asked, rank)); }
        }
    }
    match take(entries, asked) {
        Some(bytes) => Some((rank, bytes)),
        None => None,
    }
}

/// The score of `key`, where it has an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered::<S, K>(), btree_map_inv(places),
    ensures
        out is Some == has(*places, *key),
        out matches Some(score) ==> scored(*places, *key, *score),
))]
pub(super) fn score<'a, S: Ord, K: Ord>(places: &'a Places<S, K>, key: &K) -> Option<&'a S> {
    #[cfg(verus_keep_ghost)]
    proof! { comparison::<S>(); }
    lookup::at(places, key)
}

/// Notes the entry of a key that has none.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires lawful::<S, K>(), btree_map_inv(old(places)), !has(*old(places), rank.key),
    ensures
        btree_map_inv(final(places)),
        forall|key: K| #[trigger] has(*final(places), key) == (same(key, rank.key) || has(*old(places), key)),
        forall|other: RankedKey<S, K>| #[trigger] placed_at(*final(places))(other)
            == (same(other.key, rank.key) && same(other.score, rank.score) || placed_at(*old(places))(other)),
))]
pub(super) fn note<S: Ord + Clone, K: Ord + Clone>(places: &mut Places<S, K>, rank: &RankedKey<S, K>) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *places; }
    let (key, score) = (rank.key.clone(), rank.score.clone());
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost new = key;
        let ghost given = score;
    }
    let had = places.insert(key, score);
    #[cfg(verus_keep_ghost)]
    proof! {
        comparison::<K>();
        comparison::<S>();
        assert(cloned(rank.key, new) && cloned(rank.score, given));
        assert(same(new, rank.key) && same(given, rank.score));
        if had is Some {
            let held = choose|held: K| #[trigger] start@.contains_key(held) && same(new, held);
            assert(same(rank.key, held));
        }
        if start@.contains_key(new) { assert(same(rank.key, new)); }
        assert(places@ == start@.insert(new, given));
        assert forall|key: K| #[trigger] has(*places, key) == (same(key, rank.key) || has(start, key)) by {
            if has(*places, key) {
                let held = choose|held: K| #[trigger] places@.contains_key(held) && same(key, held);
                if held == new { assert(same(key, rank.key)); } else { assert(start@.contains_key(held)); }
            }
            if same(key, rank.key) { assert(places@.contains_key(new) && same(key, new)); }
            if has(start, key) {
                let held = choose|held: K| #[trigger] start@.contains_key(held) && same(key, held);
                assert(places@.contains_key(held));
            }
        }
        assert forall|other: RankedKey<S, K>| #[trigger] placed_at(*places)(other)
            == (same(other.key, rank.key) && same(other.score, rank.score) || placed_at(start)(other)) by {
            if placed_at(*places)(other) {
                let held = choose|held: K| #[trigger] places@.contains_key(held) && same(other.key, held) && same(other.score, places@[held]);
                if held == new { assert(same(other.key, rank.key)); assert(same(other.score, rank.score)); }
                else { assert(start@.contains_key(held)); assert(start@[held] == places@[held]); }
            }
            if same(other.key, rank.key) && same(other.score, rank.score) {
                assert(places@.contains_key(new) && same(other.key, new) && same(other.score, places@[new]));
            }
            if placed_at(start)(other) {
                let held = choose|held: K| #[trigger] start@.contains_key(held) && same(other.key, held) && same(other.score, start@[held]);
                assert(held != new);
                assert(places@.contains_key(held) && places@[held] == start@[held]);
            }
        }
    }
    let _ = had;
}

/// Forgets the place of `key`, and says what it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered::<S, K>(), btree_map_inv(old(places)),
    ensures
        btree_map_inv(final(places)),
        out is Some == has(*old(places), *key),
        out matches Some(score) ==> scored(*old(places), *key, score),
        left(*old(places), *final(places), *key),
))]
pub(super) fn forget<S: Ord, K: Ord>(places: &mut Places<S, K>, key: &K) -> Option<S> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *places; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
        assert(obeys_cmp::<&K>());
        comparison::<K>();
        comparison::<S>();
    }
    let score = places.remove(key);
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(was) = score {
            let held = choose|held: K| #[trigger] start@.contains_key(held) && same(*key, held) && start@[held] == was
                && places@ == start@.remove(held);
            assert(same(was, start@[held]));
            a_key_is_gone(start, *places, *key, held);
        } else {
            assert forall|other: K| has(start, other) implies !#[trigger] same(other, *key) by {
                if same(other, *key) { one_key_has_one_place(start, other, *key); }
            }
            assert forall|other: RankedKey<S, K>| #[trigger] placed_at(start)(other) implies has(start, other.key) by {
                a_placed_key_is_held(start, other);
            }
        }
    }
    score
}

/// Forgets the place of `key`, and says where its entry ranks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lawful::<S, K>(), btree_map_inv(old(places)),
    ensures
        btree_map_inv(final(places)),
        out is Some == has(*old(places), *key),
        out matches Some(rank) ==> rank.order == order && same(rank.key, *key) && placed_at(*old(places))(rank),
        left(*old(places), *final(places), *key),
))]
pub(super) fn recall<S: Ord + Clone, K: Ord + Clone>(places: &mut Places<S, K>, order: TopKOrder, key: &K) -> Option<RankedKey<S, K>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *places; }
    let score = match forget(places, key) {
        Some(score) => score,
        None => return None,
    };
    let rank = RankedKey::new(order, score, key.clone());
    #[cfg(verus_keep_ghost)]
    proof! {
        comparison::<K>();
        assert(cloned(*key, rank.key));
        let held = choose|held: K| #[trigger] start@.contains_key(held) && same(*key, held) && same(rank.score, start@[held]);
        assert(same(rank.key, *key));
        assert(start@.contains_key(held) && same(rank.key, held) && same(rank.score, start@[held]));
    }
    Some(rank)
}

#[cfg(verus_keep_ghost)]
verus! {

/// A rank that ties with the last entry is the last entry.
proof fn a_tie_is_as_last<S: Ord, K: Ord, R>(entries: Entries<S, K, R>, last: RankedKey<S, K>, tied: RankedKey<S, K>)
    requires ordered::<S, K>(), is_last(entries, last), same(last, tied),
    ensures is_last(entries, tied),
{
    ranks_are_ordered::<S, K>();
    comparison::<RankedKey<S, K>>();
    let held = choose|held: Worst<S, K>| #[trigger] entries@.contains_key(held) && same(last, held.0);
    assert(same(tied, last));
    assert(same(tied, held.0));
    assert forall|rank: RankedKey<S, K>| #[trigger] kept(entries)(rank) implies same(rank, tied) || order::<S, K>()(rank, tied) by {
        three_ranks_compare(rank, last, tied);
        three_ranks_compare(tied, last, rank);
    }
}

}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn the_last_entry_is_the_worst_one_in_both_directions() {
        for (order, worst) in [(TopKOrder::Ascending, 9), (TopKOrder::Descending, 1)] {
            let (mut entries, mut places) = (no_entries(), no_places());
            for (score, key) in [(5, 'a'), (1, 'b'), (9, 'c'), (5, 'd')] {
                let rank = RankedKey::new(order, score, key);
                note(&mut places, &rank);
                put(&mut entries, rank, (), 7);
            }
            assert_eq!(last(&entries).map(|rank| rank.score), Some(worst));
            let (rank, bytes) = take_last(&mut entries).unwrap();
            assert_eq!((rank.score, bytes, len(&entries)), (worst, 7, 3));
            assert_eq!(forget(&mut places, &rank.key), Some(worst));
            assert_eq!(last(&entries).map(|rank| (rank.score, rank.key)), Some((5, 'd')));
            let rank = recall(&mut places, order, &'a').unwrap();
            assert_eq!((take(&mut entries, rank), score(&places, &'a'), score(&places, &'d')), (Some(7), None, Some(&5)));
        }
        assert!(take_last(&mut no_entries::<i32, i32, ()>()).is_none());
    }
}
