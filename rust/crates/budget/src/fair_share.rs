//! What a database may hold of an amount that several share, before it must leave the others what they lack.
//!
//! Everyone's share is the same. Within it a database asks nobody ([`share`]). Above it a database takes only what is left once
//! every other one could have its whole share ([`owed`]). [`crate::qos`] shares request slots this way, and [`crate::fair`]
//! memory. The Verus area `fair_shares` proves both.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_storage_encoding::{coord::DatabaseId, tally};
#[cfg(verus_keep_ghost)]
use {rtdb_value::database::order::databases_are_ordered, rtdb_storage_encoding::{algebra::fold::sum, tally::{amounts, any_listing_totals, held, orderly, stands, total}}};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

#[cfg(verus_keep_ghost)]
verus! {

/// An equal part of `all` for each of `holders`, and at least one.
pub open spec fn share_of(all: int, holders: int) -> int {
    if holders > 0 && all / holders > 0 { all / holders } else { 1 }
}

/// What `of` lacks of its share. The database that asks is owed nothing by itself.
pub open spec fn lacking(used: Map<DatabaseId, u64>, of: DatabaseId, asker: DatabaseId, share: u64) -> u64 {
    if of == asker || held(used, of) >= share { 0 } else { (share - held(used, of)) as u64 }
}

pub open spec fn lacks(
    members: Map<DatabaseId, u64>, used: Map<DatabaseId, u64>, asker: DatabaseId, share: u64,
) -> Map<DatabaseId, u64> {
    members.map_entries(|of: DatabaseId, _listed: u64| lacking(used, of, asker, share))
}

/// What all members but `asker` lack of their shares together.
pub open spec fn owing(members: Map<DatabaseId, u64>, used: Map<DatabaseId, u64>, asker: DatabaseId, share: u64) -> int {
    total(lacks(members, used, asker, share))
}

pub open spec fn capped(amount: int) -> int { if amount > u64::MAX { u64::MAX as int } else { amount } }

pub proof fn databases_are_keys()
    ensures orderly::<DatabaseId>(), key_obeys_cmp_spec::<DatabaseId>(),
{
    broadcast use group_btree_axioms;
    databases_are_ordered();
}

}

/// A shared pool sets aside one complete place for every four.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out + total / 4 == total, out <= total, total >= 4 ==> out < total,
))]
pub(crate) fn holder_limit(total: usize) -> usize {
    total - total / 4
}

/// A listed holder has one place plus those it took after the first.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Places { extra: usize }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) closed spec fn occupied(entry: Option<Places>) -> int {
    match entry { None => 0, Some(places) => 1 + places.extra }
}
}

/// The holder's entry after taking a place, or no grant at the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        current is None <==> occupied(current) == 0,
        out is None <==> occupied(current) >= limit,
        out is Some ==> occupied(out) == occupied(current) + 1 && occupied(out) <= limit,
))]
pub(crate) fn take_place(current: Option<Places>, limit: usize) -> Option<Places> {
    if limit == 0 { return None; }
    match current {
        None => Some(Places { extra: 0 }),
        Some(places) => {
            if places.extra >= limit - 1 { return None; }
            Some(Places { extra: places.extra + 1 })
        }
    }
}

/// Returning the last place removes the holder.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        occupied(out) + 1 == occupied(Some(places)),
        out is None <==> occupied(out) == 0,
))]
pub(crate) fn return_place(places: Places) -> Option<Places> {
    if places.extra == 0 { None } else { Some(Places { extra: places.extra - 1 }) }
}

/// Each holder's equal part of `all`, and at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == share_of(all as int, holders as int), out > 0, out == 1 || out <= all,
))]
pub(crate) fn share(all: u64, holders: u64) -> u64 {
    if holders == 0 { return 1; }
    let part = all / holders;
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(all as int, holders as int);
        vstd::arithmetic::div_mod::lemma_mod_pos_bound(all as int, holders as int);
        vstd::arithmetic::mul::lemma_mul_inequality(1, holders as int, part as int);
        assert(part <= holders * part <= all);
    }
    if part == 0 { 1 } else { part }
}

/// What the members but `asker` lack of their shares together. More than a number holds is the greatest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires btree_map_inv(members), btree_map_inv(used),
    ensures out == capped(owing(members@, used@, asker, share)),
))]
pub(crate) fn owed(members: &BTreeMap<DatabaseId, u64>, used: &BTreeMap<DatabaseId, u64>, asker: DatabaseId, share: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! { databases_are_keys(); }
    let mut owed: u64 = 0;
    let entries = members.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost keys: Seq<DatabaseId> = Seq::new(all.len(), |i: int| *all[i].0);
        let ghost each = lacks(members@, used@, asker, share);
        let ghost sizes = amounts(each, keys);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < all.len() implies members@.contains_key(#[trigger] keys[i]) && members@[keys[i]] == *all[i].1 by {
            let _ = members@.contains_key(*all[i].0);
        }
        assert forall|i: int, j: int| 0 <= i < keys.len() && 0 <= j < keys.len() && i != j implies keys[i] != keys[j] by {
            if keys[i] == keys[j] { assert(all[i] == all[j]); }
        }
        keys.to_set_ensures();
        assert forall|key: DatabaseId| keys.to_set().contains(key) == members@.dom().contains(key) by {
            if members@.contains_key(key) {
                assert(all.contains((&key, &members@[key])));
                let i = choose|i: int| 0 <= i < all.len() && all[i] == (&key, &members@[key]);
                assert(keys[i] == key);
                assert(keys.contains(key));
            }
            if keys.contains(key) {
                let i = choose|i: int| 0 <= i < keys.len() && keys[i] == key;
                assert(members@.contains_key(keys[i]));
            }
        }
        assert(keys.to_set() =~= members@.dom());
        assert(each.dom() =~= members@.dom());
        any_listing_totals(each, keys);
        assert forall|i: int| 0 <= i < all.len() implies #[trigger] sizes[i] == lacking(used@, keys[i], asker, share) by {
            assert(members@.contains_key(keys[i]));
            assert(each.contains_key(keys[i]));
        }
        assert(sum(sizes.take(0)) == 0);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, stands(used),
            keys.len() == all.len(), sizes.len() == all.len(),
            forall|i: int| 0 <= i < all.len() ==> #[trigger] keys[i] == *all[i].0,
            forall|i: int| 0 <= i < all.len() ==> #[trigger] sizes[i] == lacking(used@, keys[i], asker, share),
            owed == capped(sum(sizes.take(iter.index@ as int)) as int),
    ))]
    for (&other, _listed) in entries {
        let has = tally::held_at(used, &other);
        let short = if other.same(asker) || has >= share { 0 } else { share - has };
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = iter.index@ as int;
            assert(keys[i] == other);
            assert(sizes[i] == short);
            assert(sizes.take(i + 1).drop_last() =~= sizes.take(i));
            assert(sizes.take(i + 1).last() == sizes[i]);
        }
        owed = match owed.checked_add(short) {
            Some(more) => more,
            None => u64::MAX,
        };
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(sizes.take(all.len() as int) =~= sizes); }
    owed
}
