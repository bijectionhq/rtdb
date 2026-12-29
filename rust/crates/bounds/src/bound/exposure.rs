//! What a bound's committed rows hold at one cut, from its parent's accounts and the blocks the parent lists.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::fold::{self, a_part_of_a_sum_fits, sum};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

/// Why a bound could not be judged yet: rows still to read, or a refusal.
pub enum Unread<K, R> {
    Keys(Vec<K>),
    Refused(R),
}

#[cfg(verus_keep_ghost)]
verus! {
impl<K, R> vstd::std_specs::convert::FromSpecImpl<R> for Unread<K, R> {
    open spec fn obeys_from_spec() -> bool { true }
    open spec fn from_spec(refusal: R) -> Self { Self::Refused(refusal) }
}
}

impl<K, R> From<R> for Unread<K, R> {
    fn from(refusal: R) -> Self { Self::Refused(refusal) }
}

/// A block the parent lists, with what the parent's accounts say of its owner.
pub struct Listed<K, R> {
    pub granted: u64,
    pub credited: bool,
    /// The block's spent amount and headroom.
    pub block: Result<(u64, u64), Unread<K, R>>,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The sum over the map's keys, whatever order lists them.
    pub(crate) open spec fn totals(map: Map<u64, u64>, total: int) -> bool {
        exists|keys: Seq<u64>| #[trigger] keys.no_duplicates() && keys.to_set() == map.dom()
            && total == sum(keys.map_values(|k: u64| map[k]))
    }

    /// The row agrees with the parent, and only a fully refunded block has a credit.
    pub open spec fn agrees<K, R>(item: Listed<K, R>) -> bool {
        item.block matches Ok(block) ==> block.0 + block.1 == item.granted && (block.0 == 0 || !item.credited)
    }

    pub open spec fn usable<K, R>(item: Listed<K, R>) -> bool {
        &&& agrees(item)
        &&& item.block matches Err(why) ==> (why matches Unread::Keys(keys) && keys@.len() > 0)
    }

    #[verifier::opaque]
    pub open spec fn held<K, R>(listed: Seq<Listed<K, R>>) -> int
        decreases listed.len()
    {
        if listed.len() == 0 { 0 } else {
            held(listed.drop_last()) + (match listed.last().block { Ok(block) => block.0 as int, Err(_) => 0 })
        }
    }

    #[verifier::opaque]
    pub open spec fn missing<K, R>(listed: Seq<Listed<K, R>>) -> Seq<K>
        decreases listed.len()
    {
        if listed.len() == 0 { Seq::empty() } else {
            missing(listed.drop_last()) + (match listed.last().block { Err(Unread::Keys(keys)) => keys@, _ => Seq::empty() })
        }
    }

    pub open spec fn complete<K, R>(listed: Seq<Listed<K, R>>) -> bool {
        forall|i: int| 0 <= i < listed.len() ==> usable(#[trigger] listed[i])
    }

    spec fn holding<K, R>() -> spec_fn(Seq<Listed<K, R>>) -> int { |listed: Seq<Listed<K, R>>| held(listed) }

    spec fn spent_of<K, R>() -> spec_fn(Listed<K, R>) -> int {
        |item: Listed<K, R>| match item.block { Ok(block) => block.0 as int, Err(_) => 0 }
    }

    proof fn held_prefix<K, R>(listed: Seq<Listed<K, R>>, n: int)
        requires 0 <= n <= listed.len(),
        ensures 0 <= held(listed.take(n)) <= held(listed),
    {
        assert forall|rows: Seq<Listed<K, R>>| #[trigger] fold::folds_at(holding(), fold::adding(), spent_of(), rows) by {
            reveal(held);
        }
        fold::a_part_fits(holding(), spent_of(), listed, n);
    }

    proof fn unread_block<K, R>(listed: Seq<Listed<K, R>>, i: int)
        requires complete(listed), 0 <= i < listed.len(), listed[i].block is Err,
        ensures missing(listed).len() > 0,
        decreases listed.len(),
    {
        reveal(missing);
        if i < listed.len() - 1 {
            assert forall|j: int| 0 <= j < listed.drop_last().len() implies usable(#[trigger] listed.drop_last()[j]) by {
                assert(usable(listed[j]));
            }
            unread_block(listed.drop_last(), i);
        } else { assert(usable(listed[i])); }
    }
}

/// The listed blocks' spent amounts. Contradictory evidence refuses even while other rows are unread.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(spent) ==> complete(listed@) && spent == held(listed@)
            && forall|i: int| 0 <= i < listed@.len() ==> (#[trigger] listed@[i]).block is Ok,
        out matches Err(Unread::Keys(keys)) ==> complete(listed@) && keys@ == missing(listed@) && keys@.len() > 0,
        out matches Err(Unread::Refused(_)) ==> !complete(listed@) || held(listed@) > u64::MAX,
))]
pub fn spent<K, R>(listed: Vec<Listed<K, R>>, contradiction: R) -> Result<u64, Unread<K, R>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = listed@; }
    let mut spent = 0u64;
    let mut unread: Vec<K> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(held(all.take(0)) == 0) by { reveal(held); }
        assert(missing(all.take(0)) == Seq::<K>::empty()) by { reveal(missing); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, all == listed@,
            complete(all.take(iter.index@)),
            spent == held(all.take(iter.index@)),
            unread@ == missing(all.take(iter.index@)),
    ))]
    for item in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = iter.index@;
            assert(all.take(i + 1).drop_last() == all.take(i));
            assert(all.take(i + 1).last() == all[i] && item == all[i]);
            assert(held(all.take(i + 1)) == spent + spent_of()(item)) by { reveal(held); }
            assert(missing(all.take(i + 1)) == unread@ + match item.block {
                Err(Unread::Keys(keys)) => keys@,
                _ => Seq::empty(),
            }) by { reveal(missing); }
            held_prefix(all, i + 1);
        }
        match item.block {
            Ok((used, headroom)) => {
                if used.checked_add(headroom) != Some(item.granted) || used != 0 && item.credited {
                    return Err(Unread::Refused(contradiction));
                }
                let Some(next) = spent.checked_add(used) else { return Err(Unread::Refused(contradiction)) };
                spent = next;
            }
            Err(Unread::Keys(mut keys)) => {
                if keys.is_empty() { return Err(Unread::Refused(contradiction)); }
                unread.append(&mut keys);
            }
            Err(Unread::Refused(cause)) => return Err(Unread::Refused(cause)),
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) == all);
        assert forall|i: int| 0 <= i < all.len() && unread@.len() == 0 implies (#[trigger] all[i]).block is Ok by {
            if all[i].block is Err { unread_block(all, i); }
        }
    }
    if unread.is_empty() { Ok(spent) } else { Err(Unread::Keys(unread)) }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The iterator lists each key's value once, so its running sum ends at the map's total.
    proof fn listed_values(map: Map<u64, u64>, values: Seq<&u64>)
        requires exists|keys: Seq<u64>| increasing_seq(keys) && #[trigger] keys.to_set() == map.dom() && keys.no_duplicates()
            && values == keys.map(|i: int, k: u64| &map[k]),
        ensures totals(map, sum(values.unref()) as int),
    {
        let keys = choose|keys: Seq<u64>| increasing_seq(keys) && #[trigger] keys.to_set() == map.dom() && keys.no_duplicates()
            && values == keys.map(|i: int, k: u64| &map[k]);
        assert(values.unref() =~= keys.map_values(|k: u64| map[k]));
        assert(keys.no_duplicates());
    }
}

/// The parent's account of every owner's block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires btree_map_wf(blocks),
    ensures
        out matches Some(total) ==> totals(blocks@, total as int),
        out is None ==> exists|total: int| #[trigger] totals(blocks@, total) && total > u64::MAX,
))]
pub(crate) fn granted(blocks: &BTreeMap<u64, u64>) -> Option<u64> {
    let values = blocks.values();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = values.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { listed_values(blocks@, all); }
    let mut total = 0u64;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, totals(blocks@, sum(all.unref()) as int),
            total == sum(all.unref().take(iter.index@)),
    ))]
    for value in values {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (list, i) = (all.unref(), iter.index@);
            assert(list.take(i + 1).drop_last() == list.take(i));
            assert(list.take(i + 1).last() == *value);
            a_part_of_a_sum_fits(list, i + 1);
        }
        total = total.checked_add(*value)?;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.unref().take(all.len() as int) == all.unref()); }
    Some(total)
}

/// The signed row sum is gross spent less unapplied credits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires btree_map_wf(credits),
    ensures
        out matches Some(net) ==> totals(credits@, spent - net),
        out is None ==> exists|total: int| #[trigger] totals(credits@, total) && spent - total < i128::MIN,
))]
pub(crate) fn net(spent: u64, credits: &BTreeMap<u64, u64>) -> Option<i128> {
    let values = credits.values();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = values.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { listed_values(credits@, all); }
    let mut net = i128::from(spent);
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, totals(credits@, sum(all.unref()) as int),
            net == spent - sum(all.unref().take(iter.index@)),
    ))]
    for value in values {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (list, i) = (all.unref(), iter.index@);
            assert(list.take(i + 1).drop_last() == list.take(i));
            assert(list.take(i + 1).last() == *value);
            a_part_of_a_sum_fits(list, i + 1);
        }
        net = net.checked_sub(i128::from(*value))?;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.unref().take(all.len() as int) == all.unref()); }
    Some(net)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(granted: u64, credited: bool, block: Result<(u64, u64), Unread<u8, &'static str>>) -> Listed<u8, &'static str> {
        Listed { granted, credited, block }
    }

    #[test]
    fn a_contradiction_refuses_before_unread_blocks_are_requested() {
        let unread = || Err(Unread::Keys(vec![7]));
        assert!(matches!(spent(vec![block(5, false, Ok((3, 2))), block(4, true, Ok((0, 4)))], "bad"), Ok(3)));
        assert!(matches!(spent(vec![block(5, false, unread()), block(4, false, unread())], "bad"), Err(Unread::Keys(keys)) if keys == [7, 7]));
        assert!(matches!(spent(vec![block(5, false, unread()), block(4, false, Ok((3, 2)))], "bad"), Err(Unread::Refused("bad"))));
        assert!(matches!(spent(vec![block(5, true, Ok((3, 2)))], "bad"), Err(Unread::Refused("bad"))));
        assert!(matches!(spent(vec![block(5, false, Err(Unread::Refused("read")))], "bad"), Err(Unread::Refused("read"))));
    }
}
