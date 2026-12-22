//! Fit denial receipts retain only the failed groups, in request order.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties}, laws_eq::obeys_eq_spec_properties, pervasive::cloned, prelude::*,
    std_specs::{btree::*, cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec}},
};

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn obeys_clone_comparison<T: Clone + PartialEq>() -> bool {
        forall|a: T, b: T| #[trigger] cloned(a, b) ==> a.eq_spec(&b)
    }

    pub(crate) open spec fn exact<T: PartialEq>(items: Seq<T>, failed: Seq<bool>, selected: Seq<T>) -> bool {
        &&& failed.len() == items.len()
        &&& selected.len() > 0
        &&& exists|at: Seq<int>| #[trigger] occurrences(items, selected, at)
            && forall|i: int| 0 <= i < items.len() ==> #[trigger] failed[i] == at.contains(i)
    }

    pub(crate) open spec fn failed_at<U>(failed: Seq<(usize, U)>, n: int, q: int) -> bool {
        exists|j: int| 0 <= j < n && (#[trigger] failed[j]).0 == q
    }
}

/// Crossings arrive in plan order and a group may cross several times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (forall|j: int| 0 <= j < failed@.len() ==> (#[trigger] failed@[j]).0 < count),
        out matches Some(mask) ==> mask@.len() == count
            && mask@.contains(true) == (failed@.len() > 0)
            && forall|q: int| 0 <= q < count ==> #[trigger] mask@[q] == failed_at(failed@, failed@.len() as int, q),
))]
pub(crate) fn mask<U>(count: usize, failed: &[(usize, U)]) -> Option<Vec<bool>> {
    let mut mask = vec![false; count];
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= failed.len(), mask@.len() == count,
            forall|j: int| 0 <= j < i ==> (#[trigger] failed@[j]).0 < count,
            forall|q: int| 0 <= q < count ==> #[trigger] mask@[q] == failed_at(failed@, i as int, q),
        decreases failed.len() - i,
    ))]
    while i < failed.len() {
        let q = failed[i].0;
        if q >= count { return None; }
        mask[q] = true;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|k: int| 0 <= k < count implies #[trigger] mask@[k] == failed_at(failed@, i + 1, k) by {
                if failed_at(failed@, i + 1, k) {
                    let j = choose|j: int| 0 <= j <= i && (#[trigger] failed@[j]).0 == k;
                    if j < i { assert(failed_at(failed@, i as int, k)); }
                }
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if i > 0 {
            assert(mask@[failed@[0].0 as int]);
        }
    }
    Some(mask)
}

/// A false arm needs at least one denial, with exactly one verdict per requested group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_clone_comparison::<T>(),
    ensures
        out.is_some() == (items@.len() == failed@.len() && failed@.contains(true)),
        out matches Some(selected) ==> exact(items@, failed@, selected@),
))]
pub(crate) fn denials<T: Clone + PartialEq>(items: &[T], failed: &[bool]) -> Option<Vec<T>> {
    if failed.len() != items.len() { return None; }
    let mut selected = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut at = Seq::<int>::empty(); }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_clone_comparison::<T>(), failed.len() == items.len(), i <= items.len(),
            occurrences(items@.take(i as int), selected@, at),
            forall|q: int| 0 <= q < i ==> #[trigger] failed@[q] == at.contains(q),
        decreases items.len() - i,
    ))]
    while i < items.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost old_at = at; }
        if failed[i] {
            let item = &items[i];
            let value = item.clone();
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(cloned(*item, value));
                assert(item.eq_spec(&value));
                at = at.push(i as int);
            }
            selected.push(value);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|q: int| 0 <= q <= i implies #[trigger] failed@[q] == at.contains(q) by {
                if q == i && failed@[q] {
                    assert(at[old_at.len() as int] == i);
                    assert(at.contains(q));
                }
                if at.contains(q) {
                    let j = choose|j: int| 0 <= j < at.len() && at[j] == q;
                    if j < old_at.len() {
                        assert(old_at[j] == q);
                        assert(q < i);
                        assert(old_at.contains(q));
                    } else { assert(q == i); }
                } else if old_at.contains(q) {
                    let j = choose|j: int| 0 <= j < old_at.len() && old_at[j] == q;
                    assert(at[j] == q);
                }
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(items@.take(i as int) =~= items@);
        if selected@.len() > 0 {
            assert(failed@[at[0]]);
            assert(exact(items@, failed@, selected@));
        }
    }
    if selected.is_empty() { None } else { Some(selected) }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn projects<T: PartialEq, U>(items: Seq<T>, failed: Seq<(usize, U)>, selected: Seq<T>) -> bool {
        &&& selected.len() > 0
        &&& exists|at: Seq<int>| #[trigger] occurrences(items, selected, at)
            && forall|q: int| 0 <= q < items.len() ==>
                #[trigger] failed_at(failed, failed.len() as int, q) == at.contains(q)
    }
}

/// A receipt names precisely the requested positions with a failed crossing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_clone_comparison::<T>(),
    ensures
        out.is_some() == (failed@.len() > 0 &&
            forall|j: int| 0 <= j < failed@.len() ==> (#[trigger] failed@[j]).0 < items@.len()),
        out matches Some(selected) ==> projects(items@, failed@, selected@),
))]
pub(crate) fn project<T: Clone + PartialEq, U>(items: &[T], failed: &[(usize, U)]) -> Option<Vec<T>> {
    let mask = mask(items.len(), failed)?;
    let selected = denials(items, &mask)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        let at = choose|at: Seq<int>| #[trigger] occurrences(items@, selected@, at)
            && forall|q: int| 0 <= q < items@.len() ==> #[trigger] mask@[q] == at.contains(q);
        assert forall|q: int| 0 <= q < items@.len() implies
            #[trigger] failed_at(failed@, failed@.len() as int, q) == at.contains(q) by {
            assert(mask@[q] == at.contains(q));
        }
        assert(projects(items@, failed@, selected@));
    }
    Some(selected)
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The key's own comparison. Equal strings may still differ in capacity or address.
    pub(crate) open spec fn same<K: Ord>(a: K, b: K) -> bool { a.cmp_spec(&b) is Equal }

    pub(crate) open spec fn distinct<K: Ord>(keys: Seq<K>) -> bool {
        forall|i: int, j: int| 0 <= i < j < keys.len() ==> !same(#[trigger] keys[i], #[trigger] keys[j])
    }

    pub(crate) open spec fn holds<K: Ord>(index: Map<K, usize>, key: K, at: int) -> bool {
        exists|k: K| #[trigger] index.contains_key(k) && same(k, key) && index[k] == at
    }

    /// The map is the inverse of the request order, so it holds no other key.
    pub(crate) open spec fn indexes<K: Ord>(keys: Seq<K>, index: Map<K, usize>) -> bool {
        &&& forall|k: K| #[trigger] index.contains_key(k) ==> index[k] < keys.len() && same(k, keys[index[k] as int])
        &&& forall|i: int| 0 <= i < keys.len() ==> holds(index, #[trigger] keys[i], i)
    }

    pub(crate) open spec fn requested<K: Ord>(keys: Seq<K>, key: K) -> bool {
        exists|i: int| 0 <= i < keys.len() && same(key, #[trigger] keys[i])
    }

    pub(crate) open spec fn crossed_at<K: Ord>(keys: Seq<K>, crossed: Seq<&K>, q: int) -> bool {
        exists|j: int| 0 <= j < crossed.len() && same(*#[trigger] crossed[j], keys[q])
    }

    pub(crate) proof fn comparison<K: Ord>()
        requires obeys_cmp::<K>(),
        ensures
            forall|a: K| #[trigger] same(a, a),
            forall|a: K, b: K| #[trigger] same(a, b) ==> same(b, a),
            forall|a: K, b: K, c: K| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c),
    {
        reveal(obeys_cmp_ord);
        reveal(obeys_cmp_partial_ord);
        reveal(obeys_eq_spec_properties);
        reveal(obeys_partial_cmp_spec_properties);
        assert forall|a: K, b: K| #[trigger] same(a, b) == a.eq_spec(&b) by {
            assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
        }
        assert forall|a: K| #[trigger] same(a, a) by {
            assert(a.partial_cmp_spec(&a) == Some(a.cmp_spec(&a)));
        }
    }

    pub(crate) open spec fn names<T: PartialEq, K: Ord>(items: Seq<T>, keys: Seq<K>, crossed: Seq<&K>, selected: Seq<T>) -> bool {
        &&& selected.len() > 0
        &&& exists|at: Seq<int>| #[trigger] occurrences(items, selected, at)
            && forall|q: int| 0 <= q < items.len() ==> #[trigger] at.contains(q) == crossed_at(keys, crossed, q)
    }
}

/// Locate each requested key. A repeated key has no single position, so the request is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(),
    ensures
        out.is_some() == distinct(keys@),
        out matches Some(index) ==> btree_map_inv(&index) && indexes(keys@, index@),
))]
pub(crate) fn index<K: Ord>(keys: Vec<K>) -> Option<BTreeMap<K, usize>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = keys@; }
    #[cfg(verus_keep_ghost)]
    proof! { comparison::<K>(); }
    let mut rest = keys;
    let mut index = BTreeMap::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<K>(), btree_map_inv(&index),
            all == keys@, rest@.len() <= all.len(), rest@ == all.take(rest@.len() as int),
            forall|k: K| #[trigger] index@.contains_key(k) ==>
                rest@.len() <= index@[k] < all.len() && same(k, all[index@[k] as int]),
            forall|i: int| rest@.len() <= i < all.len() ==> holds(index@, #[trigger] all[i], i),
            forall|i: int, j: int| rest@.len() <= i < j < all.len() ==> !same(#[trigger] all[i], #[trigger] all[j]),
        ensures rest@.len() == 0,
        decreases rest@.len(),
    ))]
    loop {
        let Some(key) = rest.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost k = key; let ghost before = index@; let ghost at = rest@.len() as int; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(all[at] == k); comparison::<K>(); }
        if index.insert(key, rest.len()).is_some() {
            #[cfg(verus_keep_ghost)]
            proof! {
                let stored = choose|stored: K| #[trigger] before.contains_key(stored) && same(k, stored);
                assert(same(all[at], all[before[stored] as int]));
            }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(!before.contains_key(k)) by { assert(same(k, k)); }
            assert forall|i: int| at <= i < all.len() implies holds(index@, #[trigger] all[i], i) by {
                if i == at { assert(index@.contains_key(k) && same(k, all[at])); }
                else {
                    assert(holds(before, all[i], i));
                    let stored = choose|stored: K| #[trigger] before.contains_key(stored) && same(stored, all[i]) && before[stored] == i;
                    assert(index@.contains_key(stored) && index@[stored] == i);
                }
            }
            assert forall|j: int| at < j < all.len() implies !same(all[at], #[trigger] all[j]) by {
                assert(holds(before, all[j], j));
                let stored = choose|stored: K| #[trigger] before.contains_key(stored) && same(stored, all[j]) && before[stored] == j;
                if same(all[at], all[j]) { assert(same(all[j], stored)); assert(same(k, stored)); }
            }
        }
    }
    Some(index)
}

/// Place every crossed key. A key outside the request is evidence of a wrong plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(), btree_map_inv(index),
    ensures
        forall|keys: Seq<K>| #[trigger] indexes(keys, index@) ==> {
            &&& out.is_some() == (forall|j: int| 0 <= j < crossed@.len() ==> requested(keys, *#[trigger] crossed@[j]))
            &&& out matches Some(at) ==> at@.len() == crossed@.len()
                && forall|j: int| 0 <= j < at@.len() ==> (#[trigger] at@[j]).0 < keys.len() && same(*crossed@[j], keys[at@[j].0 as int])
        },
))]
fn locate<K: Ord>(index: &BTreeMap<K, usize>, crossed: &[&K]) -> Option<Vec<(usize, ())>> {
    let mut at: Vec<(usize, ())> = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<K>(), btree_map_inv(index), i <= crossed.len(), at@.len() == i,
            forall|keys: Seq<K>, j: int| #[trigger] indexes(keys, index@) && 0 <= j < i ==>
                (#[trigger] at@[j]).0 < keys.len() && same(*crossed@[j], keys[at@[j].0 as int]),
        decreases crossed.len() - i,
    ))]
    while i < crossed.len() {
        let key = crossed[i];
        let found = index.get(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
            comparison::<K>();
            assert forall|keys: Seq<K>| #[trigger] indexes(keys, index@) implies
                (found matches Some(position) ==> *position < keys.len() && same(*key, keys[*position as int]))
                && (found is None ==> !requested(keys, *key)) by {
                if let Some(position) = found {
                    let k = choose|k: K| #[trigger] index@.contains_key(k) && same(*key, k) && index@[k] == *position;
                    assert(same(k, keys[index@[k] as int]));
                } else if requested(keys, *key) {
                    let q = choose|q: int| 0 <= q < keys.len() && same(*key, #[trigger] keys[q]);
                    assert(holds(index@, keys[q], q));
                    let k = choose|k: K| #[trigger] index@.contains_key(k) && same(k, keys[q]) && index@[k] == q;
                    assert(same(keys[q], k));
                    assert(same(*key, k));
                }
            }
        }
        let Some(&position) = found else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(*crossed@[i as int] == *key); }
            return None;
        };
        at.push((position, ()));
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|keys: Seq<K>, j: int| #[trigger] indexes(keys, index@) && 0 <= j < crossed@.len() implies
            requested(keys, *#[trigger] crossed@[j]) by {
            assert(at@[j].0 < keys.len() && same(*crossed@[j], keys[at@[j].0 as int]));
        }
    }
    Some(at)
}

/// The receipt lists each requested group whose own key crossed, once and in request order.
/// The plan may report the keys in any order and more than once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_clone_comparison::<T>(), obeys_cmp::<K>(), btree_map_inv(index),
    ensures
        forall|keys: Seq<K>| #[trigger] indexes(keys, index@) && distinct(keys) && keys.len() == items@.len() ==> {
            &&& out.is_some() == (crossed@.len() > 0
                && forall|j: int| 0 <= j < crossed@.len() ==> requested(keys, *#[trigger] crossed@[j]))
            &&& out matches Some(selected) ==> names(items@, keys, crossed@, selected@)
        },
))]
pub(crate) fn denied<T: Clone + PartialEq, K: Ord>(items: &[T], index: &BTreeMap<K, usize>, crossed: &[&K]) -> Option<Vec<T>> {
    let failed = locate(index, crossed)?;
    let selected = project(items, &failed);
    #[cfg(verus_keep_ghost)]
    proof! {
        comparison::<K>();
        assert forall|keys: Seq<K>| #[trigger] indexes(keys, index@) && distinct(keys) && keys.len() == items@.len() implies {
            &&& selected.is_some() == (crossed@.len() > 0)
            &&& selected matches Some(s) ==> names(items@, keys, crossed@, s@)
        } by {
            if let Some(s) = selected {
                let at = choose|at: Seq<int>| #[trigger] occurrences(items@, s@, at)
                    && forall|q: int| 0 <= q < items@.len() ==>
                        #[trigger] failed_at(failed@, failed@.len() as int, q) == at.contains(q);
                assert forall|q: int| 0 <= q < items@.len() implies
                    #[trigger] at.contains(q) == crossed_at(keys, crossed@, q) by {
                    let n = failed@.len() as int;
                    assert(failed_at(failed@, n, q) == at.contains(q));
                    if failed_at(failed@, n, q) {
                        let j = choose|j: int| 0 <= j < n && (#[trigger] failed@[j]).0 == q;
                        assert(same(*crossed@[j], keys[q]));
                    }
                    if crossed_at(keys, crossed@, q) {
                        let j = choose|j: int| 0 <= j < crossed@.len() && same(*#[trigger] crossed@[j], keys[q]);
                        let p = failed@[j].0 as int;
                        assert(same(*crossed@[j], keys[p]));
                        assert(same(keys[p], *crossed@[j]));
                        assert(same(keys[p], keys[q]) && same(keys[q], keys[p]));
                        assert(p == q);
                    }
                }
                assert(names(items@, keys, crossed@, s@));
            }
        }
    }
    selected
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn occurrences<T: PartialEq>(groups: Seq<T>, selected: Seq<T>, at: Seq<int>) -> bool {
        &&& at.len() == selected.len()
        &&& forall|j: int| 0 <= j < at.len() ==> 0 <= #[trigger] at[j] < groups.len()
            && groups[at[j]].eq_spec(&selected[j])
        &&& forall|j: int, k: int| 0 <= j < k < at.len() ==> #[trigger] at[j] < #[trigger] at[k]
    }

    pub open spec fn admitted<T: PartialEq>(groups: Seq<T>, selected: Seq<T>) -> bool {
        selected.len() > 0 && exists|at: Seq<int>| #[trigger] occurrences(groups, selected, at)
    }

    /// The first prefix with a complete occurrence map, or all groups on
    /// exhaustion. An empty denial list is refused without a comparison.
    pub open spec fn compared<T: PartialEq>(groups: Seq<T>, selected: Seq<T>, count: int) -> bool {
        if selected.len() == 0 { count == 0 }
        else if admitted(groups, selected) {
            &&& exists|at: Seq<int>| #[trigger] occurrences(groups, selected, at)
                && count == at[selected.len() - 1] + 1
            &&& forall|at: Seq<int>| #[trigger] occurrences(groups, selected, at)
                ==> count <= at[selected.len() - 1] + 1
        } else { count == groups.len() }
    }
}

/// Check an alternative's fit receipt against the submitted groups.
/// Each denial consumes its own occurrence. No allocation or key encoding is needed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires T::obeys_eq_spec(),
    ensures out == admitted(groups@, denials@),
        exists|count: int| 0 <= count <= groups.len() && #[trigger] compared(groups@, denials@, count),
))]
pub fn admits_denials<T: PartialEq>(groups: &[T], denials: &[T]) -> bool {
    if denials.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(compared(groups@, denials@, 0)); }
        return false;
    }
    let mut i = 0;
    let mut j = 0;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut at = Seq::<int>::empty(); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            T::obeys_eq_spec(), i <= groups.len(), 0 < denials.len(), j <= denials.len(),
            occurrences(groups@.take(i as int), denials@.take(j as int), at),
            j == denials.len() ==> i == at[j - 1] + 1,
            forall|other: Seq<int>| #[trigger] occurrences(groups@, denials@, other)
                && j == denials.len() ==> i <= other[j - 1] + 1,
            forall|other: Seq<int>| #[trigger] occurrences(groups@, denials@, other)
                && j < denials.len() ==> i <= other[j as int],
        decreases groups.len() - i,
    ))]
    while i < groups.len() && j < denials.len() {
        let same = groups[i] == denials[j];
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = if same { j + 1 } else { j as int };
            // Every complete match must still find its next item at or
            // beyond the unread suffix, even when equal groups repeat.
            assert forall|other: Seq<int>| #[trigger] occurrences(groups@, denials@, other)
                && next < denials.len() implies i < other[next] by {
                assert(i <= other[j as int]);
                if same { assert(other[j as int] < other[next]); }
                else if i == other[next] { assert(groups@[i as int].eq_spec(&denials@[next])); }
            }
        }
        if same {
            #[cfg(verus_keep_ghost)]
            proof! { at = at.push(i as int); }
            j += 1;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if j == denials.len() {
            assert(occurrences(groups@, denials@, at));
        } else if admitted(groups@, denials@) {
            let other = choose|p: Seq<int>| occurrences(groups@, denials@, p);
            assert(i <= other[j as int] < groups.len());
        }
        // i increments once for each equality call.
        assert(compared(groups@, denials@, i as int));
    }
    j == denials.len()
}
