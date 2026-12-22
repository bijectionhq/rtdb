//! Fit denial receipts retain only the failed groups, in request order.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, pervasive::cloned, prelude::*,
    std_specs::{btree::*, cmp::PartialEqSpec},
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
    /// The map is the inverse of the request order, so it holds no other key.
    pub(crate) open spec fn indexes<K>(keys: Seq<K>, index: Map<K, usize>) -> bool {
        &&& forall|k: K| #[trigger] index.contains_key(k) ==> index[k] < keys.len() && keys[index[k] as int] == k
        &&& forall|i: int| 0 <= i < keys.len() ==> index.contains_key(#[trigger] keys[i]) && index[keys[i]] == i
    }

    pub(crate) open spec fn names<T: PartialEq, K>(items: Seq<T>, keys: Seq<K>, crossed: Seq<&K>, selected: Seq<T>) -> bool {
        &&& selected.len() > 0
        &&& exists|at: Seq<int>| #[trigger] occurrences(items, selected, at)
            && forall|q: int| 0 <= q < items.len() ==> #[trigger] at.contains(q) == crossed.contains(&keys[q])
    }
}

/// Locate each requested key. A repeated key has no single position, so the request is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(),
    ensures
        out.is_some() == keys@.no_duplicates(),
        out matches Some(index) ==> btree_map_inv(&index) && indexes(keys@, index@),
))]
pub(crate) fn index<K: Ord>(keys: Vec<K>) -> Option<BTreeMap<K, usize>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = keys@; }
    let mut rest = keys;
    let mut index = BTreeMap::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(&index),
            all == keys@, rest@.len() <= all.len(), rest@ == all.take(rest@.len() as int),
            forall|k: K| #[trigger] index@.contains_key(k) ==>
                rest@.len() <= index@[k] < all.len() && all[index@[k] as int] == k,
            forall|i: int| rest@.len() <= i < all.len() ==>
                index@.contains_key(#[trigger] all[i]) && index@[all[i]] == i,
        ensures rest@.len() == 0,
        decreases rest@.len(),
    ))]
    loop {
        let Some(key) = rest.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost k = key; let ghost before = index@; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(all[rest@.len() as int] == k); }
        if index.insert(key, rest.len()).is_some() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before.contains_key(k));
                assert(all[before[k] as int] == all[rest@.len() as int]);
            }
            return None;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < all.len() && 0 <= j < all.len() && i != j
            implies all[i] != all[j] by {
            assert(index@[all[i]] == i && index@[all[j]] == j);
        }
    }
    Some(index)
}

/// Place every crossed key. A key outside the request is evidence of a wrong plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(index),
    ensures
        out.is_some() == (forall|j: int| 0 <= j < crossed@.len() ==> index@.contains_key(*#[trigger] crossed@[j])),
        out matches Some(at) ==> at@.len() == crossed@.len()
            && forall|j: int| 0 <= j < at@.len() ==> (#[trigger] at@[j]).0 == index@[*crossed@[j]],
))]
fn locate<K: Ord>(index: &BTreeMap<K, usize>, crossed: &[&K]) -> Option<Vec<(usize, ())>> {
    let mut at: Vec<(usize, ())> = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(index),
            i <= crossed.len(), at@.len() == i,
            forall|j: int| 0 <= j < i ==> index@.contains_key(*#[trigger] crossed@[j]),
            forall|j: int| 0 <= j < i ==> (#[trigger] at@[j]).0 == index@[*crossed@[j]],
        decreases crossed.len() - i,
    ))]
    while i < crossed.len() {
        let key = crossed[i];
        let Some(&position) = index.get(key) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!index@.contains_key(*crossed@[i as int])); }
            return None;
        };
        at.push((position, ()));
        i += 1;
    }
    Some(at)
}

/// The receipt lists each requested group whose own key crossed, once and in request order.
/// The plan may report the keys in any order and more than once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        obeys_clone_comparison::<T>(), obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(index),
    ensures
        forall|keys: Seq<K>| #[trigger] indexes(keys, index@) && keys.len() == items@.len() ==> {
            &&& out.is_some() == (crossed@.len() > 0
                && forall|j: int| 0 <= j < crossed@.len() ==> keys.contains(*#[trigger] crossed@[j]))
            &&& out matches Some(selected) ==> names(items@, keys, crossed@, selected@)
        },
))]
pub(crate) fn denied<T: Clone + PartialEq, K: Ord>(items: &[T], index: &BTreeMap<K, usize>, crossed: &[&K]) -> Option<Vec<T>> {
    let failed = locate(index, crossed);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|keys: Seq<K>, j: int| #[trigger] indexes(keys, index@) && 0 <= j < crossed@.len() implies
            index@.contains_key(*#[trigger] crossed@[j]) == keys.contains(*crossed@[j]) by {
            let k = *crossed@[j];
            if index@.contains_key(k) { assert(keys[index@[k] as int] == k); }
            if keys.contains(k) {
                let i = choose|i: int| 0 <= i < keys.len() && keys[i] == k;
                assert(index@.contains_key(keys[i]));
            }
        }
    }
    let failed = failed?;
    let selected = project(items, &failed);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|keys: Seq<K>| #[trigger] indexes(keys, index@) && keys.len() == items@.len() implies {
            &&& selected.is_some() == (crossed@.len() > 0)
            &&& selected matches Some(s) ==> names(items@, keys, crossed@, s@)
        } by {
            assert forall|j: int| 0 <= j < failed@.len() implies (#[trigger] failed@[j]).0 < items@.len() by {
                assert(index@.contains_key(*crossed@[j]));
            }
            if let Some(s) = selected {
                let at = choose|at: Seq<int>| #[trigger] occurrences(items@, s@, at)
                    && forall|q: int| 0 <= q < items@.len() ==>
                        #[trigger] failed_at(failed@, failed@.len() as int, q) == at.contains(q);
                assert forall|q: int| 0 <= q < items@.len() implies
                    #[trigger] at.contains(q) == crossed@.contains(&keys[q]) by {
                    let n = failed@.len() as int;
                    assert(failed_at(failed@, n, q) == at.contains(q));
                    if failed_at(failed@, n, q) {
                        let j = choose|j: int| 0 <= j < n && (#[trigger] failed@[j]).0 == q;
                        assert(index@.contains_key(*crossed@[j]));
                        assert(crossed@[j] == &keys[q]);
                    }
                    if crossed@.contains(&keys[q]) {
                        let j = choose|j: int| 0 <= j < crossed@.len() && crossed@[j] == &keys[q];
                        assert(index@[keys[q]] == q);
                        assert(failed@[j].0 == q);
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
