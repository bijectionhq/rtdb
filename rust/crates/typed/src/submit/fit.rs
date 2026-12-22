//! Fit denial receipts retain only the failed groups, in request order.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, pervasive::{cloned, obeys_clone_eq}};

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn positions<T>(items: Seq<T>, selected: Seq<T>, at: Seq<int>) -> bool {
        &&& at.len() == selected.len()
        &&& forall|j: int| 0 <= j < at.len() ==> 0 <= #[trigger] at[j] < items.len()
            && selected[j] == items[at[j]]
        &&& forall|j: int, k: int| 0 <= j < k < at.len() ==> #[trigger] at[j] < #[trigger] at[k]
    }

    pub(crate) open spec fn exact<T>(items: Seq<T>, failed: Seq<bool>, selected: Seq<T>) -> bool {
        &&& failed.len() == items.len()
        &&& selected.len() > 0
        &&& exists|at: Seq<int>| #[trigger] positions(items, selected, at)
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
    requires obeys_clone_eq::<T>(),
    ensures
        out.is_some() == (items@.len() == failed@.len() && failed@.contains(true)),
        out matches Some(selected) ==> exact(items@, failed@, selected@),
))]
pub(crate) fn denials<T: Clone>(items: &[T], failed: &[bool]) -> Option<Vec<T>> {
    if failed.len() != items.len() { return None; }
    let mut selected = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut at = Seq::<int>::empty(); }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_clone_eq::<T>(), failed.len() == items.len(), i <= items.len(),
            positions(items@.take(i as int), selected@, at),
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
    pub(crate) open spec fn projects<T, U>(items: Seq<T>, failed: Seq<(usize, U)>, selected: Seq<T>) -> bool {
        &&& selected.len() > 0
        &&& exists|at: Seq<int>| #[trigger] positions(items, selected, at)
            && forall|q: int| 0 <= q < items.len() ==>
                #[trigger] failed_at(failed, failed.len() as int, q) == at.contains(q)
    }
}

/// A receipt names precisely the requested positions with a failed crossing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_clone_eq::<T>(),
    ensures
        out.is_some() == (failed@.len() > 0 &&
            forall|j: int| 0 <= j < failed@.len() ==> (#[trigger] failed@[j]).0 < items@.len()),
        out matches Some(selected) ==> projects(items@, failed@, selected@),
))]
pub(crate) fn project<T: Clone, U>(items: &[T], failed: &[(usize, U)]) -> Option<Vec<T>> {
    let mask = mask(items.len(), failed)?;
    let selected = denials(items, &mask)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        let at = choose|at: Seq<int>| #[trigger] positions(items@, selected@, at)
            && forall|q: int| 0 <= q < items@.len() ==> #[trigger] mask@[q] == at.contains(q);
        assert forall|q: int| 0 <= q < items@.len() implies
            #[trigger] failed_at(failed@, failed@.len() as int, q) == at.contains(q) by {
            assert(mask@[q] == at.contains(q));
        }
        assert(projects(items@, failed@, selected@));
    }
    Some(selected)
}
