//! The object names of a root's retirement record: which a join of two records holds, and which a pass may reserve for its
//! erase. Verus area `retirement_names`.
//!
//! The sets answer by [`rtdb_value::keyed`]. A list is what a set holds, read by the caller.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::keyed::Contained;
use rtdb_value::keyed::{Grouped, Members};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What one record holds. `T` is an object with its kind, `K` its name, and `U` a name with its seal.
pub(super) struct Side<'a, T, K, U> {
    pub(super) retired: &'a [T],
    pub(super) added: &'a [T],
    pub(super) reserved: &'a [K],
    pub(super) seals: &'a [U],
}

pub(super) struct Joined<S, R, V> {
    pub(super) retired: S,
    pub(super) added: S,
    pub(super) reserved: R,
    pub(super) seals: V,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(super) type Names<T, K> = spec_fn(T) -> K;

pub(super) open spec fn names<T, K, F: Fn(T) -> K>(f: F, name: Names<T, K>) -> bool {
    &&& forall|item: T| #[trigger] call_requires(f, (item,))
    &&& forall|item: T, out: K| #[trigger] call_ensures(f, (item,), out) ==> out == name(item)
}

pub(super) open spec fn total<T, K, F: Fn(T) -> K>(f: F) -> bool {
    &&& forall|item: T| #[trigger] call_requires(f, (item,))
    &&& forall|item: T, a: K, b: K| #[trigger] call_ensures(f, (item,), a) && #[trigger] call_ensures(f, (item,), b) ==> a == b
}

pub(super) open spec fn result_of<T, K, F: Fn(T) -> K>(f: F) -> Names<T, K> {
    |item: T| choose|out: K| call_ensures(f, (item,), out)
}

proof fn total_names<T, K, F: Fn(T) -> K>(f: F)
    requires total(f),
    ensures names(f, result_of(f)),
{
    assert forall|item: T, out: K| #[trigger] call_ensures(f, (item,), out) implies out == result_of(f)(item) by {
        assert(exists|y: K| call_ensures(f, (item,), y));
        let c = choose|y: K| call_ensures(f, (item,), y);
        assert(call_ensures(f, (item,), c));
        assert(result_of(f)(item) == c);
    }
}

pub(super) open spec fn in_either<T>(one: Seq<T>, other: Seq<T>, item: T) -> bool { one.contains(item) || other.contains(item) }

proof fn one_more<T>(items: Seq<T>, at: int)
    requires 0 <= at < items.len(),
    ensures forall|x: T| #[trigger] items.take(at + 1).contains(x) == (items.take(at).contains(x) || x == items[at]),
{
    let (was, now) = (items.take(at), items.take(at + 1));
    assert forall|x: T| #[trigger] now.contains(x) == (was.contains(x) || x == items[at]) by {
        if was.contains(x) {
            let i = choose|i: int| 0 <= i < was.len() && was[i] == x;
            assert(now[i] == x);
        }
        if x == items[at] { assert(now[at] == x); }
        if now.contains(x) {
            let i = choose|i: int| 0 <= i < now.len() && now[i] == x;
            if i < at { assert(was[i] == x); }
        }
    }
}

}

/// Puts every one of `items` into `into`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures forall|x: T| #[trigger] final(into).has(x) == (old(into).has(x) || items@.contains(x)),
))]
pub(super) fn take_in<T: Copy, S: Members<T>>(into: &mut S, items: &[T]) {
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= items@.len(),
            forall|x: T| #[trigger] into.has(x) == (old(into).has(x) || items@.take(at as int).contains(x)),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        into.enter(items[at]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { one_more(items@, at as int); }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(items@.take(items@.len() as int) =~= items@); }
}

/// Puts those of `items` into `into` that the root does not add. An object the root adds is never one it retires, whichever
/// image of a root of roots dropped it (SHARD-v2 section 2, K11).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures forall|x: T| #[trigger] final(into).has(x) == (old(into).has(x) || (items@.contains(x) && !added.has(x))),
))]
pub(super) fn take_unadded<T: Copy, S: Members<T>>(into: &mut S, items: &[T], added: &S) {
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= items@.len(),
            forall|x: T| #[trigger] into.has(x) == (old(into).has(x) || (items@.take(at as int).contains(x) && !added.has(x))),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        let item = items[at];
        if !added.holds(&item) { into.enter(item); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { one_more(items@, at as int); }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(items@.take(items@.len() as int) =~= items@); }
}

/// Whether no one of `items` is reserved.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires total(name),
    ensures out <==> forall|i: int| 0 <= i < items@.len() ==> !reserved.has(result_of(name)(#[trigger] items@[i])),
))]
pub(super) fn none_reserved<T: Copy, K, R: Members<K>, F: Fn(T) -> K + Copy>(
    items: &[T], reserved: &R, name: F,
) -> bool {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    let by: Ghost<Names<T, K>> = verus_exec_expr! { Ghost(result_of(name)) };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { total_names(name); }
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= items@.len(), names(name, by@),
            forall|i: int| 0 <= i < at ==> !reserved.has((by@)(#[trigger] items@[i])),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        let named = name(items[at]);
        if reserved.holds(&named) { return false; }
        at += 1;
    }
    true
}

/// The record that holds what `one` and `other` hold. An object that either adds is not retired. None if one adds what is
/// reserved for its erase.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires total(name),
    ensures
        out matches Some(all) ==> {
            &&& forall|x: T| #[trigger] all.added.has(x) == in_either(one.added@, other.added@, x)
            &&& forall|x: T| #[trigger] all.retired.has(x) == (in_either(one.retired@, other.retired@, x) && !all.added.has(x))
            &&& forall|k: K| #[trigger] all.reserved.has(k) == in_either(one.reserved@, other.reserved@, k)
            &&& forall|u: U| #[trigger] all.seals.has(u) == in_either(one.seals@, other.seals@, u)
            &&& forall|x: T| #[trigger] all.added.has(x) ==> !all.reserved.has(result_of(name)(x))
        },
        out is None ==> exists|x: T| #[trigger] in_either(one.added@, other.added@, x)
            && in_either(one.reserved@, other.reserved@, result_of(name)(x)),
))]
pub(super) fn join<T: Copy, K: Copy, U: Copy, S: Grouped<T>, R: Grouped<K>, V: Grouped<U>, F: Fn(T) -> K + Copy>(
    one: Side<'_, T, K, U>, other: Side<'_, T, K, U>, name: F,
) -> Option<Joined<S, R, V>> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    let by: Ghost<Names<T, K>> = verus_exec_expr! { Ghost(result_of(name)) };
    let mut reserved = R::none();
    take_in(&mut reserved, one.reserved);
    take_in(&mut reserved, other.reserved);
    let first = none_reserved(one.added, &reserved, name);
    let second = none_reserved(other.added, &reserved, name);
    if !first || !second {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let items = if first { other.added@ } else { one.added@ };
            let i = choose|i: int| 0 <= i < items.len() && reserved.has((by@)(#[trigger] items[i]));
            assert(items.contains(items[i]));
            assert(in_either(one.added@, other.added@, items[i]));
        }
        return None;
    }
    let mut added = S::none();
    take_in(&mut added, one.added);
    take_in(&mut added, other.added);
    let mut retired = S::none();
    take_unadded(&mut retired, one.retired, &added);
    take_unadded(&mut retired, other.retired, &added);
    let mut seals = V::none();
    take_in(&mut seals, one.seals);
    take_in(&mut seals, other.seals);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|x: T| #[trigger] added.has(x) implies !reserved.has((by@)(x)) by {
            let items = if one.added@.contains(x) { one.added@ } else { other.added@ };
            let i = choose|i: int| 0 <= i < items.len() && #[trigger] items[i] == x;
            assert(!reserved.has((by@)(items[i])));
        }
    }
    Some(Joined { retired, added, reserved, seals })
}

/// Whether a pass may erase `objects` under this record. Each is a name that the record retires or seals, and none one that it adds.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < objects@.len() ==>
        may_go.has(#[trigger] objects@[i]) && !added.has(objects@[i]),
))]
fn all_may_go<K: Copy, S: Members<K>>(objects: &[K], may_go: &S, added: &S) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= objects@.len(),
            forall|i: int| 0 <= i < at ==> may_go.has(#[trigger] objects@[i]) && !added.has(objects@[i]),
        decreases objects@.len() - at,
    ))]
    while at < objects.len() {
        let object = objects[at];
        if added.holds(&object) || !may_go.holds(&object) { return false; }
        at += 1;
    }
    true
}

/// Reserves `objects` for their erase, all or none. None if one of them may not go, and otherwise whether the record changed.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is Some <==> forall|i: int| 0 <= i < objects@.len() ==>
            may_go.has(#[trigger] objects@[i]) && !added.has(objects@[i]),
        out is Some ==> forall|k: K| #[trigger] final(reserved).has(k) == (old(reserved).has(k) || objects@.contains(k)),
        out is None ==> *final(reserved) == *old(reserved),
        out == Some(false) ==> forall|k: K| #[trigger] final(reserved).has(k) == old(reserved).has(k),
        out == Some(true) ==> exists|k: K| #[trigger] objects@.contains(k) && !old(reserved).has(k),
))]
pub(super) fn reserve<K: Copy, S: Members<K>, R: Members<K>>(objects: &[K], may_go: &S, added: &S, reserved: &mut R) -> Option<bool> {
    if !all_may_go(objects, may_go, added) { return None; }
    let mut changed = false;
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= objects@.len(),
            forall|i: int| 0 <= i < objects@.len() ==> may_go.has(#[trigger] objects@[i]) && !added.has(objects@[i]),
            forall|k: K| #[trigger] reserved.has(k) == (old(reserved).has(k) || objects@.take(at as int).contains(k)),
            !changed ==> forall|k: K| #[trigger] reserved.has(k) == old(reserved).has(k),
            changed ==> exists|k: K| #[trigger] objects@.contains(k) && !old(reserved).has(k),
        decreases objects@.len() - at,
    ))]
    while at < objects.len() {
        let object = objects[at];
        let entered = reserved.enter(object);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            one_more(objects@, at as int);
            assert(objects@.contains(objects@[at as int]));
        }
        if entered { changed = true; }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(objects@.take(objects@.len() as int) =~= objects@); }
    Some(changed)
}

/// Whether no name comes twice in `named`. The seal of a name cannot change between two tries.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out <==> forall|i: int, j: int| 0 <= i < j < named@.len() ==> #[trigger] named@[i] != #[trigger] named@[j],
))]
pub(super) fn once_each<K: Copy, S: Grouped<K>>(named: &[K]) -> bool {
    let mut seen = S::none();
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= named@.len(),
            forall|k: K| #[trigger] seen.has(k) == named@.take(at as int).contains(k),
            forall|i: int, j: int| 0 <= i < j < at ==> #[trigger] named@[i] != #[trigger] named@[j],
        decreases named@.len() - at,
    ))]
    while at < named.len() {
        let fresh = seen.enter(named[at]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let before = named@.take(at as int);
            one_more(named@, at as int);
            if fresh {
                assert forall|i: int| 0 <= i < at implies #[trigger] named@[i] != named@[at as int] by { assert(before.contains(before[i])); }
            } else {
                let i = choose|i: int| 0 <= i < before.len() && before[i] == named@[at as int];
                assert(named@[i] == named@[at as int]);
            }
        }
        if !fresh { return false; }
        at += 1;
    }
    true
}
