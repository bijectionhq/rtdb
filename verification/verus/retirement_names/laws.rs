//! A join of two retirement records loses no name and adds none, and no object that goes is one that the root adds.

use super::object_names::{Joined, Side, in_either, join, once_each, reserve, result_of, total};
use crate::keyed::{Asked, Contained, Grouped, Members};
use vstd::prelude::*;

verus! {

/// RETIREMENT-NAMES-1: every name of either record is in the joined one, and the joined one has no other. An object that one
/// record retires and the other adds is added.
fn a_join_loses_no_name_and_adds_none<T: Copy, K: Copy, U: Copy, S: Asked<T> + Grouped<T>, R: Asked<K> + Grouped<K>, V: Grouped<U>, F: Fn(T) -> K + Copy>(
    one: Side<'_, T, K, U>, other: Side<'_, T, K, U>, name: F,
) -> (out: Option<Joined<S, R, V>>)
    requires total(name),
    ensures out matches Some(all) ==> {
        &&& forall|x: T| (#[trigger] all.added.has(x) || all.retired.has(x))
            <==> in_either(one.added@, other.added@, x) || in_either(one.retired@, other.retired@, x)
        &&& forall|x: T| !(#[trigger] all.added.has(x) && all.retired.has(x))
        &&& forall|k: K| #[trigger] all.reserved.has(k) <==> in_either(one.reserved@, other.reserved@, k)
        &&& forall|u: U| #[trigger] all.seals.has(u) <==> in_either(one.seals@, other.seals@, u)
    },
{
    join(one, other, name)
}

/// RETIREMENT-NAMES-2: the order of two writes does not matter.
fn a_join_is_the_same_in_either_order<T: Copy, K: Copy, U: Copy, S: Asked<T> + Grouped<T>, R: Asked<K> + Grouped<K>, V: Grouped<U>, F: Fn(T) -> K + Copy>(
    one: (&[T], &[T], &[K], &[U]), other: (&[T], &[T], &[K], &[U]), name: F,
) -> (out: (Option<Joined<S, R, V>>, Option<Joined<S, R, V>>))
    requires total(name),
    ensures
        out.0 is Some <==> out.1 is Some,
        out matches (Some(a), Some(b)) ==> {
            &&& forall|x: T| #[trigger] a.added.has(x) == b.added.has(x)
            &&& forall|x: T| #[trigger] a.retired.has(x) == b.retired.has(x)
            &&& forall|k: K| #[trigger] a.reserved.has(k) == b.reserved.has(k)
            &&& forall|u: U| #[trigger] a.seals.has(u) == b.seals.has(u)
        },
{
    let a: Option<Joined<S, R, V>> = join(side(one), side(other), name);
    let b: Option<Joined<S, R, V>> = join(side(other), side(one), name);
    proof {
        let by = result_of(name);
        if a is Some {
            let all = a->Some_0;
            if b is None {
                let x = choose|x: T| #[trigger] in_either(other.1@, one.1@, x) && in_either(other.2@, one.2@, by(x));
                assert(all.added.has(x));
                assert(all.reserved.has(by(x)));
            }
        }
        if b is Some {
            let all = b->Some_0;
            if a is None {
                let x = choose|x: T| #[trigger] in_either(one.1@, other.1@, x) && in_either(one.2@, other.2@, by(x));
                assert(all.added.has(x));
                assert(all.reserved.has(by(x)));
            }
        }
    }
    (a, b)
}

fn side<'a, T, K, U>(of: (&'a [T], &'a [T], &'a [K], &'a [U])) -> (out: Side<'a, T, K, U>)
    ensures out.retired@ == of.0@, out.added@ == of.1@, out.reserved@ == of.2@, out.seals@ == of.3@,
{
    Side { retired: of.0, added: of.1, reserved: of.2, seals: of.3 }
}

/// RETIREMENT-NAMES-3: what a pass reserved for its erase, no later write of the record can add.
fn a_reserved_object_is_never_added_again<T: Copy, K: Copy, U: Copy, S: Asked<T> + Grouped<T>, R: Asked<K> + Grouped<K>, V: Grouped<U>, F: Fn(T) -> K + Copy>(
    stands: Side<'_, T, K, U>, later: Side<'_, T, K, U>, again: Ghost<T>, name: F,
) -> (out: Option<Joined<S, R, V>>)
    requires total(name), stands.reserved@.contains(result_of(name)(again@)), later.added@.contains(again@),
    ensures out is None,
{
    let out: Option<Joined<S, R, V>> = join(stands, later, name);
    proof {
        let by = result_of(name);
        if out is Some {
            let all = out->Some_0;
            assert(in_either(stands.added@, later.added@, again@));
            assert(all.added.has(again@));
            assert(all.reserved.has(by(again@)));
        }
    }
    out
}

/// RETIREMENT-NAMES-4: a pass reserves only what the record retires or seals, and nothing that it adds.
fn only_what_may_go_is_reserved<K: Copy, S: Asked<K>, R: Members<K>>(objects: &[K], may_go: &S, added: &S, reserved: &mut R)
    ensures forall|k: K| #[trigger] final(reserved).has(k) ==> old(reserved).has(k) || (may_go.has(k) && !added.has(k)),
{
    let told = reserve(objects, may_go, added, reserved);
    proof {
        assert forall|k: K| #[trigger] reserved.has(k) implies old(reserved).has(k) || (may_go.has(k) && !added.has(k)) by {
            if !old(reserved).has(k) {
                assert(told is Some);
                assert(objects@.contains(k));
                let i = choose|i: int| 0 <= i < objects@.len() && #[trigger] objects@[i] == k;
                assert(may_go.has(objects@[i]));
            }
        }
    }
}

/// RETIREMENT-NAMES-5: a record that seals each of its names once gives one name one seal.
fn a_name_has_one_seal<K: Copy, U, S: Grouped<K>>(named: &[K], seals: Ghost<Seq<(K, U)>>, i: Ghost<int>, j: Ghost<int>) -> (out: bool)
    requires
        seals@.len() == named@.len(), forall|n: int| 0 <= n < named@.len() ==> #[trigger] named@[n] == seals@[n].0,
        0 <= i@ < named@.len(), 0 <= j@ < named@.len(), seals@[i@].0 == seals@[j@].0,
    ensures out ==> seals@[i@].1 == seals@[j@].1,
{
    let out = once_each::<K, S>(named);
    proof {
        assert(named@[i@] == named@[j@]);
        if out && i@ < j@ { assert(named@[i@] != named@[j@]); }
        if out && j@ < i@ { assert(named@[j@] != named@[i@]); }
    }
    out
}

}
