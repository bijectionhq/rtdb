//! Which versions an erase under a hold copies.
//!
//! An erase closes every version that carries one of its units, and its hold is on some units of its own. The copies are exactly
//! the versions that carry one of these: one too few is evidence lost, one too many keeps what nobody holds. Lean
//! `RTDB.Erase.HeldCopy` proves what that choice gives a hold. The Verus area is `hold_cover`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type Held<V> = spec_fn(V) -> bool;

/// The versions that `covers` holds for, each as often as it stands in `versions` and in the same order.
pub open spec fn under<V>(versions: Seq<V>, covers: spec_fn(V) -> bool) -> Seq<V>
    decreases versions.len()
{
    if versions.len() == 0 {
        Seq::empty()
    } else {
        let before = under(versions.drop_last(), covers);
        if covers(versions.last()) { before.push(versions.last()) } else { before }
    }
}

pub open spec fn total_covers<V, C: Fn(&V) -> bool>(covers: C) -> bool {
    &&& forall|version: &V| #[trigger] call_requires(covers, (version,))
    &&& forall|version: &V, a: bool, b: bool|
        #[trigger] call_ensures(covers, (version,), a) && #[trigger] call_ensures(covers, (version,), b) ==> a == b
}

pub open spec fn held_of<V, C: Fn(&V) -> bool>(covers: C) -> Held<V> {
    |version: V| choose|answer: bool| call_ensures(covers, (&version,), answer)
}

proof fn total_covers_projects<V, C: Fn(&V) -> bool>(covers: C)
    requires total_covers(covers),
    ensures
        forall|version: &V, answer: bool| #[trigger] call_ensures(covers, (version,), answer) ==> answer == held_of(covers)(*version),
{
    assert forall|version: &V, answer: bool| #[trigger] call_ensures(covers, (version,), answer)
        implies answer == held_of(covers)(*version) by {
        assert(exists|y: bool| call_ensures(covers, (version,), y));
        let c = choose|y: bool| call_ensures(covers, (version,), y);
        assert(call_ensures(covers, (version,), c));
        assert(held_of(covers)(*version) == c);
    }
}

}

/// The versions that `covers` answers for, in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_covers(covers),
    ensures out@ == under(versions@, held_of(covers)),
))]
pub fn covered<V: Copy, C: Fn(&V) -> bool>(versions: &[V], covers: C) -> Vec<V> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost held = held_of(covers); }
    #[cfg(verus_keep_ghost)]
    proof! { total_covers_projects(covers); }
    let mut out: Vec<V> = Vec::new();
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= versions@.len(),
            forall|version: &V| #[trigger] call_requires(covers, (version,)),
            forall|version: &V, answer: bool| #[trigger] call_ensures(covers, (version,), answer) ==> answer == held(*version),
            out@ == under(versions@.take(next as int), held),
        decreases versions@.len() - next,
    ))]
    while next < versions.len() {
        let version = versions[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = versions@.take(next + 1);
            assert(longer.drop_last() =~= versions@.take(next as int));
            assert(longer.last() == version);
        }
        if covers(&version) { out.push(version); }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(versions@.take(next as int) =~= versions@); }
    out
}

#[cfg(test)]
mod tests {
    use super::covered;

    #[test]
    fn each_covered_version_is_taken_once_in_its_order_and_no_other() {
        assert_eq!(covered(&[5, 2, 7, 2, 4], |version| version % 2 == 0), [2, 2, 4]);
        assert_eq!(covered(&[1, 2], |_| false), Vec::<i32>::new());
        assert_eq!(covered(&[1, 2], |_| true), [1, 2]);
        assert_eq!(covered(&[], |_: &i32| true), Vec::<i32>::new());
    }
}
