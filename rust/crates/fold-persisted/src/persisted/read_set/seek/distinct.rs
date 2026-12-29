//! The distinct items of an order that puts equal ones side by side. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `same` answers the equality of its two items.
pub(super) open spec fn equates<T, Same: Fn(&T, &T) -> bool>(same: Same) -> bool {
    &&& forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b))
    &&& forall|a: &T, b: &T, held: bool| #[trigger] call_ensures(same, (a, b), held) ==> held == (*a == *b)
}

/// The number of the run of equal items that the place `at` of `order` lies in. The first run is number zero.
#[verifier::opaque]
pub(super) open spec fn run<T>(items: Seq<T>, order: Seq<usize>, at: int) -> nat
    decreases at,
{
    if at <= 0 {
        0
    } else {
        let before = run(items, order, at - 1);
        if items[order[at] as int] == items[order[at - 1] as int] { before } else { (before + 1) as nat }
    }
}

/// How many runs of equal items `order` has.
pub(super) open spec fn runs<T>(items: Seq<T>, order: Seq<usize>) -> nat {
    if order.len() == 0 { 0 } else { (run(items, order, order.len() - 1) + 1) as nat }
}
}

/// The items that `order` names, in its order, each run of equal ones once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        equates(same),
        forall|i: int| 0 <= i < order@.len() ==> (#[trigger] order@[i]) < items@.len(),
    ensures
        forall|i: int| 0 <= i < order@.len() ==> out@.contains(items@[(#[trigger] order@[i]) as int]),
        forall|k: int| 0 < k < out@.len() ==> out@[k - 1] != #[trigger] out@[k],
        out@.len() <= order@.len(),
        out@.len() == runs(items@, order@),
        forall|i: int| 0 <= i < order@.len() ==> #[trigger] run(items@, order@, i) < out@.len()
            && out@[run(items@, order@, i) as int] == items@[order@[i] as int],
))]
pub(super) fn distinct<T: Copy, Same: Fn(&T, &T) -> bool>(items: &[T], order: &[usize], same: Same) -> Vec<T> {
    let mut out: Vec<T> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            equates(same),
            at <= order@.len(),
            forall|i: int| 0 <= i < order@.len() ==> (#[trigger] order@[i]) < items@.len(),
            forall|i: int| 0 <= i < at ==> out@.contains(items@[(#[trigger] order@[i]) as int]),
            forall|k: int| 0 < k < out@.len() ==> out@[k - 1] != #[trigger] out@[k],
            out@.len() <= at,
            out@.len() == if at == 0 { 0 } else { run(items@, order@, at - 1) + 1 },
            forall|i: int| 0 <= i < at ==> #[trigger] run(items@, order@, i) < out@.len()
                && out@[run(items@, order@, i) as int] == items@[order@[i] as int],
        decreases order@.len() - at,
    ))]
    while at < order.len() {
        let item = items[order[at]];
        let held = out.len();
        let repeats = held > 0 && same(&out[held - 1], &item);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        if !repeats { out.push(item); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if at > 0 { assert(before[run(items@, order@, at - 1) as int] == items@[order@[at - 1] as int]); }
            assert(run(items@, order@, at as int) == if repeats { held - 1 } else { held as int }) by { reveal(run); }
            assert forall|i: int| 0 <= i <= at implies #[trigger] run(items@, order@, i) < out@.len()
                && out@[run(items@, order@, i) as int] == items@[order@[i] as int] by {
                if i < at { assert(run(items@, order@, i) < before.len()); }
            }
            if repeats {
                assert(out@[held - 1] == item);
            } else {
                assert(out@[held as int] == item);
                assert forall|i: int| 0 <= i < at implies out@.contains(items@[(#[trigger] order@[i]) as int]) by {
                    let k = choose|k: int| 0 <= k < before.len() && before[k] == items@[order@[i] as int];
                    assert(out@[k] == before[k]);
                }
            }
            assert(out@.contains(items@[order@[at as int] as int]));
        }
        at += 1;
    }
    out
}
