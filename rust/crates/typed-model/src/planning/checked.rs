//! The checks that an answer of a planner has to pass.
//!
//! Nothing about a planner is proved. What it answers is taken only where these functions find no fault. The Verus area is
//! `plan_properties`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) type Fits<T> = spec_fn(T) -> bool;
pub(crate) type Equals<T> = spec_fn(T, T) -> bool;

pub(super) open spec fn accepted<T, F: Fn(&T) -> bool>(fits: F) -> Fits<T> {
    |item: T| fits.ensures((&item,), true)
}

pub(super) open spec fn equivalent<T, S: Fn(&T, &T) -> bool>(same: S) -> Equals<T> {
    |a: T, b: T| same.ensures((&a, &b), true)
}

/// No two of `items` are the same.
pub(crate) open spec fn distinct<T>(items: Seq<T>, same: Equals<T>) -> bool {
    forall|i: int, j: int| 0 <= i < j < items.len() ==> !same(#[trigger] items[i], #[trigger] items[j])
}
}

/// Whether a list of rejected alternatives is one that a receipt may carry: at most `most`, each of which `fits`, and none
/// of them twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] fits.requires((item,)),
        forall|item: &T, said: bool| #[trigger] fits.ensures((item,), said) ==> said == accepted(fits)(*item),
        forall|a: &T, b: &T| #[trigger] same.requires((a, b)),
        forall|a: &T, b: &T, said: bool| #[trigger] same.ensures((a, b), said) ==> said == equivalent(same)(*a, *b),
    ensures
        out == (items@.len() <= most && (forall|i: int| 0 <= i < items@.len() ==> accepted(fits)(#[trigger] items@[i]))
            && distinct(items@, equivalent(same))),
))]
pub(super) fn may_list<T, F: Fn(&T) -> bool, S: Fn(&T, &T) -> bool>(items: &[T], most: usize, fits: F, same: S) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost fit = accepted(fits);
        let ghost equal = equivalent(same);
    }
    if items.len() > most {
        return false;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|item: &T| #[trigger] fits.requires((item,)),
            forall|item: &T, said: bool| #[trigger] fits.ensures((item,), said) ==> said == fit(*item),
            forall|a: &T, b: &T| #[trigger] same.requires((a, b)),
            forall|a: &T, b: &T, said: bool| #[trigger] same.ensures((a, b), said) ==> said == equal(*a, *b),
            items@.len() <= most,
            at <= items@.len(),
            forall|i: int| 0 <= i < at ==> fit(#[trigger] items@[i]),
            forall|i: int, j: int| 0 <= i < j < at ==> !equal(#[trigger] items@[i], #[trigger] items@[j]),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if !fits(&items[at]) {
            return false;
        }
        let mut earlier: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                forall|a: &T, b: &T| #[trigger] same.requires((a, b)),
                forall|a: &T, b: &T, said: bool| #[trigger] same.ensures((a, b), said) ==> said == equal(*a, *b),
                at < items@.len(),
                earlier <= at,
                forall|i: int| 0 <= i < earlier ==> !equal(#[trigger] items@[i], items@[at as int]),
            decreases at - earlier,
        ))]
        while earlier < at {
            if same(&items[earlier], &items[at]) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(equal(items@[earlier as int], items@[at as int])); }
                return false;
            }
            earlier += 1;
        }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_receipt_lists_fitting_alternatives_once() {
        let listed = |items: &[u8]| may_list(items, 2, |item| *item > 0, |a, b| a == b);
        assert!(listed(&[]) && listed(&[1, 2]));
        assert!(!listed(&[1, 1]) && !listed(&[1, 0]) && !listed(&[1, 2, 3]));
    }
}
