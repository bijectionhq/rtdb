//! The checks that an answer of a planner has to pass.
//!
//! Nothing about a planner is proved. What it answers is taken only where these functions find no fault. The Verus area is
//! `plan_properties`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many steps a mask of prerequisites can name.
pub const NAMED: usize = 8;

/// Why a join order is refused.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OrderFault {
    /// It does not have one entry for each relationship.
    Length,
    /// It names a relationship that the request does not have.
    OutOfRange,
    /// It names a relationship twice.
    Repeated,
    /// A relationship runs before a parent or a barrier of it.
    Precedence,
}

#[cfg(verus_keep_ghost)]
verus! {
/// `mask` names the step `at`.
pub open spec fn asked(mask: u8, at: int) -> bool { mask & (1u8 << (at as u8)) != 0 }

/// One of the first `len` entries of `plan` is `step`.
pub open spec fn ran(plan: Seq<usize>, len: int, step: int) -> bool {
    exists|k: int| 0 <= k < len && #[trigger] plan[k] == step
}

/// The entry at `at` names a step that has not run, after everything that the step waits for.
pub open spec fn runs_in_turn(plan: Seq<usize>, prerequisites: Seq<u8>, at: int) -> bool {
    &&& plan[at] < prerequisites.len()
    &&& !ran(plan, at, plan[at] as int)
    &&& forall|step: int| 0 <= step < NAMED && #[trigger] asked(prerequisites[plan[at] as int], step) ==> ran(plan, at, step)
}

/// The plan runs each step once, and each step after its prerequisites.
pub open spec fn legal(plan: Seq<usize>, prerequisites: Seq<u8>) -> bool {
    &&& plan.len() == prerequisites.len()
    &&& forall|at: int| 0 <= at < plan.len() ==> #[trigger] runs_in_turn(plan, prerequisites, at)
}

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires at < NAMED, ensures out == asked(mask, at as int)))]
fn asks(mask: u8, at: usize) -> bool { mask & (1u8 << (at as u8)) != 0 }

/// The first fault of `plan`, a join order over as many steps as there are `prerequisites`. Bit `b` of a mask names step `b`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires prerequisites@.len() <= NAMED,
    ensures (out is None) == legal(plan@, prerequisites@),
))]
pub fn order_fault(plan: &[usize], prerequisites: &[u8]) -> Option<OrderFault> {
    if plan.len() != prerequisites.len() {
        return Some(OrderFault::Length);
    }
    let mut seen = [false; NAMED];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            prerequisites@.len() <= NAMED,
            plan@.len() == prerequisites@.len(),
            at <= plan@.len(),
            forall|step: int| 0 <= step < NAMED ==> #[trigger] seen@[step] == ran(plan@, at as int, step),
            forall|i: int| 0 <= i < at ==> #[trigger] runs_in_turn(plan@, prerequisites@, i),
        decreases plan@.len() - at,
    ))]
    while at < plan.len() {
        let step = plan[at];
        if step >= prerequisites.len() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!runs_in_turn(plan@, prerequisites@, at as int)); }
            return Some(OrderFault::OutOfRange);
        }
        if seen[step] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!runs_in_turn(plan@, prerequisites@, at as int)); }
            return Some(OrderFault::Repeated);
        }
        let mask = prerequisites[step];
        let mut wanted: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                wanted <= NAMED,
                at < plan@.len(),
                plan@[at as int] == step,
                step < prerequisites@.len(),
                mask == prerequisites@[step as int],
                forall|i: int| 0 <= i < NAMED ==> #[trigger] seen@[i] == ran(plan@, at as int, i),
                forall|i: int| 0 <= i < wanted && #[trigger] asked(mask, i) ==> ran(plan@, at as int, i),
            decreases NAMED - wanted,
        ))]
        while wanted < NAMED {
            if asks(mask, wanted) && !seen[wanted] {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(asked(prerequisites@[plan@[at as int] as int], wanted as int));
                    assert(!runs_in_turn(plan@, prerequisites@, at as int));
                }
                return Some(OrderFault::Precedence);
            }
            wanted += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = seen@; }
        seen[step] = true;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(runs_in_turn(plan@, prerequisites@, at as int));
            assert forall|i: int| 0 <= i < NAMED implies #[trigger] seen@[i] == ran(plan@, at + 1, i) by {
                assert(before[i] == ran(plan@, at as int, i));
                if i == step { assert(plan@[at as int] == i); }
                if ran(plan@, at + 1, i) && i != step {
                    let k = choose|k: int| 0 <= k < at + 1 && #[trigger] plan@[k] == i;
                    assert(k < at);
                }
                if ran(plan@, at as int, i) {
                    let k = choose|k: int| 0 <= k < at && #[trigger] plan@[k] == i;
                    assert(k < at + 1);
                }
            }
        }
        at += 1;
    }
    None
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
    fn an_order_is_taken_only_where_each_step_runs_once_after_its_prerequisites() {
        // Step 2 waits for 0 and 1.
        let prerequisites = [0, 0, 0b011];
        for (plan, fault) in [
            (&[0, 1, 2][..], None),
            (&[1, 0, 2][..], None),
            (&[0, 2, 1][..], Some(OrderFault::Precedence)),
            (&[0, 0, 2][..], Some(OrderFault::Repeated)),
            (&[0, 1, 3][..], Some(OrderFault::OutOfRange)),
            (&[0, 1][..], Some(OrderFault::Length)),
        ] {
            assert_eq!(order_fault(plan, &prerequisites), fault);
        }
    }

    #[test]
    fn a_receipt_lists_fitting_alternatives_once() {
        let listed = |items: &[u8]| may_list(items, 2, |item| *item > 0, |a, b| a == b);
        assert!(listed(&[]) && listed(&[1, 2]));
        assert!(!listed(&[1, 1]) && !listed(&[1, 0]) && !listed(&[1, 2, 3]));
    }
}
