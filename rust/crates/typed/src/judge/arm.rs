//! Combine uniqueness checks in submission order. A check missing evidence needs another read.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Checked {
    Holds,
    Duplicate,
    Unread,
    Refused,
}

/// What the uniqueness checks say together.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Together {
    Hold,
    Duplicate,
    Unread,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn some_is(checks: Seq<Checked>, check: Checked) -> bool {
    exists|i: int| 0 <= i < checks.len() && #[trigger] checks[i] == check
}

/// The first condition that does not hold.
pub(super) open spec fn first_failed(checks: Seq<Checked>, at: int) -> bool {
    &&& 0 <= at < checks.len() && !(checks[at] is Holds)
    &&& forall|i: int| 0 <= i < at ==> (#[trigger] checks[i]) is Holds
}

pub(super) open spec fn every_holds(checks: Seq<Checked>) -> bool {
    forall|i: int| 0 <= i < checks.len() ==> (#[trigger] checks[i]) is Holds
}

}

/// What the mandatory conditions of an arm say. The first that does not hold decides.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Together::Hold => every_holds(checks@),
    Together::Duplicate => exists|at: int| #[trigger] first_failed(checks@, at) && checks@[at] is Duplicate,
    Together::Unread => exists|at: int| #[trigger] first_failed(checks@, at) && checks@[at] is Unread,
    Together::Refused => exists|at: int| #[trigger] first_failed(checks@, at) && checks@[at] is Refused,
}))]
pub(super) fn mandatory(checks: &[Checked]) -> Together {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= checks@.len(),
            forall|i: int| 0 <= i < next ==> (#[trigger] checks@[i]) is Holds,
        decreases checks@.len() - next,
    ))]
    while next < checks.len() {
        let found = match checks[next] {
            Checked::Holds => Together::Hold,
            Checked::Duplicate => Together::Duplicate,
            Checked::Unread => Together::Unread,
            Checked::Refused => Together::Refused,
        };
        if !matches!(found, Together::Hold) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(first_failed(checks@, next as int)); }
            return found;
        }
        next += 1;
    }
    Together::Hold
}
