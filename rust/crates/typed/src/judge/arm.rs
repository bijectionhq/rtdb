//! What follows once the operations of an arm are judged: which arm is written, and what of the conditions decides it.
//!
//! The judge records what each unique condition answered. A condition without its evidence is asked again
//! and decides nothing, and an alternative is taken only where a condition of the primary arm is false.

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

/// What the conditions of an arm say together.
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

/// What the unique conditions of the primary arm say. One that is refused goes before one without evidence, and that before a
/// duplicate, so the alternative is never taken while a condition is unread.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Together::Refused => some_is(checks@, Checked::Refused),
    Together::Unread => some_is(checks@, Checked::Unread) && !some_is(checks@, Checked::Refused),
    Together::Duplicate => some_is(checks@, Checked::Duplicate)
        && !some_is(checks@, Checked::Refused) && !some_is(checks@, Checked::Unread),
    Together::Hold => every_holds(checks@),
}))]
pub(super) fn chosen(checks: &[Checked]) -> Together {
    let mut unread = false;
    let mut duplicate = false;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= checks@.len(),
            forall|i: int| 0 <= i < next ==> !((#[trigger] checks@[i]) is Refused),
            !unread ==> forall|i: int| 0 <= i < next ==> !((#[trigger] checks@[i]) is Unread),
            !duplicate ==> forall|i: int| 0 <= i < next ==> !((#[trigger] checks@[i]) is Duplicate),
            unread ==> some_is(checks@, Checked::Unread),
            duplicate ==> some_is(checks@, Checked::Duplicate),
        decreases checks@.len() - next,
    ))]
    while next < checks.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(some_is(checks@, checks@[next as int])); }
        match checks[next] {
            Checked::Refused => return Together::Refused,
            Checked::Unread => unread = true,
            Checked::Duplicate => duplicate = true,
            Checked::Holds => {}
        }
        next += 1;
    }
    if unread { Together::Unread } else if duplicate { Together::Duplicate } else { Together::Hold }
}

/// Whether the units of an arm are bound in a second pass: only where a condition can still turn to the alternative, since a
/// refused binding would hide it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (primary && alternative && conditional && binds)))]
// lean-link: submit_order = RTDB.Transaction.Submission.defersBindings
pub(super) fn binds_later(primary: bool, alternative: bool, conditional: bool, binds: bool) -> bool {
    primary && alternative && conditional && binds
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bindings_wait_only_while_a_condition_can_select_the_alternative() {
        assert!(binds_later(true, true, true, true));
        assert!(!binds_later(false, true, true, true));
        assert!(!binds_later(true, false, true, true));
        assert!(!binds_later(true, true, false, true));
        assert!(!binds_later(true, true, true, false));
    }

    /// Unrun.
    #[test]
    fn no_alternative_is_taken_while_a_condition_is_unread() {
        use Checked::{Duplicate, Holds, Refused, Unread};
        assert_eq!(chosen(&[Holds, Duplicate, Unread]), Together::Unread);
        assert_eq!(chosen(&[Duplicate, Unread, Refused]), Together::Refused);
        assert_eq!((chosen(&[Holds, Duplicate]), chosen(&[Holds]), chosen(&[])), (Together::Duplicate, Together::Hold, Together::Hold));
        assert_eq!((mandatory(&[Holds, Unread, Refused]), mandatory(&[Refused, Unread])), (Together::Unread, Together::Refused));
        assert_eq!(mandatory(&[Holds, Holds]), Together::Hold);
    }
}
