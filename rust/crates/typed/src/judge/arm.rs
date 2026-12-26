//! What follows once the operations of an arm are judged: which arm is written, and what of the conditions decides it.
//!
//! The judge records what each unique condition and the scoped one answered. A condition without its evidence is asked again
//! and decides nothing, and an alternative is taken only where a condition of the primary arm is false.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which edits a pass over an arm takes. A scoped verdict first takes only those that can change its indexed populations.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Pass {
    Ordinary,
    /// Only the mandatory conditions are judged, and they settle neither arm.
    MandatoryLocal,
    ScopedCandidate,
    ScopedPrimary,
}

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

/// What a pass does after its scoped condition is judged.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Next {
    /// The primary arm goes on.
    Primary,
    /// The primary arm is judged whole in another pass.
    Again,
    Alternative,
    /// The evidence moved between two passes over one arm.
    Moved,
}

/// What the arm does after a whole pass over it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterPass {
    /// The outcome of the pass is the arm's.
    Take,
    Go(Pass),
    /// The submission holds no evidence for its scoped condition, so its caller reads it first.
    Moved,
    /// The pass ended as no pass of its kind can.
    Impossible,
}

/// The rows that an operation can change.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reach {
    /// The rows of one table. `scoped` says that the pass judges conditions over it.
    Table { scoped: bool },
    /// Rows of any table, or it is a condition itself.
    Any,
    /// No row that a unique condition counts.
    None,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The passes that may still follow.
pub(super) open spec fn left(pass: Pass) -> nat {
    match pass { Pass::MandatoryLocal => 2, Pass::ScopedCandidate => 1, _ => 0 }
}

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

/// Where a pass goes after its scoped condition, which `fits` answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Next::Primary => fits && !(pass is ScopedCandidate),
    Next::Again => fits && pass is ScopedCandidate,
    Next::Alternative => !fits && !(pass is ScopedPrimary),
    Next::Moved => !fits && pass is ScopedPrimary,
}))]
pub(super) fn after_scope(pass: Pass, fits: bool) -> Next {
    match pass {
        Pass::ScopedPrimary => if fits { Next::Primary } else { Next::Moved },
        Pass::ScopedCandidate => if fits { Next::Again } else { Next::Alternative },
        Pass::Ordinary | Pass::MandatoryLocal => if fits { Next::Primary } else { Next::Alternative },
    }
}

/// Where the arm goes after a pass that answered. `settled` says that the pass decided the arm, `held` that the submission holds
/// the evidence of its scoped condition. Only the last pass, and the candidate that turned to the alternative, decide it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Take <==> settled && !(pass is MandatoryLocal),
    out is Moved <==> !settled && pass is MandatoryLocal && !held,
    out matches AfterPass::Go(next) ==> !settled && left(next) < left(pass)
        && (pass is MandatoryLocal ==> held && next is ScopedCandidate) && (pass is ScopedCandidate ==> next is ScopedPrimary),
    out is Impossible <==> if settled { pass is MandatoryLocal } else { left(pass) == 0 },
))]
pub(super) fn after_pass(pass: Pass, settled: bool, held: bool) -> AfterPass {
    match (pass, settled) {
        (Pass::MandatoryLocal, true) => AfterPass::Impossible,
        (_, true) => AfterPass::Take,
        (Pass::MandatoryLocal, false) => if held { AfterPass::Go(Pass::ScopedCandidate) } else { AfterPass::Moved },
        (Pass::ScopedCandidate, false) => AfterPass::Go(Pass::ScopedPrimary),
        (Pass::ScopedPrimary | Pass::Ordinary, false) => AfterPass::Impossible,
    }
}

/// Whether a pass takes the operation. A pass over some tables leaves out only what can't change a row that it counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    whole ==> out,
    !whole ==> !out == (reach is None || reach == (Reach::Table { scoped: false })),
))]
pub(super) fn takes(whole: bool, reach: Reach) -> bool {
    whole || match reach {
        Reach::Table { scoped } => scoped,
        Reach::Any => true,
        Reach::None => false,
    }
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

    /// Unrun.
    #[test]
    fn a_scoped_arm_is_decided_by_its_candidate_or_its_last_pass() {
        assert_eq!(after_pass(Pass::MandatoryLocal, false, true), AfterPass::Go(Pass::ScopedCandidate));
        assert_eq!(after_pass(Pass::MandatoryLocal, false, false), AfterPass::Moved);
        assert_eq!(after_pass(Pass::ScopedCandidate, false, true), AfterPass::Go(Pass::ScopedPrimary));
        assert_eq!((after_pass(Pass::ScopedCandidate, true, true), after_pass(Pass::ScopedPrimary, true, true)), (AfterPass::Take, AfterPass::Take));
        assert_eq!((after_pass(Pass::MandatoryLocal, true, true), after_pass(Pass::Ordinary, false, false)), (AfterPass::Impossible, AfterPass::Impossible));
        assert!(takes(false, Reach::Any) && !takes(false, Reach::Table { scoped: false }) && takes(true, Reach::None));
    }

    /// Unrun.
    #[test]
    fn the_pass_that_binds_never_turns_to_the_alternative() {
        assert_eq!((after_scope(Pass::ScopedPrimary, false), after_scope(Pass::ScopedPrimary, true)), (Next::Moved, Next::Primary));
        assert_eq!((after_scope(Pass::ScopedCandidate, false), after_scope(Pass::ScopedCandidate, true)), (Next::Alternative, Next::Again));
        assert_eq!(after_scope(Pass::Ordinary, false), Next::Alternative);
    }
}
