//! Which arm of a submission its record keeps, when that arm reads as applied, and what kind of record it is.
//!
//! `verification/verus/kept_arm` mounts this file; the link area `kept_arm` proves `kind` equal to Lean
//! `RTDB.System.KeptOutcome.kindOf`.

#![allow(unexpected_cfgs)]

use rtdb_typed::submit::Branch;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a typed submission was answered, as far as its record keeps an arm of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: kept_arm
pub(crate) enum Answered {
    /// It applied this arm.
    Applied(Branch),
    /// A bound had no room for this arm, whose closed units were judged first.
    Full(Branch),
    /// It was refused before or without a bound's judgment, and keeps no arm.
    Refused,
}

/// What the record of a typed submission is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: kept_arm
pub enum SubmissionKind {
    /// A caller's submission that applied this arm.
    Append(Branch),
    /// One of the writer's own orders that applied this arm.
    Maintenance(Branch),
    /// The publication of staged parts, which applied this arm.
    Publication(Branch),
    /// A bound had no room for this arm, so nothing was applied.
    Full(Branch),
    /// A refusal that keeps no arm.
    Refusal,
}

/// The operations that a record keeps.
pub(super) enum KeptArm<'a, T> {
    /// Every operation of one arm, as submitted.
    Whole(&'a [T]),
    Nothing,
    /// The answer names an alternative that the submission does not have.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The arm `branch` of a submission.
pub(super) open spec fn submitted<'a, T>(primary: &'a [T], alternative: Option<&'a [T]>, branch: Branch) -> Option<&'a [T]> {
    match branch {
        Branch::Primary => Some(primary),
        Branch::Alternative => alternative,
    }
}

/// The arm that an answer names.
pub(crate) open spec fn named(answered: Answered) -> Option<Branch> {
    match answered {
        Answered::Applied(branch) | Answered::Full(branch) => Some(branch),
        Answered::Refused => None,
    }
}

/// `maintains` says that the principal is the writer's own, `publishes` that the submission names a manifest.
// lean-link: kept_arm = RTDB.System.KeptOutcome.kindOf
pub(crate) open spec fn kind(answered: Answered, maintains: bool, publishes: bool) -> SubmissionKind {
    match answered {
        Answered::Applied(branch) => if maintains {
            SubmissionKind::Maintenance(branch)
        } else if publishes {
            SubmissionKind::Publication(branch)
        } else {
            SubmissionKind::Append(branch)
        },
        Answered::Full(branch) => SubmissionKind::Full(branch),
        Answered::Refused => SubmissionKind::Refusal,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Answered {
    /// The arm that the record keeps.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(self)))]
    pub(super) fn kept(self) -> Option<Branch> {
        match self {
            Self::Applied(branch) | Self::Full(branch) => Some(branch),
            Self::Refused => None,
        }
    }
}

/// What a record keeps of a submission with these two arms: the arm that the answer names, whole and in its order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches KeptArm::Whole(ops) ==> (named(answered) matches Some(branch)
            && submitted(primary, alternative, branch) == Some(ops)),
        out is Nothing <==> named(answered) is None,
        out is Missing <==> named(answered) == Some(Branch::Alternative) && alternative is None,
))]
pub(super) fn arm_of<'a, T>(answered: Answered, primary: &'a [T], alternative: Option<&'a [T]>) -> KeptArm<'a, T> {
    match answered.kept() {
        None => KeptArm::Nothing,
        Some(Branch::Primary) => KeptArm::Whole(primary),
        Some(Branch::Alternative) => match alternative {
            Some(arm) => KeptArm::Whole(arm),
            None => KeptArm::Missing,
        },
    }
}

/// The kept operations as those of `branch`, where the answer applied that arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        answered == Answered::Applied(branch) ==> out == Some(kept),
        answered != Answered::Applied(branch) ==> out is None,
))]
pub(super) fn applied<'a, T>(answered: Answered, kept: &'a [T], branch: Branch) -> Option<&'a [T]> {
    match (answered, branch) {
        (Answered::Applied(Branch::Primary), Branch::Primary) => Some(kept),
        (Answered::Applied(Branch::Alternative), Branch::Alternative) => Some(kept),
        _ => None,
    }
}

/// What the record of a submission is, from the three facts that it states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind(answered, maintains, publishes)))]
pub(super) fn kind_of(answered: Answered, maintains: bool, publishes: bool) -> SubmissionKind {
    match answered {
        Answered::Applied(branch) if maintains => SubmissionKind::Maintenance(branch),
        Answered::Applied(branch) if publishes => SubmissionKind::Publication(branch),
        Answered::Applied(branch) => SubmissionKind::Append(branch),
        Answered::Full(branch) => SubmissionKind::Full(branch),
        Answered::Refused => SubmissionKind::Refusal,
    }
}
