//! Which arm of a submission its record keeps, and when that arm reads as applied.
//!
//! `verification/verus/kept_arm` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_typed::submit::Branch;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a typed submission was answered, as far as its record keeps an arm of it.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(crate) enum Answered {
    /// It applied this arm.
    Applied(Branch),
    /// A bound had no room for this arm, whose closed units were judged first.
    Full(Branch),
    /// It was refused before or without a bound's judgment, and keeps no arm.
    Refused,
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
