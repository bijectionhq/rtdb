//! Which arm of a submission its record keeps, when that arm reads as applied, and what kind of record it is.
//!
//! `verification/verus/kept_arm` mounts this file; the link area `kept_arm` proves `kind` equal to Lean
//! `RTDB.System.KeptOutcome.kindOf`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a typed submission was answered, as far as its record keeps an arm of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: kept_arm
pub(crate) enum Answered {
    /// It applied this arm.
    Applied,
    /// A bound had no room for this arm, whose closed units were judged first.
    Full,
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
    Append,
    /// One of the writer's own orders that applied this arm.
    Maintenance,
    /// The publication of staged parts, which applied this arm.
    Publication,
    /// A bound had no room for this arm, so nothing was applied.
    Full,
    /// A refusal that keeps no arm.
    Refusal,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: kept_arm = RTDB.System.KeptOutcome.wasApplied
pub(crate) open spec fn was_applied(answered: Answered) -> bool {
    match answered {
        Answered::Applied => true,
        Answered::Full => false,
        Answered::Refused => false,
    }
}

/// `maintains` says that the principal is the writer's own, `publishes` that the submission names a manifest.
// lean-link: kept_arm = RTDB.System.KeptOutcome.kindOf
pub(crate) open spec fn kind(answered: Answered, maintains: bool, publishes: bool) -> SubmissionKind {
    match answered {
        Answered::Applied => if maintains {
            SubmissionKind::Maintenance
        } else if publishes {
            SubmissionKind::Publication
        } else {
            SubmissionKind::Append
        },
        Answered::Full => SubmissionKind::Full,
        Answered::Refused => SubmissionKind::Refusal,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Answered {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(self is Refused)))]
    pub(super) fn kept(self) -> bool {
        !matches!(self, Self::Refused)
    }
}

/// A capacity refusal retains the operations for replay but does not apply them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if was_applied(answered) { Some(ops) } else { None },
))]
pub(super) fn applied<T>(answered: Answered, ops: &[T]) -> Option<&[T]> {
    match answered {
        Answered::Applied => Some(ops),
        Answered::Full | Answered::Refused => None,
    }
}

/// What the record of a submission is, from the three facts that it states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind(answered, maintains, publishes)))]
pub(super) fn kind_of(answered: Answered, maintains: bool, publishes: bool) -> SubmissionKind {
    match answered {
        Answered::Applied if maintains => SubmissionKind::Maintenance,
        Answered::Applied if publishes => SubmissionKind::Publication,
        Answered::Applied => SubmissionKind::Append,
        Answered::Full => SubmissionKind::Full,
        Answered::Refused => SubmissionKind::Refusal,
    }
}
