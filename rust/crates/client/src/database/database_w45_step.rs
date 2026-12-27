//! Quorum admission and copy eligibility for a hosted submission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Submission {
    Phased,
    Quorum,
    Hedged,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn quorum_flag(submission: Submission, anchored: bool) -> Option<bool> {
    if submission is Quorum && !anchored { None } else { Some(submission is Quorum) }
}

pub(super) open spec fn may_copy(submission: Submission, operations: usize) -> bool {
    submission is Hedged && operations > 0
}

}

/// The wire flag, or a refusal before encoding when the handle cannot check the votes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == quorum_flag(submission, anchored),
))]
pub(super) fn keeper_quorum(submission: Submission, anchored: bool) -> Option<bool> {
    match submission {
        Submission::Quorum => if anchored { Some(true) } else { None },
        Submission::Phased | Submission::Hedged => Some(false),
    }
}

/// An empty submission always uses one connection, even if a copy was requested.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == may_copy(submission, operations),
))]
pub(super) fn hedge(submission: Submission, operations: usize) -> bool {
    match submission {
        Submission::Hedged => operations != 0,
        Submission::Phased | Submission::Quorum => false,
    }
}
