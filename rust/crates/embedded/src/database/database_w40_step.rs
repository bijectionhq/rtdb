//! When a submission is asked once more after an opening in place, and which of the two failures its caller hears.
//!
//! `verification/verus/w40_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::submission::SubmitError;

/// What a failed submission says of its decision.
#[derive(Clone, Copy)]
pub(super) enum Failed {
    /// Nobody knows whether it is durable.
    Unknown,
    /// The storage failed, before or after the decision.
    Storage,
    /// The log answered for it: the reply is withheld, or the database ended by declared loss.
    Settled,
    /// This attempt decided nothing.
    Undecided,
}

/// Settlement of the first claim, retaining the terminal evidence for the caller.
pub(super) enum Settlement<L> {
    Held,
    Refused,
    Unknown,
    DeclaredLoss(L),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Another attempt helps only where an opening in place can change the answer.
pub(super) open spec fn asked_again(failed: Failed, stopped: bool) -> bool {
    stopped && (failed is Unknown || failed is Storage)
}

/// `excluded` says that the log refused the first append for good.
pub(super) open spec fn replaces(failed: Failed, excluded: bool) -> bool {
    excluded || failed is Unknown || failed is Settled
}

}

/// A withheld reply and a declared loss both end the attempt, even though neither delivers a decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unknown <==> *error is Unknown,
    out is Storage <==> *error is Storage,
    out is Settled <==> (*error is Withheld || *error is DeclaredLoss),
    out is Undecided <==> crate::submission::undecided_attempt(*error),
))]
pub(super) fn failed<R, C, L, T, E, A>(error: &SubmitError<R, C, L, T, E, A>) -> Failed {
    match error {
        SubmitError::Unknown(_) => Failed::Unknown,
        SubmitError::Storage(_) => Failed::Storage,
        SubmitError::Withheld { .. } | SubmitError::DeclaredLoss(_) => Failed::Settled,
        SubmitError::Reserved | SubmitError::TooLarge | SubmitError::Rejected(_) | SubmitError::Refused(_) => Failed::Undecided,
    }
}

/// Whether the submission is asked once more. `stopped` says that the engine needs to be opened again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked_again(failed, stopped)))]
pub(super) fn asks_again(failed: Failed, stopped: bool) -> bool {
    match failed {
        Failed::Unknown | Failed::Storage => stopped,
        Failed::Settled | Failed::Undecided => false,
    }
}

/// Only a permanent refusal lets an undecided retry displace the first failure.
/// A checkpoint can make the original claim unreadable even though its retry identity still answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Ok(true)) <==> settled == Ok(Settlement::Refused),
    (out == Ok(false)) <==> (settled is Err || settled == Ok(Settlement::Held) || settled == Ok(Settlement::Unknown)),
    settled matches Ok(Settlement::DeclaredLoss(loss)) ==> out == Err(loss),
))]
pub(super) fn excludes_append<L, E>(settled: Result<Settlement<L>, E>) -> Result<bool, L> {
    match settled {
        Ok(Settlement::Refused) => Ok(true),
        Ok(Settlement::DeclaredLoss(loss)) => Err(loss),
        Ok(Settlement::Held | Settlement::Unknown) | Err(_) => Ok(false),
    }
}

/// Whether the caller hears the failure of the second attempt. One that decided nothing says nothing about the first, so the
/// first stands unless the log excluded it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> replaces(failed, excluded)))]
pub(super) fn replaces_first(failed: Failed, excluded: bool) -> bool {
    match failed {
        Failed::Unknown | Failed::Settled => true,
        Failed::Storage | Failed::Undecided => excluded,
    }
}
