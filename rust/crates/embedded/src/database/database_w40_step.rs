//! When a submission is asked once more after an opening in place, and which of the two failures its caller hears.
//!
//! `verification/verus/w40_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

/// Whether the submission is asked once more. `stopped` says that the engine needs to be opened again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked_again(failed, stopped)))]
pub(super) fn asks_again(failed: Failed, stopped: bool) -> bool {
    match failed {
        Failed::Unknown | Failed::Storage => stopped,
        Failed::Settled | Failed::Undecided => false,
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
