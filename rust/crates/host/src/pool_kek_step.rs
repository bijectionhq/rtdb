//! What an error of the key home says of a request for a pool's KEK.
//!
//! `verification/verus/w28_c16_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal {
    /// The same request may be sent again, also through another node.
    AskAgain,
    /// No repeat changes the answer.
    Definite,
}

/// Only a key home that gave no answer is asked again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures unanswered ==> out is AskAgain, !unanswered ==> out is Definite,
))]
pub(crate) fn refusal(unanswered: bool) -> Refusal {
    if unanswered { Refusal::AskAgain } else { Refusal::Definite }
}
