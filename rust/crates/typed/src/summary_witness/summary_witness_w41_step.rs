//! What a commit makes of the answer that a summary witness stands for.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/typed` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of an answer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Outcome {
    /// It is the answer after the commit too.
    Stands,
    /// It has to be asked again.
    Asked,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Asked <==> changed, out is Stands <==> !changed))]
pub(super) fn outcome(changed: bool) -> Outcome {
    if changed { Outcome::Asked } else { Outcome::Stands }
}

/// Whether a row has the least value. `same` compares the two, and is none where there is no least value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    same is None ==> !out,
    same matches Some(equal) ==> out == equal,
))]
pub(super) fn has_least(same: Option<bool>) -> bool {
    match same {
        Some(equal) => equal,
        None => false,
    }
}
