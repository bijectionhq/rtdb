//! What a commit makes of the answer that a summary witness stands for.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/read` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of an answer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
