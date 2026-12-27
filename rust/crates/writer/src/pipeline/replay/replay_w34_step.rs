//! Which refusals say that the log holds another history than the applied one.
//!
//! `verification/verus/w34_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a refusal tells of another history: the log went back, or two of its copies disagree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (regressed || equivocated)))]
pub(super) fn tells_other_history(regressed: bool, equivocated: bool) -> bool {
    regressed || equivocated
}
