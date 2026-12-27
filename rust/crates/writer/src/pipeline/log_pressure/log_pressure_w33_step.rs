//! Where the measure of kept evidence stands among the steps of a log.
//!
//! `verification/verus/w33_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::relief_step::Relief;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn asked(relief: Option<Relief>, unmeasured: bool) -> Option<Relief> {
    if relief is Some { relief } else if unmeasured { Some(Relief::Measure) } else { None }
}

}

/// The step that the log asks for: the one that releases bytes, else the measure of evidence that is still owed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asked(relief, unmeasured)))]
pub(crate) fn asked_step(relief: Option<Relief>, unmeasured: bool) -> Option<Relief> {
    if relief.is_some() || !unmeasured { relief } else { Some(Relief::Measure) }
}
