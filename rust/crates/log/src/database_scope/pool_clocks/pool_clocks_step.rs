//! The clock rate that covers every pool which one process has met.
//!
//! `verification/verus/w37_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn widest(held: u32, other: u32) -> u32 {
    if other > held { other } else { held }
}

}

/// The rate that covers both. It is one of the two, so no estimate gets wider than a pool asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == widest(held, other),
        out >= held,
        out >= other,
))]
pub(super) fn wider(held: u32, other: u32) -> u32 {
    if held >= other { held } else { other }
}
