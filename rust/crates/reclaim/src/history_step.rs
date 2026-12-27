//! Which floor a refused read reports.
//!
//! `verification/verus/w36_c01_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn greatest(held: Option<u64>, refused: bool, floor: u64) -> Option<u64> {
    if !refused {
        held
    } else {
        match held {
            Some(most) if most >= floor => held,
            _ => Some(floor),
        }
    }
}

}

/// The greatest floor that refused the read, once a table with the floor `floor` was asked and `refused` it or not. `held` is the
/// greatest one before that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == greatest(held, refused, floor),
    refused ==> (out matches Some(most) && most >= floor),
))]
pub(crate) fn greatest_refused(held: Option<u64>, refused: bool, floor: u64) -> Option<u64> {
    if !refused { return held; }
    match held {
        Some(most) if floor <= most => Some(most),
        _ => Some(floor),
    }
}
