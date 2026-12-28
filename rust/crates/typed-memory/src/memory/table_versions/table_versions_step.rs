//! The cut whose table versions answer an expectation.
//! Mounted by `verification/verus/w27_c06_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cut whose versions answer: the one asked for, or else the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match asked { Some(version) => version, None => head },
))]
pub(super) fn checked_version(asked: Option<u64>, head: u64) -> u64 {
    match asked {
        Some(version) => version,
        None => head,
    }
}
