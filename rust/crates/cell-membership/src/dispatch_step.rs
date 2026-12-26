//! When the time of a dispatch is over.
//!
//! `verification/verus/w24_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The cutoff itself is no time to begin or to end at.
pub(super) open spec fn over(now: Ordering) -> bool { now != Ordering::Less }
}

/// Whether the budget is spent, by how the present tick compares with the cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> over(now)))]
pub(super) fn is_spent(now: Ordering) -> bool {
    match now {
        Ordering::Less => false,
        Ordering::Equal | Ordering::Greater => true,
    }
}
