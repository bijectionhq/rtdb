//! When a renewal has to open a lease first.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::gate_step::Lease;

/// Whether a renewal opens a lease before it reads the slot. Only a stored lease that has not ended needs none. One whose last
/// write has no answer is opened again, because nothing says which lease is stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(lease is Standing)))]
pub(super) fn must_open(lease: Lease) -> bool {
    match lease {
        Lease::Standing => false,
        Lease::Absent | Lease::Ended | Lease::Unanswered => true,
    }
}
