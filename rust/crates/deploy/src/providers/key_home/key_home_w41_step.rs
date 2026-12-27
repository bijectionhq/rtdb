//! The two key homes of a storage domain.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/deploy` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose keys a home holds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Holder {
    /// The storage domain, which is RTDB's own home.
    Domain,
    /// The log of the storage domain.
    Log,
}

/// Whether a local home lies in a directory of its own below the one that the deployment names. The two share that one, so
/// one of them has to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(holder is Domain)))]
pub(crate) fn lies_below(holder: Holder) -> bool {
    match holder {
        Holder::Domain => false,
        Holder::Log => true,
    }
}
