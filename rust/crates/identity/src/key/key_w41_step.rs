//! Where the key of a process comes from.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/identity` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a process key is made from.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Source {
    /// The entropy of a simulation, so that every signature replays.
    Seeded,
    /// The key generator of the system.
    System,
}

/// `replayed` says that the thread belongs to a deterministic simulation. No other thread takes a seeded key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Seeded <==> replayed, out is System <==> !replayed))]
pub(super) fn source(replayed: bool) -> Source {
    if replayed { Source::Seeded } else { Source::System }
}
