//! Which heads of a stream settle a hold by themselves, and which of them a capture reads.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The head of a stream, as a hold finds it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadState {
    Open,
    Sealed,
    Ended,
}

/// Whether the head settles its stream without a look at the lease: nobody appends to an ended log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> head is Ended))]
pub(super) fn settles_alone(head: HeadState) -> bool {
    match head {
        HeadState::Ended => true,
        HeadState::Open | HeadState::Sealed => false,
    }
}

/// Whether a settled member still has to be read. An ended one appends nothing that a hold could miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> head is Open || head is Sealed))]
pub(super) fn is_read(head: HeadState) -> bool {
    match head {
        HeadState::Open | HeadState::Sealed => true,
        HeadState::Ended => false,
    }
}
