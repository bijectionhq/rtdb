//! How a frame between peers is told from a bare protobuf message.
//!
//! `verification/verus/w45_c04_steps` mounts this file and `rust/crates/adapter-services` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The tag that opens the delivery prefix.
pub(super) const PREFIX: u32 = 0x0043_4847;
/// The tag and the three instants of a relay witness.
pub(super) const PREFIX_BYTES: usize = 28;

/// What the delivery prefix adds to a reply. Only a frame that carries a witness has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if carried { 28usize } else { 0usize }))]
pub(super) fn prefix_bytes(carried: bool) -> usize {
    if carried { PREFIX_BYTES } else { 0 }
}

/// Whether what is left of a frame can hold a whole prefix, so that reading one takes no byte that is not there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 28 <= remaining))]
pub(super) fn holds_prefix(remaining: usize) -> bool {
    remaining >= PREFIX_BYTES
}

/// Whether the first four bytes of a frame open a delivery.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tag == 0x0043_4847u32))]
pub(super) fn opens_delivery(tag: u32) -> bool {
    tag == PREFIX
}
