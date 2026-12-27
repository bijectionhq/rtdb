//! How large the images and the evidence of a decision may be.
//!
//! `verification/verus/w41_c10_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The codec of the changes counts the bytes of an image in 32 bits and keeps the last count free.
pub(super) open spec fn codes(image: int) -> bool { image < u32::MAX }

/// The bytes that a decision has in front of its change: the length of its evidence and the evidence.
pub(super) open spec fn front(evidence: int) -> Option<usize> {
    if evidence + 8 <= usize::MAX { Some((evidence + 8) as usize) } else { None }
}

}

/// Whether both images of a change can be coded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> codes(previous as int) && codes(current as int)))]
pub(super) fn fits(previous: usize, current: usize) -> bool {
    previous < u32::MAX as usize && current < u32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == front(evidence as int)))]
pub(super) fn front_bytes(evidence: usize) -> Option<usize> {
    if evidence <= usize::MAX - 8 { Some(evidence + 8) } else { None }
}

/// The most bytes that a restored image may have: what the caller allows, as far as the codec can count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    codes(out as int),
    out <= limit,
    codes(limit as int) ==> out == limit,
))]
pub(super) fn most_restored(limit: usize) -> usize {
    if limit < u32::MAX as usize { limit } else { u32::MAX as usize - 1 }
}
