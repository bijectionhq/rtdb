//! The prefix of the zero buffer used to align an IPC message.
//!
//! Mounted by `verification/verus/w42_a11_steps` and verified in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn prefix(bytes: Seq<u8>, gap: usize) -> Seq<u8> {
    bytes.subrange(0, gap as int)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires gap <= zeros@.len(),
    ensures out@ == prefix(zeros@, gap), out@.len() == gap,
))]
pub(super) fn padding(zeros: &[u8], gap: usize) -> &[u8] {
    let (pad, _rest) = zeros.split_at(gap);
    pad
}
