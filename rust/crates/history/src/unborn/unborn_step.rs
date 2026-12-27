//! The length before each part of an unborn receipt, and where the receipt ends.
//!
//! `verification/verus/w39_c09_steps` mounts this file and `rust/crates/history` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The length that two bytes say, the more significant one first.
pub(super) open spec fn length(high: u8, low: u8) -> int { high * 256 + low }

}

/// The two bytes before a part of `count` bytes. Every part of a receipt has a length that fits them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures count <= 65535 ==> length(out@[0], out@[1]) == count))]
pub(super) fn length_bytes(count: usize) -> [u8; 2] {
    let short = count as u16;
    [(short / 256) as u8, (short % 256) as u8]
}

/// How many bytes the part behind these two has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length(high, low)))]
pub(super) fn length_of(high: u8, low: u8) -> usize {
    high as usize * 256 + low as usize
}

/// Whether a receipt ends where its last part ends. Anything behind that makes it no receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left == 0))]
pub(super) fn is_whole(left: usize) -> bool {
    left == 0
}
