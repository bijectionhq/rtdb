//! The four bytes in front of a peer frame that state its length, the highest one first.
//!
//! `verification/verus/w27_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The length that four bytes state.
pub(super) open spec fn length_of(bytes: Seq<u8>) -> int {
    (bytes[0] * 256 + bytes[1]) * 65536 + (bytes[2] * 256 + bytes[3])
}

}

/// The bytes that state the length of a frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures length_of(out@) == length))]
pub(super) fn length_prefix(length: u32) -> [u8; 4] {
    let high = length / 65536;
    let low = length % 65536;
    [(high / 256) as u8, (high % 256) as u8, (low / 256) as u8, (low % 256) as u8]
}

/// The length that a peer states in front of its frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length_of(prefix@)))]
pub(super) fn stated_length(prefix: [u8; 4]) -> u32 {
    let high = prefix[0] as u32 * 256 + prefix[1] as u32;
    let low = prefix[2] as u32 * 256 + prefix[3] as u32;
    high * 65536 + low
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_length_is_stated_in_network_order_and_read_back() {
    for length in [0, 1, 255, 256, 65_535, 65_536, 0x0102_0304, u32::MAX] {
        assert_eq!(length_prefix(length), length.to_be_bytes());
        assert_eq!(stated_length(length.to_be_bytes()), length);
    }
}
