//! RFC 4122 layout shared by injected and thread-local entropy draws.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@[6] == (input@[6] & 0x0fu8) | 0x40u8,
    out@[8] == (input@[8] & 0x3fu8) | 0x80u8,
    forall|i: int| 0 <= i < 16 && i != 6 && i != 8 ==> #[trigger] out@[i] == input@[i],
))]
pub(super) fn uuid_v4(input: [u8; 16]) -> [u8; 16] {
    let mut bytes = input;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}
