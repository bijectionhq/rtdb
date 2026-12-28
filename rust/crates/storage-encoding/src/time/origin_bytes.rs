//! The thirty-two bytes of an event's origin: its commit, its ordinal there, then the end of the tail that it was first
//! flushed from. Both numbers are most significant byte first.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn origin_spec(commit: Seq<u8>, ordinal: u64, source: u64) -> Seq<u8> {
    commit + big_endian::bytes(ordinal) + big_endian::bytes(source)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == origin_spec(commit@, ordinal, source)))]
pub fn encode(commit: [u8; 16], ordinal: u64, source: u64) -> [u8; 32] {
    let c = commit;
    let n = big_endian::encode(ordinal);
    let s = big_endian::encode(source);
    let out = [
        c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7],
        c[8], c[9], c[10], c[11], c[12], c[13], c[14], c[15],
        n[0], n[1], n[2], n[3], n[4], n[5], n[6], n[7],
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= origin_spec(commit@, ordinal, source)); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == big_endian::value(bytes@.skip(16))))]
pub fn ordinal(bytes: [u8; 32]) -> u64 {
    (bytes[16] as u64) << 56 | (bytes[17] as u64) << 48 | (bytes[18] as u64) << 40 | (bytes[19] as u64) << 32
        | (bytes[20] as u64) << 24 | (bytes[21] as u64) << 16 | (bytes[22] as u64) << 8 | bytes[23] as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == big_endian::value(bytes@.skip(24))))]
pub fn source(bytes: [u8; 32]) -> u64 {
    (bytes[24] as u64) << 56 | (bytes[25] as u64) << 48 | (bytes[26] as u64) << 40 | (bytes[27] as u64) << 32
        | (bytes[28] as u64) << 24 | (bytes[29] as u64) << 16 | (bytes[30] as u64) << 8 | bytes[31] as u64
}
