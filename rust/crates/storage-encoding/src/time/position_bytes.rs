//! The sixteen bytes of an event's position: its transaction, then its ordinal, each most significant byte first.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn position_spec(transaction: i64, ordinal: u64) -> Seq<u8> {
    big_endian::bytes(transaction as u64) + big_endian::bytes(ordinal)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == position_spec(transaction, ordinal)))]
pub fn encode(transaction: i64, ordinal: u64) -> [u8; 16] {
    let t = big_endian::encode(transaction as u64);
    let n = big_endian::encode(ordinal);
    let out = [
        t[0], t[1], t[2], t[3], t[4], t[5], t[6], t[7],
        n[0], n[1], n[2], n[3], n[4], n[5], n[6], n[7],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= position_spec(transaction, ordinal)); }
    out
}

/// The position whose bytes these are. Every sixteen bytes are the bytes of one position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures position_spec(out.0, out.1) == bytes@))]
pub fn decode(bytes: [u8; 16]) -> (i64, u64) {
    let t = (bytes[0] as u64) << 56 | (bytes[1] as u64) << 48 | (bytes[2] as u64) << 40 | (bytes[3] as u64) << 32
        | (bytes[4] as u64) << 24 | (bytes[5] as u64) << 16 | (bytes[6] as u64) << 8 | bytes[7] as u64;
    let n = (bytes[8] as u64) << 56 | (bytes[9] as u64) << 48 | (bytes[10] as u64) << 40 | (bytes[11] as u64) << 32
        | (bytes[12] as u64) << 24 | (bytes[13] as u64) << 16 | (bytes[14] as u64) << 8 | bytes[15] as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((t as i64) as u64 == t) by (bit_vector);
        big_endian::bytes_value(bytes@);
        big_endian::bytes_value(bytes@.skip(8));
        assert(bytes@.skip(8).take(8) =~= bytes@.skip(8));
        assert(bytes@.take(8) + bytes@.skip(8) =~= bytes@);
    }
    (t as i64, n)
}
