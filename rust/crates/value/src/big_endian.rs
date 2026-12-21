//! Eight-byte, big-endian address words used by retry horizons and cell ranges.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn bytes(n: u64) -> Seq<u8> {
    seq![(n >> 56u64) as u8, (n >> 48u64) as u8, (n >> 40u64) as u8, (n >> 32u64) as u8,
        (n >> 24u64) as u8, (n >> 16u64) as u8, (n >> 8u64) as u8, n as u8]
}

pub open spec fn value(data: Seq<u8>) -> u64 {
    ((data[0] as u64) << 56u64) | ((data[1] as u64) << 48u64)
        | ((data[2] as u64) << 40u64) | ((data[3] as u64) << 32u64)
        | ((data[4] as u64) << 24u64) | ((data[5] as u64) << 16u64)
        | ((data[6] as u64) << 8u64) | data[7] as u64
}

pub proof fn value_bytes(n: u64)
    ensures value(bytes(n)) == n,
{
    assert(((((n >> 56u64) as u8 as u64) << 56u64)
        | (((n >> 48u64) as u8 as u64) << 48u64)
        | (((n >> 40u64) as u8 as u64) << 40u64)
        | (((n >> 32u64) as u8 as u64) << 32u64)
        | (((n >> 24u64) as u8 as u64) << 24u64)
        | (((n >> 16u64) as u8 as u64) << 16u64)
        | (((n >> 8u64) as u8 as u64) << 8u64)
        | (n as u8 as u64)) == n) by (bit_vector);
}

pub proof fn bytes_value(data: Seq<u8>)
    requires data.len() >= 8,
    ensures bytes(value(data)) == data.take(8),
{
    let a = data[0];
    let b = data[1];
    let c = data[2];
    let d = data[3];
    let e = data[4];
    let f = data[5];
    let g = data[6];
    let h = data[7];
    let n = value(data);
    assert((n >> 56u64) as u8 == a
        && (n >> 48u64) as u8 == b
        && (n >> 40u64) as u8 == c
        && (n >> 32u64) as u8 == d
        && (n >> 24u64) as u8 == e
        && (n >> 16u64) as u8 == f
        && (n >> 8u64) as u8 == g
        && n as u8 == h
    ) by (bit_vector) requires n == (((a as u64) << 56u64)
        | ((b as u64) << 48u64) | ((c as u64) << 40u64) | ((d as u64) << 32u64)
        | ((e as u64) << 24u64) | ((f as u64) << 16u64) | ((g as u64) << 8u64) | h as u64);
    assert(bytes(n) =~= data.take(8));
}

} // verus!

/// Encode all 64 bits, most significant byte first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes(n)))]
pub fn encode(n: u64) -> [u8; 8] {
    let encoded = [
        (n >> 56) as u8, (n >> 48) as u8, (n >> 40) as u8, (n >> 32) as u8,
        (n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(encoded@ =~= bytes(n)); };
    encoded
}

/// Decode one word and return the untouched suffix. A short word has no value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> data@.len() >= 8,
        out matches Some((word, rest)) ==> word == value(data@) && rest@ == data@.skip(8)
            && data@ == bytes(word) + rest@,
))]
pub fn split(data: &[u8]) -> Option<(u64, &[u8])> {
    if data.len() < 8 { return None; }
    let n = (data[0] as u64) << 56 | (data[1] as u64) << 48
        | (data[2] as u64) << 40 | (data[3] as u64) << 32
        | (data[4] as u64) << 24 | (data[5] as u64) << 16
        | (data[6] as u64) << 8 | data[7] as u64;
    #[cfg(verus_keep_ghost)]
    proof! { bytes_value(data@); };
    Some((n, &data[8..]))
}
