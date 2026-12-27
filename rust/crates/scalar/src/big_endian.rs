//! Big-endian words of eight and of four bytes, and where one ends in front of other bytes.
//!
//! No statement here has a quantifier, so none has a trigger: a proof names the lemma where it needs it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes as a number, the first highest.
pub open spec fn number(bytes: Seq<u8>) -> int
    decreases bytes.len(),
{
    if bytes.len() == 0 { 0 } else { 256 * number(bytes.drop_last()) + bytes.last() as int }
}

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

/// Four bytes, the most significant first.
pub open spec fn bytes32(n: u32) -> Seq<u8> {
    seq![(n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8]
}

/// The number that the first four bytes give.
pub open spec fn value32(data: Seq<u8>) -> u32 {
    ((data[0] as u32) << 24u32) | ((data[1] as u32) << 16u32) | ((data[2] as u32) << 8u32) | data[3] as u32
}

pub proof fn value_bytes32(n: u32)
    ensures value32(bytes32(n)) == n,
{
    assert(((((n >> 24u32) as u8 as u32) << 24u32)
        | (((n >> 16u32) as u8 as u32) << 16u32)
        | (((n >> 8u32) as u8 as u32) << 8u32)
        | (n as u8 as u32)) == n) by (bit_vector);
}

pub proof fn bytes_value32(data: Seq<u8>)
    requires data.len() >= 4,
    ensures bytes32(value32(data)) == data.take(4),
{
    let a = data[0];
    let b = data[1];
    let c = data[2];
    let d = data[3];
    let n = value32(data);
    assert((n >> 24u32) as u8 == a && (n >> 16u32) as u8 == b
        && (n >> 8u32) as u8 == c && n as u8 == d)
        by (bit_vector) requires n == (((a as u32) << 24u32)
            | ((b as u32) << 16u32) | ((c as u32) << 8u32) | d as u32);
    assert(bytes32(n) =~= data.take(4));
}

/// Equal strings whose heads have one length have one head and one rest.
pub proof fn heads(a: Seq<u8>, b: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires a + x == b + y, a.len() == b.len(),
    ensures a == b, x == y,
{
    assert(a =~= (a + x).take(a.len() as int));
    assert(b =~= (b + y).take(b.len() as int));
    assert(x =~= (a + x).skip(a.len() as int));
    assert(y =~= (b + y).skip(b.len() as int));
}

/// Whatever follows a word, its end is known.
pub proof fn ends(a: u64, b: u64, x: Seq<u8>, y: Seq<u8>)
    requires bytes(a) + x == bytes(b) + y,
    ensures a == b, x == y,
{
    heads(bytes(a), bytes(b), x, y);
    value_bytes(a);
    value_bytes(b);
}

}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {

pub assume_specification[ <u128>::from_be_bytes ](bytes: [u8; 16]) -> (n: u128)
    ensures
        n == number(bytes@),
        n == vstd::bytes::spec_u128_from_le_bytes(bytes@.reverse()),
;

}

#[cfg(verus_keep_ghost)]
verus! {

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

/// Encode all 32 bits, most significant byte first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes32(n)))]
pub fn encode32(n: u32) -> [u8; 4] {
    let encoded = [(n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8];
    #[cfg(verus_keep_ghost)]
    proof! { assert(encoded@ =~= bytes32(n)); };
    encoded
}

/// The number that four bytes spell, the most significant first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == value32(data@)))]
pub fn word32(data: [u8; 4]) -> u32 {
    (data[0] as u32) << 24 | (data[1] as u32) << 16 | (data[2] as u32) << 8 | data[3] as u32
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
