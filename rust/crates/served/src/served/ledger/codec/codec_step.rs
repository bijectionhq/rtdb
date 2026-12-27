//! The shape of a served record, and the little-endian words in it.
//!
//! `verification/verus/w37_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::bytes::{spec_u64_from_le_bytes, spec_u64_to_le_bytes, spec_u64_to_le_bytes_to_open};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The served log's record format. The first byte of every record.
pub const SERVED_FORMAT: u8 = 2;

const CLAIM: u8 = 0;
const KEPT: u8 = 1;
const REVOKED: u8 = 2;

/// Format, kind, database, segment, then one or two positions.
pub(crate) const HEADER_LEN: usize = 1 + 1 + 16 + 16;
pub(crate) const END_LEN: usize = HEADER_LEN + 8;
const CLAIM_LEN: usize = END_LEN + 8;

/// Which record it is. The kind fixes the length.
#[derive(Clone, Copy)]
pub(crate) enum Shape {
    Claim,
    Kept,
    Revoked,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn id_bytes(id: u128) -> Seq<u8> {
    spec_u64_to_le_bytes(id as u64) + spec_u64_to_le_bytes((id >> 64) as u64)
}

pub open spec fn id_value(bytes: Seq<u8>) -> u128 {
    (spec_u64_from_le_bytes(bytes.subrange(0, 8)) as u128) |
        ((spec_u64_from_le_bytes(bytes.subrange(8, 16)) as u128) << 64)
}

pub(crate) open spec fn kind_of(shape: Shape) -> u8 {
    match shape {
        Shape::Claim => 0,
        Shape::Kept => 1,
        Shape::Revoked => 2,
    }
}

pub(crate) open spec fn length_of(shape: Shape) -> usize {
    if shape is Claim { 50 } else { 42 }
}

pub(crate) open spec fn shape_of(kind: u8, len: int) -> Option<Shape> {
    if kind == 0 && len == 50 { Some(Shape::Claim) }
    else if kind == 1 && len == 42 { Some(Shape::Kept) }
    else if kind == 2 && len == 42 { Some(Shape::Revoked) }
    else { None }
}

}

/// The second byte of a record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind_of(shape)))]
pub(crate) fn kind(shape: Shape) -> u8 {
    match shape {
        Shape::Claim => CLAIM,
        Shape::Kept => KEPT,
        Shape::Revoked => REVOKED,
    }
}

/// How many bytes a record has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length_of(shape)))]
pub(crate) fn length(shape: Shape) -> usize {
    match shape {
        Shape::Claim => CLAIM_LEN,
        Shape::Kept | Shape::Revoked => END_LEN,
    }
}

/// Whether the fields that every record has can be there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 42 <= len))]
pub(crate) fn holds_fields(len: usize) -> bool {
    len >= END_LEN
}

/// Whether a record with this first byte is of the served format.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> format == 2))]
pub(crate) fn is_served(format: u8) -> bool {
    format == SERVED_FORMAT
}

/// The shape of `len` bytes with this kind. A missing or trailing byte leaves none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shape_of(kind, len as int)))]
pub(crate) fn shape(kind: u8, len: usize) -> Option<Shape> {
    match (kind, len) {
        (CLAIM, CLAIM_LEN) => Some(Shape::Claim),
        (KEPT, END_LEN) => Some(Shape::Kept),
        (REVOKED, END_LEN) => Some(Shape::Revoked),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + spec_u64_to_le_bytes(n)
))]
pub(crate) fn put_word(out: &mut Vec<u8>, n: u64) {
    #[cfg(verus_keep_ghost)]
    proof! { spec_u64_to_le_bytes_to_open(n); }
    out.extend_from_slice(&[
        (n & 0xff) as u8,
        ((n >> 8) & 0xff) as u8,
        ((n >> 16) & 0xff) as u8,
        ((n >> 24) & 0xff) as u8,
        ((n >> 32) & 0xff) as u8,
        ((n >> 40) & 0xff) as u8,
        ((n >> 48) & 0xff) as u8,
        ((n >> 56) & 0xff) as u8,
    ]);
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + id_bytes(id)
))]
pub(crate) fn put_id(out: &mut Vec<u8>, id: u128) {
    put_word(out, id as u64);
    put_word(out, (id >> 64) as u64);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() == 8,
    ensures out == spec_u64_from_le_bytes(bytes@),
))]
pub(crate) fn read_word(bytes: &[u8]) -> u64 {
    let mut field = [0; 8];
    field.copy_from_slice(bytes);
    u64::from_le_bytes(field)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() == 16,
    ensures out == id_value(bytes@),
))]
pub(crate) fn read_id(bytes: &[u8]) -> u128 {
    let low = read_word(&bytes[..8]);
    let high = read_word(&bytes[8..]);
    (low as u128) | ((high as u128) << 64)
}
