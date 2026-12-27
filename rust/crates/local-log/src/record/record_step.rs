//! The bytes of one record of the log: a salt of 32 bytes, the length of the header in 4, the header and the body.
//!
//! `verification/verus/w32_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct RecordParts<'a> {
    pub(super) salt: &'a [u8],
    pub(super) header: &'a [u8],
    pub(super) body: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

/// The number that four bytes state, the greatest first.
pub open spec fn stated(bytes: Seq<u8>) -> int {
    (bytes[0] as int) * 0x100_0000 + (bytes[1] as int) * 0x1_0000 + (bytes[2] as int) * 0x100 + (bytes[3] as int)
}

pub open spec fn laid(salt: Seq<u8>, length: Seq<u8>, header: Seq<u8>, body: Seq<u8>) -> Seq<u8> {
    salt + length + header + body
}

/// Whether a record is at most `overhead` longer than its body.
pub open spec fn fits(framed: int, body: int, overhead: int) -> bool {
    framed <= body + overhead
}

}

/// The bytes that a record takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if header + body + 36 <= usize::MAX { header + body + 36 } else { usize::MAX as int },
))]
pub(super) fn framed_len(header: usize, body: usize) -> usize {
    if header <= usize::MAX - 36 && body <= usize::MAX - 36 - header { 36 + header + body } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == laid(salt@, length@, header@, body@)))]
pub(super) fn record_bytes(salt: &[u8; 32], length: &[u8; 4], header: &[u8], body: &[u8]) -> Vec<u8> {
    let mut bytes: Vec<u8> = Vec::with_capacity(framed_len(header.len(), body.len()));
    bytes.extend_from_slice(salt.as_slice());
    bytes.extend_from_slice(length.as_slice());
    bytes.extend_from_slice(header);
    bytes.extend_from_slice(body);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= laid(salt@, length@, header@, body@)); }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fits(framed as int, body as int, overhead as int)))]
pub(super) fn frame_fits(framed: usize, body: usize, overhead: usize) -> bool {
    framed <= body || framed - body <= overhead
}

/// The length that a record states for its header.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length@.len() == 4,
    ensures out == stated(length@),
))]
fn header_len(length: &[u8]) -> u32 {
    (length[0] as u32) * 0x100_0000 + (length[1] as u32) * 0x1_0000 + (length[2] as u32) * 0x100 + (length[3] as u32)
}

/// The parts of a record. Nothing where the salt or the length is not whole, or the header would end after the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() >= 36 && stated(bytes@.subrange(32, 36)) <= bytes@.len() - 36,
        out matches Some(parts) ==> parts.salt@.len() == 32 && parts.header@.len() == stated(bytes@.subrange(32, 36))
            && bytes@ == laid(parts.salt@, bytes@.subrange(32, 36), parts.header@, parts.body@),
))]
pub(super) fn record_parts(bytes: &[u8]) -> Option<RecordParts<'_>> {
    if bytes.len() < 36 { return None; }
    let (salt, after_salt) = bytes.split_at(32);
    let (length, after_length) = after_salt.split_at(4);
    #[cfg(verus_keep_ghost)]
    proof! { assert(length@ =~= bytes@.subrange(32, 36)); }
    let end = header_len(length) as usize;
    if end > after_length.len() { return None; }
    let (header, body) = after_length.split_at(end);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= laid(salt@, bytes@.subrange(32, 36), header@, body@)); }
    Some(RecordParts { salt, header, body })
}

/// Whether a header is of the segment that was read, and opens the record. `opened` says whether salt and body give its leaf
/// and its digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == segment && opened))]
pub(super) fn frame_stands(named: u128, segment: u128, opened: bool) -> bool {
    named == segment && opened
}

/// The sequence that a segment goes on from. Only an opening states one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    opening ==> out == sequence,
    !opening ==> out is None,
))]
pub(super) fn opening_sequence(opening: bool, sequence: Option<u64>) -> Option<u64> {
    if opening { sequence } else { None }
}
