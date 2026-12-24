//! An opened record carries the length of the retained record. The
//! plaintext length may differ after compression or encryption.

#![allow(unexpected_cfgs)]

use super::record_frame;
#[cfg(verus_keep_ghost)]
use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const OPENED: &[u8; 12] = &[b'R', b'T', b'D', b'B', b'-', b'O', b'P', b'E', b'N', b'E', b'D', 3];

#[cfg(verus_keep_ghost)]
verus! {
    /// The charge of a stored record of `len` bytes (Lean `Writer.RecordCharge.retained`; link area `record_charge`).
    // lean-link: record_charge = RTDB.Writer.RecordCharge.retained
    pub open spec fn retained(len: nat) -> nat { if len == 0 { 1 } else { len } }
}

/// The keeper charges at least one byte even for an empty payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0, out == retained(payload_len as nat),
))]
pub fn retained_charge(payload_len: usize) -> u64 {
    if payload_len == 0 { 1 } else { payload_len as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (stored <= u32::MAX),
    out matches Some(prefix) ==> prefix@ == OPENED@ + big_endian::bytes32(stored as u32),
))]
pub(super) fn prefix(stored: usize) -> Option<[u8; 16]> {
    if stored > u32::MAX as usize { return None; }
    let mut bytes = [0u8; 16];
    bytes[..12].copy_from_slice(OPENED);
    bytes[12..].copy_from_slice(&record_frame::length(stored as u32));
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= OPENED@ + big_endian::bytes32(stored as u32)); }
    Some(bytes)
}

/// This check covers the stored length and marker. The returned tail
/// still has to decode as a valid opening and body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (bytes@.len() >= 16 && bytes@.take(12) == OPENED@),
    out matches Some((charge, tail)) ==> {
        let n = big_endian::value32(bytes@.subrange(12, 16));
        &&& charge > 0
        &&& charge == if n == 0 { 1 } else { n as u64 }
        &&& tail@ == bytes@.skip(16)
        &&& bytes@ == OPENED@ + big_endian::bytes32(n) + tail@
    },
))]
pub(super) fn opened(bytes: &[u8]) -> Option<(u64, &[u8])> {
    if bytes.len() < 16 || !bytes.starts_with(OPENED) { return None; }
    let (n, tail) = record_frame::split_length(&bytes[12..])?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(12) =~= OPENED@);
        assert(bytes@.skip(12).take(4) =~= bytes@.subrange(12, 16));
        big_endian::bytes_value32(bytes@.skip(12));
        big_endian::value_bytes32(n);
        assert(tail@ =~= bytes@.skip(16));
        assert(bytes@ =~= OPENED@ + big_endian::bytes32(n) + tail@);
    }
    Some((retained_charge(n as usize), tail))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const RECORD: &[u8; 12] = &[b'R', b'T', b'D', b'B', b'-', b'R', b'E', b'C', b'O', b'R', b'D', 3];

/// Both the retained and opened forms put the encoded opening before
/// the payload. Enforce the header budget before any allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (opening@.len() <= u32::MAX &&
        mark@.len() + 4 + opening@.len() <= overhead_limit &&
        mark@.len() + 4 + opening@.len() + payload@.len() <= isize::MAX),
    out matches Some(bytes) ==> bytes@ == mark@ +
        big_endian::bytes32(opening@.len() as u32) + opening@ + payload@,
))]
pub(super) fn pack(
    mark: &[u8], opening: &[u8], payload: &[u8], overhead_limit: usize,
) -> Option<Vec<u8>> {
    if opening.len() > u32::MAX as usize { return None; }
    let overhead = mark.len().checked_add(4)?.checked_add(opening.len())?;
    if overhead > overhead_limit { return None; }
    let size = overhead.checked_add(payload.len())?;
    if size > isize::MAX as usize { return None; }
    let mut bytes = Vec::with_capacity(size);
    bytes.extend_from_slice(mark);
    bytes.extend_from_slice(&record_frame::length(opening.len() as u32));
    bytes.extend_from_slice(opening);
    bytes.extend_from_slice(payload);
    Some(bytes)
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn well_framed(rest: Seq<u8>) -> bool {
        rest.len() >= 4 && 4 + big_endian::value32(rest) <= rest.len()
    }

    pub(super) open spec fn parts(rest: Seq<u8>, opening: Seq<u8>, payload: Seq<u8>) -> bool {
        &&& opening.len() == big_endian::value32(rest)
        &&& rest == big_endian::bytes32(opening.len() as u32) + opening + payload
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == well_framed(bytes@),
    out matches Some((opening, payload)) ==> parts(bytes@, opening@, payload@),
))]
fn split(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = record_frame::split_length(bytes)?;
    let n = length as usize;
    if n > rest.len() { return None; }
    let opening = &rest[..n];
    let payload = &rest[n..];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= opening@ + payload@);
        assert(bytes@ =~= big_endian::bytes32(length) + opening@ + payload@);
    }
    Some((opening, payload))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (bytes@.len() >= 12 && bytes@.take(12) == RECORD@ && well_framed(bytes@.skip(12))),
    out matches Some((opening, payload)) ==> parts(bytes@.skip(12), opening@, payload@),
))]
pub(super) fn stored(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    if bytes.len() < 12 || !bytes.starts_with(RECORD) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(12) =~= RECORD@); }
    split(&bytes[12..])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (bytes@.len() >= 16 && bytes@.take(12) == OPENED@ && well_framed(bytes@.skip(16))),
    out matches Some((held, opening, payload)) ==> {
        let n = big_endian::value32(bytes@.subrange(12, 16));
        &&& held == if n == 0 { 1 } else { n as u64 }
        &&& held > 0
        &&& parts(bytes@.skip(16), opening@, payload@)
    },
))]
pub(super) fn accepted(bytes: &[u8]) -> Option<(u64, &[u8], &[u8])> {
    let (held, rest) = opened(bytes)?;
    let (opening, payload) = split(rest)?;
    Some((held, opening, payload))
}

/// A single opening supplies both records. The larger opened header must
/// fit first, and the original size must be representable before allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (
        20 + opening@.len() <= overhead_limit &&
        16 + opening@.len() + sealed@.len() <= u32::MAX &&
        16 + opening@.len() + sealed@.len() <= isize::MAX &&
        20 + opening@.len() + plain@.len() <= isize::MAX
    ),
    out matches Some((stored, opened)) ==> {
        let fields = big_endian::bytes32(opening@.len() as u32) + opening@;
        &&& stored@ == RECORD@ + fields + sealed@
        &&& opened@ == OPENED@ + big_endian::bytes32(stored@.len() as u32) + fields + plain@
    },
))]
pub(super) fn pair(
    opening: &[u8], sealed: &[u8], plain: &[u8], overhead_limit: usize,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let n = RECORD.len().checked_add(4)?.checked_add(opening.len())?.checked_add(sealed.len())?;
    if n > isize::MAX as usize { return None; }
    let tag = prefix(n)?;
    let opened = pack(&tag, opening, plain, overhead_limit)?;
    let stored = pack(RECORD, opening, sealed, overhead_limit)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        let fields = big_endian::bytes32(opening@.len() as u32) + opening@;
        assert(stored@ =~= RECORD@ + fields + sealed@);
        assert(opened@ =~= OPENED@ + big_endian::bytes32(stored@.len() as u32) + fields + plain@);
    };
    Some((stored, opened))
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn retains(record: Seq<u8>, opening: Seq<u8>) -> bool {
        let rest = record.skip(12);
        &&& record.len() >= 12
        &&& record.take(12) == RECORD@
        &&& well_framed(rest)
        &&& opening == rest.subrange(4, 4 + big_endian::value32(rest) as int)
    }
}

/// Readback only accepts the same encoded opening. The payload still
/// needs its independent commitment check before delivery.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (retains(record@, opening@) && record@.len() <= u32::MAX &&
        20 + opening@.len() <= budget && 20 + opening@.len() + plain@.len() <= isize::MAX),
    out matches Some(delivery) ==> delivery@ ==
        OPENED@ + big_endian::bytes32(record@.len() as u32) +
        big_endian::bytes32(opening@.len() as u32) + opening@ + plain@,
))]
pub(super) fn reopen(
    record: &[u8], opening: &[u8], plain: &[u8], budget: usize,
) -> Option<Vec<u8>> {
    let (saved, _) = stored(record)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        let rest = record@.skip(12);
        assert(saved@ =~= rest.subrange(4, 4 + big_endian::value32(rest) as int));
    }
    if saved != opening { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(saved@ =~= opening@); }
    let tag = prefix(record.len())?;
    pack(&tag, opening, plain, budget)
}
