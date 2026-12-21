//! An opened record carries the length of the retained record. The
//! plaintext length may differ after compression or encryption.

#![allow(unexpected_cfgs)]

use super::record_frame;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const OPENED: &[u8; 12] = &[b'R', b'T', b'D', b'B', b'-', b'O', b'P', b'E', b'N', b'E', b'D', 3];

/// The keeper charges at least one byte even for an empty payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0, out == if payload_len == 0 { 1 } else { payload_len as u64 },
))]
pub fn retained_charge(payload_len: usize) -> u64 {
    if payload_len == 0 { 1 } else { payload_len as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (stored <= u32::MAX),
    out matches Some(prefix) ==> prefix@ == OPENED@ + record_frame::word(stored as u32),
))]
pub(super) fn prefix(stored: usize) -> Option<[u8; 16]> {
    if stored > u32::MAX as usize { return None; }
    let mut bytes = [0u8; 16];
    bytes[..12].copy_from_slice(OPENED);
    bytes[12..].copy_from_slice(&record_frame::length(stored as u32));
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= OPENED@ + record_frame::word(stored as u32)); }
    Some(bytes)
}

/// This check covers the stored length and marker. The returned tail
/// still has to decode as a valid opening and body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (bytes@.len() >= 16 && bytes@.take(12) == OPENED@),
    out matches Some((charge, tail)) ==> {
        let n = record_frame::number(bytes@.subrange(12, 16));
        &&& charge > 0
        &&& charge == if n == 0 { 1 } else { n as u64 }
        &&& tail@ == bytes@.skip(16)
        &&& bytes@ == OPENED@ + record_frame::word(n) + tail@
    },
))]
pub(super) fn opened(bytes: &[u8]) -> Option<(u64, &[u8])> {
    if bytes.len() < 16 || !bytes.starts_with(OPENED) { return None; }
    let (n, tail) = record_frame::split_length(&bytes[12..])?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(12) =~= OPENED@);
        assert(bytes@.skip(12).take(4) =~= bytes@.subrange(12, 16));
        record_frame::word_number(bytes@.skip(12));
        record_frame::number_word(n);
        assert(tail@ =~= bytes@.skip(16));
        assert(bytes@ =~= OPENED@ + record_frame::word(n) + tail@);
    }
    Some((retained_charge(n as usize), tail))
}
