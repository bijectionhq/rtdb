//! The opening occupies exactly the declared prefix of the bytes after the record tag and length.
//!
//! `verification/verus/stored_frame` mounts this file and `rust/crates/frame-evidence` verifies it in place.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> length <= body@.len(),
    out matches Some(parts) ==> parts.0@ == body@.take(length as int)
        && parts.1@ == body@.skip(length as int),
))]
pub(super) fn split_opening(body: &[u8], length: usize) -> Option<(&[u8], &[u8])> {
    if length > body.len() { return None; }
    let (opening, ciphertext) = body.split_at(length);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(opening@ =~= body@.take(length as int));
        assert(ciphertext@ =~= body@.skip(length as int));
    }
    Some((opening, ciphertext))
}

/// An idle frame carries the evidence of its time and is bounded by the whole record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    genesis ==> out == genesis_limit,
    !genesis && idle ==> out == usize::MAX,
    !genesis && !idle ==> out == continuing_limit,
))]
pub(super) fn overhead_limit(genesis: bool, idle: bool, genesis_limit: usize, continuing_limit: usize) -> usize {
    if genesis { genesis_limit } else if idle { usize::MAX } else { continuing_limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> canonical && prefix + opening <= limit && opening <= u32::MAX,
    out matches Some(length) ==> length as int == opening as int,
))]
pub(super) fn opening_length(canonical: bool, prefix: usize, opening: usize, limit: usize) -> Option<u32> {
    if canonical && prefix <= limit && opening <= limit - prefix && opening <= u32::MAX as usize {
        Some(opening as u32)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == tag@ + length@ + opening@ + ciphertext@,
))]
pub(super) fn record_bytes(tag: &[u8; 12], length: &[u8; 4], opening: &[u8], ciphertext: &[u8]) -> Vec<u8> {
    let capacity = (tag.len() + length.len()).saturating_add(opening.len()).saturating_add(ciphertext.len());
    let mut bytes = Vec::with_capacity(capacity);
    bytes.extend_from_slice(tag.as_slice());
    bytes.extend_from_slice(length.as_slice());
    bytes.extend_from_slice(opening);
    bytes.extend_from_slice(ciphertext);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= tag@ + length@ + opening@ + ciphertext@); }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> format_matches && header <= available,
))]
pub(super) fn frame_header_fits(available: usize, header: usize, format_matches: bool) -> bool {
    available >= header && format_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == format@ + database@ + at@ + version@ + epoch@ + body@,
))]
pub(super) fn frame_bytes(
    format: &[u8], database: &[u8; 16], at: &[u8; 8], version: &[u8; 8], epoch: &[u8; 8], body: &[u8],
) -> Vec<u8> {
    let capacity = format.len().saturating_add(16 + 8 + 8 + 8).saturating_add(body.len());
    let mut frame = Vec::with_capacity(capacity);
    frame.extend_from_slice(format);
    frame.extend_from_slice(database.as_slice());
    frame.extend_from_slice(at.as_slice());
    frame.extend_from_slice(version.as_slice());
    frame.extend_from_slice(epoch.as_slice());
    frame.extend_from_slice(body);
    #[cfg(verus_keep_ghost)]
    proof! { assert(frame@ =~= format@ + database@ + at@ + version@ + epoch@ + body@); }
    frame
}
