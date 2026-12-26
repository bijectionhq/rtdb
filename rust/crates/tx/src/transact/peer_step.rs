//! Digest framing and evidence requirements of a forwarded transaction.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn flag(present: bool) -> u8 {
    if !present { 0 } else { 1 }
}

pub open spec fn presence(byte: u8) -> Option<bool> {
    if byte == 0 { Some(false) } else if byte == 1 { Some(true) } else { None }
}

pub open spec fn width(present: bool) -> usize {
    if !present { 1 } else { 33 }
}

// lean-link: anchored_request = RTDB.Writer.AnchoredReceipts.backsPayload
pub open spec fn backed(tag: bool, admission: bool) -> bool {
    tag ==> admission
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == flag(present),
))]
pub(super) fn marker(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == presence(byte),
))]
pub(super) fn read_marker(byte: u8) -> Option<bool> {
    match byte { 0 => Some(false), 1 => Some(true), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width(present),
))]
pub(super) fn frame_width(present: bool) -> usize {
    if present { 33 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match presence(byte) {
        None => None,
        Some(has) => if available >= width(has) { Some(has) } else { None },
    },
))]
pub(super) fn digest_frame(byte: u8, available: usize) -> Option<bool> {
    match read_marker(byte) {
        None => None,
        Some(has) => if frame_width(has) <= available { Some(has) } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some <==> domain + 33 + canonical <= usize::MAX),
        out matches Some(n) ==> n == domain + 33 + canonical,
))]
pub(super) fn reserve(domain: usize, canonical: usize) -> Option<usize> {
    let width = frame_width(true);
    if domain > usize::MAX - width { return None; }
    let header = domain + width;
    if canonical > usize::MAX - header { None } else { Some(header + canonical) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == bytes@ + seq![flag(digest is Some)] + match digest {
        Some(value) => value@,
        None => Seq::empty(),
    },
))]
pub(super) fn put_digest(bytes: Vec<u8>, digest: Option<[u8; 32]>) -> Vec<u8> {
    let mut framed = bytes;
    let tag = marker(digest.is_some());
    framed.push(tag);
    #[cfg(verus_keep_ghost)]
    proof! { assert(framed@ =~= bytes@ + seq![tag]); }
    if let Some(value) = digest {
        framed.extend_from_slice(value.as_slice());
    }
    framed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == backed(tag, admission),
))]
pub(super) fn evidence_present(tag: bool, admission: bool) -> bool {
    !tag || admission
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (recorded == supplied && (!recorded || equal)),
))]
// lean-link: anchored_request = RTDB.Writer.AnchoredReceipts.sameAdmission
pub(super) fn recorded_matches(recorded: bool, supplied: bool, equal: bool) -> bool {
    if recorded { supplied && equal } else { !supplied }
}
