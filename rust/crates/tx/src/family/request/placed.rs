//! Where an anchored request keeps its place: the tag, the place's four bytes, then the request's encoding.
//!
//! `verification/verus/anchored_request` mounts this file; the link area `anchored_request` proves `layout` and `split`
//! equal to Lean `RTDB.Writer.AnchoredReceipts.canonical` and `splitAnchor`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An anchored request's bytes.
// lean-link: anchored_request = RTDB.Writer.AnchoredReceipts.canonical
pub open spec fn layout(tag: Seq<u8>, place: Seq<u8>, payload: Seq<u8>) -> Seq<u8> {
    (tag + place) + payload
}

/// `bytes` begins with the whole tag and holds a place after it.
// lean-link: anchored_request
pub open spec fn anchored(tag: Seq<u8>, bytes: Seq<u8>) -> bool {
    tag.len() + 4 <= bytes.len() && bytes.subrange(0, tag.len() as int) == tag
}

/// The place and the encoding after it, or `None` for a request at Home, whose bytes are its encoding.
// lean-link: anchored_request = RTDB.Writer.AnchoredReceipts.splitAnchor
pub open spec fn split(tag: Seq<u8>, bytes: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    if anchored(tag, bytes) {
        Some((
            bytes.subrange(tag.len() as int, (tag.len() + 4) as int),
            bytes.subrange((tag.len() + 4) as int, bytes.len() as int),
        ))
    } else {
        None
    }
}

} // verus!

/// `payload` behind `tag` and `place`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tag@.len() + 4 + payload@.len() <= usize::MAX,
    ensures out@ == layout(tag@, place@, payload@),
))]
pub(super) fn bind(tag: &[u8], place: [u8; 4], payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(tag.len() + 4 + payload.len());
    bytes.extend_from_slice(tag);
    bytes.extend_from_slice(&place);
    bytes.extend_from_slice(payload);
    bytes
}

/// The place after `tag` and what follows it, or `None` where `bytes` does not begin with `tag` and a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> split(tag@, bytes@) is None,
        out matches Some(found) ==> split(tag@, bytes@) == Some((found.0@, found.1@)),
))]
pub(super) fn split_place<'a>(tag: &[u8], bytes: &'a [u8]) -> Option<([u8; 4], &'a [u8])> {
    if bytes.len() < tag.len() || bytes.len() - tag.len() < 4 {
        return None;
    }
    let (prefix, rest) = bytes.split_at(tag.len());
    if prefix != tag {
        #[cfg(verus_keep_ghost)]
        proof! { assert(prefix@ != tag@); }
        return None;
    }
    let (named, payload) = rest.split_at(4);
    let place = [named[0], named[1], named[2], named[3]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(prefix@ =~= tag@);
        assert(place@ =~= bytes@.subrange(tag@.len() as int, (tag@.len() + 4) as int));
        assert(payload@ =~= bytes@.subrange((tag@.len() + 4) as int, bytes@.len() as int));
    }
    Some((place, payload))
}
