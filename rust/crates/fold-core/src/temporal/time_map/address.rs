//! The binary receipt id. The digest is an opaque input. The bare
//! digest names Home, including when a placed anchor is all zeroes.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::id::Place;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn wire(digest: [u8; 16], anchor: Place) -> Seq<u8> {
    match anchor {
        Place::Home => digest@,
        Place::At(place) => digest@ + place@,
    }
}

} // verus!

/// The presence byte precedes exactly the namespace bytes, even for an all-zero namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *namespace {
        None => out.0 == 0 && out.1@ == Seq::<u8>::empty(),
        Some(bytes) => out.0 == 1 && out.1@ == bytes@,
    },
))]
pub(super) fn namespace_frame(namespace: &Option<[u8; 32]>) -> (u8, &[u8]) {
    match namespace {
        None => {
            let empty: &[u8] = &[];
            #[cfg(verus_keep_ghost)]
            proof! { assert(empty@ =~= Seq::<u8>::empty()); }
            (0, empty)
        }
        Some(bytes) => (1, bytes.as_slice()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == wire(digest, anchor),
))]
pub(super) fn encode(digest: [u8; 16], anchor: Place) -> Vec<u8> {
    let mut id = Vec::with_capacity(if anchor.is_home() { 16 } else { 20 });
    id.extend_from_slice(&digest);
    if let Place::At(place) = anchor {
        id.extend_from_slice(&place);
    }
    id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|anchor: Place| out == Some(anchor) <==> id@ == #[trigger] wire(digest, anchor),
))]
pub(super) fn decode(digest: [u8; 16], id: &[u8]) -> Option<Place> {
    if id.len() != 16 && id.len() != 20 {
        return None;
    }
    let (prefix, suffix) = id.split_at(16);
    if prefix != digest.as_slice() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(prefix@ != digest@); }
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@ =~= digest@); }
    if suffix.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(id@ =~= digest@); }
        return Some(Place::Home);
    }
    let place = [suffix[0], suffix[1], suffix[2], suffix[3]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(id@ =~= digest@ + place@);
        assert forall|anchor: Place| id@ == #[trigger] wire(digest, anchor)
            implies anchor == Place::At(place) by {
            if let Place::At(other) = anchor {
                assert(other =~= place);
            }
        }
    }
    Some(Place::At(place))
}
