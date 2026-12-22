//! The decision every stored-object decoder ends with: stored bytes name a value only when they are exactly the encoding
//! of the value they decode to.
//! A parser alone may read a value from a prefix of its input, take map keys in any order or accept a longer form of a
//! number, so without it several byte strings would decode to one value. With it, the decoder accepts exactly the
//! encodings (`RTDB.Recovery.CanonicalPages.checked_iff`, given only that the codec decodes what it encodes), whatever
//! the parser tolerates. Catalog pages, root objects, cold manifests, unit sets, unit segment indexes, publication
//! file descriptors, transaction and time basis tokens and dedicated turn edits end here.
//!
//! [`decodes_to`] is the encoder's half. A writer that publishes bytes no later check can repair, as a log frame is, asks
//! it before they leave: what it wrote decodes to what it meant. A reader then opens that value by the same decoder, and
//! nothing about the codec library is assumed. `verification/verus/codec` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `stored` is exactly `encoded`, the encoding of the value `stored` decoded to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stored@ == encoded@)))]
pub fn is_encoding(stored: &[u8], encoded: &[u8]) -> bool {
    if stored.len() != encoded.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(stored@.len() != encoded@.len()); }
        return false;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            stored@.len() == encoded@.len(), at <= stored@.len(),
            forall|k: int| 0 <= k < at ==> stored@[k] == encoded@[k],
        decreases stored@.len() - at,
    ))]
    while at < stored.len() {
        if stored[at] != encoded[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(stored@[at as int] != encoded@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(stored@ =~= encoded@); }
    true
}

#[cfg(verus_keep_ghost)]
verus! {
    pub type DecoderModel<T> = spec_fn(Seq<u8>) -> Option<T>;
}

/// Whether `encoded` decodes to `value`, by the decoder its readers use.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(model): Ghost<DecoderModel<T>>
    requires
        forall|bytes: &[u8]| #[trigger] decode.requires((bytes,)),
        forall|bytes: &[u8], read: Option<T>| #[trigger] decode.ensures((bytes,), read) ==> read == model(bytes@),
        forall|a: &T, b: &T| #[trigger] same.requires((a, b)),
        forall|a: &T, b: &T, equal: bool| #[trigger] same.ensures((a, b), equal) ==> (equal ==> *a == *b),
    ensures out ==> model(encoded@) == Some(*value),
))]
pub fn decodes_to<T, Decode: Fn(&[u8]) -> Option<T>, Same: Fn(&T, &T) -> bool>(
    value: &T, encoded: &[u8], decode: Decode, same: Same,
) -> bool {
    match decode(encoded) {
        Some(read) => same(&read, value),
        None => false,
    }
}
