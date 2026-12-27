//! The parts of a stored token key and of a sealed payload: what stands in front, how wide each is and whose identity it has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Each index stays below both lengths, and a prefix is no longer than its bytes.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn begins(bytes: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= bytes.len() && bytes.take(prefix.len() as int) == prefix
}

pub(crate) open spec fn identity(database: [u8; 16], scoped: Option<[u8; 16]>) -> [u8; 16] {
    match scoped { Some(namespace) => namespace, None => database }
}
}

/// Whether wrapped key bytes are there and no longer than a store may hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < length <= most))]
pub(super) fn wrapped_fits(length: usize, most: usize) -> bool {
    length > 0 && length <= most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length <= most))]
pub(super) fn payload_fits(length: usize, most: usize) -> bool {
    length <= most
}

/// What follows `prefix` in `bytes`, if they begin with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> begins(bytes@, prefix@),
        out matches Some(rest) ==> bytes@ == prefix@ + rest@,
))]
pub(super) fn behind<'a>(prefix: &[u8], bytes: &'a [u8]) -> Option<&'a [u8]> {
    if bytes.len() < prefix.len() {
        return None;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= prefix@.len(), prefix@.len() <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == prefix@[i],
        decreases prefix@.len() - at,
    ))]
    while at < prefix.len() {
        if bytes[at] != prefix[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@.take(prefix@.len() as int)[at as int] != prefix@[at as int]); }
            return None;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(prefix@.len() as int) =~= prefix@);
        assert(bytes@ =~= prefix@ + bytes@.skip(prefix@.len() as int));
    }
    Some(&bytes[prefix.len()..])
}

/// The room for two parts at once, so that no plaintext is left behind by a buffer that had to grow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    head + body <= usize::MAX ==> out == head + body,
    head + body > usize::MAX ==> out == head,
))]
pub(super) fn room_for(head: usize, body: usize) -> usize {
    if body <= usize::MAX - head { head + body } else { head }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == head@ + body@))]
pub(super) fn joined(head: &[u8], body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(room_for(head.len(), body.len()));
    bytes.extend_from_slice(head);
    bytes.extend_from_slice(body);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= head@ + body@); }
    bytes
}

/// A stored token key: its format, the generation that wraps it and the wrapped bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == format@ + (generation@ + wrapped@)))]
pub(super) fn enveloped(format: &[u8], generation: &[u8], wrapped: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(room_for(room_for(format.len(), generation.len()), wrapped.len()));
    bytes.extend_from_slice(format);
    bytes.extend_from_slice(generation);
    bytes.extend_from_slice(wrapped);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= format@ + (generation@ + wrapped@)); }
    bytes
}

/// The identity that a page is sealed for: that of the reader's label scope, or the database's own without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == identity(database, scoped)))]
pub(super) fn reading_identity(database: [u8; 16], scoped: Option<[u8; 16]>) -> [u8; 16] {
    match scoped {
        Some(namespace) => namespace,
        None => database,
    }
}

/// The bytes of an export ticket behind a cut of `cut` bytes: a pin and the digest of the manifest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cut <= 1024,
    ensures out == cut + 48,
))]
pub(super) const fn export_width(cut: usize) -> usize {
    cut + 16 + 32
}

/// The bytes of erasure evidence: beside a cut, the deployment, the digest of its name and three words.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cut <= 1024,
    ensures out == cut + 48 + 3 * 8,
))]
pub(super) const fn erasure_width(cut: usize) -> usize {
    export_width(cut) + 24
}

/// The bytes of a page token: beside a cut, its clock, offset and expiry, and three digests.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cut <= 1024,
    ensures out == cut + 3 * 8 + 3 * 32,
))]
pub(super) const fn page_width(cut: usize) -> usize {
    cut + 8 + 8 + 32 + 32 + 32 + 8
}
