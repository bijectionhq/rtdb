//! How a record payload is framed, and when a writer of records takes a new keyring.
//!
//! `verification/verus/w18_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the chunks of a payload hold its bytes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Framing {
    /// One chunk: the salt and the plain bytes.
    Plain,
    /// Two chunks: the salt alone, then the length and the compressed bytes.
    Compressed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The salt of 32 bytes and the length of 4 that stand before a compressed block.
pub(crate) open spec fn framed(block: int) -> int { 36 + block }

/// The records that a keyring has sealed, this one included.
pub(crate) open spec fn sealed_with(assigned: u16, most: u16) -> int {
    if assigned >= most { 1 } else { assigned + 1 }
}

}

/// Whether a body is worth a try at compression, and within what a reader takes back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 64 <= length <= most))]
pub(crate) fn compressible(length: usize, most: usize) -> bool {
    64 <= length && length <= most
}

/// The length of a payload whose compressed block has `block` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> framed(block as int) <= usize::MAX,
        out matches Some(length) ==> length == framed(block as int),
))]
pub(crate) fn wire_length(block: usize) -> Option<usize> {
    if block <= usize::MAX - 36 { Some(36 + block) } else { None }
}

/// Whether the block with its length and the budget of one more chunk is shorter than the body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> block + 4 + budget < body))]
pub(crate) fn saves_space(block: usize, budget: usize, body: usize) -> bool {
    block < body && budget < body - block && 4 < body - block - budget
}

/// What a page of `chunks` chunks holds. Any other number names no payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(Framing::Plain) <==> chunks == 1,
        out == Some(Framing::Compressed) <==> chunks == 2,
        out is None <==> chunks != 1 && chunks != 2,
))]
pub(crate) fn framing(chunks: usize) -> Option<Framing> {
    match chunks {
        1 => Some(Framing::Plain),
        2 => Some(Framing::Compressed),
        _ => None,
    }
}

/// The stated length of a compressed body, where it is longer than what is held of it and no longer than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> held < stated <= most,
        out matches Some(length) ==> length == stated,
))]
pub(crate) fn body_length(stated: u32, held: usize, most: usize) -> Option<usize> {
    let length = stated as usize;
    if length > most || length <= held { None } else { Some(length) }
}

/// The length of the salt with a body behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 32 + body <= usize::MAX,
        out matches Some(length) ==> length == 32 + body,
))]
pub(crate) fn salted_length(body: usize) -> Option<usize> {
    if body <= usize::MAX - 32 { Some(32 + body) } else { None }
}

/// Whether the block gave as many bytes as its length states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> written == stated))]
pub(crate) fn is_whole(written: usize, stated: usize) -> bool {
    written == stated
}

/// Whether the keyring has sealed as many records as it may, so that the next one takes a new keyring.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> assigned >= most))]
pub(crate) fn is_spent(assigned: u16, most: u16) -> bool {
    assigned >= most
}

/// The records of the keyring after one more. A new keyring begins with this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sealed_with(assigned, most), out >= 1))]
pub(crate) fn assigned_after(assigned: u16, most: u16) -> u16 {
    if assigned >= most { 1 } else { assigned + 1 }
}

/// Whether a refused seal is tried once more: only the first, and only where the lease of its key ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> attempt == 0 && expired))]
pub(crate) fn seals_again(attempt: usize, expired: bool) -> bool {
    attempt == 0 && expired
}

/// Whether a header names a record of this family: its lineage is ours, and it has one page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ours && pages == 1))]
pub(crate) fn is_record(ours: bool, pages: u32) -> bool {
    ours && pages == 1
}
