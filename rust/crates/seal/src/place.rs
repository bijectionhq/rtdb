//! The place that a thing is sealed for, as the bytes that its seal authenticates.
//!
//! Each part follows its length, so two places with one encoding have the same parts. A chunk of a frame adds the frame's
//! header, whether the chunk is its last, and the kind of key.
//!
//! The Verus area is `sealed_place`.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use {rtdb_value::framing::{count_word, framed_layout}, vstd::prelude::*};

/// The parts of a place, encoded.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub(crate) struct Place {
    encoded: Vec<u8>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the parts of a place are encoded as.
#[verifier::opaque]
pub open spec fn place(parts: Seq<Seq<u8>>) -> Seq<u8>
    decreases parts.len()
{
    if parts.len() == 0 { Seq::empty() } else { framed_layout(parts[0]) + place(parts.drop_first()) }
}

pub open spec fn last_mark(last: bool) -> Seq<u8> { if last { seq![1u8] } else { seq![0u8] } }

/// What the seal of a chunk authenticates.
pub open spec fn chunk(header: Seq<u8>, last: bool, kind: Seq<u8>, binding: Seq<u8>) -> Seq<u8> {
    header + (last_mark(last) + (framed_layout(kind) + binding))
}

impl Place {
    pub closed spec fn view(self) -> Seq<u8> { self.encoded@ }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Place {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == framed_layout(purpose@)))]
    pub(crate) fn of(purpose: &[u8]) -> Self {
        let mut place = Self { encoded: Vec::with_capacity(purpose.len().saturating_add(8)) };
        #[cfg(verus_keep_ghost)]
        proof! { assert(place@ =~= Seq::<u8>::empty()); }
        place.push(purpose);
        #[cfg(verus_keep_ghost)]
        proof! { assert(place@ =~= framed_layout(purpose@)); }
        place
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + framed_layout(part@)))]
    pub(crate) fn push(&mut self, part: &[u8]) {
        let length = part.len() as u64;
        self.encoded.extend_from_slice(&big_endian::encode(length));
        self.encoded.extend_from_slice(part);
        #[cfg(verus_keep_ghost)]
        proof! {
            count_word(length);
            assert(self@ =~= old(self)@ + framed_layout(part@));
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub(crate) fn as_bytes(&self) -> &[u8] { self.encoded.as_slice() }
}

/// What the seal of one chunk authenticates, under a key of `kind`, in the frame whose header has the digest `header`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == chunk(header@, last, kind@, binding@)))]
pub(crate) fn chunk_place(header: &[u8; 32], last: bool, kind: &[u8], binding: &[u8]) -> Vec<u8> {
    let capacity = kind.len().saturating_add(binding.len()).saturating_add(32 + 1 + 8);
    let mut place = Place { encoded: Vec::with_capacity(capacity) };
    place.encoded.extend_from_slice(header);
    place.encoded.push(if last { 1 } else { 0 });
    #[cfg(verus_keep_ghost)]
    proof! { assert(place@ =~= header@ + last_mark(last)); }
    place.push(kind);
    place.encoded.extend_from_slice(binding);
    #[cfg(verus_keep_ghost)]
    proof! { assert(place@ =~= chunk(header@, last, kind@, binding@)); }
    place.encoded
}
