//! The byte string a decision commitment hashes, part by part.
//!
//! A part of variable length follows its length, so no two decisions share a string. Lean
//! `RTDB.Transaction.DecisionEncoding` proves that of the whole encoding from what each call here appends.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian as word;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Framing(Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {
impl Framing {
    pub closed spec fn view(self) -> Seq<u8> { self.0@ }
}

/// Lean `framed`.
pub open spec fn framed(bytes: Seq<u8>) -> Seq<u8> {
    word::bytes(bytes.len() as u64) + bytes
}

/// Whatever follows a framed string, its end is known.
pub proof fn framed_ends(a: Seq<u8>, b: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires a.len() <= u64::MAX, b.len() <= u64::MAX, framed(a) + x == framed(b) + y,
    ensures a == b, x == y,
{
    let left = framed(a) + x;
    let right = framed(b) + y;
    word::value_bytes(a.len() as u64);
    word::value_bytes(b.len() as u64);
    assert(left.take(8) =~= word::bytes(a.len() as u64));
    assert(right.take(8) =~= word::bytes(b.len() as u64));
    assert(a.len() == b.len());
    assert(left.subrange(8, 8 + a.len()) =~= a);
    assert(right.subrange(8, 8 + b.len()) =~= b);
    assert(left.skip(8 + a.len()) =~= x);
    assert(right.skip(8 + b.len()) =~= y);
}
}

impl Framing {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == domain@))]
    pub(super) fn new(domain: &[u8]) -> Self {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(domain);
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= domain@); }
        Self(bytes)
    }

    /// A part whose length the parts before it, or its type, fix.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + part@))]
    pub(super) fn fixed(&mut self, part: &[u8]) {
        self.0.extend_from_slice(part);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + part@); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + seq![tag]))]
    pub(super) fn tag(&mut self, tag: u8) {
        self.0.push(tag);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + seq![tag]); }
    }

    /// The number of items or bytes that follow.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + word::bytes(count as u64)))]
    pub(super) fn count(&mut self, count: usize) {
        self.fixed(&word::encode(count as u64));
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + framed(part@)))]
    pub(super) fn bytes(&mut self, part: &[u8]) {
        self.count(part.len());
        self.fixed(part);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + framed(part@)); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub(super) fn into_bytes(self) -> Vec<u8> { self.0 }
}
