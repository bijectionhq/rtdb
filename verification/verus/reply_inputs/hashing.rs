//! The specification that stands for `rtdb_storage_encoding::hashing`. An input is its domain and its parts, one after the other.
//!
//! `sha256` is closed, so no proof outside this module can use its definition: what is proved holds for any function of
//! the hashed bytes. That the production type is SHA-256 of these bytes is X-1.

use vstd::prelude::*;

verus! {

pub struct Hashing(Vec<u8>);

pub closed spec fn sha256(bytes: Seq<u8>) -> Seq<u8> { Seq::new(32, |i: int| 0u8) }

pub proof fn sha256_width(bytes: Seq<u8>)
    ensures sha256(bytes).len() == 32,
{
}

impl Hashing {
    pub closed spec fn view(self) -> Seq<u8> { self.0@ }

    pub fn new(domain: &[u8]) -> (out: Self)
        ensures out@ == domain@,
    {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(domain);
        proof { assert(bytes@ =~= domain@); }
        Self(bytes)
    }

    pub fn part(&mut self, part: &[u8])
        ensures final(self)@ == old(self)@ + part@,
    {
        self.0.extend_from_slice(part);
        proof { assert(self@ =~= old(self)@ + part@); }
    }

    pub fn finish(self) -> (out: [u8; 32])
        ensures out@ == sha256(self@),
    {
        let out = [0u8; 32];
        proof { assert(out@ =~= sha256(self@)); }
        out
    }
}

}
