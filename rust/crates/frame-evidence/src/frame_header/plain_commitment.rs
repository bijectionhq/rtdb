//! The commitment to a frame that its writer's seal signs: the digest of the public header, then the record leaf.
//!
//! A reader who holds only the header and the leaf computes the same commitment, so the record can be erased without the
//! signature losing its subject. The layouts are those of Lean `RTDB.Transaction.ReplyHashes`. The Verus area is
//! `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{domain_hash, hash::Digest, hashing::Hashing};

#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use rtdb_storage_encoding::{domain_hash::message_layout, hashing::sha256};
#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, reply_inputs_model))]
verus! {

/// Both digests have 32 bytes, so where the first ends is known.
// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.commitBytes
pub open spec fn commit_layout(domain: Seq<u8>, header: Seq<u8>, leaf: Seq<u8>) -> Seq<u8> {
    domain + (header + leaf)
}

} // verus!

/// The commitment to the frame whose header has the bytes `header`.
#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(out =>
    ensures out@ == sha256(commit_layout(commit_domain@, sha256(message_layout(header_domain@, header@)), leaf@)),
))]
pub(super) fn of(header_domain: &[u8], commit_domain: &[u8], header: &[u8], leaf: &Digest) -> Digest {
    let named = domain_hash::of(header_domain, header);
    let mut input = Hashing::new(commit_domain);
    input.part(&named);
    input.part(leaf);
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(input@ =~= commit_layout(commit_domain@, named@, leaf@)); }
    input.finish()
}
