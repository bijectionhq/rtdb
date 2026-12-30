//! The key under which a principal's request leaves its receipt.
//!
//! The receipt of one retry key is one per principal, and lives as long as that key names. So the derived key keeps the
//! first bytes of the original, which say its class and horizon, and hashes the principal with the whole original after
//! them. The layouts are those of Lean `RTDB.Transaction.ReplyHashes`. The Verus area is `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{hash::Digest, hashing::Hashing};
use super::ledger::{Invalid, RetryIdentity, receipt_from_digest};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_storage_encoding::hashing::sha256;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::ledger::{deadline, nonzero};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The hashed input. A principal has 32 bytes, so where it ends is known.
// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.receiptBytes
pub open spec fn receipt_layout(domain: Seq<u8>, principal: Seq<u8>, key: Seq<u8>) -> Seq<u8> {
    domain + (principal + (seq![0u8] + key))
}

/// What a derived key keeps of the original: the tagged horizon of a bounded key, the tag of a perpetual one.
// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.lead
pub open spec fn lead(key: Seq<u8>) -> Seq<u8> {
    if key.len() >= 8 && key[0] >= 128u8 { key.take(8) } else { seq![0u8] }
}

} // verus!

/// The receipt preimage in hash order, borrowing the variable-length fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == domain@, out.1@ == principal@, out.2 == 0, out.3@ == key.wire(),
    out.0@ + (out.1@ + (seq![out.2] + out.3@)) == receipt_layout(domain@, principal@, key.wire()),
))]
fn hash_parts<'a>(
    key: &'a RetryIdentity, domain: &'a [u8], principal: &'a Digest,
) -> (&'a [u8], &'a Digest, u8, &'a [u8]) {
    (domain, principal, 0u8, key.as_bytes())
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires key.valid(),
    ensures
        out is Ok <==> nonzero(sha256(receipt_layout(domain@, principal@, key.wire()))),
        out matches Ok(receipt) ==> receipt.valid() && deadline(receipt.wire()) == deadline(key.wire())
            && receipt.wire() == lead(key.wire()) + sha256(receipt_layout(domain@, principal@, key.wire())),
))]
pub(super) fn derived(key: &RetryIdentity, domain: &[u8], principal: &Digest) -> Result<RetryIdentity, Invalid> {
    let (prefix, owner, separator, word) = hash_parts(key, domain, principal);
    let mut input = Hashing::new(prefix);
    input.part(owner);
    input.part(&[separator]);
    input.part(word);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(input@ =~= receipt_layout(domain@, principal@, key.wire()));
    }
    let digest = input.finish();
    receipt_from_digest(key, &digest)
}
