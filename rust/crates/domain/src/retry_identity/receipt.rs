//! The key under which a principal's request leaves its receipt.
//!
//! The receipt of one retry key is one per principal, and lives as long as that key names. So the derived key keeps the
//! first bytes of the original, which say its class and horizon, and hashes the principal with the whole original after
//! them. The layouts are those of Lean `RTDB.Transaction.ReplyHashes`. The Verus area is `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{hash::Digest, hashing::Hashing};
use super::{ledger::{Invalid, RetryIdentity, receipt_from_digest}, receipt};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_storage_encoding::hashing::sha256;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::checked::INVALID_RETRY_IDENTITY;
#[cfg(verus_keep_ghost)]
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
    out.0 == domain, out.1 == principal, out.2 == 0, out.3@ == key.wire(),
    out.0@ + (out.1@ + (seq![out.2] + out.3@)) == receipt_layout(domain@, principal@, key.wire()),
))]
fn hash_parts<'a>(
    key: &'a RetryIdentity, domain: &'a [u8], principal: &'a Digest,
) -> (&'a [u8], &'a Digest, u8, &'a [u8]) {
    (domain, principal, 0u8, key.as_bytes())
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out@ == sha256(prefix@ + (owner@ + (seq![separator] + word@))),
))]
fn hash(prefix: &[u8], owner: &Digest, separator: u8, word: &[u8]) -> Digest {
    let mut input = Hashing::new(prefix);
    input.part(owner);
    input.part(&[separator]);
    input.part(word);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(input@ =~= prefix@ + (owner@ + (seq![separator] + word@)));
    }
    input.finish()
}

/// Only hashing is supplied by the caller.
/// The ledger chooses the preimage and retains the lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        key.valid(),
        forall|scope: &[u8], owner: &Digest, tag: u8, bytes: &[u8]|
            #[trigger] call_requires(hash_input, (scope, owner, tag, bytes)),
    ensures
        out matches Err(reason) ==> reason == (if key is Bounded { Invalid::ZeroNonce } else { Invalid::ZeroPayload }),
        exists|bytes: &[u8], digest: Digest|
            #[trigger] call_ensures(hash_input, (domain, principal, 0u8, bytes), digest)
            && bytes@ == key.wire()
            && (out is Ok <==> nonzero(digest@))
            && (out matches Ok(receipt) ==> receipt.valid() && deadline(receipt.wire()) == deadline(key.wire())
                && receipt.wire() == lead(key.wire()) + digest@),
))]
fn derive_with<F>(key: &RetryIdentity, domain: &[u8], principal: &Digest, hash_input: F) -> Result<RetryIdentity, Invalid>
where
    F: FnOnce(&[u8], &Digest, u8, &[u8]) -> Digest,
{
    let (prefix, owner, separator, word) = hash_parts(key, domain, principal);
    let digest = hash_input(prefix, owner, separator, word);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(call_ensures(hash_input, (domain, principal, 0u8, word), digest));
    }
    receipt_from_digest(key, &digest)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires key.valid(),
    ensures
        out is Ok <==> nonzero(sha256(receipt_layout(domain@, principal@, key.wire()))),
        out matches Err(reason) ==> reason == (if key is Bounded { Invalid::ZeroNonce } else { Invalid::ZeroPayload }),
        out matches Ok(receipt) ==> receipt.valid() && deadline(receipt.wire()) == deadline(key.wire())
            && receipt.wire() == lead(key.wire()) + sha256(receipt_layout(domain@, principal@, key.wire())),
))]
pub(super) fn derived(key: &RetryIdentity, domain: &[u8], principal: &Digest) -> Result<RetryIdentity, Invalid> {
    derive_with(key, domain, principal, hash)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RetryIdentity {
    /// The key of the receipt that `principal`'s request under this key leaves, in the class and under the horizon of this one.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.valid(),
        ensures
            out is Ok <==> nonzero(sha256(receipt_layout(domain@, principal@, self.wire()))),
            out matches Ok(key) ==> key.valid() && deadline(key.wire()) == deadline(self.wire())
                && key.wire() == lead(self.wire()) + sha256(receipt_layout(domain@, principal@, self.wire())),
            out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY) && error.message is Some,
    ))]
    pub fn receipt(&self, domain: &[u8], principal: &Digest) -> rtdb_value::error::Result<Self> {
        self.receipt_with(domain, principal, receipt::derived)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn a_zero_receipt_digest_is_refused_in_the_original_lifetime_class() {
        let principal = [3; 32];
        for key in [
            RetryIdentity::perpetual([7; 16]).unwrap(),
            RetryIdentity::bounded(Timestamp(42), [7; 16]).unwrap(),
        ] {
            let result = derive_with(&key, b"receipt", &principal, |domain, owner, separator, word| {
                assert_eq!(domain, b"receipt");
                assert_eq!(owner, &principal);
                assert_eq!(separator, 0);
                assert_eq!(word, key.as_bytes());
                [0; 32]
            });
            assert!(matches!((key, result),
                (RetryIdentity::Perpetual(_), Err(Invalid::ZeroPayload))
                | (RetryIdentity::Bounded(_), Err(Invalid::ZeroNonce))
            ));
        }
    }
}
