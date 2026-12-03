//! A holder's signature over the grants it commits to its key ledgers, made with its node identity's key and checked
//! against the key digest the log records as that holder's ballot identity.

use rtdb_identity::{KeyDigest, SignatureAlgorithm, Signer, VerifyingKey, verify};
use rtdb_storage::reclaim::key_ledger::{GrantSignature, SignedGrant};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

pub(crate) fn sign(signer: &dyn Signer, message: &[u8]) -> Result<GrantSignature> {
    Ok(GrantSignature { key_digest: signer.key_digest(), algorithm: name(signer.algorithm()).into(), signature: signer.sign(message)? })
}

/// Checks that `grant` was signed by `key`, whose SPKI digest is `ballot`, the holder's ballot identity on the log.
/// Refuses `rtdb.identity/signature` on any mismatch.
pub fn verify_grant(grant: &SignedGrant, key: VerifyingKey<'_>, ballot: &KeyDigest) -> Result<()> {
    verify_signature(&grant.signature, &grant.message, key, ballot)
}

fn verify_signature(signature: &GrantSignature, message: &[u8], key: VerifyingKey<'_>, ballot: &KeyDigest) -> Result<()> {
    if signature.key_digest != *ballot {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.identity/signature", "The grant was signed by another key"));
    }
    verify(key, ballot, algorithm(&signature.algorithm)?, message, &signature.signature)
}

fn name(algorithm: SignatureAlgorithm) -> &'static str {
    match algorithm {
        SignatureAlgorithm::EcdsaP256Sha256 => "ecdsa-p256-sha256",
        SignatureAlgorithm::EcdsaP384Sha384 => "ecdsa-p384-sha384",
        SignatureAlgorithm::Ed25519 => "ed25519",
    }
}

fn algorithm(name: &str) -> Result<SignatureAlgorithm> {
    [SignatureAlgorithm::EcdsaP256Sha256, SignatureAlgorithm::EcdsaP384Sha384, SignatureAlgorithm::Ed25519].into_iter()
        .find(|algorithm| self::name(*algorithm) == name)
        .ok_or_else(|| Anomaly::new(AnomalyCategory::Forbidden, "rtdb.identity/signature", "The grant names an unknown signature algorithm"))
}

#[cfg(test)]
mod tests {
    use rtdb_identity::NodeKey;

    use super::*;

    fn signed(key: &NodeKey, message: &[u8]) -> GrantSignature { sign(key.signer().as_ref(), message).unwrap() }

    #[test]
    fn a_grant_verifies_only_against_the_ballot_key_that_signed_it() {
        let (holder, other) = (NodeKey::generate().unwrap(), NodeKey::generate().unwrap());
        let message = b"rtdb/key-grant/v1/ledger\0key".to_vec();
        let check = |signature: GrantSignature, key: &NodeKey, ballot: &KeyDigest| {
            verify_signature(&signature, &message, VerifyingKey::Spki(key.spki()), ballot)
        };
        check(signed(&holder, &message), &holder, &holder.digest()).unwrap();
        assert!(check(signed(&holder, &message), &holder, &other.digest()).is_err(), "another holder's ballot identity");
        assert!(check(signed(&other, &message), &other, &holder.digest()).is_err(), "another key's signature");
        let mut forged = signed(&holder, &message);
        forged.signature[8] ^= 1;
        assert!(check(forged, &holder, &holder.digest()).is_err(), "a corrupted signature");
    }
}
