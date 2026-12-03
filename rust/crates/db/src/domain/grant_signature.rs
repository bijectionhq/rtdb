//! A holder's destruction grants: anchored in the folded state before they reach a key ledger, and signed with the
//! holder's node identity key.
//!
//! The anchor is what makes a grant valid. A checker that installed a root whose fold anchors the grant knows a
//! holder issued it under its tenure, with no need for the key of a tenure the log may since have trimmed. The
//! signature, checked against the key it embeds, catches a grant corrupted between ledger and checker.

use rtdb_identity::{SignatureAlgorithm, Signer, VerifyingKey, verify};
use rtdb_index::fold_meta::{FoldMeta, FoldMetaEffect, GrantedKey};
use rtdb_storage::reclaim::key_ledger::{GrantSignature, SignedGrant};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};

pub(crate) fn sign(signer: &dyn Signer, message: &[u8]) -> Result<GrantSignature> {
    Ok(GrantSignature {
        key_digest: signer.key_digest(), algorithm: name(signer.algorithm()).into(), spki: signer.spki(),
        signature: signer.sign(message)?,
    })
}

/// The digest a grant is anchored under, over the message its signature covers: the ledger and the condemned key.
pub fn grant_digest(message: &[u8]) -> [u8; 32] {
    Sha256::new().chain_update(b"rtdb/key-grant-anchor/v1\0").chain_update(message).finalize().into()
}

/// The fold effect that anchors the grant of `key` in `ledger`, whose signed message is `message`.
pub fn issue(ledger: &str, key: GrantedKey, message: &[u8]) -> FoldMetaEffect {
    FoldMetaEffect::GrantIssued { ledger: ledger.to_owned(), key, digest: grant_digest(message) }
}

/// Whether `grant` is anchored in `meta`, the folded state of the root the checker installed.
pub fn grant_anchored(meta: &FoldMeta, grant: &SignedGrant) -> bool { meta.grant_anchored(&grant_digest(&grant.message)) }

/// What a destruction requires of `grant`: anchored in `meta`, and signed by the key it embeds.
/// Refuses `rtdb/grant-unanchored` or `rtdb.identity/signature`, both `Forbidden`.
pub fn check_grant(meta: &FoldMeta, grant: &SignedGrant) -> Result<()> { check(meta, &grant.signature, &grant.message) }

fn check(meta: &FoldMeta, signature: &GrantSignature, message: &[u8]) -> Result<()> {
    if !meta.grant_anchored(&grant_digest(message)) {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb/grant-unanchored", "No installed root anchors the grant"));
    }
    verify_signature(signature, message)
}

fn verify_signature(signature: &GrantSignature, message: &[u8]) -> Result<()> {
    if <[u8; 32]>::from(Sha256::digest(&signature.spki)) != signature.key_digest {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.identity/signature", "The grant's key does not match its digest"));
    }
    verify(VerifyingKey::Spki(&signature.spki), &signature.key_digest, algorithm(&signature.algorithm)?, message, &signature.signature)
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
    use rtdb_index::head::Cut;
    use rtdb_types::{Timestamp, rtdb_v1::Basis};

    use super::*;

    const MESSAGE: &[u8] = b"rtdb/key-grant/v1/ledger\0key";

    fn signed(key: &NodeKey) -> GrantSignature { sign(key.signer().as_ref(), MESSAGE).unwrap() }

    fn meta() -> FoldMeta {
        FoldMeta::new([4; 16]).advance(Cut { basis: Basis::new([4; 16], 1), system_time: Timestamp(1) }).unwrap()
    }

    fn anchored() -> FoldMeta {
        meta().apply(issue("ledger", GrantedKey { domain: [5; 32], generation: 1 }, MESSAGE)).unwrap()
    }

    #[test]
    fn an_unanchored_grant_is_refused_even_when_well_signed() {
        let signature = signed(&NodeKey::generate().unwrap());
        assert_eq!(check(&meta(), &signature, MESSAGE).unwrap_err().code, "rtdb/grant-unanchored");
        check(&anchored(), &signature, MESSAGE).unwrap();
    }

    #[test]
    fn an_anchored_grant_still_needs_a_signature_by_the_key_it_embeds() {
        let (holder, other) = (NodeKey::generate().unwrap(), NodeKey::generate().unwrap());
        let mut swapped = signed(&holder);
        swapped.spki = other.spki().to_vec();
        assert!(check(&anchored(), &swapped, MESSAGE).is_err(), "another key's SPKI");
        let mut forged = signed(&holder);
        forged.signature[8] ^= 1;
        assert!(check(&anchored(), &forged, MESSAGE).is_err(), "a corrupted signature");
    }

    #[test]
    fn a_settled_grant_is_no_longer_anchored() {
        let settled = anchored().apply(FoldMetaEffect::GrantSettled { digest: grant_digest(MESSAGE) }).unwrap();
        assert_eq!(check(&settled, &signed(&NodeKey::generate().unwrap()), MESSAGE).unwrap_err().code, "rtdb/grant-unanchored");
    }
}
