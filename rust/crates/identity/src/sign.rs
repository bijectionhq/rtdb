//! Signatures under the process key, for grants storage records and checks.
//!
//! The process key is the certificate's key (ECDSA P-256 from [`crate::NodeKey::generate`]; P-384 and Ed25519 are accepted
//! from PKCS #8). Its identity is [`KeyDigest`], SHA-256 of the SubjectPublicKeyInfo DER: the digest the writer epoch
//! records and Logkeeper names every ballot by (`NodeIdentity::key_digest` in logkeeper `src/stream/transport.rs`).
//! A verifier holds that digest and the signer's SPKI or certificate; [`verify`] checks both.

use std::sync::Arc;

use rcgen::SigningKey;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::SignatureScheme;
use rustls::pki_types::{AlgorithmIdentifier, CertificateDer, alg_id};

use crate::KeyDigest;
use crate::key::spki_digest;

/// The signature algorithms of the process keys this crate accepts. ECDSA signatures are ASN.1 DER.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SignatureAlgorithm {
    EcdsaP256Sha256,
    EcdsaP384Sha384,
    Ed25519,
}

impl SignatureAlgorithm {
    pub(crate) fn of(pair: &rcgen::KeyPair) -> Option<Self> {
        let algorithm = pair.algorithm();
        if algorithm == &rcgen::PKCS_ECDSA_P256_SHA256 {
            Some(Self::EcdsaP256Sha256)
        } else if algorithm == &rcgen::PKCS_ECDSA_P384_SHA384 {
            Some(Self::EcdsaP384Sha384)
        } else if algorithm == &rcgen::PKCS_ED25519 {
            Some(Self::Ed25519)
        } else {
            None
        }
    }

    fn scheme(self) -> SignatureScheme {
        match self {
            Self::EcdsaP256Sha256 => SignatureScheme::ECDSA_NISTP256_SHA256,
            Self::EcdsaP384Sha384 => SignatureScheme::ECDSA_NISTP384_SHA384,
            Self::Ed25519 => SignatureScheme::ED25519,
        }
    }

    fn public_key(self) -> AlgorithmIdentifier {
        match self {
            Self::EcdsaP256Sha256 => alg_id::ECDSA_P256,
            Self::EcdsaP384Sha384 => alg_id::ECDSA_P384,
            Self::Ed25519 => alg_id::ED25519,
        }
    }
}

/// Signs with the process key.
pub trait Signer: Send + Sync {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>>;
    /// SHA-256 of the key's SubjectPublicKeyInfo DER.
    fn key_digest(&self) -> [u8; 32];
    fn algorithm(&self) -> SignatureAlgorithm;
    /// The key's SubjectPublicKeyInfo DER, which `key_digest` hashes: what a verifier checks signatures against.
    fn spki(&self) -> Vec<u8>;
}

/// The signer over a process key.
pub(crate) struct KeySigner {
    pub(crate) pair: Arc<rcgen::KeyPair>,
    pub(crate) digest: KeyDigest,
    pub(crate) algorithm: SignatureAlgorithm,
}

impl Signer for KeySigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
        self.pair.sign(message).map_err(|error| Anomaly::fault("rtdb.identity/sign", error.to_string()))
    }

    fn key_digest(&self) -> [u8; 32] {
        self.digest
    }

    fn algorithm(&self) -> SignatureAlgorithm {
        self.algorithm
    }

    fn spki(&self) -> Vec<u8> {
        rcgen::PublicKeyData::subject_public_key_info(&*self.pair)
    }
}

/// The public key a signature is checked against.
#[derive(Clone, Copy, Debug)]
pub enum VerifyingKey<'a> {
    /// SubjectPublicKeyInfo DER.
    Spki(&'a [u8]),
    /// A certificate (DER) whose subject key signed.
    Certificate(&'a CertificateDer<'a>),
}

/// Checks that `signature` over `message` was made with `algorithm` by the key `key` carries, and that the key's
/// SPKI digest is `expected`. Any mismatch refuses `rtdb.identity/signature`, `Forbidden`.
pub fn verify(key: VerifyingKey<'_>, expected: &KeyDigest, algorithm: SignatureAlgorithm, message: &[u8], signature: &[u8]) -> Result<()> {
    let spki = match key {
        VerifyingKey::Spki(spki) => spki.to_vec(),
        VerifyingKey::Certificate(certificate) => {
            let (_, parsed) = x509_parser::parse_x509_certificate(certificate.as_ref())
                .map_err(|_| refused("The certificate does not parse"))?;
            parsed.tbs_certificate.subject_pki.raw.to_vec()
        }
    };
    if spki_digest(&spki) != *expected {
        return Err(refused("The key is not the one the digest names"));
    }
    let (algorithm_id, public_key) = split_spki(&spki).ok_or_else(|| refused("The SubjectPublicKeyInfo does not parse"))?;
    if algorithm_id != algorithm.public_key().as_ref() {
        return Err(refused("The key is not of the signature's algorithm"));
    }
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let candidates = provider.signature_verification_algorithms.mapping.iter()
        .find(|(scheme, _)| *scheme == algorithm.scheme())
        .map_or(&[][..], |(_, candidates)| *candidates);
    let verifier = candidates.iter().find(|candidate| candidate.public_key_alg_id() == algorithm.public_key())
        .ok_or_else(|| refused("The signature algorithm is not supported"))?;
    verifier.verify_signature(public_key, message, signature).map_err(|_| refused("The signature does not verify"))
}

/// The AlgorithmIdentifier contents and the public key bits of an SPKI DER.
fn split_spki(spki: &[u8]) -> Option<(&[u8], &[u8])> {
    let (body, rest) = tlv(spki, 0x30)?;
    if !rest.is_empty() { return None; }
    let (algorithm, body) = tlv(body, 0x30)?;
    let (bits, rest) = tlv(body, 0x03)?;
    if !rest.is_empty() { return None; }
    // A key's bit string has no unused bits.
    let (&0, key) = bits.split_first()? else { return None };
    Some((algorithm, key))
}

/// One DER TLV of tag `tag`: its contents and what follows it.
fn tlv(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    let (&first, input) = input.split_first()?;
    if first != tag { return None; }
    let (&length, mut input) = input.split_first()?;
    let length = if length < 0x80 {
        usize::from(length)
    } else {
        let octets = usize::from(length & 0x7f);
        if octets == 0 || octets > 4 || input.len() < octets { return None; }
        let (bytes, rest) = input.split_at(octets);
        input = rest;
        bytes.iter().fold(0usize, |length, byte| (length << 8) | usize::from(*byte))
    };
    (input.len() >= length).then(|| input.split_at(length))
}

fn refused(message: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.identity/signature", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_key_signature_verifies_under_its_spki_and_digest_only() {
        let key = crate::NodeKey::generate().unwrap();
        let signer = key.signer();
        assert_eq!(signer.algorithm(), SignatureAlgorithm::EcdsaP256Sha256);
        let signature = signer.sign(b"grant").unwrap();
        let digest = signer.key_digest();
        verify(VerifyingKey::Spki(key.spki()), &digest, signer.algorithm(), b"grant", &signature).unwrap();
        assert!(verify(VerifyingKey::Spki(key.spki()), &digest, signer.algorithm(), b"other", &signature).is_err());
        assert!(verify(VerifyingKey::Spki(key.spki()), &[0; 32], signer.algorithm(), b"grant", &signature).is_err());
        assert!(verify(VerifyingKey::Spki(key.spki()), &digest, SignatureAlgorithm::Ed25519, b"grant", &signature).is_err());
    }
}
