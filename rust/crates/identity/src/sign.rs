use std::sync::Arc;

use aws_lc_rs::{rand::SystemRandom, signature::{self, EcdsaKeyPair, UnparsedPublicKey, VerificationAlgorithm}};
use rcgen::SigningKey;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::pki_types::CertificateDer;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::KeyDigest;

const P256_SPKI: &[u8] = &[
    0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01,
    0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00,
];
const ED25519_SPKI: &[u8] = &[
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SignatureAlgorithm {
    EcdsaP256Sha256,
    Ed25519,
}

impl SignatureAlgorithm {
    fn der_prefix(self) -> &'static [u8] {
        match self {
            Self::EcdsaP256Sha256 => P256_SPKI,
            Self::Ed25519 => ED25519_SPKI,
        }
    }

    fn der_signature(self) -> &'static dyn VerificationAlgorithm {
        match self {
            Self::EcdsaP256Sha256 => &signature::ECDSA_P256_SHA256_ASN1,
            Self::Ed25519 => &signature::ED25519,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicKey {
    spki: Box<[u8]>,
    algorithm: SignatureAlgorithm,
}

impl PublicKey {
    pub fn from_spki(spki: &[u8]) -> Result<Self> {
        let algorithm = match spki {
            spki if spki.strip_prefix(P256_SPKI).is_some_and(|point| point.len() == 65 && point[0] == 4) =>
                SignatureAlgorithm::EcdsaP256Sha256,
            spki if spki.strip_prefix(ED25519_SPKI).is_some_and(|point| point.len() == 32) =>
                SignatureAlgorithm::Ed25519,
            _ => return Err(refused("Expected canonical P-256 or Ed25519 SubjectPublicKeyInfo")),
        };
        UnparsedPublicKey::new(algorithm.der_signature(), spki)
            .parse()
            .map_err(|_| refused("The SubjectPublicKeyInfo key is invalid"))?;
        Ok(Self { spki: spki.into(), algorithm })
    }

    pub(crate) fn from_raw(algorithm: SignatureAlgorithm, raw: &[u8]) -> Result<Self> {
        if raw.len() > 65 {
            return Err(refused("The public key is too long"));
        }
        let mut spki = Vec::with_capacity(algorithm.der_prefix().len() + raw.len());
        spki.extend_from_slice(algorithm.der_prefix());
        spki.extend_from_slice(raw);
        Self::from_spki(&spki)
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        self.algorithm
    }

    pub fn spki(&self) -> &[u8] {
        &self.spki
    }

    pub(crate) fn raw(&self) -> &[u8] {
        &self.spki[self.algorithm.der_prefix().len()..]
    }

    pub fn digest(&self) -> KeyDigest {
        Sha256::digest(self.spki()).into()
    }

    pub(crate) fn verify_cose_signature(&self, message: &[u8], signature: &[u8; 64]) -> bool {
        let algorithm: &dyn VerificationAlgorithm = match self.algorithm {
            SignatureAlgorithm::EcdsaP256Sha256 => &signature::ECDSA_P256_SHA256_FIXED,
            SignatureAlgorithm::Ed25519 => &signature::ED25519,
        };
        UnparsedPublicKey::new(algorithm, self.spki()).verify(message, signature).is_ok()
    }

    pub(crate) fn verify_der_signature(&self, message: &[u8], signature: &[u8]) -> bool {
        UnparsedPublicKey::new(self.algorithm.der_signature(), self.spki())
            .verify(message, signature)
            .is_ok()
    }
}

pub trait Signer: Send + Sync {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>>;
    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]>;
    fn public_key(&self) -> &PublicKey;

    fn key_digest(&self) -> KeyDigest {
        self.public_key().digest()
    }

    fn algorithm(&self) -> SignatureAlgorithm {
        self.public_key().algorithm()
    }

    fn spki(&self) -> Vec<u8> {
        self.public_key().spki().to_vec()
    }
}

pub(crate) struct KeySigner {
    pub(crate) pair: Arc<rcgen::KeyPair>,
    pub(crate) public_key: PublicKey,
}

impl Signer for KeySigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
        self.pair.sign(message).map_err(|error| Anomaly::fault("rtdb.identity/sign", error.to_string()))
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        let refused = |_| Anomaly::fault("rtdb.identity/sign", "Could not produce a COSE signature");
        match self.algorithm() {
            SignatureAlgorithm::Ed25519 => self.sign(message)?.as_slice().try_into().map_err(refused),
            SignatureAlgorithm::EcdsaP256Sha256 => {
                let rng = SystemRandom::new();
                let key = EcdsaKeyPair::from_pkcs8(
                    &signature::ECDSA_P256_SHA256_FIXED_SIGNING, self.pair.serialized_der(),
                ).map_err(|_| Anomaly::fault("rtdb.identity/sign", "Could not load the process signing key"))?;
                let signature = key.sign(&rng, message).map_err(|_| Anomaly::fault("rtdb.identity/sign", "Could not produce a COSE signature"))?;
                signature.as_ref().try_into().map_err(refused)
            }
        }
    }

    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }
}

#[derive(Clone, Copy, Debug)]
pub enum VerifyingKey<'a> {
    Spki(&'a [u8]),
    Certificate(&'a CertificateDer<'a>),
}

pub fn verify(key: VerifyingKey<'_>, expected: &KeyDigest, algorithm: SignatureAlgorithm, message: &[u8], signature: &[u8]) -> Result<()> {
    let key = match key {
        VerifyingKey::Spki(spki) => PublicKey::from_spki(spki)?,
        VerifyingKey::Certificate(certificate) => {
            let (remaining, certificate) = x509_parser::parse_x509_certificate(certificate.as_ref())
                .map_err(|_| refused("The certificate does not parse"))?;
            if !remaining.is_empty() {
                return Err(refused("Trailing certificate bytes"));
            }
            PublicKey::from_spki(certificate.public_key().raw)?
        }
    };
    if key.digest() != *expected || key.algorithm() != algorithm {
        return Err(refused("The signature's key or algorithm does not match"));
    }
    if !key.verify_der_signature(message, signature) {
        return Err(refused("The signature does not verify"));
    }
    Ok(())
}

fn refused(message: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.identity/signature", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spki_has_one_encoding_for_each_supported_key() {
        let p256 = crate::NodeKey::generate().unwrap();
        let edwards = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let ed25519 = crate::NodeKey::from_pkcs8(&edwards.serialize_der()).unwrap();

        for key in [&p256, &ed25519] {
            let canonical = PublicKey::from_spki(key.spki()).unwrap();
            assert_eq!(canonical.digest(), key.digest());
            let mut nonminimal = vec![0x30, 0x81];
            nonminimal.extend_from_slice(&key.spki()[1..]);
            assert!(PublicKey::from_spki(&nonminimal).is_err());
            let mut trailing = key.spki().to_vec();
            trailing.push(0);
            assert!(PublicKey::from_spki(&trailing).is_err());
        }
        let mut invalid_point = P256_SPKI.to_vec();
        invalid_point.push(4);
        invalid_point.extend_from_slice(&[0; 64]);
        assert!(PublicKey::from_spki(&invalid_point).is_err());
    }

    #[test]
    fn a_p384_key_cannot_be_a_node_key() {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        assert!(crate::NodeKey::from_pkcs8(&key.serialize_der()).is_err());
    }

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
