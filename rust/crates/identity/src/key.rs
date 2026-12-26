//! The process key. A process keeps one key for its life: the head records
//! its digest, so a renewal that rotated it would fence every holding
//! (C-SOUNDNESS-15). Renewal is a CSR over this same key.

#[allow(clippy::indexing_slicing, reason = "The DER arrays are fixed and the signature copy proves its bounds.")]
#[path = "key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;

use std::sync::Arc;

use aws_lc_rs::{rand::SystemRandom, signature::{self, EcdsaKeyPair}};
use rcgen::{CertificateParams, DistinguishedName, KeyPair, PublicKeyData, SigningKey};
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use zeroize::Zeroizing;

use rtdb_crypto::{KeyDigest, PublicKey, SignatureAlgorithm, Signer};

#[derive(Clone)]
pub struct NodeKey(Arc<ProcessKey>);

struct ProcessKey {
    pair: KeyPair,
    pkcs8: Zeroizing<Vec<u8>>,
    public_key: PublicKey,
    cose: CoseSigner,
}

enum CoseSigner {
    Ed25519,
    EcdsaP256 { key: EcdsaKeyPair, rng: SystemRandom },
}

impl NodeKey {
    /// A fresh process key, generated in process and never exported.
    /// Inside a deterministic simulation thread (`DeterministicEffects::block_on`), derives a
    /// deterministic Ed25519 keypair from seeded thread entropy so every node identity, certificate,
    /// signature, and `SegmentId` replays bit-for-bit identically.
    pub fn generate() -> Result<Self> {
        if rtdb_effects::entropy::is_deterministic_thread() {
            let mut seed = Zeroizing::new([0u8; 32]);
            rtdb_effects::entropy::fill_random_bytes(&mut *seed);
            return Self::from_ed25519_seed(&seed);
        }
        Self::from_pair(KeyPair::generate().map_err(fault)?)
    }

    /// Derives a deterministic Ed25519 process key from a 32-byte seed via RFC 8410 PKCS#8 v1 DER.
    pub fn from_ed25519_seed(seed: &[u8; 32]) -> Result<Self> {
        let der = ed25519_pkcs8_v1(seed);
        Self::from_pkcs8(der.as_slice())
    }

    pub fn from_pkcs8(der: &[u8]) -> Result<Self> {
        Self::from_pair(KeyPair::try_from(der).map_err(fault)?)
    }

    fn from_pair(pair: KeyPair) -> Result<Self> {
        let public_key = PublicKey::from_spki(&pair.subject_public_key_info()).map_err(|_| {
            Anomaly::from_code(crate::errors::KEY_ALGORITHM, "The process key must be ECDSA P-256 or Ed25519")
        })?;
        let cose = match public_key.algorithm() {
            SignatureAlgorithm::Ed25519 => CoseSigner::Ed25519,
            SignatureAlgorithm::EcdsaP256Sha256 => {
                let key = EcdsaKeyPair::from_pkcs8(
                    &signature::ECDSA_P256_SHA256_FIXED_SIGNING, pair.serialized_der(),
                ).map_err(|_| Anomaly::from_code(crate::errors::KEY, "Could not load the process signing key"))?;
                CoseSigner::EcdsaP256 { key, rng: SystemRandom::new() }
            }
        };
        Ok(Self(Arc::new(ProcessKey { pkcs8: Zeroizing::new(pair.serialize_der()), public_key, pair, cose })))
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        self.0.public_key.algorithm()
    }

    pub fn signer(&self) -> Arc<dyn Signer> {
        Arc::new(self.clone())
    }

    pub fn spki(&self) -> &[u8] {
        self.0.public_key.spki()
    }

    pub fn digest(&self) -> KeyDigest {
        self.0.public_key.digest()
    }

    /// A PKCS #10 request over this key that names nothing: the issuance
    /// function chooses every name from the caller's task role.
    pub fn csr(&self) -> Result<Vec<u8>> {
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        let request = params.serialize_request(&self.0.pair).map_err(fault)?;
        Ok(request.der().as_ref().to_vec())
    }

    pub fn private_key_der(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.0.pkcs8.to_vec()))
    }

    pub fn private_key_pem(&self) -> Zeroizing<String> {
        Zeroizing::new(rtdb_net::tls::pem::encode("PRIVATE KEY", &self.0.pkcs8))
    }
}

impl Signer for NodeKey {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
        self.0.pair.sign(message).map_err(|error| Anomaly::from_code(crate::errors::SIGN, error.to_string()))
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        let refused = || Anomaly::from_code(crate::errors::SIGN, "Could not produce a COSE signature");
        match &self.0.cose {
            CoseSigner::Ed25519 => key_step::cose_signature(&self.sign(message)?).ok_or_else(refused),
            CoseSigner::EcdsaP256 { key, rng } => {
                let signature = key.sign(rng, message).map_err(|_| refused())?;
                key_step::cose_signature(signature.as_ref()).ok_or_else(refused)
            }
        }
    }

    fn public_key(&self) -> &PublicKey {
        &self.0.public_key
    }
}

pub(crate) fn ed25519_pkcs8_v1(seed: &[u8; 32]) -> Zeroizing<[u8; 48]> {
    let header = key_step::pkcs8_prefix();
    let mut der = Zeroizing::new([0u8; 48]);
    let (prefix, private) = der.split_at_mut(header.len());
    prefix.copy_from_slice(&header);
    private.copy_from_slice(seed);
    der
}

fn fault(error: rcgen::Error) -> Anomaly {
    Anomaly::from_code(crate::errors::KEY, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_seed_follows_the_rfc_8410_prefix_and_cose_requires_both_halves() {
        let seed = [0xabu8; 32];
        let der = ed25519_pkcs8_v1(&seed);
        let (header, bytes) = der.split_at(16);
        assert_eq!(header, &[0x30, 46, 2, 1, 0, 0x30, 5, 6, 3, 0x2b, 0x65, 0x70, 4, 34, 4, 32]);
        assert_eq!(bytes, &seed);
        let key = NodeKey::from_pkcs8(der.as_slice()).unwrap();
        assert_eq!(key.sign_cose(b"grant").unwrap().as_slice(), key.sign(b"grant").unwrap().as_slice());
        assert_eq!(key_step::cose_signature(&[0; 63]), None);
        assert_eq!(key_step::cose_signature(&[0; 65]), None);
    }

    #[test]
    fn a_p384_key_cannot_be_a_node_key() {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        assert!(NodeKey::from_pkcs8(&key.serialize_der()).is_err());
    }

    #[test]
    fn a_process_key_signature_verifies_under_its_spki() {
        let key = NodeKey::generate().unwrap();
        let signer = key.signer();
        assert_eq!(signer.algorithm(), SignatureAlgorithm::EcdsaP256Sha256);
        assert_eq!(signer.key_digest(), key.digest());
        let signature = signer.sign(b"grant").unwrap();
        let public = PublicKey::from_spki(key.spki()).unwrap();
        assert!(public.verify_der_signature(b"grant", &signature));
        assert!(!public.verify_der_signature(b"other", &signature));
        let verifier = signature::UnparsedPublicKey::new(
            &signature::ECDSA_P256_SHA256_FIXED, key.0.pair.der_bytes(),
        );
        for message in [b"grant".as_slice(), b"other"] {
            verifier.verify(message, &signer.sign_cose(message).unwrap()).unwrap();
        }
    }
}
