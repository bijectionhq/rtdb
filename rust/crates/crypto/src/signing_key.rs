//! The private keys that RTDB signs with. A crate that holds one names no primitive of `aws-lc-rs`.

use aws_lc_rs::{
    digest::{SHA256, digest},
    signature::{ECDSA_P256_SHA256_ASN1_SIGNING, ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair, KeyPair as _},
};
use rtdb_value::error::{Anomaly, Result};

use crate::{PublicKey, SignatureAlgorithm, Signer, sign_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod signing_key_w45_step;

/// An Ed25519 or P-256 key pair and its public key.
/// Every signature draws what it needs inside the library, so signing takes no source of randomness.
pub struct SigningKey {
    pair: Pair,
    public: PublicKey,
}

enum Pair {
    Ed25519(Ed25519KeyPair),
    /// One key under both encodings of its signature.
    EcdsaP256 { der: Box<EcdsaKeyPair>, fixed: Box<EcdsaKeyPair> },
}

impl SigningKey {
    /// Generate a PKCS #8 key for both the certificate request and the process signer.
    pub fn generate_p256_pkcs8(entropy: &dyn bijection_effects::Entropy) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        use p256::pkcs8::EncodePrivateKey;

        let mut bytes = zeroize::Zeroizing::new([0u8; 32]);
        // Reject values outside the scalar range. Bound retries if the entropy source is faulty.
        let mut rejected = 0;
        while let Some(draw) = signing_key_w45_step::next_draw(rejected) {
            entropy.fill_bytes(&mut *bytes).map_err(|_| Anomaly::from_code(crate::errors::KEY_ENTROPY, "Could not draw a process signing key"))?;
            if let Ok(key) = p256::SecretKey::from_slice(bytes.as_slice()) {
                let der = key.to_pkcs8_der().map_err(|_| {
                    Anomaly::from_code(crate::errors::SIGNATURE, "Could not encode the P-256 process key")
                })?;
                return Ok(zeroize::Zeroizing::new(der.as_bytes().to_vec()));
            }
            rejected = draw;
        }
        Err(Anomaly::from_code(crate::errors::KEY_ENTROPY, "Could not draw a process signing key"))
    }


    #[allow(clippy::expect_used, reason = "The type fixes the seed at 32 bytes, and the public key is the one of the pair just made.")]
    pub fn from_ed25519_seed(seed: &[u8; 32]) -> Self {
        let pair = Ed25519KeyPair::from_seed_unchecked(seed).expect("a 32-byte Ed25519 seed");
        let public = PublicKey::from_raw(SignatureAlgorithm::Ed25519, pair.public_key().as_ref()).expect("the public key of an Ed25519 pair");
        Self { pair: Pair::Ed25519(pair), public }
    }

    /// The key of a PKCS #8 document, which may leave out the public key.
    pub fn from_pkcs8(der: &[u8]) -> Result<Self> {
        if let Ok(pair) = Ed25519KeyPair::from_pkcs8_maybe_unchecked(der) {
            let public = PublicKey::from_raw(SignatureAlgorithm::Ed25519, pair.public_key().as_ref())?;
            return Ok(Self { pair: Pair::Ed25519(pair), public });
        }
        let load = |encoding| EcdsaKeyPair::from_pkcs8(encoding, der)
            .map_err(|_| Anomaly::from_code(crate::errors::SIGNATURE, "Expected a P-256 or Ed25519 key in PKCS #8"));
        let (asn1, fixed) = (load(&ECDSA_P256_SHA256_ASN1_SIGNING)?, load(&ECDSA_P256_SHA256_FIXED_SIGNING)?);
        let public = PublicKey::from_raw(SignatureAlgorithm::EcdsaP256Sha256, fixed.public_key().as_ref())?;
        Ok(Self { pair: Pair::EcdsaP256 { der: Box::new(asn1), fixed: Box::new(fixed) }, public })
    }
}

impl Signer for SigningKey {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
        match &self.pair {
            Pair::Ed25519(pair) => Ok(pair.sign(message).as_ref().to_vec()),
            Pair::EcdsaP256 { der, .. } => signed(der, message, <[u8]>::to_vec),
        }
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        let signature = match &self.pair {
            Pair::Ed25519(pair) => sign_step::cose_signature(pair.sign(message).as_ref()),
            Pair::EcdsaP256 { fixed, .. } => signed(fixed, message, sign_step::cose_signature)?,
        };
        signature.ok_or_else(unsigned)
    }

    fn public_key(&self) -> &PublicKey { &self.public }
}

fn signed<T>(pair: &EcdsaKeyPair, message: &[u8], encode: impl FnOnce(&[u8]) -> T) -> Result<T> {
    let signature = pair.sign_digest(&digest(&SHA256, message)).map_err(|_| unsigned())?;
    Ok(encode(signature.as_ref()))
}

fn unsigned() -> Anomaly {
    Anomaly::from_code(crate::errors::SIGN, "Could not sign")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ed25519_cose_keeps_all_the_provider_bytes() {
        let seed = [28; 32];
        let key = SigningKey::from_ed25519_seed(&seed);
        let pair = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
        for message in [b"".as_slice(), b"grant", &[0xff; 1024]] {
            let fixed = key.sign_cose(message).unwrap();
            assert_eq!(fixed.as_slice(), pair.sign(message).as_ref());
            assert_eq!(fixed.as_slice(), key.sign(message).unwrap().as_slice());
        }
    }

    #[test]
    fn both_encodings_of_a_signature_verify_under_the_public_key() {
        let p256 = EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING).unwrap().to_pkcs8v1().unwrap();
        for key in [SigningKey::from_ed25519_seed(&[7; 32]), SigningKey::from_pkcs8(p256.as_ref()).unwrap()] {
            let (der, cose) = (key.sign(b"grant").unwrap(), key.sign_cose(b"grant").unwrap());
            assert!(key.public_key().verify_der_signature(b"grant", &der));
            assert!(!key.public_key().verify_der_signature(b"other", &der));
            assert!(key.public_key().verify_cose_signature(b"grant", &cose));
            assert!(!key.public_key().verify_cose_signature(b"other", &cose));
        }
        assert!(SigningKey::from_pkcs8(b"not a key").is_err());
    }
}

#[test]
fn failed_and_exhausted_draws_report_key_entropy() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Draw { fails: bool, calls: AtomicUsize }
    impl bijection_effects::Entropy for Draw {
        fn fill_bytes(&self, bytes: &mut [u8]) -> std::result::Result<(), bijection_effects::EntropyFailed> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.fails { return Err(bijection_effects::EntropyFailed); }
            bytes.fill(0);
            Ok(())
        }
    }
    for (fails, expected) in [(true, 1), (false, 4)] {
        let draw = Draw { fails, calls: AtomicUsize::new(0) };
        assert_eq!(SigningKey::generate_p256_pkcs8(&draw).unwrap_err().code, crate::errors::KEY_ENTROPY);
        assert_eq!(draw.calls.load(Ordering::Relaxed), expected);
    }
}
