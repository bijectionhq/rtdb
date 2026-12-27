//! A local writer is independent of every hosted writer and of the
//! database's bearer tokens. Only a public key leaves this module.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_step;

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair as _};
use crate::{PublicKey, SignatureAlgorithm, symmetric::HmacSha256};

pub struct LocalKey(Ed25519KeyPair);

impl LocalKey {
    #[allow(clippy::expect_used, reason = "The HMAC output is a fixed-width Ed25519 seed.")]
    pub fn derive(secret: &[u8; 32], database: &[u8; 16]) -> Self {
        let domain = local_step::writer_domain(b"rtdb/local-writer/v1\0", database);
        let seed = HmacSha256::new(secret).sign(&domain);
        Self(Ed25519KeyPair::from_seed_unchecked(&seed).expect("32-byte Ed25519 seed"))
    }

    #[allow(clippy::expect_used, reason = "An Ed25519 public key has exactly 32 bytes.")]
    pub fn public(&self) -> [u8; 32] {
        self.0.public_key().as_ref().try_into().expect("Ed25519 public key")
    }

    pub fn sign(&self, message: &[u8]) -> Vec<u8> {
        self.0.sign(message).as_ref().to_vec()
    }

    pub fn verify(public: &[u8; 32], message: &[u8], signature: &[u8]) -> bool {
        PublicKey::from_raw(SignatureAlgorithm::Ed25519, public)
            .is_ok_and(|key| key.verify_der_signature(message, signature))
    }
}
