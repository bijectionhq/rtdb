//! A local writer is independent of every hosted writer and of the
//! database's bearer tokens. Only a public key leaves this module.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_step;

use aws_lc_rs::signature::{ED25519, Ed25519KeyPair, KeyPair as _, UnparsedPublicKey};
use zeroize::Zeroizing;

use crate::symmetric::HmacSha256;

pub struct LocalKey(Ed25519KeyPair);

impl LocalKey {
    #[allow(clippy::expect_used, reason = "The HMAC output is a fixed-width Ed25519 seed.")]
    pub fn derive(secret: &[u8; 32], database: &[u8; 16]) -> Self {
        let domain = local_step::writer_domain(b"rtdb/local-writer/v1\0", database);
        let seed = Zeroizing::new(HmacSha256::new(secret).sign(&domain));
        Self(Ed25519KeyPair::from_seed_unchecked(seed.as_slice()).expect("32-byte Ed25519 seed"))
    }

    #[allow(clippy::expect_used, reason = "An Ed25519 public key has exactly 32 bytes.")]
    pub fn public(&self) -> [u8; 32] {
        self.0.public_key().as_ref().try_into().expect("Ed25519 public key")
    }

    #[allow(clippy::expect_used, reason = "An Ed25519 signature has exactly 64 bytes.")]
    pub fn sign(&self, message: &[u8]) -> [u8; 64] {
        self.0.sign(message).as_ref().try_into().expect("Ed25519 signature")
    }

    pub fn verify(public: &[u8; 32], message: &[u8], signature: &[u8]) -> bool {
        // The local frame already supplies a fixed-width raw Ed25519 key.
        let verify = || UnparsedPublicKey::new(&ED25519, public).verify(message, signature).is_ok();
        #[cfg(any(test, feature = "test-support"))]
        if crate::simulation::enabled() {
            let spki = crate::der_step::encode_spki(crate::SignatureAlgorithm::Ed25519, public);
            return crate::simulation::verify_ed25519(&spki, message, signature, verify);
        }
        verify()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PublicKey, SignatureAlgorithm, signed::SigningDomain};

    #[test]
    fn local_signatures_append_the_provider_bytes_and_bind_the_database() {
        let key = LocalKey::derive(&[3; 32], &[1; 16]);
        let other = LocalKey::derive(&[3; 32], &[2; 16]);
        let message = [SigningDomain::LocalFrame.as_bytes(), b"commit"].concat();
        let signature: [u8; 64] = key.sign(&message);
        let mut seal = vec![0u8; 41];
        seal.extend(signature);
        assert_eq!(&seal[41..], key.0.sign(&message).as_ref());
        assert!(LocalKey::verify(&key.public(), &message, &seal[41..]));
        assert!(!LocalKey::verify(&other.public(), &message, &signature));
    }

    #[test]
    fn local_verification_agrees_with_the_canonical_public_key() {
        let key = LocalKey::derive(&[4; 32], &[8; 16]);
        let public = key.public();
        let canonical = PublicKey::from_raw(SignatureAlgorithm::Ed25519, &public).unwrap();
        let message = [SigningDomain::LocalFrame.as_bytes(), b"one"].concat();
        let other = [SigningDomain::LocalFrame.as_bytes(), b"two"].concat();
        let signature = key.sign(&message);
        let mut damaged = signature;
        damaged[0] ^= 1;
        let mut trailing = signature.to_vec();
        trailing.push(0);
        for bytes in [signature.as_slice(), damaged.as_slice(), &signature[..63], trailing.as_slice(), &[]] {
            for input in [&message, &other] {
                let accepted = LocalKey::verify(&public, input, bytes);
                assert_eq!(accepted, canonical.verify_der_signature(input, bytes));
                assert_eq!(accepted, input == &message && bytes == signature.as_slice());
            }
        }
    }
}
