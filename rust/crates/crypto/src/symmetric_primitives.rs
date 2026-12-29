//! Shared authenticated encryption sizes and HMAC provider.

use aws_lc_rs::hmac::{self, HMAC_SHA256};

pub const GCM_NONCE_BYTES: usize = 12;
pub const GCM_TAG_BYTES: usize = 16;
pub const SIV_TAG_BYTES: usize = aes_siv::siv::IV_SIZE;

/// Whether two secrets are the same, in a time that tells only whether their lengths are.
pub fn same_secret(left: &[u8], right: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    bool::from(left.ct_eq(right))
}

pub struct HmacSha256(hmac::Key);

impl HmacSha256 {
    pub fn new(key: &[u8]) -> Self {
        Self(hmac::Key::new(HMAC_SHA256, key))
    }

    #[allow(clippy::expect_used, reason = "The tag of HMAC-SHA256 is always 32 bytes.")]
    pub fn sign(&self, data: &[u8]) -> [u8; 32] {
        hmac::sign(&self.0, data).as_ref().try_into().expect("HMAC-SHA256 produces 32 bytes")
    }

    pub fn context(&self) -> HmacSha256Context {
        HmacSha256Context(hmac::Context::with_key(&self.0))
    }
}

pub struct HmacSha256Context(hmac::Context);

impl HmacSha256Context {
    /// Compare a completed streaming MAC with the supplied tag in constant time.
    pub fn verify(self, tag: &[u8; 32]) -> bool {
        same_secret(&self.sign(), tag)
    }

    pub fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    #[allow(clippy::expect_used, reason = "The tag of HMAC-SHA256 is always 32 bytes.")]
    pub fn sign(self) -> [u8; 32] {
        self.0.sign().as_ref().try_into().expect("HMAC-SHA256 produces 32 bytes")
    }
}
