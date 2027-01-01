//! Shared authenticated encryption sizes and HMAC provider.

use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

pub const GCM_NONCE_BYTES: usize = 12;
pub const GCM_TAG_BYTES: usize = 16;
pub const SIV_TAG_BYTES: usize = aes_siv::siv::IV_SIZE;

const HMAC_BLOCK_BYTES: usize = 64;

/// Whether two secrets are the same, in a time that tells only whether their lengths are.
pub fn same_secret(left: &[u8], right: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    bool::from(left.ct_eq(right))
}

/// RFC 2104 HMAC-SHA256 with pre-compressed inner/outer block states backed by hardware `sha2`.
#[derive(Clone)]
pub struct HmacSha256 {
    inner: Sha256,
    outer: Sha256,
}

impl HmacSha256 {
    pub fn new(key: &[u8]) -> Self {
        let mut block = Zeroizing::new([0u8; HMAC_BLOCK_BYTES]);
        if key.len() > HMAC_BLOCK_BYTES {
            let hashed = Sha256::digest(key);
            if let Some(dst) = block.get_mut(..32) {
                dst.copy_from_slice(&hashed);
            }
        } else if let Some(dst) = block.get_mut(..key.len()) {
            dst.copy_from_slice(key);
        }
        let mut ipad = Zeroizing::new([0x36u8; HMAC_BLOCK_BYTES]);
        let mut opad = Zeroizing::new([0x5cu8; HMAC_BLOCK_BYTES]);
        for ((in_byte, out_byte), &key_byte) in ipad.iter_mut().zip(opad.iter_mut()).zip(block.iter()) {
            *in_byte ^= key_byte;
            *out_byte ^= key_byte;
        }
        let mut inner = Sha256::new();
        inner.update(&*ipad);
        let mut outer = Sha256::new();
        outer.update(&*opad);
        Self { inner, outer }
    }

    pub fn sign(&self, data: &[u8]) -> [u8; 32] {
        let mut ctx = self.context();
        ctx.update(data);
        ctx.sign()
    }

    pub fn context(&self) -> HmacSha256Context {
        HmacSha256Context {
            inner: self.inner.clone(),
            outer: self.outer.clone(),
        }
    }
}

pub struct HmacSha256Context {
    inner: Sha256,
    outer: Sha256,
}

impl HmacSha256Context {
    /// Compare a completed streaming MAC with the supplied tag in constant time.
    pub fn verify(self, tag: &[u8; 32]) -> bool {
        same_secret(&self.sign(), tag)
    }

    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    pub fn sign(mut self) -> [u8; 32] {
        let inner_digest = self.inner.finalize();
        self.outer.update(inner_digest);
        self.outer.finalize().into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::hmac::{self, HMAC_SHA256};

    #[test]
    fn hmac_sha256_matches_aws_lc_across_key_lengths_and_streaming() {
        let keys: [&[u8]; 4] = [b"", &[0x11; 32], &[0x22; 64], &[0x33; 100]];
        let parts: [&[u8]; 4] = [b"rtdb/iid/v1\0", b"app", b"orders", b"\x00\x01\x02\x03"];
        let joined: Vec<u8> = parts.iter().flat_map(|p| p.iter().copied()).collect();
        for key in keys {
            let expected: [u8; 32] = hmac::sign(&hmac::Key::new(HMAC_SHA256, key), &joined)
                .as_ref()
                .try_into()
                .unwrap();
            let mac = HmacSha256::new(key);
            assert_eq!(mac.sign(&joined), expected);
            let mut ctx = mac.context();
            for part in parts {
                ctx.update(part);
            }
            assert!(ctx.verify(&expected));
        }
    }
}
