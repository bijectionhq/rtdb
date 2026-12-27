use aes_siv::{KeyInit, siv::Aes256Siv as Siv};
use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    error::Unspecified,
    hkdf::{HKDF_SHA256, KeyType, Salt},
    hmac::{self, HMAC_SHA256},
};
use zeroize::Zeroizing;

pub const GCM_NONCE_BYTES: usize = 12;
pub const GCM_TAG_BYTES: usize = 16;

pub struct Aes256Gcm(FrameCipher);

enum FrameCipher {
    #[cfg(not(any(test, feature = "test-support")))]
    Real(LessSafeKey),
    #[cfg(any(test, feature = "test-support"))]
    Real(std::sync::Arc<LessSafeKey>),
    #[cfg(all(feature = "dst-fast-crypto", any(test, feature = "test-support")))]
    Simulation(crate::simulation::fast::Frame),
}

impl Aes256Gcm {
    #[allow(clippy::expect_used, reason = "AES-256 takes every key of 32 bytes.")]
    pub fn new(key: &[u8; 32]) -> Self {
        #[cfg(all(feature = "dst-fast-crypto", any(test, feature = "test-support")))]
        if crate::simulation::enabled() {
            return Self(FrameCipher::Simulation(crate::simulation::fast::Frame::new(key)));
        }
        let expand = || LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).expect("AES-256 uses a 32-byte key"));
        #[cfg(any(test, feature = "test-support"))]
        let cipher = crate::simulation::frame_key(key, expand);
        #[cfg(not(any(test, feature = "test-support")))]
        let cipher = expand();
        Self(FrameCipher::Real(cipher))
    }

    pub fn seal_in_place_append_tag(&self, nonce: [u8; GCM_NONCE_BYTES], aad: &[u8], plaintext: &mut Vec<u8>) -> Result<(), Unspecified> {
        let cipher = match &self.0 {
            FrameCipher::Real(cipher) => cipher,
            #[cfg(all(feature = "dst-fast-crypto", any(test, feature = "test-support")))]
            FrameCipher::Simulation(frame) => {
                let tag = frame.seal(nonce, aad, plaintext)?;
                plaintext.extend_from_slice(&tag);
                return Ok(());
            }
        };
        cipher.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), plaintext)
    }

    pub fn open<'a>(
        &self, nonce: [u8; GCM_NONCE_BYTES], aad: &[u8], encrypted: &'a mut [u8],
    ) -> Result<&'a mut [u8], Unspecified> {
        let cipher = match &self.0 {
            FrameCipher::Real(cipher) => cipher,
            #[cfg(all(feature = "dst-fast-crypto", any(test, feature = "test-support")))]
            FrameCipher::Simulation(frame) => {
                let (body, tag) = encrypted.split_last_chunk_mut::<GCM_TAG_BYTES>().ok_or(Unspecified)?;
                frame.open(nonce, aad, tag, body)?;
                return Ok(body);
            }
        };
        cipher.open_in_place(Nonce::assume_unique_for_key(nonce), Aad::from(aad), encrypted)
    }

    #[cfg(test)]
    #[allow(clippy::expect_used, reason = "The tag of AES-GCM is always 16 bytes.")]
    pub fn seal_detached(
        &self, nonce: [u8; GCM_NONCE_BYTES], aad: &[u8], plaintext: &mut [u8],
    ) -> Result<[u8; GCM_TAG_BYTES], Unspecified> {
        let cipher = match &self.0 {
            FrameCipher::Real(cipher) => cipher,
            #[cfg(all(feature = "dst-fast-crypto", any(test, feature = "test-support")))]
            FrameCipher::Simulation(frame) => return frame.seal(nonce, aad, plaintext),
        };
        let tag = cipher.seal_in_place_separate_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), plaintext)?;
        Ok(tag.as_ref().try_into().expect("AES-GCM uses a 16-byte tag"))
    }

    #[cfg(test)]
    pub fn open_detached(
        &self, nonce: [u8; GCM_NONCE_BYTES], aad: &[u8], tag: &[u8; GCM_TAG_BYTES], ciphertext: &mut [u8],
    ) -> Result<(), Unspecified> {
        let cipher = match &self.0 {
            FrameCipher::Real(cipher) => cipher,
            #[cfg(all(feature = "dst-fast-crypto", any(test, feature = "test-support")))]
            FrameCipher::Simulation(frame) => return frame.open(nonce, aad, tag, ciphertext),
        };
        cipher.open_in_place_separate_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), tag, ciphertext).map(drop)
    }

}

pub const SIV_TAG_BYTES: usize = aes_siv::siv::IV_SIZE;

/// AES-256-SIV with separate authenticated data components and a 64-byte key.
pub struct Aes256Siv(RecordKey);

enum RecordKey {
    AesSiv(Siv),
    #[cfg(any(test, feature = "test-support"))]
    Simulation(crate::simulation::RecordCipher),
}

impl Aes256Siv {
    pub fn new(key: &[u8; 64]) -> Self {
        #[cfg(any(test, feature = "test-support"))]
        if crate::simulation::enabled() {
            return Self(RecordKey::Simulation(crate::simulation::RecordCipher::new(key)));
        }
        Self(RecordKey::AesSiv(Siv::new(key.into())))
    }

    pub fn seal(&mut self, aad: &[&[u8]], plaintext: &[u8]) -> Result<Vec<u8>, Unspecified> {
        match &mut self.0 {
            RecordKey::AesSiv(cipher) => cipher.encrypt(aad.iter().copied(), plaintext).map_err(|_| Unspecified),
            #[cfg(any(test, feature = "test-support"))]
            RecordKey::Simulation(cipher) => cipher.seal(aad, plaintext),
        }
    }

    pub fn open(&mut self, aad: &[&[u8]], sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, Unspecified> {
        let cipher = match &mut self.0 {
            RecordKey::AesSiv(cipher) => cipher,
            #[cfg(any(test, feature = "test-support"))]
            RecordKey::Simulation(cipher) => return cipher.open(aad, sealed),
        };
        let (tag, encrypted) = sealed.split_first_chunk::<SIV_TAG_BYTES>().ok_or(Unspecified)?;
        let mut plaintext = Zeroizing::new(encrypted.to_vec());
        cipher.decrypt_in_place_detached(aad.iter().copied(), &mut plaintext, tag.into())
            .map_err(|_| Unspecified)?;
        Ok(plaintext)
    }
}

struct Length<const N: usize>;

impl<const N: usize> KeyType for Length<N> {
    fn len(&self) -> usize { N }
}

pub fn hkdf_sha256<const N: usize>(salt: &[u8], key: &[u8], info: &[&[u8]]) -> Result<Zeroizing<[u8; N]>, Unspecified> {
    #[cfg(all(feature = "dst-fast-crypto", any(test, feature = "test-support")))]
    return crate::simulation::derive(salt, key, info, || expand_sha256(salt, key, info));
    #[cfg(not(all(feature = "dst-fast-crypto", any(test, feature = "test-support"))))]
    expand_sha256(salt, key, info)
}

fn expand_sha256<const N: usize>(salt: &[u8], key: &[u8], info: &[&[u8]]) -> Result<Zeroizing<[u8; N]>, Unspecified> {
    let extract = Salt::new(HKDF_SHA256, salt).extract(key);
    let mut output = Zeroizing::new([0; N]);
    extract.expand(info, Length::<N>)?.fill(output.as_mut())?;
    Ok(output)
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gcm_authenticates_the_context_before_opening() {
        let nonce = [0; GCM_NONCE_BYTES];
        let key = Aes256Gcm::new(&hkdf_sha256(b"salt", b"key", &[b"context"]).unwrap());
        let mut encrypted = b"sealed entry".to_vec();
        key.seal_in_place_append_tag(nonce, b"database", &mut encrypted).unwrap();
        assert_eq!(encrypted.len(), b"sealed entry".len() + GCM_TAG_BYTES);
        assert!(key.open(nonce, b"another database", &mut encrypted.clone()).is_err());
        assert_eq!(key.open(nonce, b"database", &mut encrypted).unwrap(), b"sealed entry");
    }

    #[test]
    fn hmac_sha256_streaming_matches_one_shot() {
        let key = HmacSha256::new(&[0x42; 32]);
        let one_shot = key.sign(b"hello world");
        let mut ctx = key.context();
        ctx.update(b"hello ");
        ctx.update(b"world");
        assert_eq!(ctx.sign(), one_shot);
        assert_ne!(HmacSha256::new(&[0x43; 32]).sign(b"hello world"), one_shot);
    }
}
