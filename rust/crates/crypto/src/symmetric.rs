use aes_siv::{KeyInit, siv::Aes256Siv as Siv};
use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    error::Unspecified,
    hkdf::{HKDF_SHA256, KeyType, Salt},
};
use zeroize::Zeroizing;

pub use crate::symmetric_primitives::{GCM_NONCE_BYTES, GCM_TAG_BYTES, HmacSha256, HmacSha256Context, SIV_TAG_BYTES, same_secret};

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

    /// Authenticates a borrowed tag while opening the body in its destination.
    /// On failure the caller must discard and wipe the entire buffer.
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
        let length = SIV_TAG_BYTES.checked_add(plaintext.len()).ok_or(Unspecified)?;
        let mut sealed = Zeroizing::new(Vec::with_capacity(length));
        sealed.extend_from_slice(&[0; SIV_TAG_BYTES]);
        sealed.extend_from_slice(plaintext);
        let (tag, body) = sealed.split_first_chunk_mut::<SIV_TAG_BYTES>().ok_or(Unspecified)?;
        *tag = self.seal_detached(aad, body)?;
        Ok(std::mem::take(&mut *sealed))
    }

    /// Encrypts the body in place and returns the synthetic IV to prefix to it.
    /// The caller must protect the buffer as plaintext until this succeeds.
    pub fn seal_detached(&mut self, aad: &[&[u8]], body: &mut [u8]) -> Result<[u8; SIV_TAG_BYTES], Unspecified> {
        match &mut self.0 {
            RecordKey::AesSiv(cipher) => cipher.encrypt_in_place_detached(aad.iter().copied(), body)
                .map(Into::into).map_err(|_| Unspecified),
            #[cfg(any(test, feature = "test-support"))]
            RecordKey::Simulation(cipher) => cipher.seal_detached(aad, body),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn siv_prefix_matches_the_library_across_block_boundaries() {
        let key = [0x6a; 64];
        let mut reference = Siv::new((&key).into());
        let mut cipher = Aes256Siv::new(&key);
        let aad: &[&[u8]] = &[b"first", b"", b"last"];
        for len in [0, 1, 15, 16, 17, 127, 4096] {
            let plaintext = vec![0xa7; len];
            let expected = reference.encrypt(aad.iter().copied(), &plaintext).unwrap();
            let mut body = plaintext.clone();
            let tag = cipher.seal_detached(aad, &mut body).unwrap();
            assert_eq!(tag, expected[..SIV_TAG_BYTES]);
            assert_eq!(body, expected[SIV_TAG_BYTES..]);
            assert_eq!(cipher.seal(aad, &plaintext).unwrap(), expected);
            assert_eq!(cipher.open(aad, &expected).unwrap().as_slice(), plaintext);
        }
        let too_many = [b"".as_slice(); aes_siv::siv::MAX_HEADERS + 1];
        assert!(cipher.seal(&too_many, b"secret").is_err());
    }

    #[test]
    fn detached_gcm_opens_appended_tags_including_empty_bodies() {
        let cipher = Aes256Gcm::new(&[5; 32]);
        for n in [0u8, 1, 16, 33] {
            let nonce = [n; GCM_NONCE_BYTES];
            let mut wire = vec![3; usize::from(n)];
            cipher.seal_in_place_append_tag(nonce, b"frame", &mut wire).unwrap();
            let (body, tag) = wire.split_last_chunk::<GCM_TAG_BYTES>().unwrap();
            let mut opened = Zeroizing::new(body.to_vec());
            cipher.open_detached(nonce, b"frame", tag, &mut opened).unwrap();
            assert_eq!(opened.as_slice(), vec![3; usize::from(n)]);
            let mut damaged = *tag;
            damaged[15] ^= 1;
            let mut rejected = Zeroizing::new(body.to_vec());
            assert!(cipher.open_detached(nonce, b"frame", &damaged, &mut rejected).is_err());
        }
    }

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
