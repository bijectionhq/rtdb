//! Page and column-chunk keys, and the AEAD a page is sealed with.

use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey},
    hkdf,
    rand::{SecureRandom, SystemRandom},
};

use crate::{Error, Key32, Leaf, Result};

struct Len32;

impl hkdf::KeyType for Len32 {
    fn len(&self) -> usize { 32 }
}

pub(crate) fn expand(salt: &[u8], secret: &[u8], info: &[&[u8]]) -> Key32 {
    let mut out = [0; 32];
    hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(secret).expand(info, Len32).expect("32 bytes is a valid HKDF length")
        .fill(&mut out).expect("32 bytes is a valid HKDF length");
    Key32::new(out)
}

/// The key a page is sealed under, derived from its leaf's seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageKey(Key32);

impl PageKey {
    pub(crate) fn derive(seed: &Key32, leaf: Leaf) -> Self {
        Self(expand(b"rtdb/keyhome/page/v1", seed.as_bytes(), &[&leaf.object.to_be_bytes()[..], &leaf.page.to_be_bytes()[..]]))
    }

    pub fn key(&self) -> &Key32 { &self.0 }

    /// The key of one sealing of the page, under a salt fresh to that sealing. A sealer whose frame nonces are a counter
    /// seals under this, never under the page key itself, so no frame key and nonce pair repeats when a page is re-sealed.
    pub fn seal_key(&self, salt: &[u8; 16]) -> Key32 {
        expand(b"rtdb/keyhome/page-seal/v1", self.0.as_bytes(), &[&salt[..]])
    }

    /// The key of `column`'s chunk within the page.
    pub fn chunk_key(&self, column: &str) -> Key32 {
        expand(b"rtdb/keyhome/chunk/v1", self.0.as_bytes(), &[column.as_bytes()])
    }
}

/// AES-256-GCM under `key` with a random nonce, which leads the output. Each page key seals only its own page and its
/// rewrites, far below the random-nonce bound.
pub fn seal(key: &Key32, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    let mut nonce = [0; NONCE_LEN];
    SystemRandom::new().fill(&mut nonce).map_err(|_| Error::Unavailable("no system randomness".into()))?;
    let sealing = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key.as_bytes()).map_err(|_| Error::Invalid("AES key".into()))?);
    let mut out = Vec::with_capacity(NONCE_LEN + plaintext.len() + AES_256_GCM.tag_len());
    out.extend_from_slice(&nonce);
    let mut body = plaintext.to_vec();
    sealing.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), &mut body)
        .map_err(|_| Error::Invalid("the page does not seal".into()))?;
    out.extend_from_slice(&body);
    Ok(out)
}

/// Opens what [`seal`] sealed under the same `key` and `aad`.
pub fn open(key: &Key32, aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>> {
    if sealed.len() < NONCE_LEN + AES_256_GCM.tag_len() {
        return Err(Error::Corrupt("a sealed page is shorter than its nonce and tag".into()));
    }
    let opening = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key.as_bytes()).map_err(|_| Error::Invalid("AES key".into()))?);
    let nonce = Nonce::try_assume_unique_for_key(&sealed[..NONCE_LEN]).map_err(|_| Error::Corrupt("nonce".into()))?;
    let mut body = sealed[NONCE_LEN..].to_vec();
    let plaintext = opening.open_in_place(nonce, Aad::from(aad), &mut body)
        .map_err(|_| Error::Corrupt("the sealed page does not authenticate".into()))?;
    Ok(plaintext.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_opens_under_its_key_and_aad_only_and_chunk_keys_differ_per_column() {
        let page = PageKey::derive(&Key32::new([2; 32]), Leaf { object: 1, page: 2 });
        let sealed = seal(page.key(), b"aad", b"rows").unwrap();
        assert_eq!(open(page.key(), b"aad", &sealed).unwrap(), b"rows");
        assert!(open(page.key(), b"other", &sealed).is_err());
        let other = PageKey::derive(&Key32::new([2; 32]), Leaf { object: 1, page: 3 });
        assert!(open(other.key(), b"aad", &sealed).is_err());
        assert_ne!(page.chunk_key("a"), page.chunk_key("b"));
        assert_ne!(seal(page.key(), b"aad", b"rows").unwrap(), sealed, "a fresh nonce each time");
        assert_ne!(page.seal_key(&[0; 16]), page.seal_key(&[1; 16]), "each sealing has its own key");
        assert_ne!(&page.seal_key(&[0; 16]), page.key());
    }
}
