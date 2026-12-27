//! Derives RTDB page and column-chunk keys from a publication leaf.

use logkeeper_primitives::Key32;
use rtdb_crypto::symmetric::hkdf_sha256;

use super::Leaf;

#[path = "page_key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_key_step;

#[allow(clippy::expect_used, reason = "HKDF-SHA256 gives up to 8160 bytes, and no other key may stand in for this one.")]
pub(super) fn expand(salt: &[u8], secret: &[u8], info: &[&[u8]]) -> Key32 {
    Key32::new(*hkdf_sha256::<32>(salt, secret, info).expect("32 bytes is a valid HKDF length"))
}

/// The key a page is sealed under, derived from its leaf's seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageKey(Key32);

impl PageKey {
    pub(super) fn derive(seed: &Key32, leaf: Leaf) -> Self {
        let (object, page) = page_key_step::leaf_bytes(leaf.object, leaf.page);
        Self(expand(
            b"rtdb/keyhome/page/v1",
            seed.as_bytes(),
            &page_key_step::page_info(&object, &page),
        ))
    }

    pub fn key(&self) -> &Key32 {
        &self.0
    }

    /// The key of one sealing of the page, under a salt fresh to that sealing. A sealer whose frame nonces are a counter
    /// seals under this, never under the page key itself, so no frame key and nonce pair repeats when a page is re-sealed.
    pub fn seal_key(&self, salt: &[u8; 16]) -> Key32 {
        expand(
            b"rtdb/keyhome/page-seal/v1",
            self.0.as_bytes(),
            &[&salt[..]],
        )
    }

    /// The key of `column`'s chunk within the page.
    pub fn chunk_key(&self, column: &str) -> Key32 {
        expand(
            b"rtdb/keyhome/chunk/v1",
            self.0.as_bytes(),
            &[column.as_bytes()],
        )
    }
}
