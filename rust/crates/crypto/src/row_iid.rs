use aws_lc_rs::error::Unspecified;
use rtdb_value::id::{EntityId, Iid, TableRef};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::{keyed_message, symmetric::{Aes256Siv, HmacSha256, hkdf_sha256}};

#[path = "row_iid_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_iid_step;

/// The IID subkey shared by the databases of a lineage.
pub struct RowIidKey {
    bytes: Zeroizing<[u8; 32]>,
    hmac: HmacSha256,
}

impl RowIidKey {
    const IID_DOMAIN: &'static [u8] = b"rtdb/iid/v1\0";

    pub fn derive(lineage_secret: &[u8; 32]) -> Result<Self, Unspecified> {
        let bytes = hkdf_sha256(&[], lineage_secret, &[b"rtdb/iid/v1"])?;
        let hmac = HmacSha256::new(bytes.as_ref());
        Ok(Self { bytes, hmac })
    }

    // A surviving branch retains this subkey, never its retired parent's token key.
    fn snapshot_key(token: &[u8; 32]) -> Result<Aes256Siv, Unspecified> {
        let key = hkdf_sha256::<64>(&[], token, &[b"rtdb/iid/family-snapshot/v1"])?;
        Ok(Aes256Siv::new(&key))
    }

    /// Keep a private lineage key across an offline family snapshot, including after root retirement.
    pub fn seal_snapshot(&self, token: &[u8; 32], root: &[u8; 16]) -> Result<Vec<u8>, Unspecified> {
        Self::snapshot_key(token)?.seal(&[root], self.bytes.as_ref())
    }

    /// Reopen only under the token of the member selected by the authenticated family image.
    pub fn open_snapshot(token: &[u8; 32], root: &[u8; 16], sealed: &[u8]) -> Result<Self, Unspecified> {
        let opened = Self::snapshot_key(token)?.open(&[root], sealed)?;
        let mut bytes = Zeroizing::new([0; 32]);
        if !row_iid_step::is_whole_key(opened.len()) { return Err(Unspecified); }
        bytes.copy_from_slice(&opened);
        let hmac = HmacSha256::new(bytes.as_ref());
        Ok(Self { bytes, hmac })
    }

    pub fn same_key(&self, other: &Self) -> bool {
        bool::from(self.bytes.as_slice().ct_eq(other.bytes.as_slice()))
    }

    /// The keyed typed handle digest, truncated to sixteen bytes.
    pub fn iid(&self, table: &TableRef, tag: u8, payload: &[u8]) -> Iid {
        self.derive_iid(Self::IID_DOMAIN, table, tag, payload)
    }

    /// The private posting namespace of an exact logical place in the typed change feed.
    pub fn change_place(&self, table: &TableRef, place: &[u8]) -> Iid {
        self.derive_iid(b"rtdb/change-place/v1\0", table, 0, place)
    }

    /// The identity of an erased key range in the typed change feed. The start is length-prefixed.
    pub fn change_range(&self, table: &TableRef, start: &[u8], end: &[u8]) -> [u8; 32] {
        self.derive_digest(b"rtdb/change-range/v1\0", table, 0, &keyed_message::range(start, end))
    }

    /// The reaction coordinate of a canonical typed value, separated by table and column.
    pub fn change_column_coordinate(&self, table: &TableRef, column: &str, value: &[u8]) -> u32 {
        coordinate(keyed_message::value(
            &self.hmac, b"rtdb/change-column/v1\0", table.schema.as_bytes(), table.table.as_bytes(), column.as_bytes(), value,
        ))
    }

    fn derive_iid(&self, domain: &[u8], table: &TableRef, tag: u8, payload: &[u8]) -> Iid {
        let digest = self.derive_digest(domain, table, tag, payload);
        Iid(keyed_message::first_sixteen(digest))
    }

    fn derive_digest(&self, domain: &[u8], table: &TableRef, tag: u8, payload: &[u8]) -> [u8; 32] {
        keyed_message::row(&self.hmac, domain, table.schema.as_bytes(), table.table.as_bytes(), tag, payload)
    }

    /// The complete digest of a typed storage key under the existing IID domain.
    pub fn row_digest(&self, table: &TableRef, key: &[u8]) -> [u8; 32] {
        let mut integer = [0; 8];
        let id = EntityId::Binary(key.to_vec());
        let (tag, payload) = id.handle_parts(&mut integer);
        self.derive_digest(Self::IID_DOMAIN, table, tag, payload)
    }

    /// The coordinate a placed row's IID carries after its place prefix.
    pub fn row_coordinate(&self, table: &TableRef, key: &[u8]) -> u32 {
        coordinate(self.row_digest(table, key))
    }
}

fn coordinate(digest: [u8; 32]) -> u32 {
    let [a, b, c, d, ..] = digest;
    u32::from_be_bytes([a, b, c, d])
}
