use aws_lc_rs::error::Unspecified;
use rtdb_value::id::{EntityId, Iid, TableRef};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::{keyed_message, symmetric::{HmacSha256, hkdf_sha256}};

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
