//! A deterministic 64-bit hash of bytes, by which the catalog derives its object ids.
//!
//! No value of a query is hashed here: [`crate::value::Value::identify`] tells values apart, and the hash of a key table
//! follows its equality (`rtdb_query_operators`).

/// A 32-byte digest used by persisted and wire encodings.
pub type Digest = [u8; 32];

/// The hasher of the catalog's names.
pub struct ValueHash;

impl ValueHash {
    /// Deterministic 64-bit hash (Sip-free FNV-1a + splitmix64 avalanche) over a byte slice.
    pub fn hash_bytes_64(bytes: &[u8], seed: u64) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325u64 ^ mix64(seed);
        for &byte in bytes {
            h ^= u64::from(byte);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= bytes.len() as u64;
        mix64(h)
    }

    /// Deterministic non-negative 32-bit OID derived from a catalog name.
    pub fn catalog_oid(parts: &[&str]) -> i32 {
        let mut h = Self::hash_bytes_64(b"rtdb.catalog.oid", 0);
        for part in parts {
            h = Self::hash_bytes_64(part.as_bytes(), h ^ (part.len() as u64));
        }
        (((h >> 32) ^ h) as i32) & i32::MAX
    }
}

fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::ValueHash;

    #[test]
    fn value_hash_is_deterministic_and_distinct_across_inputs() {
        assert_eq!(ValueHash::hash_bytes_64(b"rtdb", 0), ValueHash::hash_bytes_64(b"rtdb", 0));
        assert_ne!(ValueHash::hash_bytes_64(b"rtdb", 0), ValueHash::hash_bytes_64(b"rtdb", 1));
        let oid_public = ValueHash::catalog_oid(&["public"]);
        let oid_pg = ValueHash::catalog_oid(&["pg_catalog"]);
        assert!(oid_public >= 0);
        assert!(oid_pg >= 0);
        assert_ne!(oid_public, oid_pg);
    }
}
