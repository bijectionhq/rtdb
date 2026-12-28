//! A deterministic 64-bit hash of bytes, by which the catalog derives its object ids.
//!
//! No value of a query is hashed here: [`rtdb_value::value::Value::identify`] tells values apart, and the hash of a key table
//! follows its equality (`rtdb_query_operators`).

#[path = "hash_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod hash_step;

/// A 32-byte digest used by persisted and wire encodings.
pub type Digest = [u8; 32];

/// The hasher of the catalog's names.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct ValueHash;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

#[cfg(verus_keep_ghost)]
verus! {
/// Each byte contributes once, in order, before the final length mix.
pub closed spec fn digest(bytes: Seq<u8>, seed: u64) -> u64 {
    let start = 0xcbf2_9ce4_8422_2325u64 ^ hash_step::mixed(seed);
    hash_step::mixed(hash_step::keyed(hash_step::prefix(bytes, bytes.len(), start), bytes.len() as usize))
}

/// Frame each UTF-8 component by its byte length before consuming it.
pub closed spec fn catalog_prefix(parts: Seq<&str>, n: nat) -> u64
    recommends n <= parts.len(),
    decreases n,
{
    if n == 0 {
        digest(encode_utf8("rtdb.catalog.oid"@), 0)
    } else {
        let bytes = encode_utf8(parts[n - 1]@);
        digest(bytes, hash_step::keyed(catalog_prefix(parts, (n - 1) as nat), bytes.len() as usize))
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValueHash {
    /// Deterministic 64-bit hash (Sip-free FNV-1a + splitmix64 avalanche) over a byte slice.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == digest(bytes@, seed)))]
    pub fn hash_bytes_64(bytes: &[u8], seed: u64) -> u64 {
        let h = hash_step::fold_bytes(bytes, hash_step::initial(seed));
        hash_step::finish(h, bytes.len())
    }

    /// Deterministic non-negative 32-bit OID derived from a catalog name.
    #[allow(clippy::indexing_slicing, reason = "The loop guard bounds the component index.")]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out >= 0,
        out == {
            let hash = catalog_prefix(parts@, parts@.len());
            (((hash >> 32u64) ^ hash) & 0x7fff_ffffu64) as i32
        },
    ))]
    pub fn catalog_oid(parts: &[&str]) -> i32 {
        let mut h = Self::hash_bytes_64("rtdb.catalog.oid".as_bytes(), 0);
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant i <= parts.len(), h == catalog_prefix(parts@, i as nat),
            decreases parts.len() - i,
        ))]
        while i < parts.len() {
            let bytes = parts[i].as_bytes();
            h = Self::hash_bytes_64(bytes, hash_step::with_length(h, bytes.len()));
            i += 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal_with_fuel(catalog_prefix, 2);
                assert(h == catalog_prefix(parts@, i as nat));
            }
        }
        hash_step::catalog_id(h)
    }
}

#[cfg(test)]
mod tests {
    use super::ValueHash;

    #[test]
    fn catalog_components_measure_utf8_bytes_and_keep_empty_names() {
        let start = ValueHash::hash_bytes_64(b"rtdb.catalog.oid", 0);
        let schema = ValueHash::hash_bytes_64(&[0xc3, 0xa9], start ^ 2);
        let table = ValueHash::hash_bytes_64(b"", schema);
        assert_eq!(ValueHash::catalog_oid(&["é", ""]), (((table >> 32) ^ table) & 0x7fff_ffff) as i32);
    }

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
