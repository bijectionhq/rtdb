//! The one place the hashes of value-derived statistics are seeded: the column HLL sketches the catalog's stats page
//! holds, and the value blooms of trie meta files.
//! Every writer and probe in this crate reads its seed here. The query crate's join-key bloom probes hash through their
//! own fixed seed, and a const assertion beside them refuses to build once this one is keyed.

/// The seeds value-derived statistics are hashed under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StatsSeed {
    /// The seed of an HLL sketch's cell hash.
    pub hll: u32,
    /// The seeds of a value bloom's two hashes, xxHash32 then Murmur3.
    pub bloom: (u32, u32),
}

impl StatsSeed {
    /// The JVM's seed, under which a sketch's registers and a bloom's bits are a function of the values alone.
    pub const UNKEYED: Self = Self { hll: 0, bloom: (0, 0) };

    /// The seed every writer and every probe hashes under.
    /// It is to be keyed per lineage, derived from the lineage secret under the HKDF label `rtdb/stats/v1`.
    pub const fn current() -> Self { Self::UNKEYED }
}

#[cfg(test)]
mod tests {
    use rtdb_types::Value;

    use super::StatsSeed;
    use crate::{bloom::{BloomFilter, hashes}, hll::{self, Hll}};

    #[test]
    fn sketches_and_blooms_hash_under_the_current_seed() {
        let seed = StatsSeed::current();
        let value = Value::Utf8("x".into());
        let ty = value.logical_type();
        let field = rtdb_columnar::to_field("v", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, std::slice::from_ref(&value)).unwrap();
        let mut sketch = Hll::default();
        sketch.insert_hash(rtdb_columnar::hash_value(&value, seed.hll).unwrap());
        assert_eq!(hll::from_column(&field, array.as_ref()).unwrap(), sketch.into_bytes());

        let bytes = (rtdb_columnar::xxhash32(b"x", seed.bloom.0) as i32, rtdb_columnar::murmur3_32(b"x", seed.bloom.1) as i32);
        assert_eq!(BloomFilter::byte_value_positions(&value).unwrap(), hashes(bytes.0, bytes.1));
        let vector = (rtdb_columnar::hash_value(&value, seed.bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&value, seed.bloom.1).unwrap());
        assert_eq!(BloomFilter::value_positions(&value).unwrap(), hashes(vector.0, vector.1));
    }
}
