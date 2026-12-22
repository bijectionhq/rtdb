use rtdb_value::hash::Digest;
use rtdb_value::coord::{Coord, SpaceId, Version};
use sha2::{Digest as _, Sha256};

pub fn stored_frame_digest(stored: &[u8]) -> Digest {
    Sha256::digest(stored).into()
}

pub fn chain_seed(database_id: SpaceId) -> Digest {
    hash_digests(b"rtdb.fold.chain.seed.v1", [database_id.0])
}

pub fn chain_link(previous: Digest, stored: Digest) -> Digest {
    hash_digests(b"rtdb.fold.chain.link.v1", [previous, stored])
}

fn hash_digests<const N: usize>(domain: &[u8], fields: [Digest; N]) -> Digest {
    let mut hash = Sha256::new();
    hash.update(domain);
    for field in fields {
        hash.update(field);
    }
    hash.finalize().into()
}

pub struct CatalogMetadata {
    /// The digest of the catalog's top page.
    pub catalog: Digest,
    /// The system time and position of the last batch folded.
    pub folded: Coord,
    pub history_floor: Version,
}

pub fn sigma_cat(metadata: &CatalogMetadata) -> Digest {
    let mut hash = Sha256::new();
    sigma_fields(metadata, |bytes| hash.update(bytes));
    hash.finalize().into()
}

pub(crate) fn sigma_fields(metadata: &CatalogMetadata, mut emit: impl FnMut(&[u8])) {
    emit(b"rtdb.fold.catalog.v2");
    emit(&metadata.catalog);
    emit(&metadata.history_floor.0.to_be_bytes());

    // The encoding holds a map of sources. The database log is the only one, under the tag 0.
    emit(&1_u64.to_be_bytes());
    emit(&[0]);
    emit(&metadata.folded.t.0.to_be_bytes());
    emit(&metadata.folded.ord.to_be_bytes());
}

#[cfg(test)]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn catalog_digest_input_encodes_the_last_batch_with_signed_time() {
        let folded = Coord { t: Timestamp(-17), ord: 1 };
        let metadata = CatalogMetadata { catalog: [1; 32], folded, history_floor: Version(16) };
        let expected = [
            &b"rtdb.fold.catalog.v2"[..],
            &[1; 32],
            &16_u64.to_be_bytes(),
            &1_u64.to_be_bytes(),
            &[0],
            &(-17_i64).to_be_bytes(),
            &1_u64.to_be_bytes(),
        ].concat();
        let mut bytes = Vec::new();
        sigma_fields(&metadata, |part| bytes.extend_from_slice(part));
        assert_eq!(bytes, expected);
    }

    #[test]
    fn catalog_digest_binds_each_category_and_the_last_batch() {
        let folded = Coord { t: Timestamp(10), ord: 2 };
        let metadata = |catalog, folded, floor| {
            sigma_cat(&CatalogMetadata { catalog, folded, history_floor: Version(floor) })
        };
        let digests = [
            metadata([1; 32], folded, 5),
            metadata([2; 32], folded, 5),
            metadata([1; 32], folded, 6),
            metadata([1; 32], Coord { ord: 3, ..folded }, 5),
            metadata([1; 32], Coord { t: Timestamp(11), ..folded }, 5),
        ];
        for (at, digest) in digests.iter().enumerate() {
            assert!(!digests[..at].contains(digest));
        }
    }
}
