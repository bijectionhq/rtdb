use rtdb_value::hash::Digest;
use {rtdb_value::coord::SpaceId, rtdb_value::coord::Src, rtdb_value::coord::Version};
use sha2::{Digest as _, Sha256};

use crate::intake::Watermarks;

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

pub struct CatalogMetadata<'a> {
    /// The digest of the catalog's top page.
    pub catalog: Digest,
    pub intake: &'a Watermarks,
    pub history_floor: Version,
}

pub fn sigma_cat(metadata: &CatalogMetadata<'_>) -> Digest {
    let mut hash = Sha256::new();
    sigma_fields(metadata, |bytes| hash.update(bytes));
    hash.finalize().into()
}

pub(crate) fn sigma_fields(metadata: &CatalogMetadata<'_>, mut emit: impl FnMut(&[u8])) {
    emit(b"rtdb.fold.catalog.v2");
    emit(&metadata.catalog);
    emit(&metadata.history_floor.0.to_be_bytes());

    emit(&(metadata.intake.iter().len() as u64).to_be_bytes());
    for (Src::Source, coordinate) in metadata.intake.iter() {
        emit(&[0]);
        emit(&coordinate.t.0.to_be_bytes());
        emit(&coordinate.ord.to_be_bytes());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use {rtdb_value::timestamp::Timestamp, rtdb_value::coord::Coord};

    use super::*;

    #[test]
    fn catalog_digest_input_encodes_the_native_watermark_with_signed_time() {
        let intake = Watermarks::from_checkpoint(BTreeMap::from([(
            Src::Source,
            Coord { t: Timestamp(-17), ord: 1 },
        )]));
        let metadata = CatalogMetadata { catalog: [1; 32], intake: &intake, history_floor: Version(16) };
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
    fn catalog_digest_binds_each_category_and_the_intake_coordinate() {
        let intake = Watermarks::default();
        let mut metadata = CatalogMetadata {
            catalog: [1; 32],
            intake: &intake,
            history_floor: Version(5),
        };
        let empty = sigma_cat(&metadata);
        metadata.catalog = [2; 32];
        assert_ne!(sigma_cat(&metadata), empty);
        metadata.catalog = [1; 32];
        metadata.history_floor = Version(6);
        assert_ne!(sigma_cat(&metadata), empty);
        metadata.history_floor = Version(5);
        let coordinate = Coord {
            t: Timestamp(10),
            ord: 2,
        };
        let source = Watermarks::from_checkpoint(BTreeMap::from([(Src::Source, coordinate)]));
        let advanced = Watermarks::from_checkpoint(BTreeMap::from([(
            Src::Source,
            Coord { ord: coordinate.ord + 1, ..coordinate },
        )]));
        metadata.intake = &source;
        let source_digest = sigma_cat(&metadata);
        assert_ne!(source_digest, empty);
        metadata.intake = &advanced;
        assert_ne!(sigma_cat(&metadata), source_digest);
    }
}
