use std::collections::BTreeMap;

pub use rtdb_types::kernel::Digest;
use rtdb_types::kernel::{Incarnation, KeyName, Pos, RetryKey, Src};
use sha2::{Digest as _, Sha256};

use crate::intake::Watermarks;

pub fn stored_frame_digest(stored: &[u8]) -> Digest {
    Sha256::digest(stored).into()
}

pub fn chain_seed(incarnation: Incarnation) -> Digest {
    hash_digests(b"rtdb.fold.chain.seed.v1", [incarnation.0])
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
    pub catalog: Digest,
    pub receipts: &'a BTreeMap<RetryKey, Digest>,
    pub intake: &'a Watermarks,
    pub history_floor: Pos,
    pub armed: &'a BTreeMap<KeyName, Digest>,
}

pub fn sigma_cat(metadata: &CatalogMetadata<'_>) -> Digest {
    let mut hash = Sha256::new();
    sigma_fields(metadata, |bytes| hash.update(bytes));
    hash.finalize().into()
}

pub(crate) fn sigma_fields(metadata: &CatalogMetadata<'_>, mut emit: impl FnMut(&[u8])) {
    emit(b"rtdb.fold.catalog.v1");
    emit(&metadata.catalog);
    emit(&metadata.history_floor.0.to_be_bytes());
    emit(&(metadata.receipts.len() as u64).to_be_bytes());

    for (key, receipt) in metadata.receipts {
        emit_text(&mut emit, &key.principal);
        emit_text(&mut emit, &key.key);
        emit(receipt);
    }

    emit(&(metadata.intake.iter().len() as u64).to_be_bytes());
    for (source, coordinate) in metadata.intake.iter() {
        match source {
            Src::Source => emit(&[0]),
            Src::External(id) => {
                emit(&[1]);
                emit_text(&mut emit, id);
            }
        }
        emit(&coordinate.t.0.to_be_bytes());
        emit(&coordinate.ord.to_be_bytes());
    }

    emit(&(metadata.armed.len() as u64).to_be_bytes());
    for (key, reference) in metadata.armed {
        emit(&key.domain.0);
        emit(&key.generation.to_be_bytes());
        emit(reference);
    }
}

fn emit_text(emit: &mut impl FnMut(&[u8]), text: &str) {
    emit(&(text.len() as u64).to_be_bytes());
    emit(text.as_bytes());
}

#[cfg(test)]
mod tests {
    use rtdb_types::{Timestamp, kernel::Coord};

    use super::*;

    #[test]
    fn catalog_digest_binds_each_category_and_the_source_identity() {
        let receipts_empty = BTreeMap::new();
        let armed = BTreeMap::new();
        let intake = Watermarks::default();
        let mut metadata = CatalogMetadata {
            catalog: [1; 32],
            receipts: &receipts_empty,
            intake: &intake,
            history_floor: Pos(5),
            armed: &armed,
        };
        let empty = sigma_cat(&metadata);
        metadata.catalog = [2; 32];
        assert_ne!(sigma_cat(&metadata), empty);
        metadata.catalog = [1; 32];
        metadata.history_floor = Pos(6);
        assert_ne!(sigma_cat(&metadata), empty);
        metadata.history_floor = Pos(5);
        let coordinate = Coord {
            t: Timestamp(10),
            ord: 2,
        };
        let source = Watermarks::from_checkpoint(BTreeMap::from([(Src::Source, coordinate)]));
        let external = Watermarks::from_checkpoint(BTreeMap::from([(
            Src::External("cdc".into()),
            coordinate,
        )]));
        metadata.intake = &source;
        let source_digest = sigma_cat(&metadata);
        assert_ne!(source_digest, empty);
        metadata.intake = &external;
        assert_ne!(sigma_cat(&metadata), source_digest);

        let receipts = BTreeMap::from([(
            RetryKey {
                principal: "owner".into(),
                key: "attempt".into(),
            },
            [7; 32],
        )]);
        metadata.intake = &intake;
        metadata.receipts = &receipts;
        assert_ne!(sigma_cat(&metadata), empty);
        let armed = BTreeMap::from([(
            KeyName {
                domain: Incarnation([8; 32]),
                generation: 1,
            },
            [9; 32],
        )]);
        metadata.receipts = &receipts_empty;
        metadata.armed = &armed;
        assert_ne!(sigma_cat(&metadata), empty);
    }
}
