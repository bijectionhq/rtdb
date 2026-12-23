//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Anomaly, BusyKind, Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, LimitKind};

/// The code of stored bytes that do not decode, or that differ from what is recorded of them. Its kind is always the damage
/// of an object, so no reader can tell it as a mistake of its caller. What a caller passes in, and what a writer cannot
/// encode, has a plain [`Code`].
#[derive(Debug)]
pub struct Damage(Code);

impl Damage {
    const fn of(name: &'static str) -> Self { Self(Code::new(name, Kind::Fault(FaultKind::CorruptObject))) }

    pub fn code(self) -> Code { self.0 }

    pub(crate) fn because(self, error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(self.0, error.to_string()) }

    /// What a failed read of stored bytes says. Bytes that end too early are damage. A failure of the store or of the disk
    /// keeps its own kind, because the next read may succeed.
    pub(crate) fn unread(self, error: std::io::Error) -> Anomaly {
        match error.downcast::<Anomaly>() {
            Ok(anomaly) => anomaly,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => self.because(error),
            Err(error) => Anomaly::from_code(READ_FAILED, error.to_string()),
        }
    }
}

/// A local read of a stored file or of its scratch copy failed, and its bytes were not seen.
pub const READ_FAILED: Code = Code::new("rtdb.format/read-failed", Kind::Fault(FaultKind::Internal));

pub const REGISTER: Code = Code::new(
    "rtdb.census/register",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ARROW_SCHEMA: Code = Code::new(
    "rtdb.format/arrow-schema",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COL_META_FLOAT_PRECISION: Code = Code::new(
    "rtdb.format/col-meta-float-precision",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const COL_META_TYPE: Code = Code::new(
    "rtdb.format/col-meta-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const COL_META_UNSIGNED_INT: Code = Code::new(
    "rtdb.format/col-meta-unsigned-int",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const DECIMAL_METADATA: Code = Code::new(
    "rtdb.format/decimal-metadata",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const ENTITY_HISTORY: Code = Code::new(
    "rtdb.format/entity-history",
    Kind::Fault(FaultKind::Internal),
);
/// A stored entity history that does not decode or differs from its directory.
pub const CORRUPT_ENTITY_HISTORY: Damage = Damage::of("rtdb.format/corrupt-entity-history");
/// A stored page whose bytes differ from the digest in its page directory.
pub const FRAME_DIGEST: Damage = Damage::of("rtdb.format/frame-digest");
pub const INVALID_ARTEFACT_PACK: Code = Code::new(
    "rtdb.format/invalid-artefact-pack",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ARTEFACT_SCOPE: Code = Code::new(
    "rtdb.format/invalid-artefact-scope",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_BLOOM: Code = Code::new(
    "rtdb.format/invalid-bloom",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored Bloom bitmap that does not decode.
pub const CORRUPT_BLOOM: Damage = Damage::of("rtdb.format/corrupt-bloom");
pub const INVALID_BUILD_ID: Code = Code::new(
    "rtdb.format/invalid-build-id",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CATALOG: Code = Code::new(
    "rtdb.format/invalid-catalog",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMN_METADATA: Code = Code::new(
    "rtdb.format/invalid-column-metadata",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_EVENT_DATA: Code = Code::new(
    "rtdb.format/invalid-event-data",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_HLL: Code = Code::new(
    "rtdb.format/invalid-hll",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// Stored sketch registers that no writer makes.
pub const CORRUPT_HLL: Damage = Damage::of("rtdb.format/corrupt-hll");
/// R87 X.37.1: an `Xact` share whose kind is absent (pre-cutover bytes) or names a role this build does not know. The
/// refusal's `reason` context says which: `xact-share-kind-absent` or `xact-share-kind-unknown`.
pub const FORMAT_UNSUPPORTED: Code = Code::new(
    "rtdb/format-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// R87 X.37.1: an `Xact` whose shares break the role table (a broken role, a participant named twice, or no single
/// Coordinator share naming its coordinator).
pub const LOG_CORRUPTED: Code = Code::new(
    "rtdb/log-corrupted",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_LOG_ENVELOPE: Code = Code::new(
    "rtdb.format/invalid-log-envelope",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_TRIE_KEY: Code = Code::new(
    "rtdb.format/invalid-trie-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored metadata file that does not decode, or whose nodes do not lead to each data page once.
pub const CORRUPT_TRIE_METADATA: Damage = Damage::of("rtdb.format/corrupt-trie-metadata");
pub const INVALID_TRIE_METADATA: Code = Code::new(
    "rtdb.format/invalid-trie-metadata",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const METADATA_FLAVOUR: Code = Code::new(
    "rtdb.format/metadata-flavour",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const NON_BYTE_BLOOM: Code = Code::new(
    "rtdb.format/non-byte-bloom",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const PAGE_DIRECTORY: Code = Code::new(
    "rtdb.format/page-directory",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored page directory that does not decode, or a data file that differs from it.
pub const CORRUPT_PAGE_DIRECTORY: Damage = Damage::of("rtdb.format/corrupt-page-directory");
/// A stored Parquet file that does not decode, or whose layout or columns no writer makes.
pub const CORRUPT_PARQUET: Damage = Damage::of("rtdb.format/corrupt-parquet");
pub const PATCHED_PAGE_OUTGROWN: Code = Code::new(
    "rtdb.format/patched-page-outgrown",
    Kind::Fault(FaultKind::Internal),
);
pub const RUN_INDEX: Code = Code::new(
    "rtdb.format/run-index",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored run index that does not decode, or a membership block that differs from it.
pub const CORRUPT_RUN_INDEX: Damage = Damage::of("rtdb.format/corrupt-run-index");
/// A stored run index whose prefix differs from the length that its publication records.
pub const RUN_INDEX_PREFIX: Damage = Damage::of("rtdb.format/run-index-prefix");
pub const INVALID_NAME: Code = Code::new(
    "rtdb.index/invalid-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_DECODE: Code = Code::new(
    "rtdb.query/fragment-decode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_ENCODE: Code = Code::new(
    "rtdb.query/fragment-encode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_PATH: Code = Code::new(
    "rtdb.query/iid-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_IID_FILTER: Code = Code::new(
    "rtdb.trie/invalid-iid-filter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BYTE_RESERVATION: Code = Code::new(
    "rtdb.tx/byte-reservation",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_BASIS: Code = Code::new(
    "rtdb.value/invalid-basis",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ALLOCATION_FAILED: Code = Code::new(
    "rtdb/allocation-failed",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub const TRIE_DEPTH: Code = Code::new(
    "rtdb/trie-depth",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_LEVEL_BITS: Code = Code::new(
    "rtdb/trie-level-bits",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_LIMITS: Code = Code::new(
    "rtdb/trie-limits",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_PATH: Code = Code::new(
    "rtdb/trie-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_ROW_OVERFLOW: Code = Code::new(
    "rtdb/trie-row-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const TRIE_SIZE: Code = Code::new(
    "rtdb/trie-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const TRIE_SORT_ALLOCATION: Code = Code::new(
    "rtdb/trie-sort-allocation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COW_TREE: Code = Code::new(crate::cow_page::COW_TREE_ERROR, Kind::Fault(FaultKind::Internal));
pub const RECORD_EXTENSION_UNSUPPORTED: Code = Code::new("rtdb.format/record-extension-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const UNPARSEABLE_ARROW_FILE: Code = Code::new(
    "rtdb.format/unparseable-arrow-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNPARSEABLE_PARQUET_FILE: Code = Code::new(
    "rtdb.format/unparseable-parquet-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_PARQUET: Code = Code::new(
    "rtdb.format/invalid-parquet",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NEGATIVE_POSITION: Code = Code::new(
    "rtdb.format/negative-position",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const ORDERED_INDEX_KEY: Code = Code::new(
    "rtdb.ordered-index/format",
    Kind::Fault(FaultKind::Internal),
);
pub const ENCODE_ANOMALY: Code = Code::new("rtdb.format/encode-anomaly", Kind::Fault(FaultKind::Internal));
pub const INVALID_ANOMALY: Code = Code::new("rtdb.format/invalid-anomaly", Kind::Incorrect(IncorrectKind::Invalid));

pub const INVALID_VECTOR_PARTITION: Code = Code::new(
    "rtdb.vector/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPATIAL_PARTITION: Code = Code::new(
    "rtdb.spatial/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A compressed segment bitmap (`rtdb.segment-bitmap.v1`) whose bytes are not its canonical wire form.
pub const SEGMENT_BITMAP: Code = Code::new(
    "rtdb.format/segment-bitmap",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A Gorilla XOR float stream (`RTDBTS03` value chunk) whose bits are not its canonical encoding.
pub const XOR_FLOAT_STREAM: Code = Code::new(
    "rtdb.format/xor-float-stream",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// The joined columns of a table need a larger page schema than any node promises to lay out.
pub const LAYOUT_SIZE: Code = Code::new(
    "rtdb.format/layout-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{page_directory::PageDirectory, zone_map::{PAGE_ZONE_MAP_LEN, PageZoneMap}};
    use std::io::{Error, ErrorKind};

    #[test]
    fn a_failed_read_is_damage_only_where_the_bytes_end() {
        let damage = Kind::Fault(FaultKind::CorruptObject);
        assert_eq!(CORRUPT_RUN_INDEX.unread(Error::from(ErrorKind::UnexpectedEof)).kind, damage);
        assert_eq!(CORRUPT_RUN_INDEX.unread(Error::from(ErrorKind::PermissionDenied)).code, READ_FAILED);
        let store = Anomaly::from_code(INVALID_BUILD_ID, "the store's own refusal");
        assert_eq!(CORRUPT_RUN_INDEX.unread(Error::other(store)).code, INVALID_BUILD_ID);
    }

    #[test]
    fn stored_bytes_that_do_not_decode_are_damage() {
        let damage = Kind::Fault(FaultKind::CorruptObject);
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        assert_eq!(PageDirectory::decode("AAAA", |bytes| memory.reserve(bytes)).err().unwrap().kind, damage);
        assert_eq!(PageZoneMap::decode(&[0xff; PAGE_ZONE_MAP_LEN]).unwrap_err().kind, damage);
        assert_eq!(crate::hll::Hll::from_bytes(vec![0; 3]).unwrap_err().kind, damage);
        assert_eq!(crate::bloom::BloomFilter::from_bytes(&[1, 2, 3]).unwrap_err().kind, damage);
    }
}
